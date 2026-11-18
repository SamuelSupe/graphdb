package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"gitlab.jiagouyun.com/guance/graphdb/internal/dirlock"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

const (
	ingestWALMagic          = "GIWL"
	ingestWALFormatVersion  = uint16(1)
	ingestWALHeaderBytes    = 20
	ingestWALChecksumBytes  = 4
	ingestWALMaxPayload     = 64 * 1024 * 1024
	ingestWALFileExtension  = ".wal"
	ingestWALLockFile       = ".lock"
	IngestWALDurabilitySync = "sync"
	IngestWALDurabilityOS   = "os"
)

var (
	ErrIngestWALClosed               = errors.New("ingest WAL is closed")
	ErrIngestWALFull                 = errors.New("ingest WAL disk limit reached")
	ErrIngestWALLocked               = errors.New("ingest WAL is locked by another process")
	ErrIngestWALCorrupt              = errors.New("ingest WAL is corrupt")
	ErrIngestWALFailed               = errors.New("ingest WAL writer failed")
	ErrIngestWALRecordTooLarge       = errors.New("ingest WAL payload is too large")
	ErrIngestWALRecordExceedsSegment = errors.New("ingest WAL record exceeds segment size")
)

type IngestWALRecordType uint8

const (
	IngestWALAccepted IngestWALRecordType = iota + 1
	IngestWALPrepared
	IngestWALPublished
	IngestWALFinalized
	IngestWALFailed
)

type IngestWALConfig struct {
	DiskSpace     DiskSpacePolicy
	Dir           string
	Durability    string
	BufferBytes   int
	FsyncInterval time.Duration
	MaxBytes      int64
	// ControlReserveBytes keeps disk space available for PREPARED and terminal
	// records after client admission has stopped. OpenIngestService derives a
	// bounded reserve when this is zero.
	ControlReserveBytes int64
	SegmentBytes        int64
	AppendQueue         int
	Observer            IngestObserver
	Logger              IngestLogger
	openWriterFile      func(string) (ingestWALWriteFile, error)
}

func DefaultIngestWALConfig(dir string) IngestWALConfig {
	return IngestWALConfig{
		Dir:           dir,
		Durability:    IngestWALDurabilitySync,
		BufferBytes:   4 * 1024 * 1024,
		FsyncInterval: 5 * time.Millisecond,
		MaxBytes:      10 * 1024 * 1024 * 1024,
		SegmentBytes:  256 * 1024 * 1024,
		AppendQueue:   4096,
	}
}

func (c IngestWALConfig) validate() error {
	if err := c.DiskSpace.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(c.Dir) == "" {
		return fmt.Errorf("ingest WAL directory is required")
	}
	if c.Durability != IngestWALDurabilitySync && c.Durability != IngestWALDurabilityOS {
		return fmt.Errorf("unsupported ingest WAL durability %q", c.Durability)
	}
	if c.BufferBytes <= 0 || c.FsyncInterval <= 0 || c.MaxBytes <= 0 || c.SegmentBytes <= 0 || c.AppendQueue <= 0 {
		return fmt.Errorf("ingest WAL buffer, fsync interval, disk limits, and append queue must be positive")
	}
	if c.SegmentBytes > c.MaxBytes {
		return fmt.Errorf("ingest WAL segment size must not exceed the WAL disk limit")
	}
	if c.ControlReserveBytes < 0 || c.ControlReserveBytes >= c.MaxBytes {
		return fmt.Errorf("ingest WAL control reserve must be non-negative and smaller than the WAL disk limit")
	}
	return nil
}

func (c IngestWALConfig) controlReserveBytes() int64 {
	if c.ControlReserveBytes > 0 {
		return c.ControlReserveBytes
	}
	return 0
}

func defaultIngestWALControlReserve(c IngestWALConfig) int64 {
	reserve := c.MaxBytes / 10
	if reserve > c.SegmentBytes {
		reserve = c.SegmentBytes
	}
	reserve = max(reserve, int64(ingestWALHeaderBytes+ingestWALChecksumBytes+1))
	return min(reserve, c.MaxBytes-1)
}

func (c IngestWALConfig) Validate() error {
	return c.validate()
}

type IngestWALRecord struct {
	Type    IngestWALRecordType
	LSN     uint64
	Segment string
	Offset  int64
	Payload []byte
}

type IngestWALAppendResult struct {
	LSN     uint64
	Segment string
	Offset  int64
	Durable bool

	acceptedSequence uint64
}

type ingestWALAppendRequest struct {
	ctx     context.Context
	kind    IngestWALRecordType
	payload []byte
	done    chan ingestWALAppendResponse
}

type ingestWALAppendResponse struct {
	result IngestWALAppendResult
	err    error
}

type ingestWALBatchRecord struct {
	kind    IngestWALRecordType
	payload []byte
}

type ingestWALPruneRequest struct {
	ctx        context.Context
	beforeLSN  uint64
	checkpoint bool
	generation uint64
	done       chan error
	completed  func(error)
}

func (r ingestWALPruneRequest) complete(err error) {
	if r.completed != nil {
		r.completed(err)
	}
	if r.done != nil {
		r.done <- err
	}
}

type ingestWALSegment struct {
	path     string
	startLSN uint64
	maxLSN   uint64
	size     int64
}

type ingestWALWriteFile interface {
	Write([]byte) (int, error)
	Sync() error
	Close() error
}

type IngestWAL struct {
	checkpointGeneration atomic.Uint64
	recoveredLSN         uint64
	config               IngestWALConfig
	lockFile             *os.File

	appendCh chan ingestWALAppendRequest
	pruneCh  chan ingestWALPruneRequest
	closeCh  chan struct{}
	done     chan struct{}
	ready    chan error

	closeOnce sync.Once
	errMu     sync.Mutex
	closeErr  error
}

// OpenIngestWAL replays validated records while holding the process lock,
// before starting the writer. Replay must release completed history as it goes
// to keep recovery memory proportional to outstanding requests.
func OpenIngestWAL(config IngestWALConfig, replay func(IngestWALRecord) error) (*IngestWAL, error) {
	if replay == nil {
		return nil, fmt.Errorf("ingest WAL recovery callback is required")
	}
	if err := config.validate(); err != nil {
		return nil, err
	}
	if err := ensureDurableDirectoryMode(config.Dir, 0o700); err != nil {
		return nil, fmt.Errorf("create ingest WAL directory: %w", err)
	}
	if err := os.Chmod(config.Dir, 0o700); err != nil {
		return nil, fmt.Errorf("secure ingest WAL directory: %w", err)
	}
	lockFile, err := acquireIngestWALLock(config.Dir)
	if err != nil {
		return nil, err
	}
	if err := cleanupIngestWALTemps(config.Dir); err != nil {
		_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)
		_ = lockFile.Close()
		return nil, err
	}
	segments, nextLSN, totalBytes, err := scanIngestWAL(config.Dir, replay)
	if err != nil {
		_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)
		_ = lockFile.Close()
		return nil, err
	}
	wal := &IngestWAL{
		recoveredLSN: nextLSN - 1,
		config:       config,
		lockFile:     lockFile,
		appendCh:     make(chan ingestWALAppendRequest, config.AppendQueue),
		pruneCh:      make(chan ingestWALPruneRequest, 1),
		closeCh:      make(chan struct{}),
		done:         make(chan struct{}),
		ready:        make(chan error, 1),
	}
	go wal.run(segments, nextLSN, totalBytes)
	if err := <-wal.ready; err != nil {
		closeErr := wal.Close()
		if closeErr == nil {
			closeErr = err
		}
		return nil, fmt.Errorf("open ingest WAL writer: %w", closeErr)
	}
	return wal, nil
}

func (w *IngestWAL) Append(ctx context.Context, kind IngestWALRecordType, payload []byte) (result IngestWALAppendResult, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	started := time.Now()
	ctx, span := startStorageSpan(ctx, "graphdb.storage.ingest_wal.append",
		attribute.String("graphdb.ingest.wal.record_type", ingestWALRecordTypeName(kind)),
		attribute.Int("graphdb.ingest.wal.payload_bytes", len(payload)),
	)
	defer func() {
		status := "ok"
		if err != nil {
			status = "error"
		}
		if w.config.Observer != nil {
			w.config.Observer.RecordIngestWALAppend(
				ingestWALRecordTypeName(kind),
				status,
				len(payload)+ingestWALHeaderBytes+ingestWALChecksumBytes,
				time.Since(started),
			)
		}
		span.SetAttributes(
			attribute.Int64("graphdb.ingest.wal.lsn", int64(result.LSN)),
			attribute.Bool("graphdb.ingest.wal.durable", result.Durable),
		)
		endStorageSpan(span, err)
	}()
	if !validIngestWALRecordType(kind) {
		return IngestWALAppendResult{}, fmt.Errorf("unsupported ingest WAL record type %d", kind)
	}
	if len(payload) > ingestWALMaxPayload {
		return IngestWALAppendResult{}, fmt.Errorf("%w: %d bytes", ErrIngestWALRecordTooLarge, len(payload))
	}
	if kind == IngestWALAccepted && w.config.DiskSpace.enabled() {
		status, spaceErr := inspectDiskSpace(ctx, w.config.Dir, w.config.DiskSpace, nil)
		if spaceErr != nil {
			return result, spaceErr
		}
		if spaceErr = checkAvailableDiskSpace(status, int64(len(payload)+ingestWALHeaderBytes+ingestWALChecksumBytes), false); spaceErr != nil {
			return result, spaceErr
		}
	}
	request := ingestWALAppendRequest{
		ctx:     ctx,
		kind:    kind,
		payload: append([]byte(nil), payload...),
		done:    make(chan ingestWALAppendResponse, 1),
	}
	select {
	case w.appendCh <- request:
	case <-ctx.Done():
		return IngestWALAppendResult{}, ctx.Err()
	case <-w.done:
		return IngestWALAppendResult{}, w.unavailableError()
	}
	select {
	case response := <-request.done:
		return response.result, response.err
	case <-w.done:
		return IngestWALAppendResult{}, w.unavailableError()
	}
}

func (w *IngestWAL) appendBatch(ctx context.Context, records []ingestWALBatchRecord) []ingestWALAppendResponse {
	responses := make([]ingestWALAppendResponse, len(records))
	if len(records) == 0 {
		return responses
	}
	if ctx == nil {
		ctx = context.Background()
	}
	requests := make([]ingestWALAppendRequest, len(records))
	for index, record := range records {
		if !validIngestWALRecordType(record.kind) {
			err := fmt.Errorf("unsupported ingest WAL record type %d", record.kind)
			for responseIndex := range responses {
				responses[responseIndex].err = err
			}
			return responses
		}
		if len(record.payload) > ingestWALMaxPayload {
			err := fmt.Errorf("%w: %d bytes", ErrIngestWALRecordTooLarge, len(record.payload))
			for responseIndex := range responses {
				responses[responseIndex].err = err
			}
			return responses
		}
		requests[index] = ingestWALAppendRequest{
			ctx:     ctx,
			kind:    record.kind,
			payload: append([]byte(nil), record.payload...),
			done:    make(chan ingestWALAppendResponse, 1),
		}
	}

	started := time.Now()
	enqueued := 0
	enqueueStopped := false
	for index := range requests {
		select {
		case w.appendCh <- requests[index]:
			enqueued++
		case <-ctx.Done():
			for remaining := index; remaining < len(responses); remaining++ {
				responses[remaining].err = ctx.Err()
			}
			enqueueStopped = true
		case <-w.done:
			for remaining := index; remaining < len(responses); remaining++ {
				responses[remaining].err = w.unavailableError()
			}
			enqueueStopped = true
		}
		if enqueueStopped {
			break
		}
	}
	for index := 0; index < enqueued; index++ {
		select {
		case responses[index] = <-requests[index].done:
		case <-w.done:
			responses[index].err = w.unavailableError()
		}
	}
	for index, record := range records {
		if w.config.Observer != nil {
			status := "ok"
			if responses[index].err != nil {
				status = "error"
			}
			w.config.Observer.RecordIngestWALAppend(
				ingestWALRecordTypeName(record.kind),
				status,
				len(record.payload)+ingestWALHeaderBytes+ingestWALChecksumBytes,
				time.Since(started),
			)
		}
	}
	return responses
}

// Prune removes closed segments whose records are all older than beforeLSN.
// The caller must only advance beforeLSN past requests that no longer need WAL recovery.
func (w *IngestWAL) Prune(ctx context.Context, beforeLSN uint64) error {
	return w.prune(ctx, beforeLSN, false)
}

// Terminal completion only schedules optional reclamation. Keep at most one
// queued maintenance request; active checkpoint work also covers completions
// that preceded its snapshot. Pressure-driven prune still waits explicitly.
func (w *IngestWAL) requestCheckpoint(completed func(error)) {
	request := ingestWALPruneRequest{
		ctx: context.Background(), checkpoint: true,
		generation: w.checkpointGeneration.Load(), completed: completed,
	}
	select {
	case <-w.done:
	case w.pruneCh <- request:
	default:
	}
}

func (w *IngestWAL) prune(ctx context.Context, beforeLSN uint64, checkpoint bool, since ...uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	generation := w.checkpointGeneration.Load()
	if len(since) > 0 {
		generation = since[0]
	}
	request := ingestWALPruneRequest{ctx: ctx, beforeLSN: beforeLSN, checkpoint: checkpoint, generation: generation, done: make(chan error, 1)}
	select {
	case w.pruneCh <- request:
	case <-ctx.Done():
		return ctx.Err()
	case <-w.done:
		return w.unavailableError()
	}
	select {
	case err := <-request.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-w.done:
		return w.unavailableError()
	}
}

func (w *IngestWAL) Close() error {
	w.closeOnce.Do(func() {
		close(w.closeCh)
		<-w.done
		var unlockErr error
		var lockCloseErr error
		if w.lockFile != nil {
			unlockErr = syscall.Flock(int(w.lockFile.Fd()), syscall.LOCK_UN)
			lockCloseErr = w.lockFile.Close()
			w.lockFile = nil
		}
		w.recordError(errors.Join(unlockErr, lockCloseErr))
	})
	return w.currentError()
}

func (w *IngestWAL) recordError(err error) {
	if err == nil {
		return
	}
	w.errMu.Lock()
	w.closeErr = errors.Join(w.closeErr, err)
	w.errMu.Unlock()
}

func (w *IngestWAL) currentError() error {
	w.errMu.Lock()
	defer w.errMu.Unlock()
	return w.closeErr
}

func (w *IngestWAL) unavailableError() error {
	if err := w.currentError(); err != nil {
		return errors.Join(ErrIngestWALClosed, err)
	}
	return ErrIngestWALClosed
}

func (w *IngestWAL) run(segments []ingestWALSegment, nextLSN uint64, totalBytes int64) {
	defer close(w.done)
	state := ingestWALWriterState{
		wal:        w,
		segments:   segments,
		nextLSN:    nextLSN,
		totalBytes: totalBytes,
		writtenLSN: nextLSN - 1,
		durableLSN: nextLSN - 1,
	}
	checkpointInfo, checkpointErr := os.Stat(filepath.Join(w.config.Dir, ingestWALCheckpointFile))
	state.checkpointRequired = checkpointErr == nil
	if checkpointErr == nil {
		state.checkpointBytes = checkpointInfo.Size()
	}
	err := state.openCurrent()
	if err == nil {
		err = state.initializeDurableTail()
	}
	if err != nil {
		if state.file != nil {
			err = errors.Join(err, state.file.Close())
		}
		if state.tailFile != nil {
			err = errors.Join(err, state.tailFile.Close())
		}
		w.recordError(err)
		w.ready <- err
		state.failPending(err)
		return
	}
	w.ready <- nil
	defer func() {
		closeErr := state.syncAndClose()
		w.recordError(closeErr)
		state.failPending(w.unavailableError())
	}()
	for {
		select {
		case first := <-w.appendCh:
			if err := state.writeGroup(first); err != nil {
				state.failPending(err)
				return
			}
		case request := <-w.pruneCh:
			var err error
			if request.checkpoint {
				if request.generation >= w.checkpointGeneration.Load() {
					err = state.checkpoint(request.ctx)
					if err == nil {
						w.checkpointGeneration.Add(1)
					}
				}
			} else {
				err = state.prune(request.beforeLSN)
			}
			if errors.Is(err, ErrIngestWALFailed) {
				w.recordError(err)
				request.complete(err)
				state.failPending(err)
				return
			}
			request.complete(err)
		case <-w.closeCh:
			return
		}
	}
}

type ingestWALWriterState struct {
	checkpointRequired bool
	tailFile           *os.File
	tailSequence       uint64
	wal                *IngestWAL
	file               ingestWALWriteFile
	segments           []ingestWALSegment
	current            int
	nextLSN            uint64
	totalBytes         int64
	checkpointBytes    int64
	writtenLSN         uint64
	durableLSN         uint64
	acceptedSequence   uint64
}

func (s *ingestWALWriterState) openCurrent() error {
	if len(s.segments) == 0 {
		if err := s.createSegment(s.nextLSN); err != nil {
			return err
		}
	}
	s.current = len(s.segments) - 1
	path := s.segments[s.current].path
	openWriterFile := s.wal.config.openWriterFile
	if openWriterFile == nil {
		openWriterFile = func(path string) (ingestWALWriteFile, error) {
			return os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
		}
	}
	file, err := openWriterFile(path)
	if err != nil {
		return fmt.Errorf("open ingest WAL segment %q: %w", path, err)
	}
	s.file = file
	s.observeState(0)
	return nil
}

func (s *ingestWALWriterState) createSegment(startLSN uint64) error {
	path := filepath.Join(s.wal.config.Dir, ingestWALSegmentName(startLSN))
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("create ingest WAL segment %q: %w", path, err)
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := syncDirectory(s.wal.config.Dir); err != nil {
		return fmt.Errorf("sync ingest WAL directory: %w", err)
	}
	s.segments = append(s.segments, ingestWALSegment{path: path, startLSN: startLSN})
	return nil
}

func (s *ingestWALWriterState) writeGroup(first ingestWALAppendRequest) error {
	requests := []ingestWALAppendRequest{first}
	payloadBytes := len(first.payload)
	timer := time.NewTimer(s.wal.config.FsyncInterval)
collect:
	for payloadBytes < s.wal.config.BufferBytes {
		select {
		case request := <-s.wal.appendCh:
			requests = append(requests, request)
			payloadBytes += len(request.payload)
		case <-timer.C:
			break collect
		case <-s.wal.closeCh:
			break collect
		}
	}
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	return s.writeRequests(requests)
}

func (s *ingestWALWriterState) writeRequests(requests []ingestWALAppendRequest) error {
	pending := make([]ingestWALAppendRequest, 0, len(requests))
	results := make([]IngestWALAppendResult, 0, len(requests))
	var buffer bytes.Buffer
	flush := func() error {
		if buffer.Len() == 0 {
			return nil
		}
		groupStarted := time.Now()
		groupBytes := buffer.Len()
		groupRecords := len(pending)
		groupSpan := startIngestWALGroupSpan(pending, groupBytes, s.wal.config.Durability)
		if len(results) > 0 {
			groupSpan.SetAttributes(
				attribute.Int64("graphdb.ingest.wal.first_lsn", int64(results[0].LSN)),
				attribute.Int64("graphdb.ingest.wal.last_lsn", int64(results[len(results)-1].LSN)),
			)
		}
		s.observeState(groupBytes)
		written, err := s.file.Write(buffer.Bytes())
		if err == nil && written != buffer.Len() {
			err = io.ErrShortWrite
		}
		if err != nil {
			s.observeSync("error", groupRecords, groupBytes, time.Since(groupStarted), err)
			endStorageSpan(groupSpan, err)
			return err
		}
		s.segments[s.current].size += int64(written)
		s.totalBytes += int64(written)
		if s.wal.config.Durability == IngestWALDurabilitySync {
			if err := syncStorageFile(s.file); err != nil {
				s.observeSync("error", groupRecords, groupBytes, time.Since(groupStarted), err)
				endStorageSpan(groupSpan, err)
				return err
			}
			// The boundary becomes durable after the frames, before any ACK.
			// Recovery may discard a corrupt suffix only beyond this proof.
			if err := s.persistDurableTail(results[len(results)-1].LSN); err != nil {
				s.observeSync("error", groupRecords, groupBytes, time.Since(groupStarted), err)
				endStorageSpan(groupSpan, err)
				return err
			}
		}
		if len(results) > 0 {
			s.writtenLSN = results[len(results)-1].LSN
			if s.wal.config.Durability == IngestWALDurabilitySync {
				s.durableLSN = s.writtenLSN
			}
		}
		syncStatus := "ok"
		if s.wal.config.Durability != IngestWALDurabilitySync {
			syncStatus = "os"
		}
		s.observeSync(syncStatus, groupRecords, groupBytes, time.Since(groupStarted), nil)
		s.observeState(0)
		endStorageSpan(groupSpan, nil)
		for i, request := range pending {
			result := results[i]
			result.Durable = s.wal.config.Durability == IngestWALDurabilitySync
			if request.kind == IngestWALAccepted {
				s.acceptedSequence++
				result.acceptedSequence = s.acceptedSequence
			}
			request.done <- ingestWALAppendResponse{result: result}
		}
		buffer.Reset()
		pending = pending[:0]
		results = results[:0]
		return nil
	}
	failPending := func(err error) {
		for _, request := range pending {
			request.done <- ingestWALAppendResponse{err: err}
		}
		pending = pending[:0]
		results = results[:0]
		buffer.Reset()
	}

	for index, request := range requests {
		if err := request.ctx.Err(); err != nil {
			request.done <- ingestWALAppendResponse{err: err}
			continue
		}
		frameBytes := int64(ingestWALHeaderBytes + len(request.payload) + ingestWALChecksumBytes)
		if frameBytes > s.wal.config.SegmentBytes {
			request.done <- ingestWALAppendResponse{err: fmt.Errorf(
				"%w: record=%d segment=%d",
				ErrIngestWALRecordExceedsSegment,
				frameBytes,
				s.wal.config.SegmentBytes,
			)}
			continue
		}
		limit := s.wal.config.MaxBytes
		if request.kind == IngestWALAccepted {
			limit -= s.wal.config.controlReserveBytes()
		}
		if s.totalBytes+int64(buffer.Len())+frameBytes > limit {
			request.done <- ingestWALAppendResponse{err: ErrIngestWALFull}
			continue
		}
		if s.segments[s.current].size+int64(buffer.Len())+frameBytes > s.wal.config.SegmentBytes {
			if err := flush(); err != nil {
				fatalErr := errors.Join(ErrIngestWALFailed, err)
				s.wal.recordError(fatalErr)
				failPending(fatalErr)
				s.failRequests(requests[index:], fatalErr)
				return fatalErr
			}
			if err := s.rotate(); err != nil {
				fatalErr := errors.Join(ErrIngestWALFailed, err)
				s.wal.recordError(fatalErr)
				s.failRequests(requests[index:], fatalErr)
				return fatalErr
			}
		}
		lsn := s.nextLSN
		offset := s.segments[s.current].size + int64(buffer.Len())
		frame := encodeIngestWALFrame(request.kind, lsn, request.payload)
		_, _ = buffer.Write(frame)
		s.nextLSN++
		s.segments[s.current].maxLSN = lsn
		pending = append(pending, request)
		results = append(results, IngestWALAppendResult{
			LSN:     lsn,
			Segment: filepath.Base(s.segments[s.current].path),
			Offset:  offset,
		})
		if buffer.Len() >= s.wal.config.BufferBytes {
			if err := flush(); err != nil {
				fatalErr := errors.Join(ErrIngestWALFailed, err)
				s.wal.recordError(fatalErr)
				failPending(fatalErr)
				s.failRequests(requests[index+1:], fatalErr)
				return fatalErr
			}
		}
	}
	if err := flush(); err != nil {
		fatalErr := errors.Join(ErrIngestWALFailed, err)
		s.wal.recordError(fatalErr)
		failPending(fatalErr)
		return fatalErr
	}
	return nil
}

func (s *ingestWALWriterState) failRequests(requests []ingestWALAppendRequest, err error) {
	for _, request := range requests {
		request.done <- ingestWALAppendResponse{err: err}
	}
}

func (s *ingestWALWriterState) rotate() error {
	if err := s.syncAndClose(); err != nil {
		return err
	}
	if err := s.createSegment(s.nextLSN); err != nil {
		return err
	}
	if s.wal.config.Logger != nil {
		s.wal.config.Logger.Info("ingest_wal_segment_rotated", map[string]any{
			"start_lsn":  s.nextLSN,
			"disk_bytes": s.totalBytes,
		})
	}
	if err := s.openCurrent(); err != nil {
		return err
	}
	// Pruning may immediately remove the previous segment. Move the durable
	// boundary to the new empty segment before its predecessor can disappear.
	return s.persistDurableTail(s.writtenLSN)
}

func (s *ingestWALWriterState) prune(beforeLSN uint64) (err error) {
	if beforeLSN == 0 {
		return nil
	}
	unlinked, unlinkedBytes := 0, int64(0)
	defer func() {
		if observer, ok := s.wal.config.Observer.(ingestWALStorageObserver); ok {
			status := "ok"
			if err != nil {
				status = "error"
			}
			observer.RecordIngestWALPrune(status, unlinked, unlinkedBytes)
		}
	}()
	current := s.segments[s.current]
	if current.size > 0 && current.maxLSN < beforeLSN {
		if err := s.rotate(); err != nil {
			return errors.Join(ErrIngestWALFailed, err)
		}
	}
	kept := make([]ingestWALSegment, 0, len(s.segments))
	removed := 0
	var reclaimed int64
	var removeErr error
	for index, segment := range s.segments {
		if index == s.current || segment.maxLSN == 0 || segment.maxLSN >= beforeLSN {
			kept = append(kept, segment)
			continue
		}
		deleteErr := os.Remove(segment.path)
		if deleteErr != nil && !errors.Is(deleteErr, os.ErrNotExist) {
			kept = append(kept, s.segments[index:]...)
			removeErr = deleteErr
			break
		}
		if deleteErr == nil {
			unlinked++
			unlinkedBytes += segment.size
		}
		s.totalBytes -= segment.size
		reclaimed += segment.size
		removed++
	}
	currentPath := s.segments[s.current].path
	s.segments = kept
	for index := range s.segments {
		if s.segments[index].path == currentPath {
			s.current = index
			break
		}
	}
	syncErr := syncDirectory(s.wal.config.Dir)
	s.observeState(0)
	if removed > 0 && s.wal.config.Logger != nil {
		s.wal.config.Logger.Info("ingest_wal_segments_pruned", map[string]any{
			"segments":        removed,
			"reclaimed_bytes": reclaimed,
			"disk_bytes":      s.totalBytes,
			"before_lsn":      beforeLSN,
		})
	}
	return errors.Join(removeErr, syncErr)
}

func (s *ingestWALWriterState) syncAndClose() (err error) {
	defer func() {
		if s.tailFile != nil {
			err = errors.Join(err, s.tailFile.Close())
			s.tailFile = nil
		}
	}()
	if s.file == nil {
		return nil
	}
	syncErr := syncStorageFile(s.file)
	if syncErr == nil && s.writtenLSN != s.durableLSN {
		syncErr = s.persistDurableTail(s.writtenLSN)
	}
	closeErr := s.file.Close()
	s.file = nil
	return errors.Join(syncErr, closeErr)
}

func (s *ingestWALWriterState) failPending(err error) {
	for {
		select {
		case request := <-s.wal.appendCh:
			request.done <- ingestWALAppendResponse{err: err}
		case request := <-s.wal.pruneCh:
			request.complete(err)
		default:
			return
		}
	}
}

func (s *ingestWALWriterState) observeSync(status string, records int, bytes int, duration time.Duration, syncErr error) {
	if s.wal.config.Observer != nil {
		s.wal.config.Observer.RecordIngestWALSync(status, records, bytes, duration)
	}
	if status == "error" && s.wal.config.Logger != nil {
		s.wal.config.Logger.Error("ingest_wal_sync_failed", map[string]any{
			"records":     records,
			"bytes":       bytes,
			"error":       syncErr.Error(),
			"duration_ms": duration.Milliseconds(),
		})
	}
}

func (s *ingestWALWriterState) observeState(bufferBytes int) {
	if s.wal.config.Observer != nil {
		s.wal.config.Observer.RecordIngestWALState(
			bufferBytes,
			s.totalBytes,
			s.writtenLSN,
			s.durableLSN,
		)
		if observer, ok := s.wal.config.Observer.(ingestWALStorageObserver); ok {
			observer.RecordIngestWALStorageState(len(s.segments), max(0, s.totalBytes-s.checkpointBytes), s.checkpointBytes)
		}
	}
}

func acquireIngestWALLock(dir string) (*os.File, error) {
	lock, err := dirlock.Acquire(filepath.Join(dir, ingestWALLockFile))
	if errors.Is(err, dirlock.ErrLocked) {
		return nil, fmt.Errorf("%w: %v", ErrIngestWALLocked, err)
	}
	if err != nil {
		return nil, fmt.Errorf("open ingest WAL process lock: %w", err)
	}
	return lock, nil
}

func scanIngestWAL(dir string, replay func(IngestWALRecord) error) ([]ingestWALSegment, uint64, int64, error) {
	return scanIngestWALFiles(dir, replay, true)
}

func scanIngestWALFiles(dir string, replay func(IngestWALRecord) error, repairTail bool) ([]ingestWALSegment, uint64, int64, error) {
	durable, err := loadIngestWALDurableTail(dir)
	if err != nil {
		return nil, 0, 0, err
	}
	checkpoint, checkpointBytes, err := loadIngestWALCheckpoint(dir)
	if err != nil {
		return nil, 0, 0, err
	}
	if checkpoint.Version != 0 && (durable == nil || checkpoint.Through > durable.lastLSN) {
		return nil, 0, 0, fmt.Errorf("%w: checkpoint exceeds durable WAL boundary", ErrIngestWALCorrupt)
	}
	if durable != nil && durable.checkpoint && checkpoint.Version == 0 {
		return nil, 0, 0, fmt.Errorf("%w: required ingest checkpoint is missing", ErrIngestWALCorrupt)
	}
	for _, envelope := range checkpoint.Pending {
		payload, err := json.Marshal(envelope)
		if err == nil && replay != nil {
			err = replay(IngestWALRecord{Type: IngestWALAccepted, LSN: envelope.AcceptedLSN, Payload: payload})
		}
		if err != nil {
			return nil, 0, 0, err
		}
	}
	visitor := func(record IngestWALRecord) error {
		if record.LSN <= checkpoint.Through || replay == nil {
			return nil
		}
		return replay(record)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, 0, 0, err
	}
	paths := make([]string, 0)
	for _, entry := range entries {
		if entry.Type().IsRegular() && strings.HasSuffix(entry.Name(), ingestWALFileExtension) {
			if _, ok := parseIngestWALSegmentName(entry.Name()); ok {
				paths = append(paths, filepath.Join(dir, entry.Name()))
			}
		}
	}
	sort.Strings(paths)
	if durable != nil {
		found := false
		for _, name := range paths {
			start, _ := parseIngestWALSegmentName(filepath.Base(name))
			found = found || start == durable.startLSN
		}
		if !found {
			return nil, 0, 0, fmt.Errorf("%w: durable WAL segment is missing", ErrIngestWALCorrupt)
		}
	}
	segments := make([]ingestWALSegment, 0, len(paths))
	var lastLSN uint64
	totalBytes := checkpointBytes
	for index, path := range paths {
		startLSN, _ := parseIngestWALSegmentName(filepath.Base(path))
		if index == 0 {
			if checkpoint.Version != 0 && startLSN > checkpoint.Through+1 {
				return nil, 0, 0, fmt.Errorf("%w: WAL suffix after checkpoint is missing", ErrIngestWALCorrupt)
			}
			lastLSN = startLSN - 1
		} else if startLSN != lastLSN+1 {
			return nil, 0, 0, fmt.Errorf(
				"%w: segment %q starts at LSN %d after LSN %d",
				ErrIngestWALCorrupt, path, startLSN, lastLSN,
			)
		}
		repairSegment := repairTail && index == len(paths)-1
		segmentLastLSN, size, err := scanIngestWALSegmentPrefix(path, repairSegment, lastLSN, visitor, durable, -1)
		if err != nil {
			return nil, 0, 0, err
		}
		segment := ingestWALSegment{path: path, startLSN: startLSN, size: size}
		if segmentLastLSN > lastLSN {
			segment.maxLSN = segmentLastLSN
			lastLSN = segmentLastLSN
		}
		segments = append(segments, segment)
		totalBytes += size
	}
	return segments, lastLSN + 1, totalBytes, nil
}

// A non-negative prefixSize reads an immutable, already-durable prefix while
// the writer may append to the same file. Snapshot scans never truncate files.
func scanIngestWALSegmentPrefix(path string, repairTail bool, previousLSN uint64, replay func(IngestWALRecord) error, durable *ingestWALDurableTail, prefixSize int64) (uint64, int64, error) {
	mode := os.O_RDONLY
	if repairTail && prefixSize < 0 {
		mode = os.O_RDWR
	}
	file, err := os.OpenFile(path, mode, 0o600)
	if err != nil {
		return 0, 0, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return 0, 0, err
	}
	size := info.Size()
	if prefixSize >= 0 {
		if size < prefixSize {
			return 0, 0, fmt.Errorf("%w: WAL snapshot prefix is missing", ErrIngestWALCorrupt)
		}
		size = prefixSize
	}
	reader := io.LimitReader(file, size)
	start, _ := parseIngestWALSegmentName(filepath.Base(path))
	boundaryVerified := durable != nil && (start > durable.startLSN || (start == durable.startLSN && durable.offset == 0 && previousLSN == durable.lastLSN))
	if durable != nil && start == durable.startLSN && size < durable.offset {
		return 0, 0, fmt.Errorf("%w: WAL is shorter than its durable boundary", ErrIngestWALCorrupt)
	}
	var offset int64
	var lastLSN = previousLSN
	badTail := func(at int64, reason string, incomplete bool) (uint64, int64, error) {
		provenUnacknowledged := durable != nil && !durable.uncertain && boundaryVerified && (start > durable.startLSN || (start == durable.startLSN && at >= durable.offset))
		if prefixSize < 0 && repairTail && (provenUnacknowledged || (durable == nil && incomplete)) {
			length, err := truncateIngestWALTail(file, path, at)
			return lastLSN, length, err
		}
		return 0, 0, fmt.Errorf("%w: %s at %s:%d", ErrIngestWALCorrupt, reason, path, at)
	}
	checksumTable := crc32.MakeTable(crc32.Castagnoli)
	for offset < size {
		recordOffset := offset
		header := make([]byte, ingestWALHeaderBytes)
		read, readErr := io.ReadFull(reader, header)
		if readErr != nil {
			if !errors.Is(readErr, io.ErrUnexpectedEOF) {
				return 0, 0, fmt.Errorf("read WAL header: %w", readErr)
			}
			return badTail(recordOffset, "incomplete header", true)
		}
		offset += int64(read)
		if string(header[:4]) != ingestWALMagic || binary.BigEndian.Uint16(header[4:6]) != ingestWALFormatVersion {
			return badTail(recordOffset, "invalid header", false)
		}
		kind := IngestWALRecordType(header[6])
		lsn := binary.BigEndian.Uint64(header[8:16])
		payloadBytes := binary.BigEndian.Uint32(header[16:20])
		if !validIngestWALRecordType(kind) || payloadBytes > ingestWALMaxPayload || lsn != lastLSN+1 {
			return badTail(recordOffset, "invalid record metadata", false)
		}
		body := make([]byte, int(payloadBytes)+ingestWALChecksumBytes)
		read, readErr = io.ReadFull(reader, body)
		if readErr != nil {
			if !errors.Is(readErr, io.ErrUnexpectedEOF) && !errors.Is(readErr, io.EOF) {
				return 0, 0, fmt.Errorf("read WAL payload: %w", readErr)
			}
			return badTail(recordOffset, "incomplete payload", true)
		}
		offset += int64(read)
		payload := body[:payloadBytes]
		wantCRC := binary.BigEndian.Uint32(body[payloadBytes:])
		checksum := crc32.Update(crc32.Checksum(header, checksumTable), checksumTable, payload)
		if checksum != wantCRC {
			return badTail(recordOffset, "checksum mismatch", false)
		}
		if durable != nil && start == durable.startLSN && !boundaryVerified && offset >= durable.offset {
			if offset != durable.offset || lsn != durable.lastLSN {
				return 0, 0, fmt.Errorf("%w: WAL durable boundary is not a record boundary", ErrIngestWALCorrupt)
			}
			boundaryVerified = true
		}
		if err := replay(IngestWALRecord{
			Type:    kind,
			LSN:     lsn,
			Segment: filepath.Base(path),
			Offset:  recordOffset,
			Payload: payload,
		}); err != nil {
			return 0, 0, err
		}
		lastLSN = lsn
	}
	if durable != nil && start == durable.startLSN && !boundaryVerified {
		return 0, 0, fmt.Errorf("%w: WAL durable boundary is not present", ErrIngestWALCorrupt)
	}
	return lastLSN, size, nil
}

func truncateIngestWALTail(file *os.File, path string, size int64) (int64, error) {
	if err := file.Truncate(size); err != nil {
		return 0, fmt.Errorf("truncate recoverable ingest WAL tail %q: %w", path, err)
	}
	if err := syncStorageFile(file); err != nil {
		return 0, err
	}
	return size, nil
}

func encodeIngestWALFrame(kind IngestWALRecordType, lsn uint64, payload []byte) []byte {
	frame := make([]byte, ingestWALHeaderBytes+len(payload)+ingestWALChecksumBytes)
	copy(frame[:4], ingestWALMagic)
	binary.BigEndian.PutUint16(frame[4:6], ingestWALFormatVersion)
	frame[6] = byte(kind)
	binary.BigEndian.PutUint64(frame[8:16], lsn)
	binary.BigEndian.PutUint32(frame[16:20], uint32(len(payload)))
	copy(frame[ingestWALHeaderBytes:], payload)
	checksumOffset := ingestWALHeaderBytes + len(payload)
	binary.BigEndian.PutUint32(
		frame[checksumOffset:],
		crc32.Checksum(frame[:checksumOffset], crc32.MakeTable(crc32.Castagnoli)),
	)
	return frame
}

func validIngestWALRecordType(kind IngestWALRecordType) bool {
	return kind >= IngestWALAccepted && kind <= IngestWALFailed
}

func ingestWALRecordTypeName(kind IngestWALRecordType) string {
	switch kind {
	case IngestWALAccepted:
		return "accepted"
	case IngestWALPrepared:
		return "prepared"
	case IngestWALPublished:
		return "published"
	case IngestWALFinalized:
		return "finalized"
	case IngestWALFailed:
		return "failed"
	default:
		return "unknown"
	}
}

func ingestWALSegmentName(startLSN uint64) string {
	return fmt.Sprintf("%020d%s", startLSN, ingestWALFileExtension)
}

func parseIngestWALSegmentName(name string) (uint64, bool) {
	base := strings.TrimSuffix(name, ingestWALFileExtension)
	if base == name || len(base) != 20 {
		return 0, false
	}
	value, err := strconv.ParseUint(base, 10, 64)
	return value, err == nil && value > 0
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return syncStorageFile(dir)
}
