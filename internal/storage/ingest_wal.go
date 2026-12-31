package storage

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/dirlock"
	"github.com/SamuelSupe/graphdb/v2/internal/storage/wal"
	"go.opentelemetry.io/otel/attribute"
)

const (
	ingestWALMagic          = "GIWL"
	ingestWALFormatVersion  = uint16(1)
	ingestWALHeaderBytes    = 20
	ingestWALChecksumBytes  = 4
	ingestWALMaxPayload     = 64 * 1024 * 1024
	ingestWALFileExtension        = ".wal"
	ingestWALLockFile             = ".lock"
	IngestWALDurabilitySync       = "sync"
	IngestWALDurabilityOS         = "os"
	defaultIngestWALCoalesceWindow = 200 * time.Microsecond
)

var (
	ErrIngestWALClosed               = errors.New("ingest WAL is closed")
	ErrIngestWALFull                 = errors.New("ingest WAL disk limit reached")
	ErrIngestWALLocked               = errors.New("ingest WAL is locked by another process")
	ErrIngestWALCorrupt              = wal.ErrCorrupt
	ErrIngestWALFailed               = wal.ErrFailed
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

// A terminal frame contains the record ID, final state, and timestamp only.
const ingestTerminalFrameBytes = 256

type IngestWALConfig struct {
	DiskSpace      DiskSpacePolicy
	Dir            string
	Durability     string
	BufferBytes    int
	FsyncInterval  time.Duration
	CoalesceWindow time.Duration
	MaxBytes       int64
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
		Dir:            dir,
		Durability:     IngestWALDurabilitySync,
		BufferBytes:    4 * 1024 * 1024,
		FsyncInterval:  5 * time.Millisecond,
		CoalesceWindow: defaultIngestWALCoalesceWindow,
		MaxBytes:       10 * 1024 * 1024 * 1024,
		SegmentBytes:   256 * 1024 * 1024,
		AppendQueue:    4096,
	}
}

func (c IngestWALConfig) effectiveCoalesceWindow() time.Duration {
	if c.CoalesceWindow > 0 {
		return min(c.FsyncInterval, c.CoalesceWindow)
	}
	return min(c.FsyncInterval, defaultIngestWALCoalesceWindow)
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
	if c.CoalesceWindow < 0 {
		return fmt.Errorf("ingest WAL coalesce window must be non-negative")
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

func (c IngestWALConfig) terminalReserveBytes() int64 {
	control := c.controlReserveBytes()
	return min(control, max(ingestTerminalFrameBytes, min(control/2, 4<<10)))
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
	ctx        context.Context
	kind       IngestWALRecordType
	payload    []byte
	ids        []string
	headOfLine bool
	done       chan ingestWALAppendResponse
}

type ingestWALAppendResponse struct {
	result IngestWALAppendResult
	err    error
}

type ingestWALBatchRecord struct {
	kind    IngestWALRecordType
	payload []byte
	id      string
}

type ingestWALPruneRequest struct {
	ctx        context.Context
	beforeLSN  uint64
	checkpoint bool
	generation uint64
	done       chan error
	completed  func(error)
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
	checkpointGeneration         atomic.Uint64
	hasCheckpoint                atomic.Bool
	recoveredLSN                 uint64
	recoveredSegmentsNeedPruning bool
	legacyTerminalIDs            map[string]struct{}
	config                       IngestWALConfig
	lockFile                     *os.File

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
	return openIngestWAL(config, replay, nil)
}

func openIngestWAL(config IngestWALConfig, replay func(IngestWALRecord) error, live ingestWALLiveRecords) (*IngestWAL, error) {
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
	lockFile, err := dirlock.Acquire(filepath.Join(config.Dir, ingestWALLockFile))
	if err != nil {
		if errors.Is(err, dirlock.ErrLocked) {
			return nil, fmt.Errorf("%w: %v", ErrIngestWALLocked, err)
		}
		return nil, fmt.Errorf("open ingest WAL process lock: %w", err)
	}
	if err := cleanupIngestWALTemps(config.Dir); err != nil {
		_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)
		_ = lockFile.Close()
		return nil, err
	}
	segments, nextLSN, totalBytes, err := scanIngestWALWithDurability(config.Dir, config.Durability, replay)
	if err != nil {
		_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)
		_ = lockFile.Close()
		return nil, err
	}
	wal := &IngestWAL{
		recoveredLSN:                 nextLSN - 1,
		recoveredSegmentsNeedPruning: len(segments) > 1 || (len(segments) == 1 && segments[0].size > 0),
		config:                       config,
		lockFile:                     lockFile,
		appendCh:                     make(chan ingestWALAppendRequest, config.AppendQueue),
		pruneCh:                      make(chan ingestWALPruneRequest),
		closeCh:                      make(chan struct{}),
		done:                         make(chan struct{}),
		ready:                        make(chan error, 1),
	}
	if live != nil && totalBytes > config.MaxBytes-ingestTerminalFrameBytes {
		wal.legacyTerminalIDs = make(map[string]struct{}, len(live))
		for id := range live {
			wal.legacyTerminalIDs[id] = struct{}{}
		}
	}
	go wal.run(segments, nextLSN, totalBytes, live)
	if err := <-wal.ready; err != nil {
		closeErr := wal.Close()
		if closeErr == nil {
			closeErr = err
		}
		return nil, fmt.Errorf("open ingest WAL writer: %w", closeErr)
	}
	return wal, nil
}

func (w *IngestWAL) Append(ctx context.Context, kind IngestWALRecordType, payload []byte) (IngestWALAppendResult, error) {
	return w.append(ctx, kind, payload, nil)
}

func (w *IngestWAL) append(ctx context.Context, kind IngestWALRecordType, payload []byte, ids []string) (result IngestWALAppendResult, err error) {
	return w.appendWithOptions(ctx, kind, payload, ids, false)
}

func (w *IngestWAL) appendHeadOfLine(ctx context.Context, kind IngestWALRecordType, payload []byte, ids []string) (result IngestWALAppendResult, err error) {
	return w.appendWithOptions(ctx, kind, payload, ids, true)
}

func (w *IngestWAL) appendWithOptions(ctx context.Context, kind IngestWALRecordType, payload []byte, ids []string, headOfLine bool) (result IngestWALAppendResult, err error) {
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
		ctx:        ctx,
		kind:       kind,
		payload:    append([]byte(nil), payload...),
		ids:        ids,
		headOfLine: headOfLine,
		done:       make(chan ingestWALAppendResponse, 1),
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
		if record.id != "" {
			requests[index].ids = []string{record.id}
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

func (r ingestWALPruneRequest) complete(err error) {
	if r.completed != nil {
		r.completed(err)
	}
	if r.done != nil {
		r.done <- err
	}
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
	reader := bufio.NewReaderSize(io.LimitReader(file, size), 64<<10)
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
	checksumTable := ingestWALCRCTable
	var header [ingestWALHeaderBytes]byte
	for offset < size {
		recordOffset := offset
		read, readErr := io.ReadFull(reader, header[:])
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
		checksum := crc32.Update(crc32.Checksum(header[:], checksumTable), checksumTable, payload)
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
