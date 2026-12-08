package storage

import (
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
	"time"

	"go.opentelemetry.io/otel/attribute"
)

const ingestWALCheckpointFile = ".checkpoint"

type ingestWALCheckpoint struct {
	Version int                 `json:"version"`
	Through uint64              `json:"through_lsn"`
	Pending []walIngestEnvelope `json:"pending"`
}

func loadIngestWALCheckpoint(dir string) (ingestWALCheckpoint, int64, error) {
	var checkpoint ingestWALCheckpoint
	data, err := os.ReadFile(filepath.Join(dir, ingestWALCheckpointFile))
	if os.IsNotExist(err) {
		return checkpoint, 0, nil
	}
	if err != nil {
		return checkpoint, 0, err
	}
	if len(data) < 4 || crc32.Checksum(data[4:], ingestWALCRCTable) != binary.BigEndian.Uint32(data[:4]) ||
		json.Unmarshal(data[4:], &checkpoint) != nil || checkpoint.Version != 1 {
		return checkpoint, 0, fmt.Errorf("%w: invalid ingest checkpoint", ErrIngestWALCorrupt)
	}
	ids := make(map[string]bool, len(checkpoint.Pending))
	for _, envelope := range checkpoint.Pending {
		if envelope.RecordID == "" || envelope.TenantID == "" || envelope.AcceptedLSN == 0 || envelope.AcceptedLSN > checkpoint.Through || ids[envelope.RecordID] {
			return checkpoint, 0, fmt.Errorf("%w: inconsistent ingest checkpoint", ErrIngestWALCorrupt)
		}
		ids[envelope.RecordID] = true
	}
	return checkpoint, int64(len(data)), nil
}

// Freeze a durable prefix, then serve appends while a worker folds that prefix.
// No other prune/checkpoint can run until the worker joins, so its input files
// remain pinned. Appends after Through are replayed from the retained suffix.
func (s *ingestWALWriterState) checkpoint(parent context.Context) (err error) {
	if s.writtenLSN == 0 {
		return nil
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(parent))
	defer cancel()
	ctx, span := startStorageSpan(ctx, "graphdb.storage.ingest_wal.checkpoint",
		attribute.Int64("graphdb.ingest.wal.checkpoint.through_lsn", int64(s.writtenLSN)),
		attribute.Int64("graphdb.ingest.wal.checkpoint.disk_bytes", s.totalBytes),
	)
	started := time.Now()
	defer func() {
		endStorageSpan(span, err)
		if logger := s.wal.config.Logger; logger != nil {
			fields := map[string]any{"duration_ms": float64(time.Since(started).Microseconds()) / 1000, "disk_bytes": s.totalBytes}
			if err != nil {
				fields["error"] = err.Error()
				logger.Error("ingest_wal_checkpoint_failed", fields)
			} else {
				logger.Info("ingest_wal_checkpoint_completed", fields)
			}
		}
	}()
	if err := syncStorageFile(s.file); err != nil {
		return errors.Join(ErrIngestWALFailed, err)
	}
	if s.wal.config.Durability == IngestWALDurabilitySync {
		if err := s.persistDurableTail(s.writtenLSN); err != nil {
			return errors.Join(ErrIngestWALFailed, err)
		}
	}
	s.durableLSN = s.writtenLSN
	through := s.writtenLSN
	segments := append([]ingestWALSegment(nil), s.segments...)
	// Freeze the live frame index together with the prefix. The writer can
	// accept and retire requests while the checkpoint reads pinned segments.
	var snapshot *ingestWALWriterState
	if s.live != nil {
		live := make(ingestWALLiveRecords, len(s.live))
		for id, refs := range s.live {
			live[id] = append([]ingestWALFrameRef(nil), refs...)
		}
		snapshot = &ingestWALWriterState{wal: s.wal, live: live, checkpointRequired: s.checkpointRequired, durableLSN: through, checkpointBytes: s.checkpointBytes}
	}
	type outcome struct {
		empty bool
		delta int64
		err   error
	}
	done := make(chan outcome, 1)
	go func() {
		delta, empty, err := buildIngestWALCheckpoint(ctx, s.wal.config, segments, through, snapshot)
		done <- outcome{delta: delta, empty: empty, err: err}
	}()
	finish := func(built outcome) error {
		if built.err != nil {
			return built.err
		}
		s.totalBytes += built.delta
		s.checkpointBytes += built.delta
		s.observeState(0)
		s.checkpointRequired = true
		s.wal.hasCheckpoint.Store(true)
		for id, refs := range s.live {
			start := sort.Search(len(refs), func(i int) bool { return refs[i].lsn > through })
			if start > 0 {
				s.live[id] = append([]ingestWALFrameRef(nil), refs[start:]...)
			}
		}
		if s.live != nil && s.headProgressID != "" {
			if _, ok := s.live[s.headProgressID]; !ok {
				s.headProgressID = ""
			}
		}
		// Concurrent appends may have rotated away from the snapshot's last
		// segment. Persist the checkpoint-required flag before pruning even
		// when prune itself does not rotate. OS-mode suffixes must be synced
		// before moving the durable boundary over those new records.
		_, installSpan := startStorageSpan(ctx, "graphdb.storage.ingest_wal.checkpoint.install")
		installErr := syncStorageFile(s.file)
		if installErr == nil {
			installErr = s.persistDurableTail(s.writtenLSN)
		}
		endStorageSpan(installSpan, installErr)
		if installErr != nil {
			return errors.Join(ErrIngestWALFailed, installErr)
		}
		s.durableLSN = s.writtenLSN
		_, pruneSpan := startStorageSpan(ctx, "graphdb.storage.ingest_wal.checkpoint.prune")
		pruneErr := s.prune(through + 1)
		endStorageSpan(pruneSpan, pruneErr)
		if pruneErr != nil || !built.empty {
			return pruneErr
		}
		// Persist the independent suffix before removing its empty base.
		s.checkpointRequired = false
		if err := s.persistDurableTail(s.writtenLSN); err != nil {
			return errors.Join(ErrIngestWALFailed, err)
		}
		if err := os.Remove(filepath.Join(s.wal.config.Dir, ingestWALCheckpointFile)); err != nil {
			return errors.Join(ErrIngestWALFailed, err)
		}
		s.totalBytes -= s.checkpointBytes
		s.checkpointBytes = 0
		s.wal.hasCheckpoint.Store(false)
		s.observeState(0)
		if err := syncDir(s.wal.config.Dir); err != nil {
			return errors.Join(ErrIngestWALFailed, err)
		}
		return nil
	}
	for {
		// Once ready, install accounting/prune before taking another group.
		select {
		case built := <-done:
			return finish(built)
		default:
		}
		select {
		case built := <-done:
			return finish(built)
		case first := <-s.wal.appendCh:
			// Keep post-snapshot writes in a separate segment. Otherwise one
			// concurrent append can pin the entire folded prefix against the
			// disk limit even after a successful pressure checkpoint.
			if current := s.segments[s.current]; current.size > 0 && current.maxLSN <= through {
				if err := s.rotate(); err != nil {
					err = errors.Join(ErrIngestWALFailed, err)
					s.failRequests([]ingestWALAppendRequest{first}, err)
					cancel()
					<-done
					return err
				}
			}
			if err := s.writeGroup(first); err != nil {
				cancel()
				<-done // Join before closing files and releasing the process lock.
				return err
			}
		case <-s.wal.closeCh:
			cancel()
			<-done
			return ErrIngestWALClosed
		}
	}
}

// Preserve the v1 CRC+JSON checkpoint format without a second pending-sized
// encoded buffer. Each encoder allocation is bounded by one accepted request.
func writeIngestWALCheckpoint(dir string, checkpoint ingestWALCheckpoint, limit int64) (size int64, err error) {
	return writeIngestWALCheckpointContext(context.Background(), dir, checkpoint, limit)
}

type ingestCheckpointWriter struct {
	writer    io.Writer
	remaining int64
}

func (w *ingestCheckpointWriter) Write(data []byte) (int, error) {
	if int64(len(data)) > w.remaining {
		return 0, ErrIngestWALFull
	}
	n, err := w.writer.Write(data)
	w.remaining -= int64(n)
	return n, err
}

func buildIngestWALCheckpoint(ctx context.Context, config IngestWALConfig, segments []ingestWALSegment, through uint64, snapshot *ingestWALWriterState) (int64, bool, error) {
	scanCtx, scanSpan := startStorageSpan(ctx, "graphdb.storage.ingest_wal.checkpoint.scan")
	if config.Logger != nil {
		config.Logger.Info("ingest_wal_checkpoint_started", map[string]any{"through_lsn": through, "segments": len(segments)})
	}
	var checkpoint ingestWALCheckpoint
	var previousBytes int64
	var err error
	if snapshot == nil {
		checkpoint, previousBytes, err = scanIngestWALCheckpointPrefix(scanCtx, config.Dir, segments, through)
	} else {
		var recovery ingestRecovery
		recovery, err = snapshot.recoverLive()
		if err == nil {
			checkpoint = checkpointFromRecovery(through, &recovery)
		}
		previousBytes = snapshot.checkpointBytes
	}
	endStorageSpan(scanSpan, err)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return 0, false, err
		}
		return 0, false, errors.Join(ErrIngestWALFailed, err)
	}
	_, writeSpan := startStorageSpan(ctx, "graphdb.storage.ingest_wal.checkpoint.write",
		attribute.Int("graphdb.ingest.wal.checkpoint.pending_requests", len(checkpoint.Pending)),
	)
	size, err := writeIngestWALCheckpointContext(ctx, config.Dir, checkpoint, config.MaxBytes-config.terminalReserveBytes())
	endStorageSpan(writeSpan, err)
	return size - previousBytes, len(checkpoint.Pending) == 0, err
}

func scanIngestWALCheckpointPrefix(ctx context.Context, dir string, segments []ingestWALSegment, through uint64) (ingestWALCheckpoint, int64, error) {
	previous, previousBytes, err := loadIngestWALCheckpoint(dir)
	checkpoint := ingestWALCheckpoint{Version: 1, Through: through}
	if err != nil {
		return checkpoint, 0, err
	}
	if previous.Through > through || len(segments) == 0 || (previous.Version != 0 && segments[0].startLSN > previous.Through+1) {
		return checkpoint, 0, fmt.Errorf("%w: inconsistent WAL checkpoint prefix", ErrIngestWALCorrupt)
	}
	var recovery ingestRecovery
	for _, envelope := range previous.Pending {
		if err := ctx.Err(); err != nil {
			return checkpoint, 0, err
		}
		payload, err := json.Marshal(envelope)
		if err == nil {
			err = recovery.apply(IngestWALRecord{Type: IngestWALAccepted, LSN: envelope.AcceptedLSN, Payload: payload})
		}
		if err != nil {
			return checkpoint, 0, err
		}
	}
	visitor := func(record IngestWALRecord) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if record.LSN <= previous.Through {
			return nil
		}
		return recovery.apply(record)
	}
	lastLSN := segments[0].startLSN - 1
	for _, segment := range segments {
		if err := ctx.Err(); err != nil {
			return checkpoint, 0, err
		}
		if segment.startLSN != lastLSN+1 {
			return checkpoint, 0, fmt.Errorf("%w: WAL checkpoint segment gap", ErrIngestWALCorrupt)
		}
		lastLSN, _, err = scanIngestWALSegmentPrefix(segment.path, false, lastLSN, visitor, nil, segment.size)
		if err != nil {
			return checkpoint, 0, err
		}
	}
	if lastLSN != through {
		return checkpoint, 0, fmt.Errorf("%w: WAL checkpoint prefix LSN mismatch", ErrIngestWALCorrupt)
	}
	if err := recovery.validate(); err != nil {
		return checkpoint, 0, err
	}
	return checkpointFromRecovery(through, &recovery), previousBytes, nil
}

func checkpointFromRecovery(through uint64, recovery *ingestRecovery) ingestWALCheckpoint {
	checkpoint := ingestWALCheckpoint{Version: 1, Through: through, Pending: make([]walIngestEnvelope, 0, len(recovery.pending))}
	for _, pending := range recovery.pending {
		envelope := pending.envelope
		if envelope.Prepared != nil {
			envelope.Result = nil
		}
		checkpoint.Pending = append(checkpoint.Pending, envelope)
	}
	sort.Slice(checkpoint.Pending, func(i, j int) bool { return checkpoint.Pending[i].AcceptedLSN < checkpoint.Pending[j].AcceptedLSN })
	return checkpoint
}

func writeIngestWALCheckpointContext(ctx context.Context, dir string, checkpoint ingestWALCheckpoint, limit int64) (size int64, err error) {
	file, err := os.CreateTemp(dir, ".tmp-.checkpoint-")
	if err != nil {
		return 0, err
	}
	name := file.Name()
	defer func() { file.Close(); os.Remove(name) }()
	if err = file.Chmod(0600); err != nil {
		return 0, err
	}
	if _, err = file.Write(make([]byte, 4)); err != nil {
		return 0, err
	}
	crc := crc32.New(crc32.MakeTable(crc32.Castagnoli))
	writer := &ingestCheckpointWriter{writer: io.MultiWriter(file, crc), remaining: limit - 5}
	if _, err = fmt.Fprintf(writer, `{"version":1,"through_lsn":%d,"pending":[`, checkpoint.Through); err != nil {
		return 0, err
	}
	encoder := json.NewEncoder(writer)
	for i := range checkpoint.Pending {
		if err = ctx.Err(); err != nil {
			return 0, err
		}
		if i > 0 {
			if _, err = io.WriteString(writer, ","); err != nil {
				return 0, err
			}
		}
		if err = encoder.Encode(checkpoint.Pending[i]); err != nil {
			return 0, err
		}
	}
	if _, err = io.WriteString(writer, "]}"); err != nil {
		return 0, err
	}
	var checksum [4]byte
	binary.BigEndian.PutUint32(checksum[:], crc.Sum32())
	if _, err = file.WriteAt(checksum[:], 0); err != nil {
		return 0, err
	}
	if err = syncStorageFile(file); err != nil {
		return 0, err
	}
	info, err := file.Stat()
	if err != nil {
		return 0, err
	}
	size = info.Size()
	if err = file.Close(); err != nil {
		return 0, err
	}
	if err = ctx.Err(); err != nil {
		return 0, err
	}
	if err = os.Rename(name, filepath.Join(dir, ingestWALCheckpointFile)); err != nil {
		return 0, err
	}
	if err = syncDir(dir); err != nil {
		return 0, err
	}
	return size, nil
}
