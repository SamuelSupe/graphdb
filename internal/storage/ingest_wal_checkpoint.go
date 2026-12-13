package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"time"
)

// An immutable input prefix with private publication and retirement state.
// Only handlePrune merges results back into the live stream.
type objectWALCheckpoint struct {
	wal                 *IngestWAL
	segments            []objectWALSegmentMeta
	live                []objectWALLiveRecord
	ckptMeta            ObjectMeta
	ckptHasLive         bool
	ckptBytes           int64
	writtenLSN, nextLSN uint64
}

func (s *objectWALWriterState) handlePrune(req ingestWALPruneRequest) error {
	if fatal := s.wal.currentError(); fatal != nil {
		return fatal
	}
	if expErr := s.wal.leaseExpiredError(); expErr != nil {
		s.wal.recordError(expErr)
		return expErr
	}
	if req.hasGen && s.wal.checkpointGeneration.Load() > req.generation {
		// Another concurrent checkpoint cycle already folded older segments.
		return nil
	}
	// Freeze the prefix before handing it to the single maintenance worker.
	// Records and payloads are immutable, but the live map entries are updated
	// in place by subsequent PREPARED and terminal appends.
	cut := len(s.segments)
	frozen := objectWALCheckpoint{
		wal: s.wal, segments: s.segments[:cut:cut], live: make([]objectWALLiveRecord, 0, len(s.live)),
		ckptMeta: s.ckptMeta, ckptHasLive: s.ckptHasLive, ckptBytes: s.ckptBytes,
		nextLSN: s.nextLSN, writtenLSN: s.writtenLSN,
	}
	for _, entry := range s.live {
		frozen.live = append(frozen.live, *entry)
	}
	done := make(chan error, 1)
	go func() {
		if req.checkpoint {
			done <- frozen.writeCheckpointAndPrune(req.ctx)
		} else {
			done <- frozen.pruneBeforeLSN(req.ctx, req.beforeLSN)
		}
	}()
	// Keep serving appends, but do not start another prune or release the
	// lease until this worker returns. Charge retained segments until then.
	for {
		select {
		case first := <-s.wal.appendCh:
			s.handleAppendGroup(first)
		case err := <-done:
			s.ckptMeta, s.ckptHasLive, s.ckptBytes = frozen.ckptMeta, frozen.ckptHasLive, frozen.ckptBytes
			if len(frozen.segments) != cut {
				tail := s.segments[cut:]
				if len(frozen.segments) == 0 && len(tail) == 0 {
					s.segments = nil
				} else {
					retained := make([]objectWALSegmentMeta, 0, len(frozen.segments)+len(tail))
					s.segments = append(append(retained, frozen.segments...), tail...)
				}
			}
			s.totalBytes = s.ckptBytes
			for _, seg := range s.segments {
				s.totalBytes += seg.bytes
			}
			s.observeState(0)
			if removed := cut - len(frozen.segments); removed > 0 && s.wal.config.Logger != nil {
				s.wal.config.Logger.Info("ingest_wal_segments_pruned", map[string]any{"deleted_objects": removed, "remaining_bytes": s.totalBytes})
			}
			return err
		}
	}
}

func (w *IngestWAL) ensureLeaseBeforeMutation() error {
	if err := w.currentError(); err != nil {
		return err
	}
	if err := w.leaseExpiredError(); err != nil {
		w.recordError(err)
		return err
	}
	w.leaseMu.Lock()
	remaining := time.Until(w.leaseDeadlineMono)
	w.leaseMu.Unlock()
	if remaining <= w.config.LeaseTTL/3 {
		if !w.renewLease() {
			err := w.currentError()
			if err == nil {
				err = w.leaseExpiredError()
			}
			if err == nil {
				err = fmt.Errorf("%w: WAL stream lease lost before checkpoint/prune", ErrIngestWALFailed)
			}
			w.recordError(err)
			return err
		}
	}
	return w.currentError()
}

func (s *objectWALCheckpoint) putCheckpointFenced(ctx context.Context, ckptData []byte) error {
	cond := PutCondition{}
	if s.ckptMeta.Exists {
		cond.IfMatch = s.ckptMeta.ETag
	} else {
		cond.IfNoneMatch = true
	}
	started := time.Now()
	nextMeta, err := s.wal.objects.PutConditional(ctx, s.wal.checkpointKey, ckptData, cond)
	if err != nil {
		var archiveErr *checkpointArchiveError
		if errors.As(err, &archiveErr) {
			// The coordinated CAS succeeded. Retry using its revision, but
			// retain all pre-checkpoint segments until the archive is durable.
			s.ckptMeta = archiveErr.meta
			s.ckptHasLive = true // require a full rewrite before any subsequent pruning
			s.ckptBytes = int64(len(ckptData))
			s.wal.hasCheckpoint.Store(true)
			return err
		}
		if errors.Is(err, ErrConflict) || errors.Is(err, ErrLeaseHeld) {
			s.wal.recordError(fmt.Errorf("%w: %v", ErrIngestWALFailed, err))
		}
		return err
	}
	// Verify lease after slow checkpoint upload before allowing segment deletion.
	if err := s.wal.leaseExpiredError(); err != nil || time.Since(started) >= s.wal.config.LeaseTTL/2 {
		if !s.wal.renewLease() {
			postErr := s.wal.currentError()
			if postErr == nil {
				postErr = s.wal.leaseExpiredError()
			}
			if postErr == nil {
				postErr = fmt.Errorf("%w: WAL stream lease lost after checkpoint upload", ErrIngestWALFailed)
			}
			s.wal.recordError(postErr)
			return postErr
		}
	}
	s.ckptMeta = nextMeta
	return nil
}

// Limit each recovery-sensitive delete to a bounded batch and recheck the
// lease before continuing. Partial failures are retried idempotently.
func (s *objectWALCheckpoint) retireSegments(ctx context.Context, keys []string) error {
	for len(keys) > 0 {
		if err := s.wal.ensureLeaseBeforeMutation(); err != nil {
			return err
		}
		n := min(len(keys), 256)
		if err := deleteObjectBatch(ctx, s.wal.objects, keys[:n]); err != nil {
			if errors.Is(err, ErrLeaseHeld) {
				s.wal.recordError(fmt.Errorf("%w: %v", ErrIngestWALFailed, err))
			}
			return err
		}
		keys = keys[n:]
	}
	return nil
}

func (s *objectWALCheckpoint) pruneBeforeLSN(ctx context.Context, beforeLSN uint64) error {
	if err := s.wal.ensureLeaseBeforeMutation(); err != nil {
		return err
	}
	if len(s.segments) == 0 && !s.wal.hasCheckpoint.Load() {
		return nil
	}
	// Never prune any segment that still contains a live record in s.live
	// (e.g., a late-adopted accepted record not yet visible to IngestService.prune).
	effectiveBeforeLSN := beforeLSN
	for _, entry := range s.live {
		if entry.accepted != nil && entry.accepted.LSN < effectiveBeforeLSN {
			effectiveBeforeLSN = entry.accepted.LSN
		}
		if entry.latest != nil && entry.latest.LSN < effectiveBeforeLSN {
			effectiveBeforeLSN = entry.latest.LSN
		}
	}
	var toDelete []string
	var maxPrunedLSN uint64
	kept := make([]objectWALSegmentMeta, 0, len(s.segments))

	for _, seg := range s.segments {
		if seg.lastLSN < effectiveBeforeLSN {
			toDelete = append(toDelete, seg.key)
			maxPrunedLSN = max(maxPrunedLSN, seg.lastLSN)
			continue
		}
		kept = append(kept, seg)
	}
	// Always rewrite checkpoint.wal before deleting segments whenever checkpoint.wal
	// contains live records (even at the same leaseEpoch!), because segments being
	// deleted may carry FINALIZED/FAILED tombstones for records still in checkpoint.wal;
	// deleting those segments without rewriting checkpoint.wal would resurrect finalized
	// records on restart (P1-R7-15).
	if len(toDelete) > 0 && len(s.live) > 0 && s.ckptHasLive {
		return s.writeCheckpointAndPrune(ctx)
	}
	flushWatermarkCkpt := (len(s.live) == 0 && (len(toDelete) > 0 || s.ckptHasLive)) ||
		(len(toDelete) > 0 && !s.ckptHasLive)
	if len(toDelete) == 0 && !flushWatermarkCkpt {
		return nil
	}
	delCtx := s.wal.fencedContext(context.WithoutCancel(ctx))

	if flushWatermarkCkpt {
		watermarkLSN := maxPrunedLSN
		if len(s.live) == 0 {
			watermarkLSN = max(s.writtenLSN, maxPrunedLSN)
		}
		watermarkPayload := encodeObjectWALCheckpointMeta(s.wal.leaseEpoch)
		var buf bytes.Buffer
		if err := encodeIngestWALFrame(&buf, IngestWALCheckpointMeta, watermarkLSN, watermarkPayload); err != nil {
			return err
		}
		ckptData := buf.Bytes()
		if err := s.putCheckpointFenced(delCtx, ckptData); err != nil {
			return err
		}
		s.ckptBytes = int64(len(ckptData))
		s.ckptHasLive = false
		s.wal.hasCheckpoint.Store(true)
	}
	if err := s.retireSegments(delCtx, toDelete); err != nil {
		return err
	}
	s.segments = kept
	s.wal.checkpointGeneration.Add(1)
	return nil
}

func (s *objectWALCheckpoint) writeCheckpointAndPrune(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.wal.ensureLeaseBeforeMutation(); err != nil {
		return err
	}
	ordered := make([]*IngestWALRecord, 0, 2*len(s.live))
	for _, entry := range s.live {
		if entry.accepted != nil {
			ordered = append(ordered, entry.accepted)
		}
		if entry.latest != nil {
			ordered = append(ordered, entry.latest)
		}
	}
	sort.Slice(ordered, func(i, j int) bool {
		return ordered[i].LSN < ordered[j].LSN
	})

	if len(ordered) == 0 {
		// Nothing live remains: write watermark checkpoint & delete all segments!
		return s.pruneBeforeLSN(ctx, s.nextLSN)
	}

	watermarkLSN := s.writtenLSN
	for _, rec := range ordered {
		if rec.LSN > watermarkLSN {
			watermarkLSN = rec.LSN
		}
	}
	watermarkPayload := encodeObjectWALCheckpointMeta(s.wal.leaseEpoch)

	ckptEstimated := len(watermarkPayload) + ingestWALHeaderBytes + ingestWALChecksumBytes
	for _, rec := range ordered {
		ckptEstimated += len(rec.Payload) + ingestWALHeaderBytes + ingestWALChecksumBytes
	}
	var buf bytes.Buffer
	buf.Grow(ckptEstimated)
	for _, rec := range ordered {
		if err := encodeIngestWALFrame(&buf, rec.Type, rec.LSN, rec.Payload); err != nil {
			return err
		}
	}
	// Record the folded writtenLSN & epoch watermark so surviving pre-checkpoint segments
	// and late older-epoch zombies after a crash mid-prune are skipped cleanly.
	if err := encodeIngestWALFrame(&buf, IngestWALCheckpointMeta, watermarkLSN, watermarkPayload); err != nil {
		return err
	}
	ckptPayload := buf.Bytes()
	ckptCtx := s.wal.fencedContext(context.WithoutCancel(ctx))
	if err := s.putCheckpointFenced(ckptCtx, ckptPayload); err != nil {
		return err
	}
	s.wal.hasCheckpoint.Store(true)
	s.ckptHasLive = true
	s.ckptBytes = int64(len(ckptPayload))

	var toDelete []string
	for _, seg := range s.segments {
		toDelete = append(toDelete, seg.key)
	}
	// Retain the whole input on error. Repeating a partial deletion is safe.
	if err := s.retireSegments(ckptCtx, toDelete); err != nil {
		return err
	}
	s.segments = nil
	s.wal.checkpointGeneration.Add(1)
	return nil
}
