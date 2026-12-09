package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"reflect"
	"sort"
	"strings"
	"time"
)

type ingestObjectStoreProvider interface {
	ObjectStoreBackend() ObjectStore
	ObjectStorePrefix() string
}

func (s *TenantStore) ObjectStoreBackend() ObjectStore { return s.Objects }
func (s *TenantStore) ObjectStorePrefix() string       { return s.Prefix }

// unwrapWriterObjectCache peels any *WriterObjectCache layer so WAL open and
// orphan recovery always observe live cross-writer directory listings and objects.
func unwrapWriterObjectCache(objects ObjectStore) ObjectStore {
	for objects != nil {
		if wc, ok := objects.(*WriterObjectCache); ok {
			objects = wc.Inner
			continue
		}
		break
	}
	return objects
}

// RecoverOrphanWriterWALs scans object-storage WAL streams belonging to other
// stateless writers whose stream lease has expired, atomically claims each
// expired stream via CAS, replays any unfinalized accepted batches in LSN order,
// and cleans up the retired stream objects.
func (s *IngestService) RecoverOrphanWriterWALs(ctx context.Context) (int, error) {
	if s == nil || s.wal == nil || s.wal.objects == nil {
		return 0, nil
	}
	objects := unwrapWriterObjectCache(s.wal.objects)
	base := strings.Trim(strings.TrimSpace(s.wal.config.Prefix), "/")
	writersPrefix := "wal/writers/"
	if base != "" {
		writersPrefix = path.Join(base, "wal", "writers") + "/"
	}
	listed, err := objects.List(ctx, writersPrefix)
	if err != nil {
		return 0, err
	}
	myStream := s.wal.config.streamID()
	var leaseKeys []string
	for _, info := range listed {
		if path.Base(info.Key) != ingestWALLeaseObject {
			continue
		}
		rel := strings.TrimPrefix(info.Key, writersPrefix)
		streamID, _, ok := strings.Cut(rel, "/")
		if !ok || streamID == "" || streamID == myStream {
			continue
		}
		leaseKeys = append(leaseKeys, info.Key)
	}
	recoveredCount := 0
	for _, leaseKey := range leaseKeys {
		if err := ctx.Err(); err != nil {
			return recoveredCount, err
		}
		n, err := s.recoverSingleOrphanWALStream(ctx, leaseKey)
		recoveredCount += n
		if err != nil && s.config.Logger != nil {
			s.config.Logger.Error("ingest_wal_orphan_recovery_failed", map[string]any{
				"lease_key": leaseKey,
				"error":     err.Error(),
			})
		}
	}
	return recoveredCount, nil
}

func (s *IngestService) recoverSingleOrphanWALStream(ctx context.Context, leaseKey string) (int, error) {
	objects := unwrapWriterObjectCache(s.wal.objects)
	raw, _, err := objects.GetWithMeta(ctx, leaseKey)
	if errors.Is(err, ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var current objectWALStreamLease
	if err := json.Unmarshal(raw, &current); err != nil {
		return 0, nil
	}
	now := time.Now().UTC()
	// Only adopt streams whose lease is actively expired (and not an idle cleanly-closed empty stream unless objects remain).
	if current.Token != "" && (current.ExpiresAt.IsZero() || now.Before(current.ExpiresAt)) {
		return 0, nil
	}

	streamPrefix := path.Dir(leaseKey)
	ckptKey := path.Join(streamPrefix, ingestWALCheckpointObject)
	segPrefix := path.Join(streamPrefix, "segments") + "/"

	// Fast-path check for cleanly-closed empty streams before acquiring a new lease.
	// Never delete lease.json: retaining the retired lease tombstone preserves
	// FenceEpoch monotonically so a reopened stream can never reset to epoch 1.
	if current.Token == "" {
		preSegs, listErr := objects.List(ctx, segPrefix)
		if listErr != nil {
			return 0, listErr
		}
		_, ckptErr := objectMeta(ctx, objects, ckptKey)
		if ckptErr != nil && !errors.Is(ckptErr, ErrNotFound) {
			return 0, ckptErr
		}
		if len(preSegs) == 0 && errors.Is(ckptErr, ErrNotFound) {
			return 0, nil
		}
	}

	// Acquire exclusive WAL stream lease BEFORE listing segments and inspecting
	// checkpoint.wal so no late writes from the old owner can slip in unrecovered.
	claimToken := "orphan-claim-" + s.wal.leaseOwner
	streamID := current.StreamID
	if streamID == "" {
		streamID = path.Base(streamPrefix)
	}
	claimTTL := s.wal.config.LeaseTTL
	if claimTTL <= 0 {
		claimTTL = defaultObjectWALLeaseTTL
	}
	acquired, err := acquireObjectWALStreamLease(ctx, objects, leaseKey, streamID, claimToken, claimTTL)
	if err != nil {
		if errors.Is(err, ErrIngestWALLocked) || errors.Is(err, ErrConflict) {
			return 0, nil
		}
		return 0, err
	}
	// Always retire the stream lease in-place on exit to preserve FenceEpoch monotonically.
	defer func() {
		relCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = releaseObjectWALStreamLease(relCtx, objects, leaseKey, acquired)
	}()

	segs, err := objects.List(ctx, segPrefix)
	if err != nil {
		return 0, err
	}
	ckptMeta, ckptErr := objectMeta(ctx, objects, ckptKey)
	if ckptErr != nil && !errors.Is(ckptErr, ErrNotFound) {
		return 0, ckptErr
	}
	hasCkpt := ckptErr == nil
	if len(segs) == 0 && !hasCkpt {
		return 0, nil
	}

	recovery := ingestRecovery{live: make(ingestWALLiveRecords)}
	var (
		ckptEpoch     int64
		ckptWatermark uint64
		highestLSN    uint64
		highestSeq    uint64
	)
	if hasCkpt {
		lastLSN, _, ckptFound, decErr := decodeObjectWALKey(ctx, objects, ckptKey, func(rec IngestWALRecord) error {
			if rec.Type == IngestWALCheckpointMeta {
				meta := decodeObjectWALCheckpointMeta(rec.Payload)
				if meta.Epoch > ckptEpoch {
					ckptEpoch = meta.Epoch
				}
				ckptWatermark = max(ckptWatermark, rec.LSN)
			}
			return recovery.apply(rec)
		})
		if decErr != nil {
			return 0, decErr
		}
		if ckptFound {
			ckptWatermark = max(ckptWatermark, lastLSN)
			highestLSN = max(highestLSN, ckptWatermark)
		} else {
			hasCkpt = false
		}
	}
	parsedSegs, staleZombies, higherMinLSN, maxSegEpoch := filterAndSortObjectWALSegmentsWithWatermark(segs, ckptEpoch)
	cleanupSegKeys := make([]string, 0, len(parsedSegs)+len(staleZombies))
	for _, z := range staleZombies {
		cleanupSegKeys = append(cleanupSegKeys, z.info.Key)
	}
	for _, seg := range parsedSegs {
		cleanupSegKeys = append(cleanupSegKeys, seg.info.Key)
		highestSeq = max(highestSeq, seg.seq)
		var segLastLSN uint64
		var segRecs []IngestWALRecord
		_, _, segFound, decErr := decodeObjectWALKey(ctx, objects, seg.info.Key, func(rec IngestWALRecord) error {
			segLastLSN = max(segLastLSN, rec.LSN)
			rec.Payload = append([]byte(nil), rec.Payload...)
			segRecs = append(segRecs, rec)
			return nil
		})
		if decErr != nil {
			return 0, decErr
		}
		if !segFound {
			continue
		}
		if seg.epoch < maxSegEpoch {
			if hiMin, hasHi := higherMinLSN[seg.epoch]; hasHi && segLastLSN >= hiMin {
				// Older-epoch segment spilled into newer epoch's LSN range: skip zombie records!
				continue
			}
		}
		for _, rec := range segRecs {
			if rec.LSN <= ckptWatermark {
				continue
			}
			if err := recovery.apply(rec); err != nil {
				return 0, err
			}
		}
		highestLSN = max(highestLSN, segLastLSN)
	}
	if err := recovery.validate(); err != nil {
		return 0, err
	}

	pendingList := make([]*ingestPending, 0, len(recovery.pending))
	for _, p := range recovery.pending {
		pendingList = append(pendingList, p)
	}
	sort.Slice(pendingList, func(i, j int) bool {
		return pendingList[i].acceptedLSN < pendingList[j].acceptedLSN
	})

	maxReqs := s.config.FlushMaxRequests
	if maxReqs <= 0 {
		maxReqs = 256
	}
	maxBytes := s.config.FlushMaxBytes
	if maxBytes <= 0 {
		maxBytes = 8 * 1024 * 1024
	}

	ensureClaimFresh := func() error {
		if time.Until(acquired.localDeadline) > claimTTL/2 {
			return nil
		}
		renewed, rErr := renewObjectWALStreamLease(ctx, objects, leaseKey, streamID, acquired, claimTTL)
		if rErr != nil {
			return fmt.Errorf("%w: orphan WAL claim lease lost during replay: %v", ErrIngestWALLocked, rErr)
		}
		acquired = renewed
		return nil
	}

	nextOrphanLSN := highestLSN + 1
	nextOrphanSeq := highestSeq + 1
	persistPrepared := func(hookCtx context.Context, group []*ingestPending, plans []*IngestPreparedRequest) error {
		if len(group) != len(plans) {
			return fmt.Errorf("prepared ingest plan count mismatch")
		}
		envelopes := make([]walPreparedEnvelope, 0, len(group))
		for idx, p := range group {
			if plans[idx] == nil {
				continue
			}
			if p.envelope.Prepared != nil {
				if reflect.DeepEqual(p.envelope.Prepared, plans[idx]) {
					continue
				}
				if !preparedPlanSupersedesStale(p.envelope.Prepared, plans[idx]) {
					return fmt.Errorf("%w: durable prepared ingest plan changed during orphan recovery", ErrIngestRepairRequired)
				}
			}
			envelopes = append(envelopes, walPreparedEnvelope{
				RecordID: p.envelope.RecordID,
				Prepared: plans[idx],
			})
		}
		if len(envelopes) == 0 {
			return nil
		}
		if err := ensureClaimFresh(); err != nil {
			return err
		}
		payload, err := json.Marshal(walPreparedBatchEnvelope{Items: envelopes})
		if err != nil {
			return err
		}
		lsn := nextOrphanLSN
		seq := nextOrphanSeq
		var buf bytes.Buffer
		if err := encodeIngestWALFrame(&buf, IngestWALPrepared, lsn, payload); err != nil {
			return err
		}
		segKey := segPrefix + formatObjectWALSegmentName(acquired.epoch, seq, lsn)
		if _, err := objects.PutConditional(hookCtx, segKey, buf.Bytes(), PutCondition{IfNoneMatch: true}); err != nil {
			return err
		}
		nextOrphanLSN++
		nextOrphanSeq++
		cleanupSegKeys = append(cleanupSegKeys, segKey)
		for idx, p := range group {
			if plans[idx] != nil {
				p.envelope.Prepared = plans[idx]
				p.envelope.State = IngestStatePrepared
				p.state = IngestStatePrepared
			}
		}
		return nil
	}

	var replayGroup func(tenantID string, group []*ingestPending) (int, error)
	replayGroup = func(tenantID string, group []*ingestPending) (int, error) {
		if len(group) == 0 {
			return 0, nil
		}
		if err := ensureClaimFresh(); err != nil {
			return 0, err
		}
		entries := make([]IngestBatchEntry, len(group))
		unprepared := true
		for idx, p := range group {
			if p.envelope.Prepared != nil {
				unprepared = false
			}
			entries[idx] = IngestBatchEntry{
				Request:            p.envelope.Request,
				AcceptedAt:         p.envelope.AcceptedAt,
				AcceptedGeneration: s.pendingAcceptedGeneration(p),
				Prepared:           p.envelope.Prepared,
			}
		}
		hooks := IngestBatchHooks{
			Prepared: func(hookCtx context.Context, plans []*IngestPreparedRequest) error {
				return persistPrepared(hookCtx, group, plans)
			},
			Published: func() {
				if s.config.OnGraphPublished != nil {
					s.config.OnGraphPublished(tenantID)
				}
			},
		}
		_, applyErr := s.store.IngestDurableBatchWithHooks(ctx, tenantID, entries, hooks)
		if applyErr == nil {
			return len(group), nil
		}
		var pressure *BackpressureError
		split := errors.Is(applyErr, ErrIngestWALRecordTooLarge) || errors.Is(applyErr, ErrIngestWALRecordExceedsSegment) || errors.Is(applyErr, ErrIngestWALFull)
		if errors.As(applyErr, &pressure) {
			for _, reason := range pressure.Reasons {
				if reason.Code == "commit_tail_too_long" {
					split = true
				}
			}
		}
		if split && unprepared && len(group) > 1 {
			mid := len(group) / 2
			n1, err1 := replayGroup(tenantID, group[:mid])
			if err1 != nil {
				return n1, err1
			}
			n2, err2 := replayGroup(tenantID, group[mid:])
			return n1 + n2, err2
		}
		if terminalIngestFlushError(applyErr) {
			finishedAt := time.Now().UTC()
			for idx, p := range group {
				result := failedIngestResult(p.envelope.Request, applyErr)
				if !errors.Is(applyErr, errIngestGenerationFenced) {
					var persistErr error
					if resolver, ok := s.store.(ingestFailureResolver); ok {
						entries[idx].Prepared = p.envelope.Prepared
						result, persistErr = resolver.ResolveIngestFailure(ctx, tenantID, entries[idx], result, finishedAt)
					} else if failureStore, ok := s.store.(ingestFailureStore); ok {
						persistErr = failureStore.PersistIngestFailure(ctx, tenantID, p.envelope.Request, result, p.envelope.AcceptedAt, finishedAt)
					}
					if persistErr != nil && !errors.Is(persistErr, ErrTenantDeleted) && !errors.Is(persistErr, errIngestGenerationFenced) {
						return 0, persistErr
					}
				}
				if result.Failed > 0 && result.Applied == 0 && !errors.Is(applyErr, errIngestGenerationFenced) {
					if failureStore, ok := s.store.(ingestAttemptFailureStore); ok {
						if attErr := failureStore.PersistIngestAttemptFailure(ctx, s.config.OwnerID, tenantID, p.envelope.Request, result, p.envelope.AcceptedAt, finishedAt); attErr != nil && !errors.Is(attErr, ErrTenantDeleted) && !errors.Is(attErr, errIngestGenerationFenced) {
							return 0, attErr
						}
					}
				}
			}
			return len(group), nil
		}
		return 0, applyErr
	}

	// Partition pending entries by tenant while preserving exact per-tenant LSN
	// order so interleaved multi-tenant streams never split a single tenant's
	// prepared FlushID cohort across separate replayGroup calls.
	byTenant := make(map[string][]*ingestPending)
	tenantOrder := make([]string, 0)
	for _, p := range pendingList {
		tid := p.envelope.TenantID
		if _, seen := byTenant[tid]; !seen {
			tenantOrder = append(tenantOrder, tid)
		}
		byTenant[tid] = append(byTenant[tid], p)
	}
	replayed := 0
	for _, tenantID := range tenantOrder {
		tPending := byTenant[tenantID]
		for i := 0; i < len(tPending); {
			if err := ctx.Err(); err != nil {
				return replayed, err
			}
			generation := s.pendingAcceptedGeneration(tPending[i])
			end := i + 1
			if tPending[i].envelope.Prepared != nil {
				flushID := tPending[i].envelope.Prepared.FlushID
				for end < len(tPending) &&
					tPending[end].envelope.Prepared != nil &&
					tPending[end].envelope.Prepared.FlushID == flushID &&
					s.pendingAcceptedGeneration(tPending[end]) == generation {
					end++
				}
			} else {
				groupBytes := max(int64(1), tPending[i].bytes)
				for end < len(tPending) &&
					tPending[end].envelope.Prepared == nil &&
					s.pendingAcceptedGeneration(tPending[end]) == generation &&
					end-i < maxReqs &&
					groupBytes+max(int64(1), tPending[end].bytes) <= maxBytes {
					groupBytes += max(int64(1), tPending[end].bytes)
					end++
				}
			}
			n, applyErr := replayGroup(tenantID, tPending[i:end])
			replayed += n
			if applyErr != nil {
				return replayed, applyErr
			}
			i = end
		}
	}

	// Re-verify claim lease before deleting segments/checkpoint so an expired
	// recovery can never delete a newly restarted writer's objects.
	// Delete segments BEFORE checkpoint.wal: every pending entry is already
	// committed idempotently to S3, so a crash mid-cleanup keeps Accepted records
	// in checkpoint.wal alive and prevents orphan Prepared segments from triggering
	// permanent ErrIngestWALCorrupt on the next recovery pass.
	if err := ensureClaimFresh(); err != nil {
		return replayed, err
	}
	if len(cleanupSegKeys) > 0 {
		if err := deleteObjectBatch(acquired.fencedContext(ctx), objects, cleanupSegKeys); err != nil {
			return replayed, err
		}
	}
	if hasCkpt {
		if err := ensureClaimFresh(); err != nil {
			return replayed, err
		}
		delErr := objects.DeleteConditional(acquired.fencedContext(ctx), ckptKey, PutCondition{IfMatch: ckptMeta.ETag})
		if errors.Is(delErr, ErrConditionalDeleteUnsupported) {
			if err := ensureClaimFresh(); err != nil {
				return replayed, err
			}
			delErr = objects.Delete(acquired.fencedContext(ctx), ckptKey)
		}
		if delErr != nil && !errors.Is(delErr, ErrNotFound) {
			return replayed, delErr
		}
	}
	if s.config.Logger != nil && replayed > 0 {
		s.config.Logger.Info("ingest_wal_orphan_stream_recovered", map[string]any{
			"orphan_stream": current.StreamID,
			"replayed":      replayed,
		})
	}
	return replayed, nil
}
