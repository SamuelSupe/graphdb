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
	"sync"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/identity"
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

// Only periodic S3 discovery may reuse a recent list of stream names.
// Every tick still reads each known lease. Neither ownership nor replay
// decisions are cached. Expired hints are discarded even on a quiet bucket.
type orphanPeerInventory struct {
	keys  []string
	until time.Time
	clean map[string]string
}

type orphanScanResult struct {
	cached    bool
	done      chan struct{}
	recovered int
	err       error
}

// RecoverOrphanWriterWALs scans object-storage WAL streams belonging to other
// stateless writers whose stream lease has expired, atomically claims each
// expired stream via CAS, replays any unfinalized accepted batches in LSN order,
// and cleans up the retired stream objects.
func (s *IngestService) RecoverOrphanWriterWALs(ctx context.Context) (int, error) {
	return s.recoverOrphanWriterWALs(ctx, false)
}

func (s *IngestService) recoverOrphanWriterWALs(ctx context.Context, backgroundPoll bool) (int, error) {
	if s == nil || s.wal == nil || s.wal.objects == nil {
		return 0, nil
	}
	// An explicit sweep can join another full discovery, but must not
	// mistake an in-flight poll of previously known keys for one.
	s.orphanScanMu.Lock()
	for s.orphanScan != nil {
		active := s.orphanScan
		s.orphanScanMu.Unlock()
		select {
		case <-active.done:
			if backgroundPoll || !active.cached {
				return active.recovered, active.err
			}
		case <-ctx.Done():
			return 0, ctx.Err()
		}
		s.orphanScanMu.Lock()
	}
	started := time.Now()
	peers := s.orphanPeers
	if !backgroundPoll || peers == nil || !started.Before(peers.until) {
		peers = nil
	}
	active := &orphanScanResult{done: make(chan struct{}), cached: peers != nil}
	s.orphanScan = active
	s.orphanScanMu.Unlock()
	defer func() {
		s.orphanScanMu.Lock()
		s.orphanPeers = nil
		if peers != nil && active.err == nil && ctx.Err() == nil && !peers.until.IsZero() {
			s.orphanPeers = peers
		}
		s.orphanScan = nil
		close(active.done)
		s.orphanScanMu.Unlock()
	}()
	if peers == nil {
		keys, err := s.discoverOrphanLeases(ctx)
		if err != nil {
			active.err = err
			return 0, err
		}
		peers = &orphanPeerInventory{keys: keys}
		// A new writer not present in the last inventory has a full lease.
		// Bound discovery from scan start; polls never extend this deadline.
		if s.wal.s3IngestOptimizations && s.wal.walFenceNS == "" && s.wal.config.LeaseTTL > 0 && len(keys) <= 256 {
			peers.until = started.Add(min(s.wal.config.LeaseTTL/2, 15*time.Second))
			peers.clean = make(map[string]string)
		}
	}
	for _, key := range peers.keys {
		if err := ctx.Err(); err != nil {
			active.err = err
			break
		}
		n, err := s.inspectOrphanWALStream(ctx, key, peers.clean)
		active.recovered += n
		if err != nil {
			peers.until = time.Time{}
			if s.config.Logger != nil {
				s.config.Logger.Error("ingest_wal_orphan_recovery_failed", map[string]any{"lease_key": key, "error": err.Error()})
			}
		}
	}
	if active.err == nil {
		active.err = ctx.Err()
	}
	return active.recovered, active.err
}

func (s *IngestService) discoverOrphanLeases(ctx context.Context) ([]string, error) {
	objects := unwrapWriterObjectCache(s.wal.objects)
	base := strings.Trim(strings.TrimSpace(s.wal.config.Prefix), "/")
	writersPrefix := "wal/writers/"
	if base != "" {
		writersPrefix = path.Join(base, "wal", "writers") + "/"
	}
	myStream := s.wal.config.streamID()
	var leaseKeys []string
	visit := func(listed []ObjectInfo) error {
		for _, info := range listed {
			if path.Base(info.Key) != ingestWALLeaseObject {
				continue
			}
			rel := strings.TrimPrefix(info.Key, writersPrefix)
			streamID, _, ok := strings.Cut(rel, "/")
			if !ok || streamID == "" || streamID == myStream {
				continue
			}
			if _, skip := s.config.SkipStreamIDs[streamID]; skip {
				continue
			}
			leaseKeys = append(leaseKeys, info.Key)
		}
		return nil
	}
	var grouped bool
	var err error
	if s.wal.s3IngestOptimizations {
		grouped, err = scanWALWriterPrefixes(ctx, objects, writersPrefix, visit)
	}
	if err == nil && !grouped {
		leaseKeys = nil
		err = scanObjectPrefixFresh(ctx, objects, writersPrefix, visit)
	}
	return leaseKeys, err
}

func (s *IngestService) recoverSingleOrphanWALStream(ctx context.Context, leaseKey string) (int, error) {
	return s.inspectOrphanWALStream(ctx, leaseKey, nil)
}

func (s *IngestService) inspectOrphanWALStream(ctx context.Context, leaseKey string, clean map[string]string) (int, error) {
	objects := unwrapWriterObjectCache(s.wal.objects)
	previous := clean[leaseKey]
	delete(clean, leaseKey)
	raw, leaseMeta, err := objects.GetWithMeta(ctx, leaseKey)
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
		// A complete bounded list replaces the segments scan and checkpoint
		// HEAD for retired streams. Verify any watermark against this lease.
		if s.wal.s3IngestOptimizations && s.wal.walFenceNS == "" {
			// A changed lease, a fresh discovery or an unverified watermark
			// always requires a new inventory. Even an unchanged tombstone
			// receives a full check when this discovery interval ends.
			if previous != "" && previous == leaseMeta.ETag {
				clean[leaseKey] = previous
				return 0, nil
			}
			if info, verified := walCheckpointInventory(ctx, objects, leaseKey, ckptKey, leaseMeta.ETag); verified {
				idle := info.Key == ""
				if !idle {
					_, idle = readWALWatermark(ctx, objects, info, current.FenceEpoch)
				}
				if idle {
					if clean != nil {
						clean[leaseKey] = leaseMeta.ETag
					}
					return 0, nil
				}
			}
		}
		preSegs, listErr := objects.List(ctx, segPrefix)
		if listErr != nil {
			return 0, listErr
		}
		_, ckptErr := objectMeta(ctx, objects, ckptKey)
		if ckptErr != nil && !errors.Is(ckptErr, ErrNotFound) {
			return 0, ckptErr
		}
		if len(preSegs) == 0 {
			if errors.Is(ckptErr, ErrNotFound) {
				return 0, nil
			}
			// Treat a watermark-only checkpoint.wal (0 live records) with 0 segments as cleanly idle.
			hasLiveRec := false
			_, _, _, decErr := decodeObjectWALKey(ctx, objects, ckptKey, func(rec IngestWALRecord) error {
				if rec.Type != IngestWALCheckpointMeta {
					hasLiveRec = true
				}
				return nil
			})
			if decErr == nil && !hasLiveRec {
				return 0, nil
			}
		}
	}

	// Acquire exclusive WAL stream lease BEFORE listing segments and inspecting
	// checkpoint.wal so no late writes from the old owner can slip in unrecovered.
	// Use a fresh unique claim token per invocation so a stalled recoverer can never
	// collide with a subsequent pass on the same FenceEpoch.
	claimNonce, nonceErr := identity.NewCommitID()
	if nonceErr != nil {
		claimNonce = fmt.Sprintf("%d", time.Now().UnixNano())
	}
	claimToken := "orphan-claim-" + s.wal.leaseOwner + "-" + claimNonce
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
	// Ensure orphan claim epoch strictly exceeds any existing checkpoint or segment
	// epoch BEFORE reading/replaying or writing prepared/watermark objects (P0-R7-13).
	observedMaxEpoch, probeErr := probeObservedObjectWALEpoch(ctx, objects, ckptKey, segPrefix)
	if probeErr != nil {
		_ = releaseObjectWALStreamLease(context.WithoutCancel(ctx), objects, leaseKey, acquired)
		return 0, probeErr
	}
	if observedMaxEpoch >= acquired.epoch {
		bumped, bumpErr := ensureObjectWALLeaseAboveObservedEpochs(ctx, objects, leaseKey, streamID, claimToken, claimTTL, acquired, observedMaxEpoch)
		if bumpErr != nil {
			if errors.Is(bumpErr, ErrIngestWALLocked) || errors.Is(bumpErr, ErrConflict) {
				return 0, nil
			}
			return 0, bumpErr
		}
		acquired = bumped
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
	if max(ckptEpoch, maxSegEpoch) >= acquired.epoch {
		return 0, fmt.Errorf("%w: orphan WAL stream epoch %d exceeded claim epoch %d", ErrIngestWALLocked, max(ckptEpoch, maxSegEpoch), acquired.epoch)
	}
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
	appendSegment := func(hookCtx context.Context, records []ingestWALBatchRecord) error {
		if err := ensureClaimFresh(); err != nil {
			return err
		}
		var buf bytes.Buffer
		for i, record := range records {
			if err := encodeIngestWALFrame(&buf, record.kind, nextOrphanLSN+uint64(i), record.payload); err != nil {
				return err
			}
		}
		segKey := segPrefix + formatObjectWALSegmentName(acquired.epoch, nextOrphanSeq, nextOrphanLSN)
		putStarted := time.Now()
		if _, err := objects.PutConditional(acquired.fencedContext(hookCtx), segKey, buf.Bytes(), PutCondition{IfNoneMatch: true}); err != nil {
			return err
		}
		// Post-PUT lease verification prevents an expired orphan recoverer from
		// proceeding after another recoverer took over the stream.
		if time.Until(acquired.localDeadline) <= 0 || time.Since(putStarted) >= claimTTL/2 {
			renewed, rErr := renewObjectWALStreamLease(ctx, objects, leaseKey, streamID, acquired, claimTTL)
			if rErr != nil {
				return fmt.Errorf("%w: orphan WAL claim lease lost after segment write: %v", ErrIngestWALLocked, rErr)
			}
			acquired = renewed
		}
		nextOrphanLSN += uint64(len(records))
		nextOrphanSeq++
		cleanupSegKeys = append(cleanupSegKeys, segKey)
		return nil
	}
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
		payload, err := json.Marshal(walPreparedBatchEnvelope{Items: envelopes})
		if err != nil {
			return err
		}
		if err := appendSegment(hookCtx, []ingestWALBatchRecord{{kind: IngestWALPrepared, payload: payload}}); err != nil {
			return err
		}
		for idx, p := range group {
			if plans[idx] != nil {
				p.envelope.Prepared = plans[idx]
				p.envelope.State = IngestStatePrepared
				p.state = IngestStatePrepared
			}
		}
		return nil
	}

	// Once attempts have been resolved, a failed checkpoint must retry
	// cleanup only. Reapplying their status could undo a newer local retry.
	finishGroup := func(group []*ingestPending, results []IngestResult, fenced bool) (int, error) {
		if len(results) != len(group) {
			return 0, fmt.Errorf("orphan ingest result count mismatch")
		}
		records := make([]ingestWALBatchRecord, len(group))
		for idx, p := range group {
			if !fenced {
				if err := s.finishOrphanAttempt(ctx, p, results[idx]); err != nil {
					return 0, err
				}
			}
			record, err := terminalIngestWALRecord(p, results[idx])
			if err != nil {
				return 0, err
			}
			records[idx] = record
		}
		if err := appendSegment(ctx, records); err != nil {
			return 0, err
		}
		return len(group), nil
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
		results, applyErr := s.store.IngestDurableBatchWithHooks(ctx, tenantID, entries, hooks)
		if applyErr == nil {
			return finishGroup(group, results, false)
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
			fenced := errors.Is(applyErr, errIngestGenerationFenced)
			results = make([]IngestResult, len(group))
			for idx, p := range group {
				result := failedIngestResult(p.envelope.Request, applyErr)
				if !fenced {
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
				results[idx] = result
			}
			return finishGroup(group, results, fenced)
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

	// Re-verify claim lease before cleanup. Persist a watermark-only checkpoint.wal
	// stamped with acquired.epoch and highest recovered LSN BEFORE deleting recovered
	// segments (instead of deleting checkpoint.wal) so any late zombie segment from an
	// older epoch is cleanly discarded rather than bricking the WAL or resurrecting
	// rejected batches on subsequent restarts/orphan passes.
	if err := ensureClaimFresh(); err != nil {
		return replayed, err
	}
	if len(cleanupSegKeys) > 0 || hasCkpt {
		watermarkLSN := max(highestLSN, nextOrphanLSN-1)
		var wmBuf bytes.Buffer
		if err := encodeIngestWALFrame(&wmBuf, IngestWALCheckpointMeta, watermarkLSN, encodeObjectWALCheckpointMeta(acquired.epoch)); err != nil {
			return replayed, err
		}
		cond := PutCondition{}
		if hasCkpt {
			cond.IfMatch = ckptMeta.ETag
		} else {
			cond.IfNoneMatch = true
		}
		putStart := time.Now()
		if _, err := objects.PutConditional(acquired.fencedContext(ctx), ckptKey, wmBuf.Bytes(), cond); err != nil {
			return replayed, err
		}
		if time.Until(acquired.localDeadline) <= 0 || time.Since(putStart) >= claimTTL/2 {
			if err := ensureClaimFresh(); err != nil {
				return replayed, err
			}
		}
	}
	if len(cleanupSegKeys) > 0 {
		if err := ensureClaimFresh(); err != nil {
			return replayed, err
		}
		if err := deleteObjectBatch(acquired.fencedContext(ctx), objects, cleanupSegKeys); err != nil {
			return replayed, err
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

func (s *IngestService) finishOrphanAttempt(ctx context.Context, p *ingestPending, result IngestResult) error {
	tenantID := p.envelope.TenantID
	shard := s
	if s.orphanStatusShard != nil {
		shard = s.orphanStatusShard(tenantID)
	}
	finished := time.Now().UTC()
	if err := shard.persistIngestAttempt(ctx, p, result, finished); err != nil {
		return err
	}
	// Orphan replay bypasses Accept. An older active request must still
	// complete for its waiter, but its failure must not hide this attempt.
	req := p.envelope.Request
	key := ingestStatusKey(tenantID, req.Source, req.CollectorID, req.BatchID)
	shard.mu.Lock()
	if cached := shard.activeByStatus[key]; cached != nil &&
		!ingestAttemptAfter(cached.envelope.AcceptedAt, cached.finishedAt, p.envelope.AcceptedAt, finished) {
		if cached.state == IngestStateFailed {
			delete(shard.activeByStatus, key)
		} else {
			cached.suppressFailureCache = true
		}
	}
	shard.mu.Unlock()
	return nil
}

// StartOrphanWALWatcher launches a background event-driven orphan WAL monitor.
// In coordinated 3.0 mode it watches coordinator WAL events AND performs cheap
// in-memory coordinator lease expiry checks (zero S3 LIST polling!) so expired
// crashed writer streams are detected and taken over within seconds; in pure-S3
// mode it runs periodic fallback sweeps. Returns a stop function.
func (s *IngestService) StartOrphanWALWatcher(ctx context.Context, fallbackInterval time.Duration) func() {
	if s == nil || s.wal == nil || s.wal.objects == nil {
		return func() {}
	}
	if fallbackInterval <= 0 {
		fallbackInterval = 15 * time.Second
	}
	watchCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		objects := unwrapWriterObjectCache(s.wal.objects)
		cs := FindCoordinatedObjectStore(objects)
		myStream := s.wal.config.streamID()
		base := strings.Trim(strings.TrimSpace(s.wal.config.Prefix), "/")
		writersPrefix := "wal/writers/"
		if base != "" {
			writersPrefix = path.Join(base, "wal", "writers") + "/"
		}
		triggerCh := make(chan struct{}, 1)
		var (
			cleanMu       sync.Mutex
			verifiedClean = make(map[string]int64) // streamID -> FenceEpoch verified cleanly retired with 0 segments
			failBackoff   = make(map[string]time.Time)
		)
		signal := func() {
			select {
			case triggerCh <- struct{}{}:
			default:
			}
		}

		// Subscribe to coordinator Watch events on wal/writers/ when available.
		var watchWG sync.WaitGroup
		if cs != nil && cs.Coord() != nil {
			watchWG.Add(1)
			go func() {
				defer watchWG.Done()
				reconnectBackoff := 50 * time.Millisecond
				for watchCtx.Err() == nil {
					startedAt := time.Now()
					ch, err := cs.Coord().Watch(coord.WithAllowFollowerWatch(watchCtx), coordKVPrefix+writersPrefix, 0)
					if err != nil {
						t := time.NewTimer(min(fallbackInterval, reconnectBackoff))
						select {
						case <-watchCtx.Done():
							t.Stop()
							return
						case <-t.C:
						}
						reconnectBackoff = min(reconnectBackoff*2, 2*time.Second)
						continue
					}
					for {
						select {
						case <-watchCtx.Done():
							return
						case ev, ok := <-ch:
							if !ok {
								goto reconnect
							}
							reconnectBackoff = 50 * time.Millisecond
							// Invalidate verified-clean cache for any mutated WAL stream.
							if rel := strings.TrimPrefix(strings.TrimPrefix(ev.Entry.Key, coordKVPrefix), writersPrefix); rel != "" {
								if sid, _, found := strings.Cut(rel, "/"); found && sid != "" {
									cleanMu.Lock()
									delete(verifiedClean, sid)
									delete(failBackoff, sid)
									cleanMu.Unlock()
								}
							}
							signal()
						}
					}
				reconnect:
					// Back off on rapid watch disconnects to avoid CPU/RPC spin storms.
					if time.Since(startedAt) < time.Second && watchCtx.Err() == nil {
						t := time.NewTimer(reconnectBackoff)
						select {
						case <-watchCtx.Done():
							t.Stop()
							return
						case <-t.C:
						}
						reconnectBackoff = min(reconnectBackoff*2, 2*time.Second)
					} else {
						reconnectBackoff = 50 * time.Millisecond
					}
				}
			}()
		}
		defer watchWG.Wait()

		// Fast in-memory coordinator lease scan catches silent TTL expiry (crashed
		// pod stopped renewing without writing any KV mutation) in ~1s with 0 S3 LISTs
		// on already-verified cleanly retired streams.
		fastInterval := min(fallbackInterval, 2*time.Second)
		if s.wal.config.LeaseTTL > 0 && s.wal.config.LeaseTTL/3 < fastInterval {
			fastInterval = max(50*time.Millisecond, s.wal.config.LeaseTTL/3)
		}
		fastTicker := time.NewTicker(fastInterval)
		defer fastTicker.Stop()
		fallbackTicker := time.NewTicker(fallbackInterval)
		defer fallbackTicker.Stop()

		sweepExpiredCoordLeases := func() {
			if cs == nil || cs.Coord() == nil {
				return
			}
			insp, ok := cs.Coord().(coord.Inspector)
			if !ok {
				return
			}
			nsPrefix := coord.WALLeaseNamespace(base, "")
			probeCtx, probeCancel := context.WithTimeout(watchCtx, 3*time.Second)
			leases, err := insp.ListLeases(probeCtx, nsPrefix)
			probeCancel()
			if err != nil {
				return
			}
			now := time.Now().UTC()
			for _, l := range leases {
				sid := strings.TrimPrefix(l.Namespace, nsPrefix)
				if sid == "" || sid == myStream {
					continue
				}
				if _, skip := s.config.SkipStreamIDs[sid]; skip {
					continue
				}
				if l.Active(now) {
					cleanMu.Lock()
					delete(verifiedClean, sid)
					delete(failBackoff, sid)
					cleanMu.Unlock()
					continue
				}
				// Skip streams already verified cleanly retired at this exact FenceEpoch
				// (eliminates O(retired_streams) S3 LIST storms every 2 seconds!).
				cleanMu.Lock()
				cachedEpoch, isClean := verifiedClean[sid]
				retryAfter := failBackoff[sid]
				cleanMu.Unlock()
				if l.OwnerID == "" && isClean && cachedEpoch == l.FenceEpoch {
					continue
				}
				if !retryAfter.IsZero() && now.Before(retryAfter) {
					continue
				}
				leaseKey := path.Join(writersPrefix, sid, ingestWALLeaseObject)
				recCtx, recCancel := context.WithTimeout(watchCtx, 30*time.Second)
				replayed, recErr := s.recoverSingleOrphanWALStream(recCtx, leaseKey)
				recCancel()
				cleanMu.Lock()
				if recErr != nil {
					failBackoff[sid] = time.Now().UTC().Add(fallbackInterval)
				} else {
					delete(failBackoff, sid)
					if l.OwnerID == "" && replayed == 0 {
						verifiedClean[sid] = l.FenceEpoch
					} else if replayed > 0 {
						// Re-read retired epoch next sweep or clear cache once retired.
						delete(verifiedClean, sid)
					}
				}
				cleanMu.Unlock()
			}
		}

		for {
			select {
			case <-watchCtx.Done():
				return
			case <-triggerCh:
				sweepExpiredCoordLeases()
			case <-fastTicker.C:
				if cs != nil {
					sweepExpiredCoordLeases()
				}
			case <-fallbackTicker.C:
				recCtx, recCancel := context.WithTimeout(watchCtx, 30*time.Second)
				_, _ = s.recoverOrphanWriterWALs(recCtx, true)
				recCancel()
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}
