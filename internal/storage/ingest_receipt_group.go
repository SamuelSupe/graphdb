package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

type ingestCollectorKey struct {
	source, collectorID string
}

func collectorFor(r IngestRequest) ingestCollectorKey {
	return ingestCollectorKey{r.Source, r.CollectorID}
}

// A published graph cannot be rolled back when two fresh candidates later
// compete for the same receipt. Replays have already been resolved by the caller.
// A batch ID is an idempotency identity only if explicitly used as one.
func validateFreshReceiptOwners(candidates []*ingestBatchCandidate) error {
	if len(candidates) < 2 {
		return nil
	}
	type key struct {
		ingestCollectorKey
		id          string
		idempotency bool
	}
	seen := make(map[key]struct{}, len(candidates))
	for _, c := range candidates {
		if c.skipMetadata {
			continue
		}
		r := c.request
		collector := collectorFor(r)
		for _, k := range [...]key{{collector, r.BatchID, false}, {collector, r.IdempotencyKey, true}} {
			if k.id == "" {
				continue
			}
			if _, exists := seen[k]; exists {
				return fmt.Errorf("%w: multiple pending receipts for source %q collector %q batch %q", ErrIngestIdentityConflict, r.Source, r.CollectorID, r.BatchID)
			}
			seen[k] = struct{}{}
		}
	}
	return nil
}

// Only fresh, independent creates share a pair of tenant fence checks.
// Alias pairs remain separate conditional writes. Duplicate or overlapping
// identities, recovery, partial failures and HA use the ordinary resolver.
func independentCollectorReceipts(candidates []*ingestBatchCandidate) bool {
	if len(candidates) == 0 {
		return false
	}
	type identity struct {
		ingestCollectorKey
		id string
	}
	first := collectorFor(candidates[0].request)
	seen := make(map[identity]struct{}, len(candidates))
	mixed := false
	for _, c := range candidates {
		r := c.request
		if c.skipMetadata || c.preparedPlan != nil || c.replicatedReceipt != nil || c.recoveredReceipt != nil ||
			c.result.Failed != 0 || c.result.Skipped || r.BatchID == "" || r.BatchID != c.result.BatchID {
			return false
		}
		key := collectorFor(r)
		mixed = mixed || key != first
		batch := identity{key, r.BatchID}
		if _, duplicate := seen[batch]; duplicate {
			return false
		}
		seen[batch] = struct{}{}
		if hasReceiptAlias(r) {
			alias := identity{key, r.IdempotencyKey}
			if _, duplicate := seen[alias]; duplicate {
				return false
			}
			seen[alias] = struct{}{}
		}
	}
	// A mixed group must fit in one window. Larger batches retain the
	// independent completion and retry handling of the per-key path.
	return !mixed || len(seen) <= ingestMetadataConcurrency
}

func hasReceiptAlias(r IngestRequest) bool {
	return r.IdempotencyKey != "" && r.IdempotencyKey != r.BatchID
}

// Do not split a pair across ownership checks.
func receiptWindow(updates []ingestCollectorStatusUpdate) int {
	writes := 0
	for i, u := range updates {
		writes++
		if hasReceiptAlias(u.request) {
			writes++
		}
		if writes > ingestMetadataConcurrency {
			return i
		}
	}
	return len(updates)
}

func (s *TenantStore) saveCollectorReceipts(ctx context.Context, tenantID string, fence writerFenceRef, candidates []*ingestBatchCandidate) error {
	finished := mutationTime(ctx)
	updates := make([]ingestCollectorStatusUpdate, len(candidates))
	mixed := false
	for i, c := range candidates {
		updates[i] = ingestCollectorStatusUpdate{request: c.request, result: c.result, started: c.started, finished: finished}
		mixed = mixed || collectorFor(c.request) != collectorFor(candidates[0].request)
	}
	if mixed {
		return s.saveMixedCollectorReceipts(ctx, tenantID, fence, updates)
	}
	// Match the existing metadata worker cap. No admission or encoding
	// failure can leave a worker waiting at a barrier.
	remaining := updates
	for {
		n := receiptWindow(remaining)
		if n == len(remaining) {
			break
		}
		if _, err := s.createReceiptGroup(ctx, tenantID, fence, remaining[:n]); err != nil {
			return fmt.Errorf("save ingest batch: %w", err)
		}
		remaining = remaining[n:]
	}
	// Freeze the checkpoint before the last group. Its opening ownership
	// check and the group's closing check are the same remote observation.
	// A conflict, migration or cache miss goes through normal per-key fencing.
	checkpoint, release := s.prepareCollectorCheckpoint(ctx, tenantID, updates)
	group, err := s.createReceiptGroup(ctx, tenantID, fence, remaining)
	if err == nil && group.fresh && checkpoint != nil {
		err = checkpoint(fence)
		release()
		if !errors.Is(err, ErrConflict) {
			return err
		}
	} else {
		release()
		if err != nil {
			return fmt.Errorf("save ingest batch: %w", err)
		}
	}
	if err := s.saveCollectorStatusBatch(ctx, tenantID, updates); err != nil {
		return fmt.Errorf("save collector status: %w", err)
	}
	return nil
}

// A failed batch or alias blocks only its own collector's checkpoint.
// Ownership errors invalidate the whole group. Never hold several collector
// locks at once or reuse the group's closing check after acquiring a lock.
func (s *TenantStore) saveMixedCollectorReceipts(ctx context.Context, tenantID string, fence writerFenceRef, updates []ingestCollectorStatusUpdate) error {
	group, err := s.createReceiptGroup(ctx, tenantID, fence, updates)
	if err != nil {
		err = fmt.Errorf("save ingest batch: %w", err)
		if len(group.failed) == 0 {
			return err
		}
	}
	byCollector := make(map[ingestCollectorKey][]ingestCollectorStatusUpdate)
	for _, u := range updates {
		key := collectorFor(u.request)
		if !group.failed[key] {
			byCollector[key] = append(byCollector[key], u)
		}
	}
	jobs := make([]func() error, 0, len(byCollector))
	for _, batch := range byCollector {
		jobs = append(jobs, func() error {
			if err := s.saveCollectorStatusBatch(ctx, tenantID, batch); err != nil {
				return fmt.Errorf("save collector status: %w", err)
			}
			return nil
		})
	}
	return errors.Join(err, runIngestMetadataJobs(jobs))
}

func (s *TenantStore) prepareCollectorCheckpoint(ctx context.Context, tenantID string, updates []ingestCollectorStatusUpdate) (func(writerFenceRef) error, func()) {
	first := updates[0].request
	key := s.collectorStatusKey(tenantID, first.Source, first.CollectorID)
	unlock, err := s.lockCollectorStatus(ctx, tenantID, first.Source, first.CollectorID)
	if err != nil {
		return nil, func() {}
	}
	previous, meta, ok := s.getCachedCollectorStatus(key)
	next := previous
	if !ok || !meta.Exists || meta.ETag == "" || !applyCollectorUpdates(&next, tenantID, updates) {
		unlock()
		return nil, func() {}
	}
	before, err := s.collectorBeforeImage(ctx, key, previous, meta)
	if err != nil {
		unlock()
		return nil, func() {}
	}
	after, err := s.encodeCollectorStatus(ctx, next)
	if err != nil {
		unlock()
		return nil, func() {}
	}
	cond := PutCondition{IfMatch: meta.ETag}.WithBeforeImage(before, meta)
	return func(fence writerFenceRef) error {
		published, err := s.putTenantAfterFence(ctx, tenantID, key, after, cond, fence, false)
		if err == nil {
			s.setCachedCollectorStatus(key, next, published)
		} else {
			s.deleteCachedCollectorStatus(key)
		}
		return err
	}, unlock
}

type receiptCreate struct {
	key    string
	record IngestBatchRecord
	data   []byte
	meta   ObjectMeta
	err    error
}

type receiptGroupResult struct {
	fresh bool
	// Populated only for individual create errors after the closing check.
	failed map[ingestCollectorKey]bool
}

func (s *TenantStore) createReceiptGroup(ctx context.Context, tenantID string, fence writerFenceRef, updates []ingestCollectorStatusUpdate) (receiptGroupResult, error) {
	creates := make([]*receiptCreate, 0, ingestMetadataConcurrency)
	jobs := make([]func() error, 0, ingestMetadataConcurrency)
	checked := make(chan struct{})
	var checkErr error
	for _, u := range updates {
		record := IngestBatchRecord{TenantID: tenantID, Request: u.request, Result: canonicalStoredIngestResult(u.result), StartedAt: u.started, FinishedAt: u.finished}
		encode := sync.OnceValues(func() ([]byte, error) {
			return encodeIngestReceipt(ctx, record, true)
		})
		add := func(key string) {
			c := &receiptCreate{key: key, record: record}
			creates = append(creates, c)
			jobs = append(jobs, func() error {
				c.data, c.err = encode()
				<-checked
				if checkErr == nil && c.err == nil {
					c.meta, c.err = s.Objects.PutConditional(ctx, c.key, c.data, PutCondition{IfNoneMatch: true})
				}
				return nil
			})
		}
		if hasReceiptAlias(u.request) {
			add(s.ingestIdempotencyKey(tenantID, u.request.Source, u.request.CollectorID, u.request.IdempotencyKey))
		}
		add(s.ingestBatchKey(tenantID, u.request.Source, u.request.CollectorID, u.result.BatchID))
	}
	s.touchCachedWriterLease(tenantID)
	// Only local encoding overlaps the opening check. Membership is frozen
	// and every conditional create waits for the same ownership result.
	go func() {
		checkErr = s.writerFenceStillCurrent(ctx, tenantID, fence)
		close(checked)
	}()
	runIngestMetadataJobs(jobs)
	<-checked
	if checkErr != nil {
		return receiptGroupResult{}, checkErr
	}
	checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := s.writerFenceStillCurrent(checkCtx, tenantID, fence); err != nil {
		if !errors.Is(err, ErrLeaseHeld) {
			return receiptGroupResult{}, err
		}
		result := fmt.Errorf("%w: tenant %q writer fence changed while publishing receipts: %v", ErrConflict, tenantID, err)
		for _, c := range creates {
			if c.err != nil {
				continue
			}
			// Never undo an existing receipt, an unknown result, or a
			// replacement written by the successor after this PUT.
			if rollback := s.rollbackTenantWrite(checkCtx, c.key, c.meta, nil, ObjectMeta{}); rollback != nil && !errors.Is(rollback, ErrConflict) && !errors.Is(rollback, ErrNotFound) {
				result = errors.Join(result, fmt.Errorf("rollback stale receipt %q: %w", c.key, rollback))
			}
		}
		return receiptGroupResult{}, result
	}
	group := receiptGroupResult{fresh: true}
	var result error
	for _, c := range creates {
		if c.err == nil {
			s.markObjectKeyCached(c.key)
			s.rememberPublishedReceipt(tenantID, c.key, c.meta, c.record.FinishedAt)
			if cache := FindWriterObjectCache(s.Objects); cache != nil {
				cache.rememberReceiptStatus(c.key, c.data, c.record)
			}
			continue
		}
		group.fresh = false
		if errors.Is(c.err, ErrConflict) {
			_, c.err = s.resolveIngestRecordConflict(ctx, tenantID, c.key, c.data, c.record)
		}
		if c.err != nil {
			if group.failed == nil {
				group.failed = make(map[ingestCollectorKey]bool)
			}
			group.failed[collectorFor(c.record.Request)] = true
			result = errors.Join(result, c.err)
		}
	}
	return group, result
}
