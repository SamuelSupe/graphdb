package storage

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"time"
)

// Only new requests under the same stream and tenant leases may use an
// empty failure range. A status read never starts a scan or extends the TTL.
func (s *IngestService) noAttemptFailures(ctx context.Context, tenant, source string, started time.Time, prefetch bool) bool {
	w := s.wal
	if w == nil || !w.s3IngestOptimizations || w.config.Dir != "" || s.config.OwnerID == "" || w.config.OwnerID != s.config.OwnerID ||
		w.leaseEpoch <= 0 || s.openedAt.IsZero() || started.Before(s.openedAt) || ctx.Err() != nil || w.currentError() != nil || w.leaseExpiredError() != nil {
		return false
	}
	select {
	case <-w.closeCh:
		return false
	default:
	}
	store, ok := s.store.(*TenantStore)
	if !ok || !store.s3ReceiptDirectories || store.coordStore() != nil || w.config.Prefix != store.Prefix {
		return false
	}
	cache := FindWriterObjectCache(store.Objects)
	if cache == nil || cache.negativeTTL <= 0 {
		return false
	}
	lease, _, ok := store.getCachedWriterLeaseAny(tenant)
	now := time.Now()
	if !ok || !store.cachedWriterLeaseUsable(lease, now) {
		return false
	}
	prefix := store.receiptSourcePrefix(tenant, strings.TrimSpace(source))
	cache.mu.Lock()
	d := cache.receiptDirs[prefix]
	valid := d != nil && d.failuresScanned && writerLeaseMatchesFence(lease, d.fence) &&
		!d.noFailuresSince.Before(s.openedAt) && !started.Before(d.noFailuresSince)
	fresh := valid && now.Before(d.noFailuresSince.Add(cache.negativeTTL))
	var previous time.Time
	if valid && !fresh && prefetch && d.reserveFailureScan(now) {
		previous = d.noFailuresSince
	}
	cache.mu.Unlock()
	if previous.IsZero() {
		return fresh
	}

	// This request still probes its own key. The fresh observation only
	// applies to attempts that start after this scan begins.
	items, next, err := listProofPage(ctx, store.Objects, prefix+"attempt-failures/", "", 1)
	if err == nil && ctx.Err() == nil && len(items) == 0 && next == "" {
		cache.mu.Lock()
		// A replacement directory or a concurrent failure voids the scan.
		if cache.receiptDirs[prefix] == d && d.noFailuresSince == previous {
			d.noFailuresSince = now
		}
		cache.mu.Unlock()
	}
	return false
}

// Only sustained polling pays for a new LIST. Called under the writer cache
// lock, so concurrent polling clients use the same retry budget.
func (d *receiptDirectory) reserveFailureScan(now time.Time) bool {
	if now.Before(d.nextFailureScan) {
		return false
	}
	d.expiredProbes++
	if d.expiredProbes < 16 {
		return false
	}
	d.expiredProbes = 0
	d.nextFailureScan = now.Add(time.Minute)
	return true
}

// Probe only the failure keys requested by polling clients. A HEAD
// miss goes through the ordinary generation-aware negative cache. A hit or
// an error leaves the usual durable resolution and ordering checks intact.
func (s *IngestService) prefetchPolledAttemptKeys(ctx context.Context, items []*ingestPending, reads *sync.WaitGroup) {
	store, ok := s.store.(*TenantStore)
	if !ok || !store.s3IngestOptimizations || store.coordStore() != nil {
		return
	}
	cache := FindWriterObjectCache(store.Objects)
	if cache == nil || cache.negativeTTL <= 0 || cache.maxKeys <= 0 {
		return
	}
	type probe struct {
		tenant, source, key string
		started             time.Time
	}
	keys := make([]probe, 0, min(len(items), 32))
	s.mu.RLock()
	for _, p := range items {
		if !p.statusRequested {
			continue
		}
		r := p.envelope.Request
		key := store.ingestAttemptFailureKey(p.envelope.TenantID, s.config.OwnerID, r.Source, r.CollectorID, r.BatchID)
		keys = append(keys, probe{p.envelope.TenantID, r.Source, key, p.envelope.AcceptedAt})
		if len(keys) == cap(keys) {
			break
		}
	}
	s.mu.RUnlock()
	if len(keys) == 0 {
		return
	}
	reads.Go(func() {
		_ = runBoundedJobs(withExpectedObjectNotFound(ctx), len(keys), ingestRecordProbeConcurrency, func(ctx context.Context, i int) error {
			p := keys[i]
			if _, hit := cache.getCachedExists(p.key); !hit && !s.noAttemptFailures(ctx, p.tenant, p.source, p.started, true) {
				_, _ = objectMeta(ctx, store.Objects, p.key)
			}
			return nil
		})
	})
}

// A poll following the terminal append only needs the result and timestamps.
// Retain scalar outcomes on the same LRU entry as the exact published bytes.
// This never supplies request bodies for replay or bypasses attempt ordering.
type writerReceiptStatus struct {
	tenant, source, collector string
	started                   time.Time
	finished                  time.Time
	result                    IngestResult
}

func (s *WriterObjectCache) rememberReceiptStatus(key string, data []byte, r IngestBatchRecord) {
	if r.Result.Failed != 0 || r.Result.Skipped || r.Result.SkipReason != "" || r.Result.ErrorCode != "" ||
		r.Result.Failures != nil || r.Result.Conflicts != nil || r.ReplicatedReceipt != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.objects[key]
	if e == nil || e.receipt != nil || !e.hasData || !e.hasMeta || !bytes.Equal(e.data, data) {
		return
	}
	e.receipt = &writerReceiptStatus{
		tenant: r.TenantID, source: r.Request.Source, collector: r.Request.CollectorID,
		started: r.StartedAt.UTC().Round(0), finished: r.FinishedAt.UTC().Round(0), result: r.Result,
	}
	extra := int64(320 + len(r.TenantID) + len(r.Request.Source) + len(r.Request.CollectorID) + len(r.Result.BatchID) + len(r.Result.Cursor))
	e.size += extra
	s.bytes += extra
	s.evictObjectsLocked()
	s.evictListsLocked()
}

// Reuse the exact writer outcome only to retain a recent receipt. The
// eviction order belongs to foreground traffic, so a sweep never refreshes it.
// Expired entries still require a full read and a conditional delete.
func (s *WriterObjectCache) retainsReceipt(tenant string, object ObjectInfo, cutoff time.Time) bool {
	if object.ETag == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.objects[object.Key]
	return e != nil && e.hasMeta && e.meta.ETag == object.ETag && e.receipt != nil &&
		e.receipt.tenant == tenant && !e.receipt.finished.IsZero() && !e.receipt.finished.Before(cutoff)
}

func (s *IngestService) batchForStatus(ctx context.Context, tenant, source, collector, batch string) (IngestBatchRecord, error) {
	if store, ok := s.store.(*TenantStore); ok && store.s3IngestOptimizations && ctx.Err() == nil && ValidateTenantID(tenant) == nil {
		if cache := FindWriterObjectCache(store.Objects); cache != nil {
			key := store.ingestBatchKey(tenant, source, collector, batch)
			cache.mu.Lock()
			if e := cache.objects[key]; e != nil && e.receipt != nil && e.receipt.tenant == tenant &&
				e.receipt.source == strings.TrimSpace(source) && e.receipt.collector == strings.TrimSpace(collector) &&
				e.receipt.result.BatchID == strings.TrimSpace(batch) {
				r := *e.receipt
				cache.objectLRU.MoveToFront(e.elem)
				cache.mu.Unlock()
				return IngestBatchRecord{StartedAt: r.started, FinishedAt: r.finished, Result: r.result}, nil
			}
			cache.mu.Unlock()
		}
	}
	return s.store.GetIngestBatch(ctx, tenant, source, collector, batch)
}
