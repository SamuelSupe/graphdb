package storage

import (
	"context"
	"sync"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/storage/ingest"
)

const (
	directIngestGroupMaxBatch       = 64
	directIngestGroupCoalesceWindow = 150 * time.Microsecond
)

type directIngestOutcome struct {
	result IngestResult
	err    error
}

type directIngestWaiter struct {
	ctx     context.Context
	request IngestRequest
	done    chan directIngestOutcome
}

type directIngestGroup struct {
	mu            sync.Mutex
	running       bool
	lastBatchSize int
	waiters       []*directIngestWaiter
	wakeup        chan struct{}
	prevMetaDone  chan struct{}
	prevMetaKeys  map[string]struct{}
}

// IsStandaloneLocal reports whether this store operates directly on an
// exclusive local FileStore without HA replication or custom test wrappers.
func (s *TenantStore) IsStandaloneLocal() bool {
	return s != nil && !s.ReplicationMode && s.hasStandardLocalObjectChain()
}

func (s *TenantStore) hasStandardLocalObjectChain() bool {
	obj := s.Objects
	for obj != nil {
		switch wrapped := obj.(type) {
		case *FileStore:
			return wrapped.Exclusive()
		case *WriterObjectCache:
			obj = wrapped.UnwrapObjectStore()
		case *MeteredObjectStore:
			obj = wrapped.UnwrapObjectStore()
		case *ReadProtectedObjectStore:
			obj = wrapped.UnwrapObjectStore()
		default:
			return false
		}
	}
	return false
}

func (s *TenantStore) canUseDirectIngestGroupCommit(ctx context.Context, saveFailures, durableCommit bool) bool {
	if !saveFailures || durableCommit || s.ReplicationMode || s.ingestBarrier != nil || IsReplicatedContext(ctx) {
		return false
	}
	if !s.hasStandardLocalObjectChain() {
		return false
	}
	if _, hasTaskGen := ctx.Value(taskIngestGenerationKey{}).(taskIngestGeneration); hasTaskGen {
		return false
	}
	return true
}

func (s *TenantStore) directIngestGroupFor(tenantID string) *directIngestGroup {
	s.directIngestMu.Lock()
	if s.directIngestGroups == nil {
		s.directIngestGroups = make(map[string]*directIngestGroup)
	}
	g := s.directIngestGroups[tenantID]
	if g == nil {
		g = &directIngestGroup{}
		s.directIngestGroups[tenantID] = g
	}
	s.directIngestMu.Unlock()
	return g
}

func (s *TenantStore) ingestDirectGroupCommit(ctx context.Context, tenantID string, request IngestRequest) (IngestResult, error) {
	request, err := ingest.PrepareRequestWithPathValidation(tenantID, request, commitIdentityEncoding(ctx) != 0)
	if err != nil {
		return IngestResult{}, err
	}
	if err := s.EnsureTenantWritable(ctx, tenantID); err != nil {
		if pressure := s.objectStoreBackpressureError(err); pressure != nil {
			return IngestResult{}, pressure
		}
		return IngestResult{}, err
	}
	if err := s.checkWriteBackpressure(ctx, tenantID, false); err != nil {
		return IngestResult{}, err
	}

	waiter := &directIngestWaiter{
		ctx:     ctx,
		request: request,
		done:    make(chan directIngestOutcome, 1),
	}
	g := s.directIngestGroupFor(tenantID)
	g.mu.Lock()
	g.waiters = append(g.waiters, waiter)
	if g.wakeup != nil && len(g.waiters) >= directIngestGroupMaxBatch {
		close(g.wakeup)
		g.wakeup = nil
	}
	if g.running {
		g.mu.Unlock()
		select {
		case out := <-waiter.done:
			return out.result, out.err
		case <-ctx.Done():
			return IngestResult{}, ctx.Err()
		}
	}
	g.running = true
	g.mu.Unlock()

	go s.drainDirectIngestGroup(tenantID, g)

	select {
	case out := <-waiter.done:
		return out.result, out.err
	case <-ctx.Done():
		return IngestResult{}, ctx.Err()
	}
}

func (s *TenantStore) drainDirectIngestGroup(tenantID string, g *directIngestGroup) {
	g.mu.Lock()
	prevMetaDone := g.prevMetaDone
	prevMetaKeys := g.prevMetaKeys
	g.prevMetaDone = nil
	g.prevMetaKeys = nil
	g.mu.Unlock()

	for {
		g.mu.Lock()
		if len(g.waiters) == 0 {
			g.prevMetaDone = prevMetaDone
			g.prevMetaKeys = prevMetaKeys
			g.running = false
			g.mu.Unlock()
			return
		}
		// Only briefly coalesce when concurrent writers were active in the
		// immediately preceding batch. A solo writer runs with zero delay.
		if g.lastBatchSize >= 2 && len(g.waiters) == 1 {
			wakeup := make(chan struct{})
			g.wakeup = wakeup
			g.mu.Unlock()
			timer := time.NewTimer(directIngestGroupCoalesceWindow)
			select {
			case <-wakeup:
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
			case <-timer.C:
			}
			g.mu.Lock()
			if g.wakeup == wakeup {
				g.wakeup = nil
			}
		}
		take := min(len(g.waiters), directIngestGroupMaxBatch)
		batch := make([]*directIngestWaiter, take)
		copy(batch, g.waiters[:take])
		remaining := copy(g.waiters, g.waiters[take:])
		for i := remaining; i < len(g.waiters); i++ {
			g.waiters[i] = nil
		}
		g.waiters = g.waiters[:remaining]
		g.lastBatchSize = len(batch)
		g.mu.Unlock()

		// If any request in this batch could collide with an in-flight batch's
		// idempotency or batch key, wait for the previous batch's receipts to
		// become visible before starting loadIngestRecord.
		if prevMetaDone != nil && directIngestBatchCollides(batch, prevMetaKeys) {
			<-prevMetaDone
			prevMetaDone = nil
			prevMetaKeys = nil
		}

		unlocked, metaDone := s.startDirectIngestGroupBatch(tenantID, batch, prevMetaDone)
		<-unlocked
		if prevMetaDone != nil {
			<-prevMetaDone
		}
		prevMetaDone = metaDone
		prevMetaKeys = directIngestWaiterKeys(batch)
	}
}

func directIngestWaiterKeys(batch []*directIngestWaiter) map[string]struct{} {
	keys := make(map[string]struct{}, len(batch)*2)
	for _, w := range batch {
		prefix := w.request.Source + "\x00" + w.request.CollectorID + "\x00"
		if w.request.BatchID != "" {
			keys[prefix+"b\x00"+w.request.BatchID] = struct{}{}
		}
		if w.request.IdempotencyKey != "" {
			keys[prefix+"i\x00"+w.request.IdempotencyKey] = struct{}{}
		}
	}
	return keys
}

func directIngestBatchCollides(batch []*directIngestWaiter, prevKeys map[string]struct{}) bool {
	if len(prevKeys) == 0 {
		return false
	}
	for _, w := range batch {
		prefix := w.request.Source + "\x00" + w.request.CollectorID + "\x00"
		if w.request.BatchID != "" {
			if _, ok := prevKeys[prefix+"b\x00"+w.request.BatchID]; ok {
				return true
			}
		}
		if w.request.IdempotencyKey != "" {
			if _, ok := prevKeys[prefix+"i\x00"+w.request.IdempotencyKey]; ok {
				return true
			}
		}
	}
	return false
}

func (s *TenantStore) startDirectIngestGroupBatch(tenantID string, batch []*directIngestWaiter, prevMetaDone <-chan struct{}) (<-chan struct{}, chan struct{}) {
	unlocked := make(chan struct{})
	metaDone := make(chan struct{})
	var unlockedOnce sync.Once
	var metaOnce sync.Once
	signalUnlocked := func() {
		unlockedOnce.Do(func() { close(unlocked) })
	}
	signalMetaDone := func() {
		metaOnce.Do(func() { close(metaDone) })
	}

	go func() {
		defer func() {
			signalUnlocked()
			signalMetaDone()
		}()
		active := batch[:0]
		for _, w := range batch {
			if err := w.ctx.Err(); err != nil {
				w.done <- directIngestOutcome{err: err}
				continue
			}
			active = append(active, w)
		}
		if len(active) == 0 {
			return
		}

		// Build a batch context that outlives any single caller's cancellation
		// while honoring the latest caller deadline among active waiters.
		baseCtx := context.WithoutCancel(active[0].ctx)
		var latestDeadline time.Time
		hasDeadline := false
		for _, w := range active {
			if d, ok := w.ctx.Deadline(); ok {
				if !hasDeadline || d.After(latestDeadline) {
					latestDeadline = d
					hasDeadline = true
				}
			}
		}
		batchCtx := baseCtx
		var cancel context.CancelFunc
		if hasDeadline {
			batchCtx, cancel = context.WithDeadline(baseCtx, latestDeadline)
			defer cancel()
		}

		entries := make([]IngestBatchEntry, len(active))
		now := mutationTime(batchCtx)
		for i, w := range active {
			entries[i] = IngestBatchEntry{
				Request:    w.request,
				AcceptedAt: now,
			}
		}
		pipeline := &directBatchPipeline{
			onUnlocked: signalUnlocked,
			waitPrevMeta: func() {
				if prevMetaDone != nil {
					<-prevMetaDone
				}
			},
		}
		results, err := s.ingestDurableBatchWithPipeline(batchCtx, tenantID, entries, IngestBatchHooks{}, true, false, pipeline)
		signalUnlocked()
		signalMetaDone()
		if err != nil {
			if pressure := s.objectStoreBackpressureError(err); pressure != nil {
				err = pressure
			}
			for i, w := range active {
				var res IngestResult
				if i < len(results) {
					res = results[i]
				}
				w.done <- directIngestOutcome{result: res, err: err}
			}
			return
		}
		for i, w := range active {
			w.done <- directIngestOutcome{result: results[i]}
		}
	}()
	return unlocked, metaDone
}

func (s *TenantStore) maybeScheduleProactiveLocalCompaction(ctx context.Context, tenantID string, manifest Manifest) {
	if IsReplicatedContext(ctx) || s.ReplicationMode || s.Backpressure == nil || !s.hasStandardLocalObjectChain() {
		return
	}
	cfg := s.Backpressure.Config()
	if cfg.MaxCommitTail <= 0 {
		return
	}
	threshold := max(200, cfg.MaxCommitTail*4/5)
	if manifestCommitTailLength(manifest) < threshold {
		return
	}
	s.indexUpdateMu.Lock()
	inMaintenance := s.localIndexMaintenance[tenantID] > 0
	s.indexUpdateMu.Unlock()
	if inMaintenance {
		return
	}
	s.taskMu.Lock()
	if s.taskClosing {
		s.taskMu.Unlock()
		return
	}
	s.proactiveCompactMu.Lock()
	if s.proactiveCompactActive[tenantID] {
		s.proactiveCompactMu.Unlock()
		s.taskMu.Unlock()
		return
	}
	if s.proactiveCompactActive == nil {
		s.proactiveCompactActive = make(map[string]bool)
	}
	s.proactiveCompactActive[tenantID] = true
	s.proactiveCompactMu.Unlock()
	s.taskWorkers.Add(1)
	s.taskMu.Unlock()

	go func() {
		defer s.taskWorkers.Done()
		defer func() {
			s.proactiveCompactMu.Lock()
			delete(s.proactiveCompactActive, tenantID)
			s.proactiveCompactMu.Unlock()
		}()
		_, _ = s.Compact(s.backgroundCtx, tenantID)
	}()
}
