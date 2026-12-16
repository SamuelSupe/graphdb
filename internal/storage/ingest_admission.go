package storage

import "time"

// Shared by normal acceptance, late acknowledgements and recovery. Count
// durable work until its terminal frame, not just requests in the scheduler.
type walTenantLoad struct {
	pending      int
	lastProgress time.Time
	draining     bool
	idle         chan struct{}
}

// A recovered frame can predate a wall clock rollback. Keep the durable
// timestamp for preconditions and receipts, but start local timers by now.
func (p *ingestPending) localAcceptedAt() time.Time {
	at := p.envelope.AcceptedAt
	if now := time.Now(); at.After(now) {
		return now
	}
	return at
}

func (s *IngestService) trackWALPendingLocked(p *ingestPending) {
	if s.loadByTenant == nil {
		s.loadByTenant = make(map[string]walTenantLoad)
	}
	id := p.envelope.TenantID
	load := s.loadByTenant[id]
	if load.pending == 0 {
		load.lastProgress = p.localAcceptedAt()
	}
	load.pending++
	// Leave headroom for requests already admitted when the window shrinks.
	if load.pending >= min(32, s.config.FlushMaxRequests) {
		load.draining = true
	}
	s.loadByTenant[id] = load
}

func (s *IngestService) trackWALCompletionLocked(id string, now time.Time) {
	load := s.loadByTenant[id]
	if load.pending <= 1 {
		if load.idle != nil {
			close(load.idle)
		}
		delete(s.loadByTenant, id)
		return
	}
	load.pending--
	load.lastProgress = now
	if load.pending <= min(32, s.config.FlushMaxRequests)/2 {
		load.draining = false
	}
	s.loadByTenant[id] = load
}

// Wait only on a burst, with more than one successor. Ordinary trickle
// traffic can overlap a slow publication without needing a delayed build.
func (s *IngestService) walIndexDrain(id string, publishing int) <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	load := s.loadByTenant[id]
	if load.pending < walBurstRequests || load.pending-publishing < 2 {
		return nil
	}
	if load.idle == nil {
		load.idle = make(chan struct{})
		s.loadByTenant[id] = load
	}
	return load.idle
}

// WALUnderPressure only narrows HTTP concurrency. Never block the flush or
// retry path on this signal: those operations must be able to drain the queue.
func (s *IngestService) WALUnderPressure(tenantID string) bool {
	s.mu.RLock()
	load := s.loadByTenant[tenantID]
	limit := s.config.QueueMemoryBytes
	busy := s.walFull || s.pendingBytes >= limit-limit/4 || load.draining
	if b := s.config.queueBudget; b != nil {
		busy = busy || b.used.Load() >= b.limit-b.limit/4
	}
	s.mu.RUnlock()
	if busy || (load.pending > 0 && max(0, time.Since(load.lastProgress))-500*time.Millisecond > s.config.FlushInterval) {
		return true
	}
	store, ok := s.store.(*TenantStore)
	if !ok {
		return false
	}
	store.indexUpdateMu.Lock()
	if target := store.pendingIngestIndexes[tenantID]; target != nil {
		busy = target.baseVersion < 0 || target.version-target.baseVersion >= 3*defaultIndexDeltaOverlayMaxLag
	}
	store.indexUpdateMu.Unlock()
	if busy {
		return true
	}
	if m := store.maintenance; m != nil {
		m.mu.Lock()
		limit := store.backgroundIndexByteLimit()
		busy = m.bytes >= limit-limit/4 || m.queued >= limit-limit/4-m.bytes
		m.mu.Unlock()
	}
	return busy || (store.Backpressure != nil && len(store.Backpressure.Reasons(tenantID)) != 0)
}

func (s *ShardedIngestService) WALUnderPressure(tenantID string) bool {
	return s.shardFor(tenantID).WALUnderPressure(tenantID)
}
