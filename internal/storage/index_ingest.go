package storage

import (
	"context"
	"errors"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

const (
	maxPendingIndexChanges     = 8192
	maxBackgroundIndexUpdates  = 8
	maxBackgroundIndexAttempts = 3
)

// Retain bounded incremental batches in publication order. Coalesce only the
// last queued batch; a full delta starts another batch rather than a rebuild.
// Read views keep every queued version's inputs alive through publication.
func (s *TenantStore) enqueueLocalIngestIndexUpdate(ctx context.Context, tenantID string, work *commitIndexUpdate) bool {
	if IsReplicatedContext(ctx) {
		return false
	}
	s.taskMu.Lock()
	if s.taskClosing {
		s.taskMu.Unlock()
		return false
	}
	s.taskWorkers.Add(1)
	s.taskMu.Unlock()
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(s.backgroundCtx, cancel)
	finish := func() { stop(); cancel(); s.taskWorkers.Done() }
	launched := false
	defer func() {
		if !launched {
			finish()
		}
	}()
	ctx, release, err := s.ReadViewContext(runCtx, tenantID)
	if err != nil {
		return false
	}
	bound, ok := s.writerFenceFromContext(ctx, tenantID)
	if !ok {
		release()
		return false
	}
	work.retainIndexInputs()
	work.fence = bound.fence
	work.background = true
	s.indexUpdateMu.Lock()
	if s.localIndexMaintenance[tenantID] > 0 {
		// Foreground durability does not wait for an online rebuild. Coalesce
		// one deferred catch-up without retaining graphs or reserving memory
		// that the predecessor still needs in order to finish.
		if pending := s.pendingIngestIndexes[tenantID]; pending != nil && pending.onlineRebuild && pending.after == nil && pending.fence == work.fence && s.indexUpdateTails[tenantID] == pending.done {
			s.mergeDeferredIndexUpdate(pending, work)
			s.indexUpdateMu.Unlock()
			release()
			return true
		}
		if s.activeIngestIndexUpdates >= maxBackgroundIndexUpdates {
			s.indexUpdateMu.Unlock()
			release()
			return false
		}
		input := *work
		*work = commitIndexUpdate{baseVersion: input.baseVersion, version: input.baseVersion, onlineRebuild: true, background: true, fence: input.fence}
		s.mergeDeferredIndexUpdate(work, &input)
		s.localIndexMaintenance[tenantID]++
		if maintenance := s.localMaintenanceWait[tenantID]; maintenance != nil {
			work.maintenanceDone = maintenance.done
		}
	} else {
		// Do not reserve memory behind a synchronous predecessor: that predecessor
		// may need the same memory before it can complete and release this work.
		if s.indexUnreservedTails[tenantID] != nil {
			s.indexUpdateMu.Unlock()
			release()
			return false
		}
		if pending := s.pendingIngestIndexes[tenantID]; pending != nil &&
			s.indexUpdateTails[tenantID] == pending.done && pending.version == work.baseVersion && pending.fence == work.fence &&
			len(pending.report.AffectedEntityIDs)+len(work.report.AffectedEntityIDs)+
				len(pending.report.AffectedEdgeIDs)+len(work.report.AffectedEdgeIDs) <= maxPendingIndexChanges &&
			pending.reservation.resize(pendingIndexBytes(pending.before, work.after)) {
			mergePendingIndexUpdate(pending, work)
			s.indexUpdateMu.Unlock()
			release()
			return true
		}
		// Do not wait for capacity while holding the tenant lock: a queued rebuild
		// can need that lock. The caller falls back to finishing after unlocking.
		if s.activeIngestIndexUpdates >= maxBackgroundIndexUpdates {
			s.indexUpdateMu.Unlock()
			release()
			return false
		}
		work.reservation = s.reserveIndexMemory(pendingIndexBytes(work.before, work.after))
		if work.reservation == nil {
			s.indexUpdateMu.Unlock()
			release()
			return false
		}
	}
	s.activeIngestIndexUpdates++
	work.done = make(chan struct{})
	work.waitFor = s.indexUpdateTails[tenantID]
	s.indexUpdateTails[tenantID] = work.done
	if work.onlineRebuild {
		s.indexUnreservedTails[tenantID] = work.done
	}
	if s.pendingIngestIndexes == nil {
		s.pendingIngestIndexes = make(map[string]*commitIndexUpdate)
	}
	s.pendingIngestIndexes[tenantID] = work
	s.indexUpdateMu.Unlock()
	launched = true
	go func() {
		defer finish()
		defer func() {
			s.indexUpdateMu.Lock()
			s.activeIngestIndexUpdates--
			s.indexUpdateMu.Unlock()
		}()
		indexErr := func() error {
			defer release()
			if work.reservation != nil {
				defer work.reservation.release()
			}
			return s.runCommitIndexUpdate(ctx, tenantID, work)
		}()
		work = nil
		// Retry recognized transient failures after releasing the old view,
		// reservation and queue position. Capture a fresh head in publication
		// order; reusing old inputs after GC or restore would be unsafe.
		for attempt := 1; attempt < maxBackgroundIndexAttempts && ctx.Err() == nil &&
			(isObjectStorePressureError(indexErr) || errors.Is(indexErr, ErrConflict)); attempt++ {
			started := time.Now()
			if err := retryDelay(ctx, attempt-1); err != nil {
				return
			}
			s.recordMaintenance("index_retry", started)
			_, indexErr = s.rebuildIndexes(runCtx, tenantID)
		}
	}()
	return true
}

func mergePendingIndexUpdate(pending, next *commitIndexUpdate) {
	pending.coalesced += next.coalesced + 1
	pending.after = next.after
	pending.version = next.version
	if pending.rebuild || next.rebuild || !canIncrementIndexes(pending.mutations) || !canIncrementIndexes(next.mutations) {
		// Schema changes require rebuilding the catalog.
		// An absent index catalog still stays absent.
		rebuildPendingIndexUpdate(pending)
		return
	}
	pending.report.AffectedEntityIDs = uniqueStrings(append(pending.report.AffectedEntityIDs, next.report.AffectedEntityIDs...))
	pending.report.AffectedEdgeIDs = uniqueStrings(append(pending.report.AffectedEdgeIDs, next.report.AffectedEdgeIDs...))
}

// Keep the local tenant's pending tail mergeable until build resources are
// actually available. Previously it was frozen before admission, so waiting
// alone forced an extra intermediate catalog and its changed object files.
// There is no batching timer or delay on an uncontended commit.
func (s *TenantStore) admitCoalescingIndexUpdate(ctx context.Context, tenant string, work *commitIndexUpdate) (context.Context, func(), error) {
	freeze := func() {
		if s.pendingIngestIndexes[tenant] == work {
			delete(s.pendingIngestIndexes, tenant)
		}
	}
	// Preserve the cheap path for tenants without indexes and let the normal
	// update path report catalog read failures. No graph build is needed here.
	catalog, _, catalogErr := s.getIndexCatalogForWriteWithMeta(ctx, tenant)
	s.indexUpdateMu.Lock()
	if catalogErr != nil || catalog.Version >= work.version || (!work.rebuild && !canIncrementIndexes(work.mutations)) {
		freeze()
		s.indexUpdateMu.Unlock()
		return ctx, func() {}, nil
	}
	s.indexUpdateMu.Unlock()
	for {
		s.indexUpdateMu.Lock()
		estimated := pendingIndexBytes(work.before, work.after)
		s.indexUpdateMu.Unlock()
		buildCtx, release, err := s.admitMaintenance(ctx, estimated)
		if err != nil {
			return ctx, nil, err
		}
		s.indexUpdateMu.Lock()
		actual := pendingIndexBytes(work.before, work.after)
		limit := s.backgroundIndexByteLimit()
		if min(actual, limit) > min(estimated, limit) {
			s.indexUpdateMu.Unlock()
			// Release before growing the reservation; otherwise multiple growing
			// tenants could each hold the memory another needs to make progress.
			release()
			continue
		}
		freeze()
		s.indexUpdateMu.Unlock()
		return buildCtx, release, nil
	}
}

func rebuildPendingIndexUpdate(work *commitIndexUpdate) {
	work.rebuild = true
	work.before = nil
	work.mutations = graph.Mutations{}
	work.report = graph.ApplyReport{}
}

func (s *TenantStore) backgroundIndexByteLimit() int64 {
	if s.MaxMaintenanceBytes > 0 {
		return s.MaxMaintenanceBytes
	}
	return defaultMaintenanceBytes
}

func pendingIndexBytes(before, after *graph.Graph) int64 {
	return addWriteCacheBytes(maintenanceGraphBytes(before), maintenanceGraphBytes(after))
}

type localMaintenanceCompletion struct {
	active int
	done   chan struct{}
}

// While immutable maintenance objects are prepared, retain coalesced index
// demand rather than letting foreground WAL completion wait for build memory.
func (s *TenantStore) beginLocalIndexMaintenance(ctx context.Context, tenantID string) func() {
	if s.localFileStore() == nil || s.ReplicationMode || IsReplicatedContext(ctx) {
		return func() {}
	}
	s.indexUpdateMu.Lock()
	if s.localIndexMaintenance == nil {
		s.localIndexMaintenance = make(map[string]int)
	}
	s.localIndexMaintenance[tenantID]++
	if s.localMaintenanceWait == nil {
		s.localMaintenanceWait = make(map[string]*localMaintenanceCompletion)
	}
	completion := s.localMaintenanceWait[tenantID]
	if completion == nil {
		completion = &localMaintenanceCompletion{done: make(chan struct{})}
		s.localMaintenanceWait[tenantID] = completion
	}
	completion.active++
	s.indexUpdateMu.Unlock()
	return func() {
		s.indexUpdateMu.Lock()
		completion.active--
		if completion.active == 0 {
			delete(s.localMaintenanceWait, tenantID)
			close(completion.done)
		}
		s.localIndexMaintenance[tenantID]--
		if s.localIndexMaintenance[tenantID] == 0 {
			delete(s.localIndexMaintenance, tenantID)
		}
		s.indexUpdateMu.Unlock()
	}
}
