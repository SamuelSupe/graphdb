package storage

import (
	"context"
	"errors"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/admission"
)

const (
	maxPendingIndexChanges     = 8192
	maxBackgroundIndexUpdates  = 8
	maxDeferredWALTargets      = 8
	maxBackgroundIndexAttempts = 3
)

// Coalesce the last queued batch in publication order. Each worker retains a
// read view through index publication.
func (s *TenantStore) enqueueLocalIngestIndexUpdate(ctx context.Context, tenantID string, work *commitIndexUpdate, deferOversized bool) bool {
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
	// Fast-path: if no index catalog exists and no online index maintenance or
	// predecessor update is active for this tenant, skip spawning a throwaway
	// background worker and holding a transient ReadView that can stall GC.
	s.indexUpdateMu.Lock()
	idleForIndex := s.localIndexMaintenance[tenantID] == 0 && s.indexUpdateTails[tenantID] == nil
	s.indexUpdateMu.Unlock()
	if idleForIndex {
		if _, err := s.getIndexCatalogVersionForWrite(ctx, tenantID); errors.Is(err, ErrNotFound) {
			s.indexUpdateMu.Lock()
			stillIdle := s.localIndexMaintenance[tenantID] == 0 && s.indexUpdateTails[tenantID] == nil
			s.indexUpdateMu.Unlock()
			if stillIdle {
				return true
			}
		}
	}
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
	bytes := pendingIndexBytes(work.before, work.after)
	oversized := deferOversized && bytes > s.backgroundIndexByteLimit()
	s.indexUpdateMu.Lock()
	maintenance := s.localIndexMaintenance[tenantID] > 0
	deferredTail := deferOversized && s.indexDeferredTails[tenantID] != nil
	// Keep a manifest and changed keys while waiting for either the
	// previous build or a known WAL backlog. Neither needs a graph yet.
	walQueued := work.walTarget && (s.indexUpdateTails[tenantID] != nil || work.walDrain != nil)
	deferred := maintenance || oversized || deferredTail || walQueued
	if pending := s.pendingIngestIndexes[tenantID]; pending != nil && pending.fence == work.fence && s.indexUpdateTails[tenantID] == pending.done {
		walPair := pending.walTarget && work.walTarget
		if pending.deferred && (deferred || pending.maintenanceDone != nil) && (!walPair || pending.version == work.baseVersion) {
			started := time.Now()
			overflow := s.mergeDeferredIndexUpdate(pending, work)
			if overflow && walPair {
				// The changed-key budget is exhausted. Keep the one queued
				// target and rebuild its final version, never a partial delta.
				pending.baseVersion = -1
				s.mergeDeferredIndexUpdate(pending, work)
				defer s.recordMaintenance("index_deferred_overflow", started)
			}
			if !overflow || walPair {
				pending.coalesced += work.coalesced + 1
				pending.walTarget = walPair
				s.signalIndexBatch(pending)
				s.indexUpdateMu.Unlock()
				release()
				return true
			}
			// Seal the prefix even if the next job needs a foreground slot.
			delete(s.pendingIngestIndexes, tenantID)
			deferred = true
			defer s.recordMaintenance("index_deferred_overflow", started)
		}
		if !deferred && s.indexUnreservedTails[tenantID] == nil && pending.reservation != nil && canMergePendingIndexUpdate(pending, work) &&
			pending.reservation.resize(pendingIndexBytes(pending.before, work.after)) {
			mergePendingIndexUpdate(pending, work)
			s.signalIndexBatch(pending)
			s.indexUpdateMu.Unlock()
			release()
			return true
		}
	}
	// A bounded overflow lane holds only WAL targets, never complete graphs.
	// Deferred workers join the same build admission queue after their predecessor;
	// they cannot pin memory that an earlier update needs to make progress.
	atCapacity := s.activeIngestIndexUpdates >= maxBackgroundIndexUpdates
	canDefer := deferOversized && work.manifest.Version > 0 && work.manifest.Version == work.version
	if atCapacity && (!work.walTarget || s.activeIngestIndexUpdates >= maxBackgroundIndexUpdates+maxDeferredWALTargets) {
		s.indexUpdateMu.Unlock()
		release()
		return false
	}
	if !deferred {
		if !atCapacity && s.indexUnreservedTails[tenantID] == nil {
			work.reservation = s.reserveIndexMemory(bytes)
		}
		deferred = work.reservation == nil
		if deferred && !canDefer {
			s.indexUpdateMu.Unlock()
			release()
			return false
		}
	}
	if deferred {
		// Retain only the delta until the predecessor and build budget are ready.
		next := commitIndexUpdate{
			baseVersion: work.baseVersion, version: work.baseVersion, fence: work.fence,
			walTarget: work.walTarget, walDrain: work.walDrain, deferred: true, background: true,
		}
		overflow := s.mergeDeferredIndexUpdate(&next, work)
		if overflow && !maintenance && !work.walTarget {
			// The original update can still apply a single large batch incrementally.
			s.indexUpdateMu.Unlock()
			release()
			return false
		}
		if overflow {
			// Preserve online maintenance progress when even one publication
			// cannot fit the delta budget.
			next.baseVersion = -1
			s.mergeDeferredIndexUpdate(&next, work)
		}
		*work = next
		if completion := s.localMaintenanceWait[tenantID]; completion != nil {
			work.maintenanceDone = completion.done
		}
	}
	s.activeIngestIndexUpdates++
	work.done = make(chan struct{})
	work.waitFor = s.indexUpdateTails[tenantID]
	// A predecessor already occupies the publication lane. Allow one more
	// bounded merge window, counting time spent waiting for that predecessor.
	// Idle writes, bulk drains and maintenance never wait for this timer.
	if s.s3IndexOptimizations && work.waitFor != nil && work.walDrain == nil && !maintenance && s.canWaitForIndexBatch(work) {
		work.mergeDeadline = time.Now().Add(450 * time.Millisecond)
		work.mergeReady = make(chan struct{}, 1)
	}
	s.indexUpdateTails[tenantID] = work.done
	if work.deferred {
		s.indexUnreservedTails[tenantID] = work.done
		if s.indexDeferredTails == nil {
			s.indexDeferredTails = make(map[string]chan struct{})
		}
		s.indexDeferredTails[tenantID] = work.done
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
			(admission.IsObjectStorePressureError(indexErr) || errors.Is(indexErr, ErrConflict)); attempt++ {
			started := time.Now()
			if err := retryDelay(ctx, attempt-1); err != nil {
				return
			}
			s.recordMaintenance("index_retry", started)
			_, indexErr = s.rebuildIndexes(runCtx, tenantID, false)
		}
	}()
	return true
}

// Called with indexUpdateMu held. Start building with headroom for writes
// during upload, before the reader's bounded commit overlay is exhausted.
func (s *TenantStore) canWaitForIndexBatch(work *commitIndexUpdate) bool {
	if work.rebuild || work.baseVersion < 0 || work.version-work.baseVersion >= int64(s.indexDeltaOverlayMaxLag()/2) {
		return false
	}
	changes := len(work.deferredEntities) + len(work.deferredEdges) + len(work.report.AffectedEntityIDs) + len(work.report.AffectedEdgeIDs)
	return changes < 3*defaultIndexDeltaOverlayMaxMutations/4 && work.deferredBytes < s.backgroundIndexByteLimit()/128
}

func (s *TenantStore) signalIndexBatch(work *commitIndexUpdate) {
	if work.mergeReady != nil && !s.canWaitForIndexBatch(work) {
		select {
		case work.mergeReady <- struct{}{}:
		default:
		}
	}
}

func (work *commitIndexUpdate) waitForIndexBatch(ctx context.Context) error {
	if d := time.Until(work.mergeDeadline); d > 0 {
		timer := time.NewTimer(d)
		defer timer.Stop()
		select {
		case <-work.mergeReady:
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func canMergePendingIndexUpdate(pending, next *commitIndexUpdate) bool {
	// Crossing the out-of-core threshold produces a delta with no after graph.
	// It must keep its own queue position instead of replacing the graph of a
	// pending in-memory build.
	return !pending.deferred && !next.deferred && pending.version == next.baseVersion &&
		len(pending.report.AffectedEntityIDs)+len(next.report.AffectedEntityIDs)+
			len(pending.report.AffectedEdgeIDs)+len(next.report.AffectedEdgeIDs) <= maxPendingIndexChanges
}

func mergePendingIndexUpdate(pending, next *commitIndexUpdate) {
	pending.coalesced += next.coalesced + 1
	pending.walTarget = pending.walTarget && next.walTarget
	pending.after = next.after
	pending.manifest = next.manifest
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
func (s *TenantStore) beginLocalIndexMaintenance(_ context.Context, tenantID string) func() {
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
	catalogVersion, catalogErr := s.getIndexCatalogVersionForWrite(ctx, tenant)
	s.indexUpdateMu.Lock()
	if catalogErr != nil || catalogVersion >= work.version || (!work.rebuild && !canIncrementIndexes(work.mutations)) {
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
