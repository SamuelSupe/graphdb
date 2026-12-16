package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/ingest"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type commitIndexUpdate struct {
	walDrain           <-chan struct{}
	mergeDeadline      time.Time
	mergeReady         chan struct{}
	walTarget          bool
	maintenanceDone    <-chan struct{}
	before             *graph.Graph
	after              *graph.Graph
	ephemeralAfter     *graph.Graph
	mutations          graph.Mutations
	report             graph.ApplyReport
	version            int64
	baseVersion        int64
	reservation        *maintenanceReservation
	background         bool
	rebuild            bool
	onlineRebuild      bool
	deferred           bool
	deferredEntities   map[string]graph.Entity
	deferredEdges      map[string]graph.Edge
	deferredBytes      int64
	deferredGraphBytes int64
	manifest           Manifest
	fence              writerFenceRef
	waitFor            <-chan struct{}
	done               chan struct{}
	joined             *commitIndexUpdate
	coalesced          int
	err                error
}

func (work *commitIndexUpdate) retainIndexInputs() {
	m := work.mutations
	work.mutations = graph.Mutations{UpsertCITypes: m.UpsertCITypes, DeleteCITypes: m.DeleteCITypes, UpsertRelationTypes: m.UpsertRelationTypes, DeleteRelationTypes: m.DeleteRelationTypes}
	work.report = graph.ApplyReport{AffectedEntityIDs: work.report.AffectedEntityIDs, AffectedEdgeIDs: work.report.AffectedEdgeIDs}
}

type orderedIndexUpdateKey struct{}
type explicitOnlineRebuildKey struct{}

func (s *TenantStore) enqueueCommitIndexUpdate(ctx context.Context, tenantID string, work *commitIndexUpdate) {
	if work == nil {
		return
	}
	work.retainIndexInputs()
	work.done = make(chan struct{})
	bound, local := s.writerFenceFromContext(ctx, tenantID)
	if local {
		work.fence = bound.fence
	}
	s.indexUpdateMu.Lock()
	if pending := s.pendingIngestIndexes[tenantID]; local && !work.rebuild && pending != nil && !pending.onlineRebuild && pending.reservation == nil &&
		s.indexUpdateTails[tenantID] == pending.done && pending.fence == work.fence && canMergePendingIndexUpdate(pending, work) {
		mergePendingIndexUpdate(pending, work)
		// Both callers wait for the merged catalog publication. Drop the later
		// work's graph references instead of retaining every intermediate view.
		*work = commitIndexUpdate{joined: pending}
		s.indexUpdateMu.Unlock()
		return
	}
	work.waitFor = s.indexUpdateTails[tenantID]
	s.indexUpdateTails[tenantID] = work.done
	s.indexUnreservedTails[tenantID] = work.done
	if work.deferred {
		if s.indexDeferredTails == nil {
			s.indexDeferredTails = make(map[string]chan struct{})
		}
		s.indexDeferredTails[tenantID] = work.done
		if work.waitFor != nil || work.maintenanceDone != nil {
			work.ephemeralAfter = nil
		}
	}
	if work.onlineRebuild {
		if s.localIndexMaintenance == nil {
			s.localIndexMaintenance = make(map[string]int)
		}
		s.localIndexMaintenance[tenantID]++
	}
	if local && !work.rebuild {
		if s.pendingIngestIndexes == nil {
			s.pendingIngestIndexes = make(map[string]*commitIndexUpdate)
		}
		s.pendingIngestIndexes[tenantID] = work
	}
	s.indexUpdateMu.Unlock()
}

func (s *TenantStore) runCommitIndexUpdate(ctx context.Context, tenantID string, work *commitIndexUpdate) (indexErr error) {
	if work == nil {
		return nil
	}
	if work.joined != nil {
		select {
		case <-work.joined.done:
			return work.joined.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	defer s.recordMaintenance("index_work", time.Now())
	catalogMissing := false
	defer func() {
		// Cancellation can leave this work open to coalescing until cleanup.
		s.indexUpdateMu.Lock()
		work.before = nil
		work.after = nil
		work.err = indexErr
		work.ephemeralAfter = nil
		if s.pendingIngestIndexes[tenantID] == work {
			delete(s.pendingIngestIndexes, tenantID)
		}
		if work.onlineRebuild {
			s.localIndexMaintenance[tenantID]--
			if s.localIndexMaintenance[tenantID] == 0 {
				delete(s.localIndexMaintenance, tenantID)
			}
		}
		s.indexUpdateMu.Unlock()
		// Cancellation releases inputs immediately, but successors must still
		// wait for the predecessor. The bridge retains only completion channels.
		if previous := work.waitFor; previous != nil {
			select {
			case <-previous:
			default:
				go func(done chan struct{}) {
					<-previous
					s.completeIndexUpdate(tenantID, done)
				}(work.done)
				return
			}
		}
		s.completeIndexUpdate(tenantID, work.done)
		if indexErr == nil && !catalogMissing {
			s.scheduleRangeCompaction(tenantID)
		}
	}()
	if work.waitFor != nil {
		started := time.Now()
		_, waitSpan := startStorageSpan(ctx, "graphdb.storage.commit.index_wait_previous", tenantTraceAttr(tenantID))
		select {
		case <-work.waitFor:
		case <-ctx.Done():
			endStorageSpan(waitSpan, ctx.Err())
			return ctx.Err()
		}
		endStorageSpan(waitSpan, nil)
		s.recordMaintenance("index_wait_previous", started)
	}
	if work.mergeReady != nil {
		if err := work.waitForIndexBatch(ctx); err != nil {
			return err
		}
	}
	s.indexUpdateMu.Lock()
	coalesceAdmission := !work.deferred && work.reservation == nil && s.pendingIngestIndexes[tenantID] == work && ctx.Value(maintenanceBudgetKey{}) != s
	if !work.deferred && !coalesceAdmission && s.pendingIngestIndexes[tenantID] == work {
		delete(s.pendingIngestIndexes, tenantID)
	}
	s.indexUpdateMu.Unlock()
	if work.maintenanceDone != nil {
		select {
		case <-work.maintenanceDone:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if work.reservation != nil {
		var err error
		ctx, err = work.reservation.activate(ctx)
		if err != nil {
			return err
		}
	}
	if coalesceAdmission {
		admitCtx, admitSpan := startStorageSpan(ctx, "graphdb.storage.commit.index_resource_wait", tenantTraceAttr(tenantID))
		buildCtx, release, err := s.admitCoalescingIndexUpdate(admitCtx, tenantID, work)
		endStorageSpan(admitSpan, err)
		if err != nil {
			return err
		}
		defer release()
		ctx = trace.ContextWithSpan(buildCtx, trace.SpanFromContext(ctx))
	}
	if work.deferred {
		// Keep this target mergeable while durable successors drain, before
		// taking build capacity or loading the graph. Bound the delay even
		// when the tenant never goes idle or a terminal record must retry.
		if work.walDrain != nil {
			started := time.Now()
			timer := time.NewTimer(750 * time.Millisecond)
			select {
			case <-work.walDrain:
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			}
			timer.Stop()
			s.recordMaintenance("index_wal_drain", started)
		}
		// The predecessor or online maintenance may have created the tenant's
		// first catalog. Check after both waits, before reserving build memory
		// or replaying the manifest of a cold or oversized graph.
		catalogVersion, err := s.getIndexCatalogVersionForWrite(ctx, tenantID)
		if errors.Is(err, ErrNotFound) {
			catalogMissing = true
			return ctx.Err()
		}
		if err != nil {
			return err
		}
		for {
			buildCtx := context.WithValue(ctx, maintenanceBudgetKey{}, (*TenantStore)(nil))
			s.indexUpdateMu.Lock()
			if catalogVersion >= work.version {
				// Freeze the covered target before letting a newer WAL update join.
				if s.pendingIngestIndexes[tenantID] == work {
					delete(s.pendingIngestIndexes, tenantID)
				}
				s.indexUpdateMu.Unlock()
				return ctx.Err()
			}
			estimatedBytes := addWriteCacheBytes(work.deferredGraphBytes, work.deferredBytes)
			s.indexUpdateMu.Unlock()
			buildCtx, releaseMemory, err := s.admitMaintenance(buildCtx, estimatedBytes)
			if err != nil {
				return err
			}
			unlock, err := s.lockTenantForeground(buildCtx, tenantID)
			if err != nil {
				releaseMemory()
				return err
			}
			s.indexUpdateMu.Lock()
			actualBytes := addWriteCacheBytes(work.deferredGraphBytes, work.deferredBytes)
			limit := s.backgroundIndexByteLimit()
			// Demand can grow during admission. Release an undersized reservation
			// before retrying; growing it in place can deadlock concurrent builds.
			// Keep coalescing without retaining a graph until its budget fits.
			if min(actualBytes, limit) > min(estimatedBytes, limit) {
				work.ephemeralAfter = nil
				s.indexUpdateMu.Unlock()
				unlock()
				releaseMemory()
				continue
			}
			if s.pendingIngestIndexes[tenantID] == work {
				delete(s.pendingIngestIndexes, tenantID)
			}
			ephemeralAfter := work.ephemeralAfter
			work.ephemeralAfter = nil
			targetVersion := work.version
			s.indexUpdateMu.Unlock()
			cached, ok := s.getWriteCache(tenantID)
			unlock()
			defer releaseMemory()
			if ok && sameManifestReadSet(cached.Manifest, work.manifest) {
				work.after = cached.Graph
			} else if ephemeralAfter != nil && ephemeralAfter.Version == targetVersion {
				work.after = ephemeralAfter
			} else {
				// The read view pins the immutable snapshot and commits even if
				// newer publications or compaction have replaced the tenant head.
				started := time.Now()
				loaded, err := s.loadManifestGraph(buildCtx, tenantID, work.manifest, ObjectMeta{})
				s.recordMaintenance("index_deferred_load", started)
				if err != nil {
					return err
				}
				work.after = loaded.Graph
			}
			ctx = buildCtx
			break
		}
		work.prepareDeferredIndexBase(catalogVersion)
	}
	indexCtx, indexSpan := startStorageSpan(ctx, "graphdb.storage.commit.update_indexes",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.commit.version", work.version),
		attribute.Int("graphdb.commit.affected_entities", len(work.report.AffectedEntityIDs)),
		attribute.Int("graphdb.index_update.coalesced_updates", work.coalesced),
		attribute.Bool("graphdb.commit.outside_tenant_lock", true),
	)
	if s.writerFenceBound(ctx, tenantID) {
		indexCtx = s.withBuildOpts(indexCtx, func(opts *IndexBuildOpts) {
			opts.OrderedCatchup = true
		})
	}
	if work.onlineRebuild {
		indexCtx = s.withBuildOpts(indexCtx, func(opts *IndexBuildOpts) {
			opts.ExplicitOnlineRebuild = true
		})
	}
	indexErr = s.updateIndexesAfterCommit(
		indexCtx,
		tenantID,
		work.before,
		work.after,
		work.mutations,
		work.report,
		work.baseVersion,
		work.version,
		work.rebuild,
		work.waitFor != nil || work.background,
	)
	endStorageSpan(indexSpan, indexErr)
	return indexErr
}

func (s *TenantStore) completeIndexUpdate(tenantID string, done chan struct{}) {
	s.indexUpdateMu.Lock()
	defer s.indexUpdateMu.Unlock()
	if s.indexUnreservedTails[tenantID] == done {
		delete(s.indexUnreservedTails, tenantID)
	}
	if s.indexDeferredTails[tenantID] == done {
		delete(s.indexDeferredTails, tenantID)
	}
	if s.indexUpdateTails[tenantID] == done {
		delete(s.indexUpdateTails, tenantID)
	}
	close(done)
}

func (s *TenantStore) finishCommitIndexUpdate(ctx context.Context, tenantID string, work *commitIndexUpdate, result *CommitResult) {
	indexErr := s.runCommitIndexUpdate(ctx, tenantID, work)
	if indexErr != nil && result != nil {
		result.IndexWarnings = append(result.IndexWarnings, "incremental index update failed: "+indexErr.Error())
	}
}

func (s *TenantStore) CommitWithReport(ctx context.Context, tenantID string, mutations graph.Mutations, opts CommitOptions) (result CommitResult, err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.commit", append([]attribute.KeyValue{
		tenantTraceAttr(tenantID),
	}, append(commitOptionTraceAttrs(opts), mutationTraceAttrs(mutations)...)...)...)
	defer func() {
		span.SetAttributes(
			attribute.Int64("graphdb.commit.version", result.Version),
			attribute.Int64("graphdb.commit.readable_version", result.ReadableVersion),
			attribute.Bool("graphdb.commit.skipped", result.Skipped),
			attribute.Bool("graphdb.commit.idempotent_replay", result.IdempotentReplay),
			attribute.Int("graphdb.commit.index_warnings", len(result.IndexWarnings)),
		)
		endStorageSpan(span, err)
	}()
	if err := ValidateTenantID(tenantID); err != nil {
		return CommitResult{}, err
	}
	span.SetAttributes(attribute.Bool("graphdb.commit.ingest_barrier_enabled", s.ingestBarrier != nil))
	resumeIngest := func() {}
	if s.ingestBarrier != nil {
		barrierCtx, barrierSpan := startStorageSpan(ctx, "graphdb.storage.commit.ingest_barrier", tenantTraceAttr(tenantID))
		resume, barrierErr := s.pauseLocalIngest(barrierCtx, tenantID)
		endStorageSpan(barrierSpan, barrierErr)
		if barrierErr != nil {
			return CommitResult{}, barrierErr
		}
		resumeIngest = sync.OnceFunc(resume)
		defer resumeIngest()
	}

	ensureCtx, ensureSpan := startStorageSpan(ctx, "graphdb.storage.commit.ensure_tenant_writable", tenantTraceAttr(tenantID))
	err = s.EnsureTenantWritable(ensureCtx, tenantID)
	endStorageSpan(ensureSpan, err)
	if err != nil {
		if pressure := s.objectStoreBackpressureError(err); pressure != nil {
			return CommitResult{}, pressure
		}
		return CommitResult{}, err
	}
	request := directCommitRequest(mutations, opts)
	preflightCtx, preflightSpan := startStorageSpan(ctx, "graphdb.storage.commit.preflight",
		tenantTraceAttr(tenantID),
		attribute.Bool("graphdb.commit.write_backpressure_reused", opts.WriteBackpressureChecked),
	)
	if !opts.WriteBackpressureChecked {
		checkCtx, checkSpan := startStorageSpan(preflightCtx, "graphdb.storage.commit.check_backpressure", tenantTraceAttr(tenantID))
		err = s.CheckWriteBackpressure(checkCtx, tenantID)
		endStorageSpan(checkSpan, err)
		if err != nil {
			endStorageSpan(preflightSpan, err)
			return CommitResult{}, err
		}
	}
	endStorageSpan(preflightSpan, nil)

	result, reservation, err := s.commitWithinTenantLock(ctx, tenantID, mutations, opts, request, resumeIngest)
	resumeIngest()
	if err != nil {
		return CommitResult{}, err
	}
	finished := mutationTime(ctx)
	completeCtx, completeSpan := startStorageSpan(ctx, "graphdb.storage.commit.complete_idempotency_record",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.commit.version", result.Version),
		attribute.Bool("graphdb.commit.outside_tenant_lock", true),
	)
	err = s.completeDirectCommit(completeCtx, reservation, result, finished)
	endStorageSpan(completeSpan, err)
	// The write cache and deferred index work retain the published slices.
	result.Manifest = cloneManifest(result.Manifest)
	if err != nil {
		return result, fmt.Errorf("complete commit idempotency record: %w", err)
	}
	return result, nil
}

func (s *TenantStore) commitWithinTenantLock(ctx context.Context, tenantID string, mutations graph.Mutations, opts CommitOptions, request DirectCommitRequest, resumeIngest func()) (result CommitResult, reservation *directCommitReservation, err error) {
	ctx, releaseView, err := s.ReadViewContext(ctx, tenantID)
	if err != nil {
		return CommitResult{}, nil, err
	}
	defer releaseView()
	_, lockSpan := startStorageSpan(ctx, "graphdb.storage.commit.lock_tenant", tenantTraceAttr(tenantID))
	lockStarted := time.Now()
	unlock, err := s.lockTenantForeground(ctx, tenantID)
	lockSpan.SetAttributes(
		attribute.Int64("graphdb.commit.lock_wait_ms", time.Since(lockStarted).Milliseconds()),
		attribute.Bool("graphdb.commit.lock_acquired", err == nil),
		attribute.String("graphdb.commit.lock_priority", "foreground"),
	)
	endStorageSpan(lockSpan, err)
	if err != nil {
		return CommitResult{}, nil, err
	}
	// New WAL requests can be admitted now: their preparation must acquire
	// this same tenant lock after the direct publication.
	resumeIngest()
	criticalCtx, criticalSpan := startStorageSpan(ctx, "graphdb.storage.commit.critical_section", tenantTraceAttr(tenantID))
	criticalStarted := time.Now()
	criticalReleased := false
	releaseCritical := func() {
		if criticalReleased {
			return
		}
		criticalReleased = true
		unlock()
		criticalSpan.SetAttributes(
			attribute.Int64("graphdb.commit.lock_held_ms", time.Since(criticalStarted).Milliseconds()),
			attribute.Int64("graphdb.commit.version", result.Version),
		)
		endStorageSpan(criticalSpan, err)
	}
	defer func() {
		releaseCritical()
	}()

	leaseCtx, leaseSpan := startStorageSpan(criticalCtx, "graphdb.storage.commit.acquire_writer_lease", tenantTraceAttr(tenantID))
	err = s.acquireWriterLease(leaseCtx, tenantID)
	endStorageSpan(leaseSpan, err)
	if err != nil {
		if pressure := s.objectStoreBackpressureError(err); pressure != nil {
			return CommitResult{}, nil, pressure
		}
		return CommitResult{}, nil, err
	}
	criticalCtx, err = s.bindCurrentWriterFence(criticalCtx, tenantID)
	if err != nil {
		return CommitResult{}, nil, err
	}
	revalidateCtx, revalidateSpan := startStorageSpan(criticalCtx, "graphdb.storage.commit.revalidate_tenant_writable", tenantTraceAttr(tenantID))
	err = s.EnsureTenantWritable(revalidateCtx, tenantID)
	endStorageSpan(revalidateSpan, err)
	if err != nil {
		return CommitResult{}, nil, err
	}
	registryCtx, registrySpan := startStorageSpan(criticalCtx, "graphdb.storage.commit.add_tenant_registry", tenantTraceAttr(tenantID))
	err = s.addTenantToRegistry(registryCtx, tenantID)
	endStorageSpan(registrySpan, err)
	if err != nil {
		if pressure := s.objectStoreBackpressureError(err); pressure != nil {
			return CommitResult{}, nil, pressure
		}
		return CommitResult{}, nil, err
	}
	started := mutationTime(ctx)
	idemCtx, idemSpan := startStorageSpan(criticalCtx, "graphdb.storage.commit.reserve_idempotency_record", tenantTraceAttr(tenantID), attribute.Bool("graphdb.commit.idempotency_key_present", request.IdempotencyKey != ""))
	reservation, replay, err := s.beginDirectCommit(idemCtx, tenantID, request, started)
	idemSpan.SetAttributes(attribute.Bool("graphdb.commit.idempotency_replay_found", replay != nil))
	endStorageSpan(idemSpan, err)
	if err != nil {
		if pressure := s.objectStoreBackpressureError(err); pressure != nil {
			return CommitResult{}, nil, pressure
		}
		return CommitResult{}, nil, err
	}
	if replay != nil {
		return *replay, nil, nil
	}
	opts.directCommit = reservation

	retryCtx, retrySpan := startStorageSpan(criticalCtx, "graphdb.storage.commit.retry_loop", tenantTraceAttr(tenantID))
	result, err = s.commitWithRetryLocked(retryCtx, tenantID, mutations, opts)
	endStorageSpan(retrySpan, err)
	if err != nil {
		return CommitResult{}, reservation, err
	}
	indexWork := result.indexUpdate
	result.indexUpdate = nil
	s.enqueueCommitIndexUpdate(criticalCtx, tenantID, indexWork)
	unpinLease := s.pinWriterLease(tenantID)
	defer unpinLease()
	releaseCritical()
	if opts.AfterPublication != nil {
		opts.AfterPublication()
	}
	s.finishCommitIndexUpdate(criticalCtx, tenantID, indexWork, &result)
	return result, reservation, nil
}

func (s *TenantStore) commitWithRetryLocked(ctx context.Context, tenantID string, mutations graph.Mutations, opts CommitOptions) (result CommitResult, err error) {
	attempts := s.MaxRetries

	if attempts < 1 {
		attempts = 1
	}
	span := trace.SpanFromContext(ctx)
	span.SetAttributes(attribute.Int("graphdb.commit.max_attempts", attempts))
	var last error
	for attempt := 0; attempt < attempts; attempt++ {
		attemptCtx, attemptSpan := startStorageSpan(ctx, "graphdb.storage.commit.attempt",
			tenantTraceAttr(tenantID),
			attribute.Int("graphdb.commit.attempt", attempt+1),
			attribute.Int("graphdb.commit.max_attempts", attempts),
		)
		result, err = s.commitOnceLocked(attemptCtx, tenantID, mutations, opts)
		attemptSpan.SetAttributes(
			attribute.Int64("graphdb.commit.version", result.Version),
			attribute.Bool("graphdb.commit.skipped", result.Skipped),
		)
		endStorageSpan(attemptSpan, err)
		if err == nil {
			return result, nil
		}
		last = err
		if !errors.Is(err, ErrConflict) {
			return CommitResult{}, err
		}

		s.deleteWriteCache(tenantID)

		if attempt+1 >= attempts {
			break
		}
		var delayErr error

		delayErr = retryDelay(ctx, attempt)

		if delayErr != nil {
			return CommitResult{}, delayErr
		}

		leaseCtx, leaseSpan := startStorageSpan(ctx, "graphdb.storage.commit.reacquire_writer_lease",
			tenantTraceAttr(tenantID),
			attribute.Int("graphdb.commit.attempt", attempt+1),
		)
		err = s.acquireWriterLease(leaseCtx, tenantID)
		endStorageSpan(leaseSpan, err)
		if err != nil {
			if pressure := s.objectStoreBackpressureError(err); pressure != nil {
				return CommitResult{}, pressure
			}
			return CommitResult{}, err
		}
	}

	return CommitResult{}, last
}

func (s *TenantStore) commitOnceLocked(ctx context.Context, tenantID string, mutations graph.Mutations, opts CommitOptions) (result CommitResult, err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.commit.once", append([]attribute.KeyValue{
		tenantTraceAttr(tenantID),
	}, append(commitOptionTraceAttrs(opts), mutationTraceAttrs(mutations)...)...)...)

	defer func() {
		span.SetAttributes(
			attribute.Int64("graphdb.commit.version", result.Version),
			attribute.Bool("graphdb.commit.skipped", result.Skipped),
			attribute.Int("graphdb.commit.index_warnings", len(result.IndexWarnings)),
		)
		endStorageSpan(span, err)
	}()
	var loaded loadedGraph
	if opts.ExpectedVersion != nil {
		manifest, meta, manifestErr := s.getManifest(ctx, tenantID)
		if manifestErr != nil {
			return CommitResult{}, manifestErr
		}
		if *opts.ExpectedVersion != manifest.Version {
			return CommitResult{}, fmt.Errorf("%w: expected version %d, current version %d", ErrVersionConflict, *opts.ExpectedVersion, manifest.Version)
		}
		loaded, err = s.loadForExpectedVersionLocked(ctx, tenantID, *opts.ExpectedVersion, manifest, meta)
	} else {
		loaded, err = s.loadForWriteLocked(ctx, tenantID)
	}
	if err != nil {
		return CommitResult{}, err
	}
	if err := ingest.EvaluateIngestPreconditions(loaded.Graph, opts.ingestPreconditions, opts.ingestAcceptedAt); err != nil {
		return CommitResult{}, err
	}

	var policyReport graph.ApplyReport
	policyCtx, policySpan := startStorageSpan(ctx, "graphdb.storage.commit.resolve_source_policy", tenantTraceAttr(tenantID))
	mutations, policyReport, err = s.resolveSourcePolicyWithGraph(policyCtx, tenantID, mutations, loaded.Graph)
	policySpan.SetAttributes(attribute.Int("graphdb.commit.policy_suppressed", len(policyReport.Suppressed)))
	endStorageSpan(policySpan, err)
	if err != nil {
		return CommitResult{}, err
	}
	mutations, relationSchemas, relationSchemaMeta, err := s.prepareRelationSchemaMutations(ctx, tenantID, mutations)
	if err != nil {
		return CommitResult{}, err
	}
	manifest := loaded.Manifest
	span.SetAttributes(manifestTraceAttrs("graphdb.loaded_manifest", manifest)...)
	version, err := nextGraphVersion(manifest.Version)
	if err != nil {
		return CommitResult{}, err
	}
	commitID, err := mutationID(ctx, "tenant_commit")
	if err != nil {
		return CommitResult{}, err
	}
	commit := graph.Commit{
		LayoutVersion:    CurrentObjectLayoutVersion,
		IdentityEncoding: commitIdentityEncoding(ctx),
		MergeSemantics:   commitMergeSemantics(ctx),
		ID:               commitID,
		TenantID:         tenantID,
		Version:          version,
		CreatedAt:        mutationTime(ctx),
		Mutations:        mutations,
	}
	_, applySpan := startStorageSpan(ctx, "graphdb.storage.commit.apply_mutations",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.commit.version", version),
	)
	identityGraph, err := loaded.Graph.WithCommitIdentity(commit)
	if err != nil {
		endStorageSpan(applySpan, err)
		return CommitResult{}, err
	}
	report, entityNoop, err := identityGraph.PreviewStorageEntityNoop(commit)
	nextGraph := identityGraph
	if err == nil && !entityNoop {
		nextGraph, report, err = identityGraph.ApplyCommitStorageCopyWithOptions(
			commit,
			graph.ApplyOptions{},
		)
	}
	applySpan.SetAttributes(attribute.Bool("graphdb.commit.entity_noop_fast_path", entityNoop))
	if err == nil {
		if relationSchemaCommitCanValidateIncrementally(relationSchemas,
			loaded.Manifest.Version,
		) {
			err = validateRelationSchemaCommit(nextGraph, relationSchemas, report.AffectedEdgeIDs)
		} else {
			err = validateRelationSchemaGraph(nextGraph, relationSchemas)
		}
	}
	if err == nil {
		applySpan.SetAttributes(append(graphTraceAttrs("graphdb.next_graph", nextGraph),
			attribute.Int("graphdb.commit.suppressed", len(report.Suppressed)),
			attribute.Int("graphdb.commit.canonical_entities", len(report.CanonicalEntities)),
			attribute.Int("graphdb.commit.canonical_edges", len(report.CanonicalEdges)),
			attribute.Int("graphdb.commit.affected_entities", len(report.AffectedEntityIDs)),
		)...)
	}
	endStorageSpan(applySpan, err)
	if err != nil {
		return CommitResult{}, fmt.Errorf("%w: %w", ErrInvalidArgument, err)
	}
	report.Suppressed = append(policyReport.Suppressed, report.Suppressed...)
	if opts.rejectSuppressed && len(report.Suppressed) > 0 {
		return CommitResult{}, fmt.Errorf("%w: %d mutation conflicts", ErrIngestAtomicSuppressed, len(report.Suppressed))
	}
	quotaCtx, quotaSpan := startStorageSpan(ctx, "graphdb.storage.commit.check_quota_after_apply", tenantTraceAttr(tenantID))
	err = s.checkQuotaAfterApply(quotaCtx, tenantID, loaded.Graph, nextGraph)
	endStorageSpan(quotaSpan, err)
	if err != nil {
		return CommitResult{}, err
	}

	_, fingerprintSpan := startStorageSpan(ctx, "graphdb.storage.commit.evaluate_content_change", tenantTraceAttr(tenantID))
	fingerprintSpan.SetAttributes(attribute.Bool("graphdb.commit.content_changed", report.Changed))
	endStorageSpan(fingerprintSpan, nil)
	if !report.Changed {
		// Retain only the rebuilt index, never metadata from skipped mutations.
		loaded.Graph = identityGraph
		previousHash := loaded.DataHash
		if previousHash == "" {
			previousHash = manifest.DataHash
		}
		if previousHash == "" || loaded.CacheBytes <= 0 {
			computedHash, logicalBytes, hashErr := loaded.Graph.ContentHashWithLogicalSize()
			if hashErr != nil {
				return CommitResult{}, hashErr
			}
			if previousHash == "" {
				previousHash = computedHash
			}
			loaded.CacheBytes = writeCacheBytesForGraph(loaded.Graph, logicalBytes)
		}
		if previousHash == "" {
			return CommitResult{}, fmt.Errorf("logical graph content hash is empty")
		}
		loaded.DataHash = previousHash
		loaded.Manifest.DataHash = previousHash
		manifest.DataHash = previousHash
		result := CommitResult{
			Manifest:          manifest,
			ReadableVersion:   manifest.Version,
			Skipped:           true,
			DataHash:          previousHash,
			Suppressed:        report.Suppressed,
			CanonicalEntities: report.CanonicalEntities,
			CanonicalEdges:    report.CanonicalEdges,
		}
		if err := s.prepareDirectCommit(ctx, opts.directCommit, result, mutationTime(ctx)); err != nil {
			return CommitResult{}, err
		}

		loaded.Manifest = manifest
		s.setWriteCacheContext(ctx, tenantID, loaded)
		return result, nil
	}
	_, hashSpan := startStorageSpan(ctx, "graphdb.storage.commit.compute_content_hash", tenantTraceAttr(tenantID))
	nextHash, logicalBytes, err := nextGraph.ContentHashWithLogicalSize()
	endStorageSpan(hashSpan, err)
	if err != nil {
		return CommitResult{}, err
	}
	if err := s.persistInitialTenantHead(ctx, tenantID, &loaded); err != nil {
		s.deleteWriteCache(tenantID)
		return CommitResult{}, err
	}
	commit = withResolvedDelta(commit, report)
	commitKey := s.commitKey(tenantID, version, commitID)
	putCommitCtx, putCommitSpan := startStorageSpan(ctx, "graphdb.storage.commit.put_commit_object",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.commit.version", version),
	)
	commitMeta, normalizedCommit, putErr :=
		s.putCommitObjectIfAbsentMetaNormalized(
			putCommitCtx, commitKey, commit,
		)
	err = putErr
	endStorageSpan(putCommitSpan, err)
	if err != nil {
		s.deleteWriteCache(tenantID)
		return CommitResult{}, err
	}
	commitPublished := false
	defer func() {
		if err == nil || commitPublished || !commitMeta.Exists || commitMeta.ETag == "" {
			return
		}
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		current, _, manifestErr := s.getManifest(cleanupCtx, tenantID)
		if manifestErr != nil || current.Version >= commit.Version {
			return
		}
		cleanupErr := s.Objects.DeleteConditional(cleanupCtx, commitKey, PutCondition{IfMatch: commitMeta.ETag})
		if cleanupErr != nil && !errors.Is(cleanupErr, ErrConflict) && !errors.Is(cleanupErr, ErrNotFound) {
			err = errors.Join(err, fmt.Errorf("rollback unpublished commit object %q: %w", commitKey, cleanupErr))
		}
	}()
	manifest.LegacyMergeThrough = loaded.legacyMergeThrough()
	manifest.TenantID = tenantID
	manifest.LayoutVersion = CurrentObjectLayoutVersion
	manifest.Version = version
	manifest.HeadCommitID = commitID
	manifest.CommitKeys = append(append([]string(nil), manifest.CommitKeys...), commitKey)
	manifest.UpdatedAt = commit.CreatedAt
	manifest.DataHash = nextHash
	commitTail := appendCommitTailCache(
		loaded.CommitTail,
		loaded.Manifest.CommitKeys,
		commitSegmentItem{Key: commitKey, Commit: normalizedCommit},
	)
	segmentCtx, segmentSpan := startStorageSpan(ctx, "graphdb.storage.commit.segment_tail",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.commit_tail.length_before", manifestCommitTailLength(manifest)),
		attribute.Int("graphdb.commit_keys.before_segment", len(manifest.CommitKeys)),
	)
	err = s.segmentCommitTailIfNeeded(
		segmentCtx, tenantID, &manifest, &commitTail,
	)
	segmentSpan.SetAttributes(
		attribute.Int("graphdb.commit_tail.length_after", manifestCommitTailLength(manifest)),
		attribute.Int("graphdb.commit_segments.after", len(manifest.CommitSegments)),
		attribute.Int("graphdb.commit_keys.after_segment", len(manifest.CommitKeys)),
	)
	endStorageSpan(segmentSpan, err)
	if err != nil {
		s.deleteWriteCache(tenantID)
		return CommitResult{}, err
	}
	result = CommitResult{
		Manifest:          manifest,
		ReadableVersion:   version,
		ReadAfterCommitID: commitID,
		DataHash:          nextHash,
		Suppressed:        report.Suppressed,
		CanonicalEntities: report.CanonicalEntities,
		CanonicalEdges:    report.CanonicalEdges,
	}
	prepareCtx, prepareSpan := startStorageSpan(ctx, "graphdb.storage.commit.prepare_idempotency_record",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.commit.version", version),
	)
	err = s.prepareDirectCommit(prepareCtx, opts.directCommit, result, mutationTime(ctx))
	endStorageSpan(prepareSpan, err)
	if err != nil {
		s.deleteWriteCache(tenantID)
		return CommitResult{}, err
	}

	putManifestCtx, putManifestSpan := startStorageSpan(ctx, "graphdb.storage.commit.put_manifest",
		append([]attribute.KeyValue{
			tenantTraceAttr(tenantID),
		}, manifestTraceAttrs("graphdb.manifest", manifest)...)...,
	)
	nextCacheBytes := writeCacheBytesForGraphWithCommitTail(nextGraph, logicalBytes, commitTail)
	err = s.publishCommittedGraph(putManifestCtx, tenantID, loaded, loadedGraph{
		Graph: nextGraph, Manifest: manifest, DataHash: nextHash,
		CommitTail: commitTail,
		CacheBytes: nextCacheBytes,
	})
	endStorageSpan(putManifestSpan, err)
	if err != nil {
		return CommitResult{}, err
	}
	commitPublished = true
	if schemaErr := s.advanceRelationSchemaValidation(ctx, tenantID, relationSchemas, relationSchemaMeta, version); schemaErr != nil {
		result.IndexWarnings = append(result.IndexWarnings, "relation schema validation checkpoint update failed: "+schemaErr.Error())
	}

	if s.shouldUseOutOfCoreCommitPath(nextGraph, nextCacheBytes) {
		s.outOfCoreCommits.Add(1)
		s.outOfCoreDeferredIndexUpdates.Add(1)
		result.indexUpdate = s.buildOutOfCoreCommitIndexUpdate(
			loaded.Manifest.Version,
			version,
			loaded.Graph,
			nextGraph,
			mutations,
			report,
			manifest,
			nextCacheBytes,
		)
	} else {
		result.indexUpdate = &commitIndexUpdate{
			baseVersion: loaded.Manifest.Version,
			before:      loaded.Graph,
			after:       nextGraph,
			mutations:   mutations,
			report:      report,
			version:     version,
			manifest:    manifest,
		}
	}

	return result, nil
}
