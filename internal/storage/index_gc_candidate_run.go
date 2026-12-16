package storage

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

type indexGCDisposition struct {
	candidate     indexGCCandidate
	remove        bool
	readyToDelete bool
	reason        indexGCRetryReason
	barrier       *GCReadViewBarrier
	version       int64
	notBefore     time.Time
}

// RunIndexCandidateGC revalidates a small batch of publication hints without
// enumerating any object prefix. It has no connection to the historical sweep
// cursor, and never alters commit/snapshot retention or replicated GC output.
func (s *TenantStore) RunIndexCandidateGC(ctx context.Context, tenant string, options GCOptions) (report IndexCandidateGCReport, err error) {
	return s.runIndexCandidateGC(ctx, tenant, options, time.Now)
}

// The scheduling clock is separate from the real execution budget so retry
// boundaries can be tested without sleeping or changing a process-wide clock.
func (s *TenantStore) runIndexCandidateGC(ctx context.Context, tenant string, options GCOptions, now func() time.Time) (report IndexCandidateGCReport, err error) {
	report.TenantID = tenant
	if err := ValidateTenantID(tenant); err != nil {
		return report, err
	}
	if !s.indexCandidateGCEnabled(ctx) {
		return report, nil
	}
	limit := indexGCCandidateBatchSize
	if options.MaxDeletes > 0 {
		limit = min(limit, options.MaxDeletes)
	}
	options.MaxDeletes = limit
	options.CheckpointCursor = ""
	if options.MaxDuration <= 0 {
		options.MaxDuration = indexCandidateGCBudget
	}
	// Like an ordinary GC mutation batch, give foreground writers another
	// turn after a short hold even when the scheduler allows a longer run.
	options.MaxDuration = min(options.MaxDuration, gcBatchDuration)
	started := time.Now()
	ctx, span := startStorageSpan(ctx, "graphdb.storage.gc.index_candidates", tenantTraceAttr(tenant))
	changes := &gcFileChanges{}
	ctx = context.WithValue(ctx, gcFileChangesKey{}, changes)
	checkpoint := newGCCheckpointRunner(options)
	var checkedVersion int64
	defer func() {
		_, report.Dropped = s.indexGCCandidates.stats(tenant)
		state := s.indexGCCandidates.workState(tenant, now())
		report.Pending = state.Pending
		report.Ready, report.Deferred, report.NextRetryAt = state.Ready, state.Deferred, state.NextRetryAt
		report.Checkpoint = checkpoint.result()
		report.DeletedIndexObjects = report.Checkpoint.Deleted
		if s.s3IndexOptimizations && err == nil && report.Pending > 0 && report.Checkpoint.VisitedObjects > 0 && report.Checkpoint.DeferredFiles == report.Checkpoint.VisitedObjects {
			// Individual releases can wake thousands of protected hints.
			// Coalesce those wakeups before reloading remote roots. A
			// lagging heartbeat protects the entire catalog, including
			// unrelated keys added while this worker was running.
			report.RetryAfter = 500 * time.Millisecond
			if report.ReaderWatermarkVersion > 0 && report.ReaderWatermarkVersion < checkedVersion {
				report.RetryAfter = 2 * time.Second
			}
		}
		// These hints do not represent a traversal position for ordinary GC.
		report.Checkpoint.Cursor, report.Checkpoint.NextCursor = "", ""
		report.Checkpoint.Completed = err == nil && report.Pending == 0
		report.Checkpoint.Paused = report.Pending > 0
		span.SetAttributes(attribute.Int("graphdb.gc.candidates.pending", report.Pending),
			attribute.Int64("graphdb.gc.candidates.dropped", int64(report.Dropped)),
			attribute.Bool("graphdb.gc.candidates.ready", report.Ready),
			attribute.Int("graphdb.gc.candidates.deferred", report.Deferred),
			attribute.Int("graphdb.gc.candidates.errors", report.CandidateErrors))
		if !report.NextRetryAt.IsZero() {
			span.SetAttributes(attribute.Int64("graphdb.gc.candidates.next_retry_unix_ms", report.NextRetryAt.UnixMilli()))
		}
		s.finishGCObservation(ctx, span, tenant, options, &report.GCReport, changes, started, err)
	}()
	if !s.indexGCCandidates.workState(tenant, now()).Ready {
		return report, nil
	}
	// Match the ordinary GC lock order. In particular, a queued hint cannot
	// outlive a restore/purge and authorize deletion against stale roots.
	releaseViews, err := s.lockGCReadViews(ctx, tenant)
	if err != nil {
		return report, err
	}
	defer releaseViews()
	unlock, err := s.lockTenantMaintenance(ctx, tenant)
	if err != nil {
		return report, err
	}
	defer unlock()
	boundCtx, err := s.acquireAndBindWriterFence(ctx, tenant)
	if err != nil {
		if !options.DryRun && errors.Is(err, ErrTenantDeleted) {
			s.indexGCCandidates.discardTenant(tenant)
		}
		return report, err
	}
	ctx = boundCtx
	if err := s.EnsureTenantWritable(ctx, tenant); err != nil {
		if !options.DryRun && errors.Is(err, ErrTenantDeleted) {
			s.indexGCCandidates.discardTenant(tenant)
		}
		return report, err
	}
	// A disable or tenant replacement may have completed after dispatch.
	// Recheck durable policy and select the actual batch under the same
	// tenant lock used by config writes.
	config, configured, meta, err := s.getTenantConfigWithMeta(ctx, tenant)
	if err != nil {
		return report, err
	}
	if !config.Maintenance.indexCandidateGCEnabled() {
		if !options.DryRun {
			s.setCachedTenantConfig(tenant, config, configured, meta)
		}
		report.IndexCleanupSkippedReason = "disabled"
		return report, nil
	}
	items := s.indexGCCandidates.batchAt(tenant, limit, now())
	if len(items) == 0 {
		return report, nil
	}
	checkpoint.options.view = s.gcView(tenant)
	// All decisions in this batch share the same roots. Resolve the remote
	// watermark at most once and only if some key can pass the local guards.
	var watermarkErr error
	watermark := sync.OnceValues(func() (gcReaderWatermark, error) {
		if options.ReaderMaxAge <= 0 && !isS3BackedStore(s.Objects) && s.coordStore() == nil {
			return gcReaderWatermark{}, nil
		}
		wm, err := s.computeGCReaderWatermark(ctx, tenant, options)
		watermarkErr = err
		report.ReaderWatermarkVersion = wm.version
		report.ReaderWatermarkReaders = wm.readers
		report.ReaderWatermarkIgnored = wm.ignored
		return wm, err
	})
	if !s.s3IndexOptimizations {
		if _, err := watermark(); err != nil {
			return report, err
		}
	}
	manifest, _, err := s.getManifest(ctx, tenant)
	if err != nil {
		return report, err
	}
	report.ManifestVersion = manifest.Version
	catalog, err := s.GetIndexCatalog(ctx, tenant)
	if err != nil {
		return report, err
	}
	checkedVersion = catalog.Version
	keep := indexObjectKeys(s, tenant, catalog)
	finished := make([]indexGCDisposition, 0, len(items))
	var candidateErrors error
	defer func() {
		report.CandidateErrorsOnly = candidateErrors != nil && err == nil && !options.DryRun
		err = errors.Join(err, candidateErrors)
		if !options.DryRun {
			for _, item := range finished {
				if item.remove {
					s.indexGCCandidates.finish(tenant, item.candidate, true)
				} else if !item.notBefore.IsZero() {
					s.indexGCCandidates.deferUntil(tenant, item.candidate, item.notBefore)
				} else {
					s.indexGCCandidates.finishRetry(tenant, item.candidate, item.reason, item.barrier, item.version, now())
				}
			}
		}
	}()
	workStarted := started
	width := 1
	if s.s3IndexOptimizations {
		// Validate separate immutable files in a bounded wave. Each worker has
		// its own accounting, and still rechecks read pins at the actual delete.
		// items was capped at MaxDeletes before dispatch.
		workStarted = time.Now()
		// Fetch at most two groups of six before sharing the delete, with
		// no more concurrent Parquet decoders than in an ordinary sweep.
		width = 12
		checkpoint.options.remoteCandidates = true
		checkpoint.readers = watermark
		if bound, ok := s.writerFenceFromContext(ctx, tenant); ok {
			checkpoint.options.fenceCheck = func(checkCtx context.Context) error {
				return s.ensureBoundWriterLease(checkCtx, tenant, bound.fence)
			}
		}
	}
	type outcome struct {
		checkpoint  *gcCheckpointRunner
		disposition indexGCDisposition
		err         error
	}
	for start := 0; start < len(items); start += width {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		if start > 0 && time.Since(workStarted) >= options.MaxDuration {
			break
		}
		wave := items[start:min(len(items), start+width)]
		results := make([]outcome, len(wave))
		visit := func(jobCtx context.Context, i int) error {
			candidate := wave[i]
			cp := checkpoint
			if width > 1 {
				cp = newGCCheckpointRunner(checkpoint.options)
			}
			cp.readers = watermark
			if err := cp.visit(ObjectInfo{Key: candidate.key}); err != nil {
				return err
			}
			reads, roots := cp.checkpoint.DeferredReadViews, cp.checkpoint.DeferredRootChanges
			item := indexGCDisposition{candidate: candidate, reason: indexGCRetryRecheck}
			remove, deleteErr := s.prepareIndexCandidate(jobCtx, tenant, &item, catalog, keep, cp)
			item.remove = remove
			if deleteErr != nil {
				item.remove, item.reason = false, indexGCRetryError
			} else if !remove {
				switch {
				case cp.checkpoint.DeferredRootChanges > roots:
					item.reason = indexGCRetryRootChanged
				case cp.checkpoint.DeferredReadViews > reads:
					item.reason, item.barrier = indexGCRetryReadView, cp.checkpoint.ReadViewBarrier
				default:
					if version, valid := s.parquetVersionFromKey(tenant, candidate.key); valid && version >= catalog.Version {
						item.reason, item.version = indexGCRetryVersion, version
					}
				}
			}
			results[i] = outcome{cp, item, deleteErr}
			return nil
		}
		var runErr error
		if len(wave) == 1 {
			runErr = visit(ctx, 0)
		} else {
			runErr = runGCChecks(ctx, len(wave), visit)
		}
		if watermarkErr != nil {
			return report, watermarkErr
		}
		var validated []string
		for _, result := range results {
			if result.disposition.readyToDelete {
				validated = append(validated, result.disposition.candidate.key)
			}
		}
		if len(validated) > 0 && runErr == nil {
			deleted, deleteErr := s.deleteImmutableWave(ctx, checkpoint, validated)
			if deleteErr != nil {
				// A partial DeleteObjects response cannot acknowledge any key.
				// Leave the entire group queued and revalidate it on retry.
				return report, deleteErr
			}
			for i := range results {
				d := &results[i].disposition
				if d.readyToDelete {
					d.remove = slices.Contains(deleted, d.candidate.key)
				}
			}
		}
		for _, result := range results {
			if result.checkpoint == nil {
				continue
			}
			if result.checkpoint != checkpoint {
				mergeGCCheckpoint(&checkpoint.checkpoint, result.checkpoint.checkpoint)
			}
			if result.err != nil {
				if ctx.Err() != nil {
					return report, errors.Join(result.err, ctx.Err())
				}
				// Preserve independent retry/backoff for unreadable objects.
				report.CandidateErrors++
				candidateErrors = errors.Join(candidateErrors, result.err)
			}
			finished = append(finished, result.disposition)
		}
		if runErr != nil {
			return report, runErr
		}
	}
	return report, nil
}

func (s *TenantStore) prepareIndexCandidate(ctx context.Context, tenant string, item *indexGCDisposition, catalog IndexCatalog, keep map[string]struct{}, checkpoint *gcCheckpointRunner) (bool, error) {
	candidate := item.candidate
	key := candidate.key
	if _, referenced := keep[key]; referenced {
		s.clearGCRetiredKey(key)
		checkpoint.recordObject(key, "kept_referenced")
		return true, nil
	}
	version, valid := s.parquetVersionFromKey(tenant, key)
	if !valid {
		checkpoint.recordObject(key, "kept_unrecognized")
		return true, nil
	}
	if version >= catalog.Version {
		// Same-version range compaction is not permission to relax the sweep's
		// version rule. A later publication or ordinary GC can reclaim it.
		checkpoint.recordObject(key, "kept_current_or_future")
		checkpoint.deferRecheck(key)
		return false, nil
	}
	if checkpoint.deferPinnedKey(key) {
		return false, nil
	}
	grace := checkpoint.options.MinObjectAge
	if grace == 0 {
		grace = s.GCGracePeriod
	}
	now := mutationTime(ctx)
	if grace > 0 {
		if !candidate.retiredAt.IsZero() && gcObjectWithinGracePeriod(candidate.retiredAt, now, grace) {
			checkpoint.deferRecheck(key)
			return false, nil
		}
		// The grace clock starts at the first confirmed unreferenced
		// observation. HEAD is only useful once that interval has elapsed.
		if s.s3IndexOptimizations {
			if until := s.gcRetirementDeadline(key, time.Time{}, now, grace, checkpoint.options.DryRun); !until.IsZero() {
				item.notBefore = until
				checkpoint.deferRecheck(key)
				return false, nil
			}
		}
	}
	// A file still inside the grace window cannot be removed, regardless
	// of the watermark. Check readers after this inexpensive rejection.
	if keep, err := checkpoint.laggingIndexReader(key, catalog.Version); err != nil || keep {
		return false, err
	}
	// The GET used for integrity validation also supplies Last-Modified.
	// Check the age of that exact object, falling back to HEAD for cached
	// data or stores without response metadata. Close the reader before any
	// fallback to avoid taking two read slots under the same admission.
	combined := checkpoint.options.remoteCandidates && !checkpoint.options.DryRun && candidate.objectSize > 0
	if combined {
		ctx = withObjectSizeHint(ctx, key, candidate.objectSize)
	}
	var safe bool
	var modified time.Time
	var err error
	if combined {
		safe, modified, err = s.inspectListedParquetFile(withExpectedObjectNotFound(ctx), tenant, key, version, catalog.Version)
	}
	if grace > 0 && err == nil {
		if modified.IsZero() {
			meta, headErr := objectMeta(withExpectedObjectNotFound(ctx), s.Objects, key)
			if errors.Is(headErr, ErrNotFound) {
				s.clearGCRetiredKey(key)
				return true, nil
			}
			if headErr != nil {
				return false, headErr
			}
			modified = meta.LastModified
		}
		if until := s.gcRetirementDeadline(key, modified, now, grace, checkpoint.options.DryRun); !until.IsZero() {
			if s.s3IndexOptimizations {
				item.notBefore = until
			}
			checkpoint.deferRecheck(key)
			return false, nil
		}
	}
	if !combined {
		safe, _, err = s.inspectListedParquetFile(withExpectedObjectNotFound(ctx), tenant, key, version, catalog.Version)
	}
	if errors.Is(err, ErrNotFound) {
		s.clearGCRetiredKey(key)
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if !safe {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		checkpoint.recordObject(key, "kept_validation")
		return true, nil
	}
	if checkpoint.options.remoteCandidates && !checkpoint.options.DryRun {
		item.readyToDelete = true
		return false, nil
	}
	deleted, err := checkpoint.deleteKeyIgnoringCursor(ctx, s.Objects, key)
	if deleted {
		s.clearGCRetiredKey(key)
	}
	return deleted, err
}
