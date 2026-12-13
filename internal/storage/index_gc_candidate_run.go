package storage

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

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
	defer func() {
		_, report.Dropped = s.indexGCCandidates.stats(tenant)
		state := s.indexGCCandidates.workState(tenant, now())
		report.Pending = state.Pending
		report.Ready, report.Deferred, report.NextRetryAt = state.Ready, state.Deferred, state.NextRetryAt
		report.Checkpoint = checkpoint.result()
		report.DeletedIndexObjects = report.Checkpoint.Deleted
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
	if options.ReaderMaxAge > 0 || isS3BackedStore(s.Objects) || s.coordStore() != nil {
		wm, err := s.computeGCReaderWatermark(ctx, tenant, options)
		if err != nil {
			return report, err
		}
		checkpoint.options.readerWatermark = wm
		report.ReaderWatermarkVersion = wm.version
		report.ReaderWatermarkReaders = wm.readers
		report.ReaderWatermarkIgnored = wm.ignored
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
	keep := indexObjectKeys(s, tenant, catalog)
	type disposition struct {
		candidate indexGCCandidate
		remove    bool
		reason    indexGCRetryReason
		barrier   *GCReadViewBarrier
		version   int64
	}
	finished := make([]disposition, 0, len(items))
	var candidateErrors error
	defer func() {
		report.CandidateErrorsOnly = candidateErrors != nil && err == nil && !options.DryRun
		err = errors.Join(err, candidateErrors)
		if !options.DryRun {
			for _, item := range finished {
				if item.remove {
					s.indexGCCandidates.finish(tenant, item.candidate, true)
				} else {
					s.indexGCCandidates.finishRetry(tenant, item.candidate, item.reason, item.barrier, item.version, now())
				}
			}
		}
	}()
	for i, candidate := range items {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		if i > 0 && time.Since(started) >= options.MaxDuration {
			break
		}
		if err := checkpoint.visit(ObjectInfo{Key: candidate.key}); err != nil {
			return report, err
		}
		readDeferred, rootDeferred := checkpoint.checkpoint.DeferredReadViews, checkpoint.checkpoint.DeferredRootChanges
		remove, deleteErr := s.reclaimIndexCandidate(ctx, tenant, candidate, catalog, keep, checkpoint)
		item := disposition{candidate: candidate, remove: remove, reason: indexGCRetryRecheck}
		if deleteErr != nil {
			if ctx.Err() != nil {
				return report, errors.Join(deleteErr, ctx.Err())
			}
			// One unreadable object must not block unrelated candidates behind
			// it. Keep the hint and its own error backoff, then continue within
			// the same bounded batch. Root/admission/durability failures still
			// stop or back off the tenant as a whole.
			item.remove, item.reason = false, indexGCRetryError
			report.CandidateErrors++
			candidateErrors = errors.Join(candidateErrors, deleteErr)
		} else if !remove {
			switch {
			case checkpoint.checkpoint.DeferredRootChanges > rootDeferred:
				item.reason = indexGCRetryRootChanged
			case checkpoint.checkpoint.DeferredReadViews > readDeferred:
				item.reason, item.barrier = indexGCRetryReadView, checkpoint.checkpoint.ReadViewBarrier
			default:
				if version, valid := s.parquetVersionFromKey(tenant, candidate.key); valid && version >= catalog.Version {
					item.reason, item.version = indexGCRetryVersion, version
				}
			}
		}
		finished = append(finished, item)
	}
	return report, nil
}

func (s *TenantStore) reclaimIndexCandidate(ctx context.Context, tenant string, candidate indexGCCandidate, catalog IndexCatalog, keep map[string]struct{}, checkpoint *gcCheckpointRunner) (bool, error) {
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
	if wm := checkpoint.options.readerWatermark; wm.active && wm.version > 0 && wm.version < catalog.Version {
		checkpoint.recordObject(key, "kept_reader_watermark")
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
	if grace > 0 {
		now := mutationTime(ctx)
		if !candidate.retiredAt.IsZero() && gcObjectWithinGracePeriod(candidate.retiredAt, now, grace) {
			checkpoint.deferRecheck(key)
			return false, nil
		}
		meta, headErr := objectMeta(withExpectedObjectNotFound(ctx), s.Objects, key)
		if errors.Is(headErr, ErrNotFound) {
			s.clearGCRetiredKey(key)
			return true, nil
		}
		if headErr != nil {
			return false, headErr
		}
		if meta.Exists && s.gcObjectWithinRetirementGrace(key, meta.LastModified, now, grace, checkpoint.options.DryRun) {
			checkpoint.deferRecheck(key)
			return false, nil
		}
	}
	safe, err := s.listedParquetFileSafeToDelete(withExpectedObjectNotFound(ctx), tenant, key, version, catalog.Version)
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
	deleted, err := checkpoint.deleteKeyIgnoringCursor(ctx, s.Objects, key)
	if deleted {
		s.clearGCRetiredKey(key)
	}
	return deleted, err
}
