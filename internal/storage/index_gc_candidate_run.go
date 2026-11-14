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
		report.Pending, report.Dropped = s.indexGCCandidates.stats(tenant)
		report.Checkpoint = checkpoint.result()
		report.DeletedIndexObjects = report.Checkpoint.Deleted
		// These hints do not represent a traversal position for ordinary GC.
		report.Checkpoint.Cursor, report.Checkpoint.NextCursor = "", ""
		report.Checkpoint.Completed = err == nil && report.Pending == 0
		report.Checkpoint.Paused = report.Pending > 0
		span.SetAttributes(attribute.Int("graphdb.gc.candidates.pending", report.Pending),
			attribute.Int64("graphdb.gc.candidates.dropped", int64(report.Dropped)))
		s.finishGCObservation(ctx, span, tenant, options, &report.GCReport, changes, started, err)
	}()
	items := s.indexGCCandidates.batch(tenant, limit)
	if len(items) == 0 {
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
	ctx, err = s.acquireAndBindWriterFence(ctx, tenant)
	if err != nil {
		return report, err
	}
	if err := s.EnsureTenantWritable(ctx, tenant); err != nil {
		return report, err
	}
	checkpoint.options.view = s.gcView(tenant)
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
	files := s.localFileStore()
	ctx = context.WithValue(ctx, fileBatchKey{}, files)
	type disposition struct {
		candidate indexGCCandidate
		remove    bool
	}
	finished := make([]disposition, 0, len(items))
	defer func() {
		// Do not acknowledge a deletion whose directory durability failed.
		// Every item remains a harmless hint if the process stops here.
		syncErr := files.syncPendingDirectories()
		if syncErr == nil {
			syncErr = files.pruneEmptyObjectParents(ctx, checkpoint.checkpoint.DeletedKeys)
		}
		err = errors.Join(err, syncErr)
		if syncErr == nil && !options.DryRun {
			for _, item := range finished {
				s.indexGCCandidates.finish(tenant, item.candidate, item.remove)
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
		remove, deleteErr := s.reclaimIndexCandidate(ctx, tenant, candidate.key, catalog, keep, checkpoint)
		if deleteErr != nil {
			return report, deleteErr
		}
		finished = append(finished, disposition{candidate, remove})
	}
	return report, nil
}

func (s *TenantStore) reclaimIndexCandidate(ctx context.Context, tenant, key string, catalog IndexCatalog, keep map[string]struct{}, checkpoint *gcCheckpointRunner) (bool, error) {
	if _, referenced := keep[key]; referenced {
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
	source, err := openFileReader(withExpectedObjectNotFound(ctx), s.Objects, key)
	if errors.Is(err, ErrNotFound) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	safe := s.listedParquetReaderSafeToDelete(ctx, tenant, key, source, version, catalog.Version)
	closeErr := source.Close()
	if closeErr != nil {
		return false, closeErr
	}
	if !safe {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		checkpoint.recordObject(key, "kept_validation")
		return true, nil
	}
	deleted, err := checkpoint.deleteKeyIgnoringCursor(ctx, s.Objects, key)
	return deleted, err
}
