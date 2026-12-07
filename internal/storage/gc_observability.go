package storage

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

var gcObjectOutcomes = [...]string{
	"visited", "deleted", "planned", "deferred_read_view", "deferred_root_changed", "deferred_recheck",
	"kept_referenced", "kept_current_or_future", "kept_unrecognized", "kept_validation", "kept_collector_history",
	"receipt_hint_hit", "receipt_hint_miss", "receipt_hint_retained", "receipt_full_decode",
}

// Counts are observations, not unique files. A retained file can be revisited
// across batches/runs; visited and a subsequent disposition are separate counts.
type GCObjectCounts map[string]map[string]int

func (r *gcCheckpointRunner) recordObject(key, outcome string) {
	if r.checkpoint.ObjectsByKind == nil {
		r.checkpoint.ObjectsByKind = make(GCObjectCounts)
	}
	kind := inodeKinds[inodeObjectKind(key)]
	if r.checkpoint.ObjectsByKind[kind] == nil {
		r.checkpoint.ObjectsByKind[kind] = make(map[string]int)
	}
	r.checkpoint.ObjectsByKind[kind][outcome]++
}

func mergeGCObjectCounts(total *GCObjectCounts, batch GCObjectCounts) {
	if len(batch) == 0 {
		return
	}
	if *total == nil {
		*total = make(GCObjectCounts)
	}
	for kind, counts := range batch {
		if (*total)[kind] == nil {
			(*total)[kind] = make(map[string]int)
		}
		for outcome, n := range counts {
			(*total)[kind][outcome] += n
		}
	}
}

func (s *TenantStore) finishGCObservation(ctx context.Context, span trace.Span, tenant string, options GCOptions, report *GCReport, changes *gcFileChanges, started time.Time, err error) {
	status, index := "completed", 0
	switch {
	case err != nil:
		status, index = "error", 2
	case options.DryRun:
		status, index = "dry_run", 3
	case report.Checkpoint.Paused:
		status, index = "paused", 1
	}
	report.FileChanges = GCFileChanges{DeletedFiles: changes.files.Load(), DeletedDirectories: changes.directories.Load()}
	if !IsReplicatedContext(ctx) {
		report.ReadViews = s.gcReadViewDiagnostics(tenant)
	}
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		report.TraceID = sc.TraceID().String()
	}
	if files := s.localFileStore(); files != nil {
		files.inodes.gcRuns[index].Add(1)
		for k, kind := range inodeKinds {
			for o, outcome := range gcObjectOutcomes {
				files.inodes.gcObjects[k][o].Add(uint64(report.Checkpoint.ObjectsByKind[kind][outcome]))
			}
		}
	}
	span.SetAttributes(
		attribute.String("graphdb.gc.result", status),
		attribute.Bool("graphdb.gc.completed", report.Checkpoint.Completed),
		attribute.Bool("graphdb.gc.paused", report.Checkpoint.Paused),
		attribute.Bool("graphdb.gc.dry_run", options.DryRun),
		attribute.Int64("graphdb.gc.manifest_version", report.ManifestVersion),
		attribute.Int("graphdb.gc.visited_objects", report.Checkpoint.VisitedObjects),
		attribute.Int("graphdb.gc.deleted_objects", report.Checkpoint.Deleted),
		attribute.Int("graphdb.gc.deleted_ingest_receipts", report.DeletedIngestReceipts),
		attribute.Int64("graphdb.gc.ingest_receipt_max_age_seconds", int64(options.IngestReceiptMaxAge/time.Second)),
		attribute.Int("graphdb.gc.planned_objects", report.Checkpoint.Planned),
		attribute.Int("graphdb.gc.deferred_files", report.Checkpoint.DeferredFiles),
		attribute.Int("graphdb.gc.deferred_read_views", report.Checkpoint.DeferredReadViews),
		attribute.Int("graphdb.gc.deferred_root_changes", report.Checkpoint.DeferredRootChanges),
		attribute.Int64("graphdb.gc.deleted_files", int64(report.FileChanges.DeletedFiles)),
		attribute.Int64("graphdb.gc.deleted_directories", int64(report.FileChanges.DeletedDirectories)),
		attribute.Int("graphdb.gc.active_read_views", report.ReadViews.Active),
		attribute.Float64("graphdb.gc.oldest_read_view_age_seconds", report.ReadViews.OldestAgeSeconds),
		attribute.String("graphdb.gc.oldest_read_view_trace_id", report.ReadViews.OldestTraceID),
		attribute.String("graphdb.gc.oldest_read_view_span_id", report.ReadViews.OldestSpanID),
		attribute.String("graphdb.gc.commit_cleanup_skipped_reason", report.CommitCleanupSkippedReason),
		attribute.String("graphdb.gc.index_cleanup_skipped_reason", report.IndexCleanupSkippedReason),
		attribute.String("graphdb.gc.snapshot_cleanup_skipped_reason", report.SnapshotCleanupSkippedReason),
	)
	// Fixed kind/outcome attributes keep traces useful without exporting object
	// keys, field values or unbounded per-file events.
	if span.IsRecording() {
		for kind, counts := range report.Checkpoint.ObjectsByKind {
			for outcome, count := range counts {
				span.SetAttributes(attribute.Int("graphdb.gc.objects."+kind+"."+outcome, count))
			}
		}
	}
	s.recordMaintenance("gc_run", started)
	endStorageSpan(span, err)
}
