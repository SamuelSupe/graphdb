package storage

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

const indexRebuildCleanupBudget = 5 * time.Second

// Cleanup is best effort after the index has been published. In particular,
// scanning historical commit objects must not consume the rebuild's remaining
// multi-minute budget while retaining its tenant lock and running marker.
// Keep GC reachability/fencing checks intact; remaining objects are safe to
// retain and can be reclaimed by subsequent maintenance.
func (s *TenantStore) runIndexRebuildCleanup(ctx context.Context, tenantID string, budget time.Duration) (GCReport, error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.index_rebuild.cleanup", tenantTraceAttr(tenantID), attribute.Int64("graphdb.index_rebuild.cleanup_budget_ms", budget.Milliseconds()))
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	report, err := s.RunGC(ctx, tenantID, GCOptions{KeepSnapshots: 2, CleanupIndexOrphans: true, SkipEntityRecordCleanup: true})
	span.SetAttributes(attribute.Bool("graphdb.index_rebuild.cleanup_incomplete", err != nil || report.IndexCleanupError != ""))
	endStorageSpan(span, err)
	return report, err
}
