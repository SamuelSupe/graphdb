package storage

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

const indexRebuildCleanupBudget = 5 * time.Second

var errIndexCleanupBudget = fmt.Errorf("index cleanup budget elapsed: %w", context.DeadlineExceeded)

// Cleanup is best effort after the index has been published. In particular,
// scanning historical commit objects must not consume the rebuild's remaining
// multi-minute budget while retaining its tenant lock and running marker.
// Keep GC reachability/fencing checks intact; remaining objects are safe to
// retain and can be reclaimed by subsequent maintenance.
func (s *TenantStore) runIndexRebuildCleanup(ctx context.Context, tenantID string, budget time.Duration) (GCReport, error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.index_rebuild.cleanup", tenantTraceAttr(tenantID), attribute.Int64("graphdb.index_rebuild.cleanup_budget_ms", budget.Milliseconds()))
	if budget > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, budget, errIndexCleanupBudget)
		defer cancel()
	}
	options := GCOptions{CleanupIndexOrphans: true, SkipEntityRecordCleanup: true, SkipSnapshotCleanup: true}
	if s.s3IndexOptimizations && !hasExplicitMutationTime(ctx) && s.coordStore() == nil {
		// An index rebuild does not retire any graph commits. Start at
		// the first index namespace and leave history to regular GC.
		options.CheckpointCursor = s.reverseIndexPrefix(tenantID)
	}
	report, err := s.RunGC(ctx, tenantID, options)
	span.SetAttributes(attribute.Bool("graphdb.index_rebuild.cleanup_incomplete", err != nil || report.IndexCleanupError != ""))
	endStorageSpan(span, err)
	return report, err
}
