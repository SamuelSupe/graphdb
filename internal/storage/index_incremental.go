package storage

import (
	"context"
	"errors"
	"fmt"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func (s *TenantStore) updateIndexesAfterCommit(ctx context.Context, tenantID string, before *graph.Graph, after *graph.Graph, mutations graph.Mutations, report graph.ApplyReport, baseVersion, version int64, rebuild, rebuildOnGap bool) (updateErr error) {
	span := trace.SpanFromContext(ctx)
	mode := "incremental"
	defer func() {
		result := "ok"
		if updateErr != nil {
			result = "error"
		}
		span.SetAttributes(attribute.String("graphdb.index_update.result", result), attribute.String("graphdb.index_update.build_mode", mode))
	}()
	span.SetAttributes(attribute.Bool("graphdb.index_update.incremental_eligible", canIncrementIndexes(mutations)), attribute.Int("graphdb.index_update.affected_entities", len(report.AffectedEntityIDs)))
	ordered, _ := ctx.Value(orderedIndexUpdateKey{}).(bool)
	if rebuild && ordered {
		mode = "full"
		_, err := s.rebuildIndexesFromGraph(ctx, tenantID, after, Manifest{Version: version})
		return err
	}
	if !rebuild && !canIncrementIndexes(mutations) {
		mode = "skipped"
		return nil
	}
	loadCtx, loadSpan := startStorageSpan(ctx, "graphdb.storage.index_update.load_catalog", tenantTraceAttr(tenantID))
	catalog, catalogMeta, err := s.getIndexCatalogForWriteWithMeta(loadCtx, tenantID)
	loadSpan.SetAttributes(attribute.Int64("graphdb.index_update.catalog.version", catalog.Version))
	traceErr := err
	if errors.Is(err, ErrNotFound) {
		traceErr = nil
	}
	endStorageSpan(loadSpan, traceErr)
	if errors.Is(err, ErrNotFound) {
		mode = "skipped"
		return nil
	}
	if err != nil {
		return err
	}
	if catalog.Version >= version {
		mode = "skipped"
		return nil
	}
	ctx, releaseMemory, err := s.admitMaintenance(ctx, pendingIndexBytes(before, after))
	if err != nil {
		return err
	}
	defer releaseMemory()
	if rebuild || catalog.Version != baseVersion {
		mode = "full"
		if !rebuild && !rebuildOnGap {
			return fmt.Errorf("index catalog version %d does not match previous graph version %d", catalog.Version, baseVersion)
		}
		if ordered {
			_, err := s.rebuildIndexesFromGraph(ctx, tenantID, after, Manifest{Version: version})
			return err
		}
		_, err := s.rebuildIndexes(ctx, tenantID)
		return err
	}
	return s.refreshParquetIndexesAfterCommit(ctx, tenantID, catalog, catalogMeta, before, after, report, version)
}

func (s *TenantStore) ensureIncrementalIndexCurrent(ctx context.Context, tenantID string, version int64) error {
	if err := s.acquireWriterLease(ctx, tenantID); err != nil {
		return err
	}
	current, err := s.currentManifestForWriteAdmission(ctx, tenantID)
	if err != nil {
		return err
	}
	// Ordered local updates may trail the graph head. The caller retains its
	// original writer fence and read view through publication, excluding tenant
	// replacement and GC; the catalog CAS still requires the preceding catalog.
	catchup, _ := ctx.Value(orderedIndexUpdateKey{}).(bool)
	if current.Version != version && !(catchup && current.Version > version) {
		return fmt.Errorf("%w: manifest for tenant %q changed while updating indexes", ErrConflict, tenantID)
	}
	return nil
}

func canIncrementIndexes(mutations graph.Mutations) bool {
	if len(mutations.UpsertCITypes) > 0 || len(mutations.DeleteCITypes) > 0 ||
		len(mutations.UpsertRelationTypes) > 0 ||
		len(mutations.DeleteRelationTypes) > 0 {
		return false
	}
	return true
}
