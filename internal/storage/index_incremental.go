package storage

import (
	"context"
	"errors"
	"fmt"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func (s *TenantStore) updateIndexesAfterCommit(ctx context.Context, tenantID string, before *graph.Graph, after *graph.Graph, mutations graph.Mutations, report graph.ApplyReport, version int64, rebuildOnGap bool) error {
	updateSpan := trace.SpanFromContext(ctx)
	// A WAL batch publishes several logical commits at once. Its base graph,
	// not finalVersion-1, is the catalog that incremental changes were built on.
	baseVersion := int64(0)
	if before != nil {
		baseVersion = before.Version
	}
	incrementalEligible := canIncrementIndexes(mutations)
	updateSpan.SetAttributes(
		attribute.Int64("graphdb.index_update.base_version", baseVersion),
		attribute.Bool("graphdb.index_update.incremental_eligible", incrementalEligible),
		attribute.Int("graphdb.index_update.affected_entities", len(report.AffectedEntityIDs)),
		attribute.Int("graphdb.index_update.affected_edges", len(report.AffectedEdgeIDs)),
	)
	if !incrementalEligible {
		s.RequestMaintenance(tenantID, MaintenanceIndexGap)
		updateSpan.SetAttributes(
			attribute.String("graphdb.index_update.result", "skipped"),
			attribute.String("graphdb.index_update.skip_reason", "schema_or_topology_mutation"),
		)
		return nil
	}

	catalogCtx, catalogSpan := startStorageSpan(ctx, "graphdb.storage.index_update.load_catalog",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.index_update.target_version", version),
	)
	catalog, catalogMeta, err := s.getIndexCatalogForWriteWithMeta(catalogCtx, tenantID)
	if errors.Is(err, ErrNotFound) {
		s.RequestMaintenance(tenantID, MaintenanceIndexGap)
		catalogSpan.SetAttributes(attribute.String("graphdb.index_update.catalog.result", "not_found"))
		endStorageSpan(catalogSpan, nil)
		updateSpan.SetAttributes(
			attribute.String("graphdb.index_update.result", "skipped"),
			attribute.String("graphdb.index_update.skip_reason", "catalog_not_found"),
		)
		return nil
	}
	catalogSpan.SetAttributes(indexCatalogTraceAttrs("graphdb.index_update.catalog", catalog)...)
	endStorageSpan(catalogSpan, err)
	if err != nil {
		updateSpan.SetAttributes(attribute.String("graphdb.index_update.result", "error"))
		return err
	}
	if catalog.Version >= version {
		updateSpan.SetAttributes(
			attribute.String("graphdb.index_update.result", "skipped"),
			attribute.String("graphdb.index_update.skip_reason", "catalog_already_current"),
		)
		return nil
	}
	if before == nil || catalog.Version != baseVersion {
		if !rebuildOnGap {
			updateSpan.SetAttributes(attribute.String("graphdb.index_update.result", "error"))
			return fmt.Errorf("index catalog version %d does not match previous graph version %d", catalog.Version, baseVersion)
		}
		updateSpan.SetAttributes(attribute.Bool("graphdb.index_update.rebuild_on_gap", true))
		_, err = s.RebuildIndexes(ctx, tenantID)
	} else {
		err = s.refreshParquetIndexesAfterCommit(ctx, tenantID, catalog, catalogMeta, before, after, report, version)
	}
	if err != nil {
		updateSpan.SetAttributes(attribute.String("graphdb.index_update.result", "error"))
		return err
	}
	updateSpan.SetAttributes(attribute.String("graphdb.index_update.result", "ok"))
	return nil
}

func (s *TenantStore) ensureIncrementalIndexCurrent(ctx context.Context, tenantID string, version int64) error {
	if err := s.acquireWriterLease(ctx, tenantID); err != nil {
		return err
	}
	current, err := s.currentManifestForWriteAdmission(ctx, tenantID)
	if err != nil {
		return err
	}
	if current.Version != version {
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

func indexCatalogTraceAttrs(prefix string, catalog IndexCatalog) []attribute.KeyValue {
	objects := 0
	for _, spec := range catalog.Indexes {
		objects += len(spec.Objects)
	}
	for _, spec := range catalog.EdgeShards {
		objects += len(spec.Objects)
	}
	for _, spec := range catalog.EntityPages {
		objects += len(spec.Objects)
	}
	return []attribute.KeyValue{
		attribute.Int64(prefix+".version", catalog.Version),
		attribute.Int(prefix+".secondary_indexes", len(catalog.Indexes)),
		attribute.Int(prefix+".edge_shards", len(catalog.EdgeShards)),
		attribute.Int(prefix+".entity_pages", len(catalog.EntityPages)),
		attribute.Int(prefix+".objects", objects),
	}
}
