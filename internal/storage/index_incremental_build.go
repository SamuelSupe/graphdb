package storage

import (
	"context"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"go.opentelemetry.io/otel/attribute"
)

func (s *TenantStore) buildIncrementalIndexArtifacts(ctx context.Context, tenantID string, previous IndexCatalog, before *graph.Graph, after *graph.Graph, report graph.ApplyReport, version int64) (indexBuildArtifacts, error) {
	now := time.Now().UTC()
	catalog := cloneIndexCatalog(previous)
	catalog.LayoutVersion = CurrentObjectLayoutVersion
	catalog.TenantID = tenantID
	catalog.Version = version
	catalog.UpdatedAt = now

	secondaryCtx, secondarySpan := startStorageSpan(ctx, "graphdb.storage.index_update.build_secondary_indexes",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.index_update.affected_entities", len(report.AffectedEntityIDs)),
		attribute.Int("graphdb.index_update.previous_secondary_indexes", len(catalog.Indexes)),
	)
	indexWrites, specs, err := s.buildIncrementalSecondaryIndexes(secondaryCtx, tenantID, previous.Version, catalog.Indexes, before, after, report.AffectedEntityIDs, version, now)
	secondarySpan.SetAttributes(
		attribute.Bool("graphdb.index_update.phase_success", err == nil),
		attribute.Int("graphdb.index_update.secondary_writes", len(indexWrites)),
		attribute.Int("graphdb.index_update.secondary_indexes", len(specs)),
	)
	// An incremental-build failure may be recovered by the full-build fallback
	// in the caller, so keep the phase queryable without turning a successful
	// commit trace into an error trace.
	endStorageSpan(secondarySpan, nil)
	if err != nil {
		return indexBuildArtifacts{}, err
	}
	catalog.Indexes = specs

	pagesCtx, pagesSpan := startStorageSpan(ctx, "graphdb.storage.index_update.build_entity_pages",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.index_update.affected_entities", len(report.AffectedEntityIDs)),
		attribute.Int("graphdb.index_update.previous_entity_pages", len(catalog.EntityPages)),
	)
	pages, pageSpecs, err := s.buildIncrementalEntityPages(pagesCtx, tenantID, previous.Version, catalog.EntityPages, before, after, report.AffectedEntityIDs, version, now)
	pagesSpan.SetAttributes(
		attribute.Bool("graphdb.index_update.phase_success", err == nil),
		attribute.Int("graphdb.index_update.entity_pages_built", len(pages)),
		attribute.Int("graphdb.index_update.entity_page_specs", len(pageSpecs)),
	)
	endStorageSpan(pagesSpan, nil)
	if err != nil {
		return indexBuildArtifacts{}, err
	}
	catalog.EntityPages = pageSpecs

	edgesCtx, edgesSpan := startStorageSpan(ctx, "graphdb.storage.index_update.build_edge_shards",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.index_update.affected_edges", len(report.AffectedEdgeIDs)),
		attribute.Int("graphdb.index_update.previous_edge_shards", len(catalog.EdgeShards)),
	)
	edges, edgeSpecs, err := s.buildIncrementalEdgeShards(edgesCtx, tenantID, previous.Version, catalog.EdgeShards, before, after, report.AffectedEdgeIDs, version, now)
	edgesSpan.SetAttributes(
		attribute.Bool("graphdb.index_update.phase_success", err == nil),
		attribute.Int("graphdb.index_update.edge_shards_built", len(edges)),
		attribute.Int("graphdb.index_update.edge_shard_specs", len(edgeSpecs)),
	)
	endStorageSpan(edgesSpan, nil)
	if err != nil {
		return indexBuildArtifacts{}, err
	}
	catalog.EdgeShards = edgeSpecs

	_, sortSpan := startStorageSpan(ctx, "graphdb.storage.index_update.sort_catalog",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.index_update.secondary_indexes", len(catalog.Indexes)),
		attribute.Int("graphdb.index_update.entity_pages", len(catalog.EntityPages)),
		attribute.Int("graphdb.index_update.edge_shards", len(catalog.EdgeShards)),
	)
	sortIndexCatalog(&catalog)
	endStorageSpan(sortSpan, nil)
	return indexBuildArtifacts{Catalog: catalog, IncrementalIndexWrites: indexWrites, EntityPages: pages, EdgeShards: edges}, nil
}

func cloneIndexCatalog(catalog IndexCatalog) IndexCatalog {
	clone := catalog
	clone.contentHash = ""
	clone.Indexes = make([]IndexSpec, len(catalog.Indexes))
	for i, spec := range catalog.Indexes {
		clone.Indexes[i] = spec
		clone.Indexes[i].Objects = append([]IndexObject(nil), spec.Objects...)
		clone.Indexes[i].TopValues = append([]IndexValueStat(nil), spec.TopValues...)
	}
	clone.EdgeShards = make([]EdgeShard, len(catalog.EdgeShards))
	for i, spec := range catalog.EdgeShards {
		clone.EdgeShards[i] = spec
		clone.EdgeShards[i].Objects = append([]IndexObject(nil), spec.Objects...)
	}
	clone.EntityPages = make([]EntityPageSpec, len(catalog.EntityPages))
	for i, spec := range catalog.EntityPages {
		clone.EntityPages[i] = spec
		clone.EntityPages[i].Objects = append([]IndexObject(nil), spec.Objects...)
	}
	return clone
}
