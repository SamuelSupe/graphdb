package storage

import (
	"context"
	"fmt"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func (s *TenantStore) refreshParquetIndexesAfterCommit(ctx context.Context, tenantID string, previous IndexCatalog, previousMeta ObjectMeta, before *graph.Graph, g *graph.Graph, report graph.ApplyReport, version int64) error {
	updateSpan := trace.SpanFromContext(ctx)
	updateSpan.SetAttributes(indexCatalogTraceAttrs("graphdb.index_update.previous_catalog", previous)...)
	if before == nil || previous.Version != before.Version {
		previousVersion := int64(0)
		if before != nil {
			previousVersion = before.Version
		}
		return fmt.Errorf("index catalog version %d does not match previous graph version %d", previous.Version, previousVersion)
	}

	currentCtx, currentSpan := startStorageSpan(ctx, "graphdb.storage.index_update.ensure_current_before_build",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.index_update.target_version", version),
	)
	if err := s.ensureIncrementalIndexCurrent(currentCtx, tenantID, version); err != nil {
		endStorageSpan(currentSpan, err)
		return err
	}
	endStorageSpan(currentSpan, nil)

	buildCtx, buildSpan := startStorageSpan(ctx, "graphdb.storage.index_update.build_artifacts",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.index_update.target_version", version),
		attribute.Int("graphdb.index_update.affected_entities", len(report.AffectedEntityIDs)),
		attribute.Int("graphdb.index_update.affected_edges", len(report.AffectedEdgeIDs)),
	)
	artifacts, err := s.buildIncrementalIndexArtifacts(buildCtx, tenantID, previous, before, g, report, version)
	buildMode := "incremental"
	if err != nil {
		if ctx.Err() != nil {
			endStorageSpan(buildSpan, err)
			return err
		}
		buildMode = "full_fallback"
		buildSpan.SetAttributes(
			attribute.Bool("graphdb.index_update.fallback", true),
			attribute.String("graphdb.index_update.fallback_reason", err.Error()),
		)
		buildSpan.AddEvent("graphdb.index_update.incremental_fallback",
			trace.WithAttributes(attribute.String("graphdb.index_update.fallback_reason", err.Error())),
		)
		updateSpan.SetAttributes(attribute.String("graphdb.index_update.fallback_reason", err.Error()))

		definitionsCtx, definitionsSpan := startStorageSpan(buildCtx, "graphdb.storage.index_update.load_definitions",
			tenantTraceAttr(tenantID),
		)
		definitions, definitionErr := s.getIndexDefinitions(definitionsCtx, tenantID)
		definitionsSpan.SetAttributes(attribute.Int("graphdb.index_update.definitions", len(definitions)))
		endStorageSpan(definitionsSpan, definitionErr)
		if definitionErr != nil {
			endStorageSpan(buildSpan, definitionErr)
			return definitionErr
		}

		_, fallbackSpan := startStorageSpan(buildCtx, "graphdb.storage.index_update.build_full_artifacts",
			tenantTraceAttr(tenantID),
			attribute.Int("graphdb.index_update.definitions", len(definitions)),
		)
		artifacts, err = buildIndexArtifactsWithDefinitions(g, version, definitions)
		fallbackSpan.SetAttributes(indexArtifactTraceAttrs("graphdb.index_update.artifacts", artifacts)...)
		endStorageSpan(fallbackSpan, err)
		if err != nil {
			endStorageSpan(buildSpan, err)
			return err
		}
		artifacts.Catalog.TenantID = tenantID

		_, decorateSpan := startStorageSpan(buildCtx, "graphdb.storage.index_update.decorate_and_reuse",
			tenantTraceAttr(tenantID),
		)
		s.decorateIndexCatalog(&artifacts.Catalog, tenantID, IndexFormatParquet)
		s.reuseUnchangedIndexCatalogObjects(tenantID, &artifacts.Catalog, previous)
		endStorageSpan(decorateSpan, nil)
	}
	buildSpan.SetAttributes(
		attribute.String("graphdb.index_update.build_mode", buildMode),
		attribute.Bool("graphdb.index_update.fallback", buildMode == "full_fallback"),
	)
	buildSpan.SetAttributes(indexArtifactTraceAttrs("graphdb.index_update.artifacts", artifacts)...)
	endStorageSpan(buildSpan, nil)
	updateSpan.SetAttributes(
		attribute.String("graphdb.index_update.build_mode", buildMode),
		attribute.Bool("graphdb.index_update.fallback", buildMode == "full_fallback"),
	)
	catalog := artifacts.Catalog

	secondaryCtx, secondarySpan := startStorageSpan(ctx, "graphdb.storage.index_update.write_secondary_indexes",
		tenantTraceAttr(tenantID),
		attribute.String("graphdb.index_update.build_mode", buildMode),
		attribute.Int("graphdb.index_update.incremental_writes", len(artifacts.IncrementalIndexWrites)),
		attribute.Int("graphdb.index_update.secondary_indexes", len(artifacts.Indexes)),
	)
	if len(artifacts.IncrementalIndexWrites) > 0 {
		err = s.writeIncrementalSecondaryIndexObjects(secondaryCtx, tenantID, artifacts.IncrementalIndexWrites)
	} else {
		err = s.writeChangedParquetSecondaryIndexesFast(secondaryCtx, tenantID, artifacts.Indexes, catalog, version)
	}
	endStorageSpan(secondarySpan, err)
	if err != nil {
		return err
	}

	edgesCtx, edgesSpan := startStorageSpan(ctx, "graphdb.storage.index_update.write_edge_shards",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.index_update.edge_shards", len(artifacts.EdgeShards)),
	)
	err = s.writeChangedParquetEdgeShardsFast(edgesCtx, tenantID, artifacts.EdgeShards, catalog, version)
	endStorageSpan(edgesSpan, err)
	if err != nil {
		return err
	}

	pagesCtx, pagesSpan := startStorageSpan(ctx, "graphdb.storage.index_update.write_entity_pages",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.index_update.entity_pages", len(artifacts.EntityPages)),
		attribute.Int("graphdb.index_update.affected_entities", len(report.AffectedEntityIDs)),
		attribute.Bool("graphdb.index_update.entity_records_enabled", s.WriteEntityRecords),
	)
	err = s.writeChangedParquetEntityPagesFast(pagesCtx, tenantID, artifacts.EntityPages, catalog, before, g, report.AffectedEntityIDs, version)
	endStorageSpan(pagesSpan, err)
	if err != nil {
		return err
	}

	currentCtx, currentSpan = startStorageSpan(ctx, "graphdb.storage.index_update.ensure_current_before_publish",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.index_update.target_version", version),
	)
	if err := s.ensureIncrementalIndexCurrent(currentCtx, tenantID, version); err != nil {
		endStorageSpan(currentSpan, err)
		return err
	}
	endStorageSpan(currentSpan, nil)

	publishCtx, publishSpan := startStorageSpan(ctx, "graphdb.storage.index_update.publish_catalog",
		append([]attribute.KeyValue{
			tenantTraceAttr(tenantID),
			attribute.Int64("graphdb.index_update.target_version", version),
		}, indexCatalogTraceAttrs("graphdb.index_update.catalog", catalog)...)...,
	)
	_, err = s.putIndexCatalogWithMetaFast(publishCtx, tenantID, catalog, previousMeta)
	endStorageSpan(publishSpan, err)
	if err != nil {
		s.deleteCachedIndexCatalog(tenantID)
		return err
	}

	currentCtx, currentSpan = startStorageSpan(ctx, "graphdb.storage.index_update.ensure_current_after_publish",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.index_update.target_version", version),
	)
	if err := s.ensureIncrementalIndexCurrent(currentCtx, tenantID, version); err != nil {
		endStorageSpan(currentSpan, err)
		return err
	}
	endStorageSpan(currentSpan, nil)
	if err := s.refreshReverseIndexAfterCommit(
		ctx,
		tenantID,
		before,
		g,
		report.AffectedEdgeIDs,
		version,
	); err != nil {
		if err := s.rebuildReverseIndex(
			ctx,
			tenantID,
			g,
			version,
		); err != nil {
			return fmt.Errorf("refresh reverse index: %w", err)
		}
	}
	return nil
}

func indexArtifactTraceAttrs(prefix string, artifacts indexBuildArtifacts) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.Int(prefix+".secondary_indexes", len(artifacts.Indexes)),
		attribute.Int(prefix+".incremental_secondary_writes", len(artifacts.IncrementalIndexWrites)),
		attribute.Int(prefix+".edge_shards", len(artifacts.EdgeShards)),
		attribute.Int(prefix+".entity_pages", len(artifacts.EntityPages)),
	}
}
