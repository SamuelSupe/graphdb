package storage

import (
	"context"
	"errors"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func (s *TenantStore) refreshParquetIndexesAfterCommit(ctx context.Context, tenantID string, previous IndexCatalog, previousMeta ObjectMeta, before *graph.Graph, g *graph.Graph, report graph.ApplyReport, version int64) error {
	if err := traceIndexUpdatePhase(ctx, tenantID, "ensure_current_before_build", func(phaseCtx context.Context) error {
		return s.ensureIncrementalIndexCurrent(phaseCtx, tenantID, version)
	}); err != nil {
		return err
	}
	mutator := s.catalogMutator()
	buildCtx, buildSpan := startStorageSpan(mutator.WithAdjacencyInheritance(ctx, previous, true), "graphdb.storage.index_update.build_artifacts", tenantTraceAttr(tenantID))
	artifacts, err := s.buildIncrementalIndexArtifacts(buildCtx, tenantID, previous, before, g, report, version)
	buildSpan.SetAttributes(attribute.String("graphdb.index_update.build_mode", "incremental"),
		attribute.Bool("graphdb.index_update.fallback", err != nil),
		attribute.Int("graphdb.index_update.artifacts.entity_pages", len(artifacts.EntityPages)))
	// A full build can recover an incremental miss; only the final error fails the parent.
	endStorageSpan(buildSpan, nil)
	if err != nil {
		if errors.Is(err, errAdjacencyIndex) {
			return err
		}
		if ctx.Err() != nil {
			return err
		}
		trace.SpanFromContext(ctx).SetAttributes(attribute.Bool("graphdb.index_update.full_build_fallback", true))
		definitions, definitionErr := s.getIndexDefinitions(ctx, tenantID)
		if definitionErr != nil {
			return definitionErr
		}
		mutator := s.catalogMutator()
		rebuildCtx := mutator.WithAdjacencyInheritance(ctx, previous, true)
		artifacts, err = s.buildAndWriteIndexArtifacts(rebuildCtx, tenantID, g, version, definitions)
		if err != nil {
			return err
		}
		artifacts.Catalog.TenantID = tenantID
		s.indexLayoutFor(ctx).decorateIndexCatalog(&artifacts.Catalog, tenantID)
		s.reuseUnchangedIndexCatalogObjects(tenantID, &artifacts.Catalog, previous)
	}
	catalog := artifacts.Catalog

	// These write disjoint immutable objects. Each phase consumes the same
	// process-wide file slots. All pages precede both catalogs.
	writes := []struct {
		name string
		run  func(context.Context) error
	}{
		{"write_secondary_indexes", func(c context.Context) error {
			if len(artifacts.IncrementalIndexWrites) > 0 {
				return s.writeIncrementalSecondaryIndexObjects(c, tenantID, artifacts.IncrementalIndexWrites)
			}
			return s.writeChangedParquetSecondaryIndexesFast(c, tenantID, artifacts.Indexes, catalog, version)
		}},
		{"write_edge_shards", func(c context.Context) error {
			return s.writeChangedParquetEdgeShardsFast(c, tenantID, artifacts.EdgeShards, catalog, version)
		}},
		{"write_entity_pages", func(c context.Context) error {
			return s.writeChangedParquetEntityPagesFast(c, tenantID, artifacts.EntityPages, catalog, before, g, report.AffectedEntityIDs, version)
		}},
	}
	if s.s3IndexOptimizations && !s.WriteEntityRecords && s.maintenance != nil && s.maintenance.encodes != nil {
		if err := runBoundedJobs(ctx, len(writes), len(writes), func(c context.Context, i int) error {
			return traceIndexUpdatePhase(c, tenantID, writes[i].name, writes[i].run)
		}); err != nil {
			return err
		}
	} else {
		for _, phase := range writes {
			if err := traceIndexUpdatePhase(ctx, tenantID, phase.name, phase.run); err != nil {
				return err
			}
		}
	}
	if err := traceIndexUpdatePhase(ctx, tenantID, "ensure_current_before_publish", func(phaseCtx context.Context) error {
		return s.ensureIncrementalIndexCurrent(phaseCtx, tenantID, version)
	}); err != nil {
		return err
	}
	reverseCtx := mutator.WithAdjacencyInheritance(ctx, previous, true)
	if err := s.refreshReverseIndexAfterCommit(
		reverseCtx,
		tenantID,
		before,
		g,
		report.AffectedEdgeIDs,
		previous.Version,
		version,
	); err != nil {
		if errors.Is(err, errAdjacencyIndex) {
			return err
		}
		if err := s.rebuildReverseIndex(
			reverseCtx,
			tenantID,
			g,
			version,
		); err != nil {
			return fmt.Errorf("refresh reverse index: %w", err)
		}
	}
	if err := s.ensureIncrementalIndexCurrent(ctx, tenantID, version); err != nil {
		return err
	}
	err = traceIndexUpdatePhase(ctx, tenantID, "publish_catalog", func(c context.Context) error {
		_, err := mutator.PublishForwardCatalog(c, tenantID, catalog, previousMeta, true)
		return err
	})
	if err != nil {
		return err
	}
	s.enqueueObsoleteIndexObjects(ctx, tenantID, previous, catalog)
	return traceIndexUpdatePhase(ctx, tenantID, "ensure_current_after_publish", func(c context.Context) error {
		return s.ensureIncrementalIndexCurrent(c, tenantID, version)
	})
}

func traceIndexUpdatePhase(ctx context.Context, tenantID, phase string, fn func(context.Context) error) error {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.index_update."+phase, tenantTraceAttr(tenantID))
	err := fn(ctx)
	endStorageSpan(span, err)
	return err
}
