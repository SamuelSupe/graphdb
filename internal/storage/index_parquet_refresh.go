package storage

import (
	"context"
	"errors"
	"fmt"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"golang.org/x/sync/errgroup"
)

func (s *TenantStore) refreshParquetIndexesAfterCommit(ctx context.Context, tenantID string, previous IndexCatalog, previousMeta ObjectMeta, before *graph.Graph, g *graph.Graph, report graph.ApplyReport, version int64) error {
	if err := s.ensureIncrementalIndexCurrent(ctx, tenantID, version); err != nil {
		return err
	}
	artifacts, err := s.buildIncrementalIndexArtifacts(ctx, tenantID, previous, before, g, report, version)
	if err != nil {
		if errors.Is(err, errAdjacencyIndex) {
			return err
		}
		if ctx.Err() != nil {
			return err
		}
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
		s.decorateIndexCatalog(&artifacts.Catalog, tenantID)
		s.reuseUnchangedIndexCatalogObjects(tenantID, &artifacts.Catalog, previous)
	}
	catalog := artifacts.Catalog

	writeGroup, writeCtx := errgroup.WithContext(ctx)
	writeGroup.Go(func() error {
		if len(artifacts.IncrementalIndexWrites) > 0 {
			return s.writeIncrementalSecondaryIndexObjects(writeCtx, tenantID, artifacts.IncrementalIndexWrites)
		}
		return s.writeChangedParquetSecondaryIndexesFast(writeCtx, tenantID, artifacts.Indexes, catalog, version)
	})
	writeGroup.Go(func() error {
		return s.writeChangedParquetEdgeShardsFast(writeCtx, tenantID, artifacts.EdgeShards, catalog, version)
	})
	writeGroup.Go(func() error {
		return s.writeChangedParquetEntityPagesFast(writeCtx, tenantID, artifacts.EntityPages, catalog, before, g, report.AffectedEntityIDs, version)
	})
	if err := writeGroup.Wait(); err != nil {
		return err
	}
	if err := s.ensureIncrementalIndexCurrent(ctx, tenantID, version); err != nil {
		return err
	}
	mutator := s.catalogMutator()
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
	_, err = mutator.PublishForwardCatalog(ctx, tenantID, catalog, previousMeta, true)
	return err
}
