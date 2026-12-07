package storage

import (
	"context"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"golang.org/x/sync/errgroup"
)

func (s *TenantStore) buildIncrementalIndexArtifacts(ctx context.Context, tenantID string, previous IndexCatalog, before *graph.Graph, after *graph.Graph, report graph.ApplyReport, version int64) (indexBuildArtifacts, error) {
	now := mutationTime(ctx)
	catalog := cloneIndexCatalog(previous)
	catalog.LayoutVersion = CurrentObjectLayoutVersion
	catalog.TenantID = tenantID
	catalog.Version = version
	catalog.UpdatedAt = now

	var (
		indexWrites []incrementalSecondaryIndexWrite
		specs       []IndexSpec
		pages       []EntityPageData
		pageSpecs   []EntityPageSpec
		edges       []EdgeShardData
		edgeSpecs   []EdgeShard
	)
	group, buildCtx := errgroup.WithContext(ctx)
	group.Go(func() error {
		var err error
		indexWrites, specs, err = s.buildIncrementalSecondaryIndexes(buildCtx, tenantID, previous.Version, catalog.Indexes, before, after, report.AffectedEntityIDs, version, now)
		return err
	})
	group.Go(func() error {
		var err error
		pages, pageSpecs, err = s.buildIncrementalEntityPages(buildCtx, tenantID, previous.Version, catalog.EntityPages, before, after, report.AffectedEntityIDs, version, now)
		return err
	})
	group.Go(func() error {
		var err error
		edges, edgeSpecs, err = s.buildIncrementalEdgeShards(buildCtx, tenantID, previous.Version, catalog.EdgeShards, before, after, report.AffectedEdgeIDs, version, now)
		return err
	})
	if err := group.Wait(); err != nil {
		return indexBuildArtifacts{}, err
	}
	catalog.Indexes = specs
	catalog.EntityPages = pageSpecs
	catalog.EdgeShards = edgeSpecs
	sortIndexCatalog(&catalog)
	return indexBuildArtifacts{Catalog: catalog, IncrementalIndexWrites: indexWrites, EntityPages: pages, EdgeShards: edges}, nil
}

func cloneIndexCatalog(catalog IndexCatalog) IndexCatalog {
	clone := copyIndexCatalog(catalog)
	clone.contentHash = ""
	return clone
}
