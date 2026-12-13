package storage

import (
	"context"
	"errors"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/query"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const UnconstrainedQueryVersion = int64(^uint64(0) >> 1)
const queryIndexBackoff = 5 * time.Second

type queryIndexFailure struct {
	version int64
	until   time.Time
}

func (s *TenantStore) QueryIndexSuppressed(tenant string, version int64) bool {
	if version <= 0 || version == UnconstrainedQueryVersion {
		return false
	}
	s.queryMu.Lock()
	defer s.queryMu.Unlock()
	failure, ok := s.queryUnavailable[tenant]
	if ok && time.Now().Before(failure.until) {
		return failure.version == version
	}
	delete(s.queryUnavailable, tenant)
	return false
}

func (s *TenantStore) MarkQueryIndexUnavailable(tenant string, version int64) {
	if version <= 0 || version == UnconstrainedQueryVersion {
		return
	}
	s.queryMu.Lock()
	defer s.queryMu.Unlock()
	if s.queryUnavailable == nil || len(s.queryUnavailable) >= 4096 {
		s.queryUnavailable = make(map[string]queryIndexFailure)
	}
	s.queryUnavailable[tenant] = queryIndexFailure{version, time.Now().Add(queryIndexBackoff)}
}

// SelectQueryRead keeps index freshness and fallback rules identical for
// buffered and streaming callers. A hot graph avoids opening disk indexes.
func (s *TenantStore) SelectQueryRead(ctx context.Context, tenant string, request query.Request, minVersion, maxVersion int64, cachedGraph bool) (query.ExecuteOptions, int64, bool) {
	if cachedGraph {
		return query.ExecuteOptions{}, 0, false
	}
	if s.QueryIndexSuppressed(tenant, maxVersion) {
		trace.SpanFromContext(ctx).SetAttributes(attribute.Bool("graphdb.query.lazy_suppressed", true))
		return query.ExecuteOptions{}, 0, false
	}
	options, version, ok := s.QueryOptions(ctx, tenant, maxVersion, query.RequiresReverseIndex(request))
	if ok && s.QueryIndexSuppressed(tenant, version) {
		trace.SpanFromContext(ctx).SetAttributes(attribute.Bool("graphdb.query.lazy_suppressed", true))
		return options, version, false
	}
	eligible := ok && version >= minVersion && query.SupportsLazyRead(request, options.PlannerStats)
	trace.SpanFromContext(ctx).SetAttributes(attribute.Bool("graphdb.query.lazy_eligible", eligible))
	return options, version, eligible
}

func (s *TenantStore) QueryOptions(
	ctx context.Context,
	tenantID string,
	maxVersion int64,
	includeReverse bool,
) (query.ExecuteOptions, int64, bool) {
	expectedVersion := maxVersion
	if maxVersion == UnconstrainedQueryVersion {
		expectedVersion = 0
	}
	catalog, err := s.QueryCatalog(ctx, tenantID, expectedVersion)
	if errors.Is(err, ErrNotFound) && expectedVersion > 0 {
		catalog, err = s.SnapshotIndexCatalogAtVersion(ctx, tenantID, expectedVersion)
		if err == nil {
			trace.SpanFromContext(ctx).SetAttributes(attribute.String("graphdb.query.lazy_catalog_source", "snapshot_catalog"), attribute.Int64("graphdb.query.lazy_catalog_version", catalog.Version))
		}
	}
	if err != nil || catalog.Version <= 0 || catalog.Version > maxVersion {
		if expectedVersion > 0 && s.indexDeltaOverlayMaxLag() > 0 {
			if opts, ok := s.tryQueryOptionsWithDeltaOverlay(ctx, tenantID, expectedVersion, includeReverse); ok {
				return opts, expectedVersion, true
			}
		}
		return query.ExecuteOptions{}, 0, false
	}
	if expectedVersion > 0 && catalog.Version < expectedVersion && s.indexDeltaOverlayMaxLag() > 0 {
		if opts, ok := s.tryQueryOptionsWithDeltaOverlayForCatalog(ctx, tenantID, catalog, expectedVersion, includeReverse); ok {
			return opts, expectedVersion, true
		}
	}
	return s.queryOptionsForCatalog(
		ctx, tenantID, catalog, includeReverse,
	), catalog.Version, true
}

func (s *TenantStore) tryQueryOptionsWithDeltaOverlay(
	ctx context.Context,
	tenantID string,
	targetVersion int64,
	includeReverse bool,
) (query.ExecuteOptions, bool) {
	// Only attempt Commit-Tail Delta Overlay when a persisted index catalog
	// already exists behind targetVersion; avoid an extra S3 manifest GET on
	// unindexed tenants.
	catalog, err := s.GetIndexCatalog(withExpectedObjectNotFound(ctx), tenantID)
	if err != nil || catalog.Version <= 0 || catalog.Version >= targetVersion {
		return query.ExecuteOptions{}, false
	}
	return s.tryQueryOptionsWithDeltaOverlayForCatalog(ctx, tenantID, catalog, targetVersion, includeReverse)
}

func (s *TenantStore) tryQueryOptionsWithDeltaOverlayForCatalog(
	ctx context.Context,
	tenantID string,
	catalog IndexCatalog,
	targetVersion int64,
	includeReverse bool,
) (query.ExecuteOptions, bool) {
	if targetVersion-catalog.Version > int64(s.indexDeltaOverlayMaxLag()) {
		return query.ExecuteOptions{}, false
	}
	manifest, _, err := s.getManifest(ctx, tenantID)
	if err != nil || manifest.Version != targetVersion {
		return query.ExecuteOptions{}, false
	}
	baseOpts := s.queryOptionsForCatalog(ctx, tenantID, catalog, true)
	baseLookup, ok := baseOpts.IndexLookup.(*PersistedIndexLookup)
	if !ok || baseLookup == nil {
		return query.ExecuteOptions{}, false
	}
	delta, eligible, err := s.BuildCommitTailDelta(ctx, tenantID, baseLookup, manifest)
	if err != nil || !eligible || delta == nil {
		return query.ExecuteOptions{}, false
	}
	overlay := &DeltaOverlayLookup{Base: baseLookup, Delta: delta}
	stats := baseOpts.PlannerStats
	stats.Version = targetVersion
	if len(delta.UpsertedEdges) > 0 {
		// Ensure newly introduced edge relation types/shards in the commit tail are
		// visible in PlannerStats so impact/traversal queries do not short-circuit to 0.
		seenFwd := make(map[string]struct{}, len(stats.EdgeShards))
		for _, es := range stats.EdgeShards {
			seenFwd[es.RelationType+"\x00"+es.Shard] = struct{}{}
		}
		seenRev := make(map[string]struct{}, len(stats.ReverseEdgeShards))
		for _, es := range stats.ReverseEdgeShards {
			seenRev[es.RelationType+"\x00"+es.Shard] = struct{}{}
		}
		for _, edge := range delta.UpsertedEdges {
			impactDir := delta.RelationImpactDirections[edge.Type]
			fwdShard := edgeShardID(edge.From)
			if _, ok := seenFwd[edge.Type+"\x00"+fwdShard]; !ok {
				seenFwd[edge.Type+"\x00"+fwdShard] = struct{}{}
				stats.EdgeShards = append(stats.EdgeShards, query.PlannerEdgeStat{
					RelationType:    edge.Type,
					ImpactDirection: impactDir,
					Shard:           fwdShard,
					EdgeCount:       1,
				})
			}
			if stats.ReverseEdgeIndexAvailable {
				revShard := edgeShardID(edge.To)
				if _, ok := seenRev[edge.Type+"\x00"+revShard]; !ok {
					seenRev[edge.Type+"\x00"+revShard] = struct{}{}
					stats.ReverseEdgeShards = append(stats.ReverseEdgeShards, query.PlannerEdgeStat{
						RelationType:    edge.Type,
						ImpactDirection: impactDir,
						Shard:           revShard,
						EdgeCount:       1,
					})
				}
			}
		}
	}
	if !includeReverse && baseLookup.ReverseCatalog == nil {
		stats.ReverseEdgeIndexAvailable = false
	}
	trace.SpanFromContext(ctx).SetAttributes(
		attribute.Bool("graphdb.query.delta_overlay", true),
		attribute.Int64("graphdb.query.delta_base_version", catalog.Version),
		attribute.Int64("graphdb.query.delta_target_version", targetVersion),
		attribute.Int("graphdb.query.delta_touched_entities", len(delta.TouchedEntityIDs)),
		attribute.Int("graphdb.query.delta_touched_edges", len(delta.TouchedEdgeIDs)),
	)
	return query.ExecuteOptions{
		PlannerStats: stats,
		IndexLookup:  overlay,
		EntityLookup: overlay,
	}, true
}

func (s *TenantStore) queryOptionsForCatalog(
	ctx context.Context,
	tenantID string,
	catalog IndexCatalog,
	includeReverse bool,
) query.ExecuteOptions {
	lookup := &PersistedIndexLookup{Store: s, TenantID: tenantID, Version: catalog.Version, Catalog: catalog}
	stats := catalog.PlannerStats()
	if includeReverse {
		reverse, err := s.QueryReverseCatalog(
			ctx, tenantID, catalog.Version,
		)
		if err == nil {
			lookup.ReverseCatalog = &reverse
			stats.ReverseEdgeIndexAvailable = true
			for _, shard := range reverse.EdgeShards {
				stats.ReverseEdgeShards = append(stats.ReverseEdgeShards, query.PlannerEdgeStat{
					RelationType:    shard.RelationType,
					ImpactDirection: shard.ImpactDirection,
					Shard:           shard.Shard,
					EdgeCount:       shard.EdgeCount,
				})
			}
		}
	}
	return query.ExecuteOptions{
		PlannerStats: stats,
		IndexLookup:  lookup,
		EntityLookup: lookup,
	}
}
