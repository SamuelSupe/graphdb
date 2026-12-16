package storage

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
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

// A reader may already hold an exact graph from a previous fallback.
// When the persisted catalog is behind, replaying only new, verified
// segments avoids repeatedly opening the entire schema history.
func (s *TenantStore) preferReaderGraphForLag(ctx context.Context, tenant string, version int64, request query.Request) bool {
	observed := s.observedQueryHead(ctx, tenant, version)
	if observed == nil {
		return false
	}
	views := s.readerCaches()
	if len(views) != 1 {
		return false
	}
	c := views[0]
	c.mu.RLock()
	e, ok := c.entries[tenant]
	room := c.MaxBytes - c.bytes
	c.mu.RUnlock()
	if !ok {
		return s.preferFullHistory(ctx, tenant, observed.Manifest, room, request)
	}
	if e.graph == nil || e.graph.Version != e.manifest.Version {
		return false
	}
	exact := cacheEntryMatchesLogicalGraph(e, observed.Manifest)
	if !exact && len(s.readerAppendSegments(e.manifest, observed.Manifest)) == 0 {
		return false
	}
	// Reuse the per-request catalog read if the index has caught up.
	catalog, err := s.queryCatalogView(ctx, tenant, version)
	return err == nil && catalog.Version > 0 && catalog.Version < version && catalog.Version <= e.manifest.Version
}

// Before the first snapshot, reconstructing an uncached catalog schema
// already needs the entire history. If the graph is small and a sorted
// match would also open most entity pages, replay that history just once.
func (s *TenantStore) preferFullHistory(ctx context.Context, tenant string, head Manifest, room int64, request query.Request) bool {
	if len(request.Sort) == 0 || head.SnapshotVersion != 0 || head.SnapshotKey != "" || head.SnapshotCatalogKey != "" || len(head.CommitKeys) > 0 || len(head.CommitSegments) == 0 {
		return false
	}
	if request.Op == "profile" {
		request.Op = request.TargetOp
	}
	if request.Op != "match" {
		return false
	}
	remaining := min(int64(4<<20), room/64)
	for _, seg := range head.CommitSegments {
		if seg.Size <= 0 || seg.Size > remaining || seg.ContentHash == "" {
			return false
		}
		remaining -= seg.Size
	}
	catalog, err := s.queryCatalogView(ctx, tenant, head.Version)
	if err != nil || catalog.Version <= 0 || catalog.Version >= head.Version || len(catalog.EntityPages) == 0 {
		return false
	}
	s.deltaOverlayMu.Lock()
	schema := s.readerSchemas[tenant]
	s.deltaOverlayMu.Unlock()
	if schema != nil {
		return false
	}
	g := graph.New()
	g.Version = catalog.Version
	plan := query.PlanQueryWithStats(g, request, catalog.PlannerStats())
	return plan.Strategy == "field-index" && plan.EstimatedRows >= 4*len(catalog.EntityPages) && (request.CostLimit <= 0 || request.CostLimit >= plan.EstimatedCost)
}

// SelectQueryRead keeps index freshness and fallback rules identical for
// buffered and streaming callers. A hot graph avoids opening disk indexes.
// The returned lookup and its catalog are read-only for this request.
func (s *TenantStore) SelectQueryRead(ctx context.Context, tenant string, request query.Request, minVersion, maxVersion int64, cachedGraph bool) (query.ExecuteOptions, int64, bool) {
	if cachedGraph {
		return query.ExecuteOptions{}, 0, false
	}
	if s.QueryIndexSuppressed(tenant, maxVersion) {
		trace.SpanFromContext(ctx).SetAttributes(attribute.Bool("graphdb.query.lazy_suppressed", true))
		return query.ExecuteOptions{}, 0, false
	}
	if s.manifestVersions != nil && minVersion == maxVersion && s.preferReaderGraphForLag(ctx, tenant, maxVersion, request) {
		return query.ExecuteOptions{}, 0, false
	}
	options, version, ok := s.queryOptions(ctx, tenant, maxVersion, query.RequiresReverseIndex(request), s.queryCatalogView)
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
	return s.queryOptions(ctx, tenantID, maxVersion, includeReverse, s.QueryCatalog)
}

func (s *TenantStore) queryOptions(
	ctx context.Context,
	tenantID string,
	maxVersion int64,
	includeReverse bool,
	loadCatalog func(context.Context, string, int64) (IndexCatalog, error),
) (query.ExecuteOptions, int64, bool) {
	expectedVersion := maxVersion
	if maxVersion == UnconstrainedQueryVersion {
		expectedVersion = 0
	}
	catalog, err := loadCatalog(ctx, tenantID, expectedVersion)
	if errors.Is(err, ErrNotFound) && expectedVersion > 0 {
		catalog, err = s.querySnapshotCatalog(ctx, tenantID, expectedVersion)
		if s.manifestVersions != nil && errors.Is(err, ErrNotFound) {
			// Reopening the same missing index immediately bypasses the
			// reader's bounded negative cache. Fall back to the graph.
			return query.ExecuteOptions{}, 0, false
		}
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

// For an unindexed reader, remember a missing snapshot only for this
// graph version and only for the remaining lifetime of the negative index
// entry. Never retain a transient failure or outlive a catalog publication.
func (s *TenantStore) querySnapshotCatalog(ctx context.Context, tenant string, version int64) (IndexCatalog, error) {
	if s.manifestVersions == nil {
		return s.SnapshotIndexCatalogAtVersion(ctx, tenant, version)
	}
	s.lockMu.Lock()
	entry := s.indexCatalogCache[tenant]
	s.lockMu.Unlock()
	if !entry.meta.Exists && entry.missingSnapshotVersion == version && time.Since(entry.checkedAt) < s.lifecycleCacheTTL() {
		return IndexCatalog{}, ErrNotFound
	}
	catalog, err := s.SnapshotIndexCatalogAtVersion(ctx, tenant, version)
	if errors.Is(err, ErrNotFound) && !entry.meta.Exists && !entry.checkedAt.IsZero() {
		s.lockMu.Lock()
		if c := s.indexCatalogCache[tenant]; !c.meta.Exists && c.checkedAt == entry.checkedAt {
			c.missingSnapshotVersion = version
			s.indexCatalogCache[tenant] = c
		}
		s.lockMu.Unlock()
	}
	return catalog, err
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
	observed := s.observedQueryHead(ctx, tenantID, targetVersion)
	var head *Manifest
	if observed != nil {
		head = &observed.Manifest
	}
	var delta *CommitTailDelta
	if observed != nil && !observed.complete() {
		var hit bool
		delta, hit = s.getCachedDeltaOverlay(deltaCacheKey(tenantID, catalog.Version, catalog.contentHash, *head))
		if hit && delta == nil {
			return query.ExecuteOptions{}, false
		}
		if !hit {
			head = nil
		}
	}
	if head == nil {
		// A validator confirms a cached delta but has no commit references
		// to reconstruct it after eviction.
		manifest, err := s.queryManifestBody(ctx, tenantID)
		if err != nil || manifest.Version != targetVersion {
			return query.ExecuteOptions{}, false
		}
		head = &manifest
	}
	// Forward reads only need a reverse catalog for cascade expansion.
	baseOpts := s.queryOptionsForCatalog(ctx, tenantID, catalog, includeReverse || !s.s3IndexOptimizations || !s.ReadOnly)
	baseLookup, ok := baseOpts.IndexLookup.(*PersistedIndexLookup)
	if !ok || baseLookup == nil {
		return query.ExecuteOptions{}, false
	}
	if delta == nil {
		var eligible bool
		var err error
		delta, eligible, err = s.BuildCommitTailDelta(ctx, tenantID, baseLookup, *head)
		if err != nil || !eligible || delta == nil {
			return query.ExecuteOptions{}, false
		}
	}
	overlay := &DeltaOverlayLookup{Base: baseLookup, Delta: delta}
	stats := baseOpts.PlannerStats
	stats.Version = targetVersion
	// A schema-only catalog otherwise looks like a fully materialized
	// empty graph, even after the tail introduces its first entities.
	if len(stats.EntityPages) == 0 && len(delta.UpsertedEntities) > 0 {
		counts := make(map[string]int)
		for id := range delta.UpsertedEntities {
			counts[entityShardID(id)]++
		}
		for _, shard := range slices.Sorted(maps.Keys(counts)) {
			stats.EntityPages = append(stats.EntityPages, query.PlannerEntityPageStat{Shard: shard, EntityCount: counts[shard]})
		}
	}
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
