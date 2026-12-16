package storage

import (
	"context"
	"errors"
	"slices"
	"sort"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/query"
)

const (
	defaultIndexDeltaOverlayMaxLag       = 16
	defaultIndexDeltaOverlayMaxMutations = 512
	maxDeltaOverlayCacheEntries          = 64
)

type deltaOverlayCacheKey struct {
	tenantID           string
	baseVersion        int64
	targetVersion      int64
	headCommitID       string
	baseHash, dataHash string
}

func deltaCacheKey(tenantID string, baseVersion int64, baseHash string, manifest Manifest) deltaOverlayCacheKey {
	return deltaOverlayCacheKey{tenantID: tenantID, baseVersion: baseVersion, targetVersion: manifest.Version, headCommitID: manifest.HeadCommitID, baseHash: baseHash, dataHash: manifest.DataHash}
}

// CommitTailDelta captures the exact net entity and edge mutations applied
// across a small contiguous commit tail (BaseVersion, TargetVersion] so
// indexed reads stay strongly consistent at Manifest.Version without waiting
// for background index rebuilds or falling back to full-graph deserialization.
type CommitTailDelta struct {
	BaseVersion              int64
	TargetVersion            int64
	UpsertedEntities         map[string]graph.Entity
	DeletedEntities          map[string]struct{}
	UpsertedEdges            map[string]graph.Edge
	DeletedEdges             map[string]struct{}
	TouchedEntityIDs         map[string]struct{}
	TouchedEdgeIDs           map[string]struct{}
	OutEdgesAdded            map[string][]graph.Edge
	InEdgesAdded             map[string][]graph.Edge
	RelationImpactDirections map[string]string
}

// DeltaOverlayLookup overlays CommitTailDelta on top of an immutable
// PersistedIndexLookup at Base.Version, presenting an exact strongly consistent
// indexed view at Delta.TargetVersion (INV-47).
type DeltaOverlayLookup struct {
	Base  *PersistedIndexLookup
	Delta *CommitTailDelta
}

var (
	_ query.IndexLookup                   = (*DeltaOverlayLookup)(nil)
	_ query.ReverseIndexLookup            = (*DeltaOverlayLookup)(nil)
	_ query.FieldIndexVisitLookup         = (*DeltaOverlayLookup)(nil)
	_ query.FilteredFieldIndexVisitLookup = (*DeltaOverlayLookup)(nil)
	_ query.FieldIndexScanLookup          = (*DeltaOverlayLookup)(nil)
	_ query.FieldIndexFilterScanLookup    = (*DeltaOverlayLookup)(nil)
	_ query.OutEdgeVisitLookup            = (*DeltaOverlayLookup)(nil)
	_ query.InEdgeVisitLookup             = (*DeltaOverlayLookup)(nil)
	_ query.BothEdgeVisitLookup           = (*DeltaOverlayLookup)(nil)
	_ query.EntityLookup                  = (*DeltaOverlayLookup)(nil)
	_ query.EntityBatchLookup             = (*DeltaOverlayLookup)(nil)
	_ query.EntityExistingBatchLookup     = (*DeltaOverlayLookup)(nil)
	_ query.EntityPageLookup              = (*DeltaOverlayLookup)(nil)
	_ query.EntityPageOrderLookup         = (*DeltaOverlayLookup)(nil)
)

func (s *TenantStore) indexDeltaOverlayMaxLag() int {
	if s.IndexDeltaOverlayMaxLag < 0 {
		return 0
	}
	if s.IndexDeltaOverlayMaxLag == 0 {
		return defaultIndexDeltaOverlayMaxLag
	}
	return s.IndexDeltaOverlayMaxLag
}

func (s *TenantStore) getCachedDeltaOverlay(k deltaOverlayCacheKey) (*CommitTailDelta, bool) {
	s.deltaOverlayMu.Lock()
	delta, ok := s.deltaOverlayCache[k]
	s.deltaOverlayMu.Unlock()
	return delta, ok
}

func (s *TenantStore) putCachedDeltaOverlay(k deltaOverlayCacheKey, delta *CommitTailDelta) {
	s.deltaOverlayMu.Lock()
	if s.deltaOverlayCache == nil {
		s.deltaOverlayCache = make(map[deltaOverlayCacheKey]*CommitTailDelta, 8)
	}
	if len(s.deltaOverlayCache) >= maxDeltaOverlayCacheEntries {
		clear(s.deltaOverlayCache)
	}
	s.deltaOverlayCache[k] = delta
	s.deltaOverlayMu.Unlock()
}

func (s *TenantStore) invalidateDeltaOverlayTenant(tenantID string) {
	s.deltaOverlayMu.Lock()
	if tenantID == "" {
		clear(s.readerSchemas)
	} else {
		delete(s.readerSchemas, tenantID)
	}
	for k := range s.deltaOverlayCache {
		if tenantID == "" || k.tenantID == tenantID {
			delete(s.deltaOverlayCache, k)
		}
	}
	s.deltaOverlayMu.Unlock()
}

// OpenIndexLookupWithOverlay opens a strongly consistent indexed query lookup
// for tenantID at the current manifest version. When the persisted index
// catalog is slightly behind manifest.Version (within IndexDeltaOverlayMaxLag),
// it builds a CommitTailDelta overlay instead of requiring a full graph load.
func (s *TenantStore) OpenIndexLookupWithOverlay(ctx context.Context, tenantID string, includeReverse bool) (query.ExecuteOptions, int64, bool, error) {
	manifest, _, err := s.getManifest(ctx, tenantID)
	if err != nil {
		return query.ExecuteOptions{}, 0, false, err
	}
	if manifest.Version <= 0 {
		return query.ExecuteOptions{}, 0, false, nil
	}
	opts, ver, ok := s.QueryOptions(ctx, tenantID, manifest.Version, includeReverse)
	if !ok || ver != manifest.Version {
		return query.ExecuteOptions{}, ver, false, nil
	}
	return opts, ver, true, nil
}

// Only certify simple, one-to-one upserts. A canonicalization to a
// different ID cannot be reconstructed by fetching the submitted IDs.
// This consumes the same resolved write set used by incremental indexing.
func withResolvedDelta(c graph.Commit, r graph.ApplyReport) graph.Commit {
	c.DeltaFingerprint = ""
	m := c.Mutations
	if !r.Changed || len(r.Suppressed) > 0 || !canIncrementIndexes(m) ||
		len(m.MergeEntities)+len(m.SplitEntities)+len(m.MarkSourceStale)+len(m.ConditionalEntities)+len(m.DeleteEntities)+len(m.DeleteEdges)+len(m.DeleteEntityRequests)+len(m.DeleteEdgeRequests) > 0 ||
		len(m.UpsertEntities) != len(r.AffectedEntityIDs) || len(m.UpsertEdges) != len(r.AffectedEdgeIDs) ||
		len(m.UpsertEntities)+len(m.UpsertEdges) > defaultIndexDeltaOverlayMaxMutations {
		return c
	}
	external := false
	for i, e := range m.UpsertEntities {
		if e.ID == "" || e.ID != r.AffectedEntityIDs[i] || (e.ExternalID != "" && e.ExternalID != e.ID) {
			return c
		}
		external = external || e.ExternalID != ""
	}
	for i, e := range m.UpsertEdges {
		if e.ID == "" || e.ID != r.AffectedEdgeIDs[i] || (e.ExternalID != "" && e.ExternalID != e.ID) {
			return c
		}
		external = external || e.ExternalID != ""
	}
	if external {
		c.DeltaFingerprint = r.DeltaFingerprint
	}
	return c
}

// Graph.populateIdentity derives "source:<source>" from provenance. A
// single exact self-binding adds no match beyond the source already present
// on the entity. Never infer that for a declared identity, alias or merge.
func simpleDeltaBaseEntity(e graph.Entity, certified bool) bool {
	if len(e.MergedFrom) != 0 {
		return false
	}
	if len(e.Identity) == 0 {
		return certified || (e.ExternalID == "" && len(e.Sources) == 0)
	}
	if !certified || len(e.Identity) != 1 || len(e.Sources) != 1 || e.Source == "" || e.ID == "" || e.ExternalID != e.ID {
		return false
	}
	source := e.Sources[0]
	return !source.Stale && source.StaleAt.IsZero() && source.Source == e.Source && source.ExternalID == e.ID && e.Identity["source:"+e.Source] == e.ID
}

// BuildCommitTailDelta constructs (or retrieves from cache) an exact
// CommitTailDelta covering commits in (baseLookup.Version, manifest.Version]
// using baseLookup batched point reads + graph.ApplyCommitInPlaceForStorageWithOptions
// on a minimal affected subgraph. Any unsupported or schema-altering mutation
// fails closed (returns ok=false) so callers fall back cleanly to a full graph load (INV-47).
func (s *TenantStore) BuildCommitTailDelta(
	ctx context.Context,
	tenantID string,
	baseLookup *PersistedIndexLookup,
	manifest Manifest,
) (*CommitTailDelta, bool, error) {
	if baseLookup == nil || baseLookup.Version <= 0 || manifest.Version <= baseLookup.Version ||
		baseLookup.TenantID != tenantID || manifest.TenantID != tenantID {
		return nil, false, nil
	}
	maxLag := s.indexDeltaOverlayMaxLag()
	if maxLag <= 0 || manifest.Version-baseLookup.Version > int64(maxLag) {
		return nil, false, nil
	}
	cacheKey := deltaCacheKey(tenantID, baseLookup.Version, baseLookup.Catalog.contentHash, manifest)
	if cached, hit := s.getCachedDeltaOverlay(cacheKey); hit {
		return cached, cached != nil, nil
	}

	// A short tail can still contain a very large physical segment. Avoid
	// fetching it speculatively before falling back to the regular reader.
	remaining := int64(8 << 20)
	for _, seg := range manifest.CommitSegments {
		if seg.LastVersion > baseLookup.Version && seg.FirstVersion <= manifest.Version && seg.Size > 0 {
			if seg.Size > remaining {
				return nil, false, nil
			}
			remaining -= seg.Size
		}
	}
	commits, ok, err := s.loadContiguousCommitTailRange(ctx, tenantID, manifest, baseLookup.Version+1, manifest.Version)
	if err != nil || !ok {
		return nil, false, err
	}

	// Track mutated entities separately from unmodified edge endpoints so
	// edge-only commits NEVER emit unmodified hub nodes into UpsertedEntities!
	mutatedEntityIDs := make(map[string]struct{})
	neededEntityIDs := make(map[string]struct{})
	touchedEdgeIDs := make(map[string]struct{})
	deletedEntityIDs := make(map[string]struct{})
	edgeSourceIDs := make(map[string]struct{})
	totalOps := 0
	allCertified := true
	if len(commits) == 0 || commits[len(commits)-1].ID != manifest.HeadCommitID {
		return nil, false, nil
	}

	// Nil in the bounded delta cache records an immutable reason to use the
	// full graph for this specific head and catalog. Missing objects, lookup
	// failures, and mutable source policies must always be checked again.
	ineligible := func() (*CommitTailDelta, bool, error) {
		if s.manifestVersions != nil && cacheKey.dataHash != "" && cacheKey.baseHash != "" && cacheKey.headCommitID != "" {
			s.putCachedDeltaOverlay(cacheKey, nil)
		}
		return nil, false, nil
	}
	for _, c := range commits {
		if c.TenantID != tenantID {
			return nil, false, nil
		}
		certified := c.DeltaFingerprint != ""
		allCertified = allCertified && certified
		m := c.Mutations
		if len(m.UpsertCITypes) > 0 || len(m.DeleteCITypes) > 0 ||
			len(m.UpsertRelationTypes) > 0 || len(m.DeleteRelationTypes) > 0 ||
			len(m.MergeEntities) > 0 || len(m.SplitEntities) > 0 ||
			len(m.MarkSourceStale) > 0 || len(m.ConditionalEntities) > 0 {
			return ineligible()
		}
		for _, ent := range m.UpsertEntities {
			id := strings.TrimSpace(ent.ID)
			if id == "" || (ent.ExternalID != "" && (!certified || ent.ExternalID != id)) || len(ent.Identity) > 0 || len(ent.Sources) > 0 || len(ent.MergedFrom) > 0 {
				return ineligible()
			}
			mutatedEntityIDs[id] = struct{}{}
			neededEntityIDs[id] = struct{}{}
			totalOps++
		}
		for _, rawID := range m.DeleteEntities {
			id := strings.TrimSpace(rawID)
			if id == "" {
				return ineligible()
			}
			mutatedEntityIDs[id] = struct{}{}
			neededEntityIDs[id] = struct{}{}
			deletedEntityIDs[id] = struct{}{}
			totalOps++
		}
		for _, req := range m.DeleteEntityRequests {
			id := strings.TrimSpace(req.ID)
			if id == "" || req.Source != "" || req.ExternalID != "" {
				return ineligible()
			}
			mutatedEntityIDs[id] = struct{}{}
			neededEntityIDs[id] = struct{}{}
			deletedEntityIDs[id] = struct{}{}
			totalOps++
		}
		for _, edge := range m.UpsertEdges {
			from := strings.TrimSpace(edge.From)
			to := strings.TrimSpace(edge.To)
			if from == "" || to == "" || strings.TrimSpace(edge.Type) == "" || (edge.ExternalID != "" && (!certified || edge.ExternalID != strings.TrimSpace(edge.ID))) || len(edge.Sources) > 0 {
				return ineligible()
			}
			// Submitted edge IDs are aliases. Both merge and triple deletion
			// resolve the persisted edge from the normalized endpoints and type.
			touchedEdgeIDs[graph.CanonicalEdgeID(edge)] = struct{}{}
			neededEntityIDs[from] = struct{}{}
			neededEntityIDs[to] = struct{}{}
			edgeSourceIDs[from] = struct{}{}
			totalOps++
		}
		// An ID alone cannot identify the two endpoints of a removed edge.
		if len(m.DeleteEdges) > 0 {
			return ineligible()
		}
		for _, req := range m.DeleteEdgeRequests {
			from := strings.TrimSpace(req.From)
			to := strings.TrimSpace(req.To)
			if strings.TrimSpace(req.Type) == "" || from == "" || to == "" || req.Source != "" {
				return ineligible()
			}
			touchedEdgeIDs[graph.CanonicalEdgeIDParts(req.Type, from, to)] = struct{}{}
			neededEntityIDs[from] = struct{}{}
			neededEntityIDs[to] = struct{}{}
			edgeSourceIDs[from] = struct{}{}
			totalOps++
		}
		if totalOps > defaultIndexDeltaOverlayMaxMutations {
			return ineligible()
		}
	}

	// Even a forward-only query must account for incoming edges removed by
	// a cascade. Do not mutate the caller's lookup or share its sync.Once.
	reverseBase := baseLookup
	if len(deletedEntityIDs) > 0 {
		if baseLookup.ReverseCatalog == nil && s.s3IndexOptimizations && s.ReadOnly {
			reverse, err := s.QueryReverseCatalog(ctx, tenantID, baseLookup.Version)
			if err != nil {
				return nil, false, nil
			}
			reverseBase = &PersistedIndexLookup{Store: s, TenantID: tenantID, Version: baseLookup.Version, Catalog: baseLookup.Catalog, ReverseCatalog: &reverse}
		}
		if reverseBase.ReverseCatalog == nil || reverseBase.ReverseCatalog.Version != baseLookup.Version {
			return nil, false, nil
		}
	}

	sourcePolicy, hasPolicy, err := s.GetSourcePolicy(ctx, tenantID)
	if err != nil {
		return nil, false, err
	}
	if hasPolicy && (len(sourcePolicy.Sources) > 0 || len(sourcePolicy.FieldAliases) > 0 || len(sourcePolicy.FieldPriorities) > 0) {
		return nil, false, nil
	}

	// Load schema at baseLookup.Version (not manifest.SnapshotVersion!) so schema
	// matches the exact base graph state before commits in (baseVersion, targetVersion].
	schemaGraph, hasSchema, err := s.readDeltaSchema(ctx, tenantID, manifest, baseLookup.Version)
	if err != nil || !hasSchema {
		return nil, false, err
	}
	schemaSnapshot := schemaGraph.Snapshot()
	for _, ct := range schemaSnapshot.CITypes {
		if len(ct.IdentityKeys) > 0 {
			return ineligible()
		}
		for _, fs := range ct.Fields {
			if fs.Unique {
				return ineligible()
			}
		}
	}
	impactDirs := make(map[string]string, len(schemaSnapshot.RelationTypes))
	for _, rt := range schemaSnapshot.RelationTypes {
		if rt.Cardinality != "" && rt.Cardinality != graph.ManyToMany {
			return ineligible()
		}
		impactDirs[rt.Name] = string(rt.ImpactDirection)
	}

	// Batch-fetch all needed base entities in ONE batched lookup call (eliminates N sequential GetEntity calls!).
	sortedEntityIDs := make([]string, 0, len(neededEntityIDs))
	for id := range neededEntityIDs {
		sortedEntityIDs = append(sortedEntityIDs, id)
	}
	sort.Strings(sortedEntityIDs)
	baseEntities, ok, err := baseLookup.GetExistingEntities(ctx, sortedEntityIDs, nil)
	if err != nil || !ok {
		return nil, false, err
	}
	if baseEntities == nil {
		baseEntities = make(map[string]graph.Entity)
	}
	// Base provenance requires a verified transition across the whole tail.
	for _, ent := range baseEntities {
		if !simpleDeltaBaseEntity(ent, allCertified) {
			return nil, false, nil
		}
	}

	// Seed ONLY relevant base edges:
	//   - For deletedEntityIDs: load ALL outgoing & incoming base edges so cascade delete is exact.
	//   - For pure edge mutations under ManyToMany: we only need base edges whose ID is in touchedEdgeIDs
	//     (NEVER fetch 10,000 unrelated hub neighbor entities!).
	baseEdges := make(map[string]graph.Edge, len(touchedEdgeIDs))
	extraEndpointIDs := make(map[string]struct{})
	for id := range edgeSourceIDs {
		if _, isDel := deletedEntityIDs[id]; isDel {
			continue
		}
		edges, ok, err := baseLookup.OutEdges(ctx, id, nil)
		if err != nil || !ok {
			return nil, false, err
		}
		for _, e := range edges {
			if _, touched := touchedEdgeIDs[e.ID]; !touched {
				continue
			}
			baseEdges[e.ID] = e
			if _, seen := baseEntities[e.To]; !seen {
				extraEndpointIDs[e.To] = struct{}{}
			}
		}
	}
	for id := range deletedEntityIDs {
		outEdges, ok, err := baseLookup.OutEdges(ctx, id, nil)
		if err != nil || !ok {
			return nil, false, err
		}
		for _, e := range outEdges {
			baseEdges[e.ID] = e
			if _, seen := baseEntities[e.To]; !seen {
				extraEndpointIDs[e.To] = struct{}{}
			}
		}
		inEdges, ok, err := reverseBase.InEdges(ctx, id, nil)
		if err != nil || !ok {
			return nil, false, err
		}
		for _, e := range inEdges {
			baseEdges[e.ID] = e
			if _, seen := baseEntities[e.From]; !seen {
				extraEndpointIDs[e.From] = struct{}{}
			}
		}
	}
	if len(extraEndpointIDs) > 0 {
		extraIDs := make([]string, 0, len(extraEndpointIDs))
		for id := range extraEndpointIDs {
			extraIDs = append(extraIDs, id)
		}
		sort.Strings(extraIDs)
		extraEnts, ok, err := baseLookup.GetExistingEntities(ctx, extraIDs, nil)
		if err != nil || !ok {
			return nil, false, err
		}
		for id, ent := range extraEnts {
			baseEntities[id] = ent
		}
	}

	snap := graph.Snapshot{
		Version:       baseLookup.Version,
		CITypes:       schemaSnapshot.CITypes,
		RelationTypes: schemaSnapshot.RelationTypes,
		Entities:      make([]graph.Entity, 0, len(baseEntities)),
		Edges:         make([]graph.Edge, 0, len(baseEdges)),
	}
	for _, ent := range baseEntities {
		snap.Entities = append(snap.Entities, ent)
	}
	for _, edge := range baseEdges {
		snap.Edges = append(snap.Edges, edge)
	}
	miniGraph, err := graph.FromSnapshot(snap)
	if err != nil {
		return nil, false, nil
	}
	for _, c := range commits {
		if !directDeltaDeletes(miniGraph, c.Mutations) {
			return nil, false, nil
		}
		applyOpts := graph.ApplyOptions{
			LegacyUntaggedMergeSemantics: manifest.LegacyMergeThrough >= c.Version,
		}
		if c.DeltaFingerprint != "" {
			next, report, applyErr := miniGraph.ApplyCommitStorageCopyWithOptions(c, applyOpts)
			if applyErr != nil || withResolvedDelta(c, report).DeltaFingerprint != c.DeltaFingerprint {
				return nil, false, nil
			}
			miniGraph = next
		} else if err := miniGraph.ApplyCommitInPlaceForStorageWithOptions(c, applyOpts); err != nil {
			// Fail closed on any apply discrepancy -> fall back to full load.
			return nil, false, nil
		}
	}

	delta := &CommitTailDelta{
		BaseVersion:              baseLookup.Version,
		TargetVersion:            manifest.Version,
		UpsertedEntities:         make(map[string]graph.Entity),
		DeletedEntities:          make(map[string]struct{}),
		UpsertedEdges:            make(map[string]graph.Edge),
		DeletedEdges:             make(map[string]struct{}),
		TouchedEntityIDs:         make(map[string]struct{}),
		TouchedEdgeIDs:           make(map[string]struct{}),
		OutEdgesAdded:            make(map[string][]graph.Edge),
		InEdgesAdded:             make(map[string][]graph.Edge),
		RelationImpactDirections: impactDirs,
	}

	// Emit ONLY entities that were actually mutated (never unmodified edge endpoints!).
	for id := range mutatedEntityIDs {
		before, existed := baseEntities[id]
		after, exists := miniGraph.GetEntity(id)
		if !exists {
			if existed {
				delta.DeletedEntities[id] = struct{}{}
				delta.TouchedEntityIDs[id] = struct{}{}
			}
			continue
		}
		if !existed || after.Version != before.Version {
			delta.UpsertedEntities[id] = after
			delta.TouchedEntityIDs[id] = struct{}{}
		}
	}

	candidateEdges := make(map[string]struct{}, len(baseEdges)+len(touchedEdgeIDs))
	for id := range baseEdges {
		candidateEdges[id] = struct{}{}
	}
	for id := range touchedEdgeIDs {
		candidateEdges[id] = struct{}{}
	}
	for id := range miniGraph.Edges.All() {
		candidateEdges[id] = struct{}{}
	}
	for id := range candidateEdges {
		after, exists := miniGraph.GetEdge(id)
		before, existed := baseEdges[id]
		if !exists {
			if existed {
				delta.DeletedEdges[id] = struct{}{}
				delta.TouchedEdgeIDs[id] = struct{}{}
			}
			continue
		}
		if !existed || after.Version != before.Version || after.From != before.From || after.To != before.To || after.Type != before.Type {
			delta.UpsertedEdges[id] = after
			delta.TouchedEdgeIDs[id] = struct{}{}
			delta.OutEdgesAdded[after.From] = append(delta.OutEdgesAdded[after.From], after)
			delta.InEdgesAdded[after.To] = append(delta.InEdgesAdded[after.To], after)
		}
	}
	for k := range delta.OutEdgesAdded {
		sort.Slice(delta.OutEdgesAdded[k], func(i, j int) bool { return delta.OutEdgesAdded[k][i].ID < delta.OutEdgesAdded[k][j].ID })
	}
	for k := range delta.InEdgesAdded {
		sort.Slice(delta.InEdgesAdded[k], func(i, j int) bool { return delta.InEdgesAdded[k][i].ID < delta.InEdgesAdded[k][j].ID })
	}
	s.putCachedDeltaOverlay(cacheKey, delta)
	return delta, true, nil
}

// A missing point lookup may be the old name of an entity merged outside
// the mini-graph. Require a direct target before each delete. A repeated
// delete in the same commit could expose an alias after its namesake goes.
func directDeltaDeletes(g *graph.Graph, m graph.Mutations) bool {
	if len(m.DeleteEntityRequests)+len(m.DeleteEntities) == 0 {
		return true
	}
	seen := make(map[string]struct{}, len(m.DeleteEntityRequests)+len(m.DeleteEntities))
	direct := func(id string) bool {
		if _, ok := seen[id]; ok || !g.Entities.Has(id) {
			return false
		}
		seen[id] = struct{}{}
		return true
	}
	for _, req := range m.DeleteEntityRequests {
		if !direct(strings.TrimSpace(req.ID)) {
			return false
		}
	}
	for _, id := range m.DeleteEntities {
		if !direct(id) {
			return false
		}
	}
	return true
}

func (s *TenantStore) loadContiguousCommitTailRange(ctx context.Context, tenantID string, manifest Manifest, startVer, endVer int64) ([]graph.Commit, bool, error) {
	if startVer <= 0 || startVer > endVer {
		return nil, false, nil
	}
	if err := checkManifestCoverage(manifest); err != nil {
		return nil, false, err
	}
	var found []graph.Commit
	var refs []CommitSegmentRef
	for _, seg := range manifest.CommitSegments {
		if seg.LastVersion >= startVer && seg.FirstVersion <= endVer {
			refs = append(refs, seg)
		}
	}
	err := s.visitCommitSegments(ctx, tenantID, refs, s.querySegmentWorkers(ctx, refs), func(items []commitSegmentItem) error {
		if err := checkSegmentHead(manifest, items); err != nil {
			return err
		}
		for _, item := range items {
			if item.Commit.Version >= startVer && item.Commit.Version <= endVer {
				found = append(found, item.Commit)
			}
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	for _, key := range manifest.CommitKeys {
		// Pre-filter loose commit keys by version before issuing an S3 GET.
		if ver, _, ok := commitIdentityFromKey(key); ok && (ver < startVer || ver > endVer) {
			continue
		}
		c, err := s.loadTenantCommit(ctx, tenantID, key)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				return nil, false, nil
			}
			return nil, false, err
		}
		if c.Version >= startVer && c.Version <= endVer {
			found = append(found, c)
		}
	}
	sort.Slice(found, func(i, j int) bool { return found[i].Version < found[j].Version })
	if int64(len(found)) != endVer-startVer+1 {
		return nil, false, nil
	}
	for i, c := range found {
		if c.Version != startVer+int64(i) {
			return nil, false, nil
		}
	}
	return found, true, nil
}

// --- DeltaOverlayLookup methods ---

func (d *DeltaOverlayLookup) GetEntity(ctx context.Context, id string, fields []string) (graph.Entity, bool, error) {
	if d == nil || d.Base == nil {
		return graph.Entity{}, false, nil
	}
	if d.Delta != nil {
		if err := ctx.Err(); err != nil {
			return graph.Entity{}, false, err
		}
		if _, del := d.Delta.DeletedEntities[id]; del {
			return graph.Entity{}, false, nil
		}
		if ent, ok := d.Delta.UpsertedEntities[id]; ok {
			return trimEntityFields(ent, fields), true, nil
		}
	}
	return d.Base.GetEntity(ctx, id, fields)
}

// BorrowEntities shares both the immutable delta and the validated base.
func (d *DeltaOverlayLookup) BorrowEntities(ctx context.Context, ids []string, out []graph.Entity) (bool, error) {
	if d == nil || d.Base == nil || len(ids) != len(out) {
		return false, nil
	}
	if d.Delta == nil {
		return d.Base.BorrowEntities(ctx, ids, out)
	}
	var baseIDs []string
	for i, id := range ids {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if _, deleted := d.Delta.DeletedEntities[id]; deleted {
			return false, nil
		}
		if _, changed := d.Delta.UpsertedEntities[id]; changed {
			if baseIDs == nil {
				baseIDs = make([]string, i, len(ids))
				copy(baseIDs, ids[:i])
			}
		} else if baseIDs != nil {
			baseIDs = append(baseIDs, id)
		}
	}
	if baseIDs == nil {
		return d.Base.BorrowEntities(ctx, ids, out)
	}
	n := len(baseIDs)
	if n > 0 {
		if ok, err := d.Base.BorrowEntities(ctx, baseIDs, out[:n]); err != nil || !ok {
			return false, err
		}
	}
	// Scatter from the end so the compacted base rows still needed
	// for earlier positions are never overwritten by delta entries.
	for i := len(ids) - 1; i >= 0; i-- {
		if entity, changed := d.Delta.UpsertedEntities[ids[i]]; changed {
			out[i] = entity
		} else {
			n--
			out[i] = out[n]
		}
	}
	return true, nil
}

func (d *DeltaOverlayLookup) GetEntities(ctx context.Context, ids []string, fields []string) (map[string]graph.Entity, bool, error) {
	return d.getEntitiesBatch(ctx, ids, fields, false)
}

func (d *DeltaOverlayLookup) GetExistingEntities(ctx context.Context, ids []string, fields []string) (map[string]graph.Entity, bool, error) {
	return d.getEntitiesBatch(ctx, ids, fields, true)
}

func (d *DeltaOverlayLookup) getEntitiesBatch(ctx context.Context, ids []string, fields []string, existingOnly bool) (map[string]graph.Entity, bool, error) {
	if d == nil || d.Base == nil {
		return nil, false, nil
	}
	out := make(map[string]graph.Entity, len(ids))
	missing := make([]string, 0, len(ids))
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if d.Delta != nil {
			if _, del := d.Delta.DeletedEntities[id]; del {
				if !existingOnly {
					return nil, false, nil
				}
				continue
			}
			if ent, ok := d.Delta.UpsertedEntities[id]; ok {
				out[id] = trimEntityFields(ent, fields)
				continue
			}
		}
		missing = append(missing, id)
	}
	if len(missing) > 0 {
		var baseRes map[string]graph.Entity
		var ok bool
		var err error
		if existingOnly {
			baseRes, ok, err = d.Base.GetExistingEntities(ctx, missing, fields)
		} else {
			baseRes, ok, err = d.Base.GetEntities(ctx, missing, fields)
		}
		if err != nil || !ok {
			return nil, ok, err
		}
		for k, v := range baseRes {
			out[k] = v
		}
	}
	return out, true, nil
}

func (d *DeltaOverlayLookup) OutEdges(ctx context.Context, from string, allowed map[string]struct{}) ([]graph.Edge, bool, error) {
	return d.collectEdges(ctx, from, allowed, "out")
}

func (d *DeltaOverlayLookup) InEdges(ctx context.Context, to string, allowed map[string]struct{}) ([]graph.Edge, bool, error) {
	return d.collectEdges(ctx, to, allowed, "in")
}

func (d *DeltaOverlayLookup) collectEdges(ctx context.Context, id string, allowed map[string]struct{}, dir string) ([]graph.Edge, bool, error) {
	edges := make([]graph.Edge, 0)
	ok, err := d.visitEdges(ctx, id, allowed, "", dir, func(e graph.Edge, _ string) (bool, error) {
		edges = append(edges, e)
		return true, nil
	})
	if !ok || err != nil {
		return nil, ok, err
	}
	return edges, true, nil
}

func (d *DeltaOverlayLookup) VisitOutEdges(ctx context.Context, from string, allowed map[string]struct{}, startEdgeID string, visit func(graph.Edge) (bool, error)) (bool, error) {
	return d.visitEdges(ctx, from, allowed, startEdgeID, "out", func(e graph.Edge, _ string) (bool, error) { return visit(e) })
}

func (d *DeltaOverlayLookup) VisitInEdges(ctx context.Context, to string, allowed map[string]struct{}, startEdgeID string, visit func(graph.Edge) (bool, error)) (bool, error) {
	return d.visitEdges(ctx, to, allowed, startEdgeID, "in", func(e graph.Edge, _ string) (bool, error) { return visit(e) })
}

func (d *DeltaOverlayLookup) VisitBothEdges(ctx context.Context, entityID string, allowed map[string]struct{}, startEdgeID string, visit func(graph.Edge, string) (bool, error)) (bool, error) {
	return d.visitEdges(ctx, entityID, allowed, startEdgeID, "both", visit)
}

// Merge only the bounded tail into the ordered base stream. A self loop
// has two distinct directions. The cursor includes both for validation.
func (d *DeltaOverlayLookup) visitEdges(ctx context.Context, id string, allowed map[string]struct{}, start, dir string, visit func(graph.Edge, string) (bool, error)) (bool, error) {
	if d == nil || d.Base == nil {
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	base := d.Base
	if dir != "in" && base.Catalog.Version != base.Version {
		return false, nil
	}
	if dir != "out" && (base.ReverseCatalog == nil || base.ReverseCatalog.Version != base.Version) {
		return false, nil
	}
	delta := d.Delta
	if delta == nil {
		return base.visitRangeEdges(ctx, id, allowed, start, dir, visit)
	}
	if _, deleted := delta.DeletedEntities[id]; deleted {
		return true, nil
	}
	var out, in []graph.Edge
	if dir != "in" {
		out = delta.OutEdgesAdded[id]
	}
	if dir != "out" {
		in = delta.InEdgesAdded[id]
	}
	// Both added lists were sorted by canonical ID when the delta was built.
	// Emit all earlier insertions, or drain the remaining tail at EOF.
	emitBefore := func(until *graph.Edge, untilDir string) (bool, error) {
		for len(out)+len(in) > 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			list, side := &out, "out"
			if len(out) == 0 || len(in) > 0 && edgeVisitLess(&in[0], "in", &out[0], "out") {
				list, side = &in, "in"
			}
			e := (*list)[0]
			if until != nil && !edgeVisitLess(&e, side, until, untilDir) {
				break
			}
			*list = (*list)[1:]
			if e.ID < start || !relationAllowedForLookup(e.Type, allowed) {
				continue
			}
			if more, err := visit(graph.CopyEdge(e), side); err != nil || !more {
				return false, err
			}
		}
		return true, nil
	}
	stopped := false
	ok, err := base.visitRangeEdges(ctx, id, allowed, start, dir, func(e graph.Edge, side string) (bool, error) {
		if _, touched := delta.TouchedEdgeIDs[e.ID]; touched {
			return true, nil
		}
		if _, deleted := delta.DeletedEntities[e.From]; deleted {
			return true, nil
		}
		if _, deleted := delta.DeletedEntities[e.To]; deleted {
			return true, nil
		}
		if more, err := emitBefore(&e, side); err != nil || !more {
			stopped = true
			return false, err
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		more, err := visit(e, side)
		stopped = !more
		return more, err
	})
	if !ok || err != nil || stopped {
		return ok, err
	}
	_, err = emitBefore(nil, "")
	return true, err
}

func (d *DeltaOverlayLookup) MatchFieldIndex(ctx context.Context, kind, field string, values []any) ([]string, bool, error) {
	if d == nil || d.Base == nil {
		return nil, false, nil
	}
	if d.Delta == nil {
		return d.Base.MatchFieldIndex(ctx, kind, field, values)
	}
	buckets, ok, err := d.Base.fieldIndexBuckets(ctx, kind, field, values, d.Base.matchFieldPostings)
	if err != nil || !ok {
		return nil, ok, err
	}
	ids := make([]string, 0, fieldMatchCapacity(buckets))
	err = d.visitFieldValues(ctx, buckets, kind, field, values, "", func(id string) (bool, error) {
		ids = append(ids, id)
		return true, nil
	})
	if err != nil {
		return nil, true, err
	}
	return ids, true, nil
}

func (d *DeltaOverlayLookup) VisitFieldIndex(ctx context.Context, kind, field string, values []any, startID string, visit func(string) (bool, error)) (bool, error) {
	if d == nil || d.Base == nil {
		return false, nil
	}
	// Preserve MatchFieldIndex's ETag validation on the base postings.
	buckets, ok, err := d.Base.fieldIndexBuckets(ctx, kind, field, values, d.Base.matchFieldPostings)
	if err != nil || !ok {
		return ok, err
	}
	if d.Delta == nil {
		return true, visitFieldBuckets(ctx, buckets, startID, visit)
	}
	return true, d.visitFieldValues(ctx, buckets, kind, field, values, startID, visit)
}

func (d *DeltaOverlayLookup) visitFieldValues(ctx context.Context, buckets [][]string, kind, field string, values []any, startID string, visit func(string) (bool, error)) error {
	wantKeys := make(map[string]struct{}, len(values))
	for _, v := range values {
		if keys, supported := secondaryIndexLookupKeys(v); supported {
			for _, k := range keys {
				wantKeys[k] = struct{}{}
			}
		}
	}
	return d.visitFieldMatches(ctx, buckets, kind, field, startID, func(k string) bool {
		_, ok := wantKeys[k]
		return ok
	}, visit)
}

func (d *DeltaOverlayLookup) VisitFilteredFieldIndex(ctx context.Context, kind, field string, filters []query.Filter, startID string, visit func(string) (bool, error)) (bool, error) {
	if d == nil || d.Base == nil {
		return false, nil
	}
	buckets, ok, err := d.Base.filteredFieldBuckets(ctx, kind, field, filters)
	if err != nil || !ok {
		return ok, err
	}
	if d.Delta == nil {
		return true, visitFieldBuckets(ctx, buckets, startID, visit)
	}
	return true, d.visitFieldMatches(ctx, buckets, kind, field, startID, query.IndexScanKeyMatcher(filters), visit)
}

// Merge the small delta as one more sorted posting list. Seek all lists to
// the inclusive cursor and stop as soon as the page is full. A touched base
// ID survives only when its latest value still matches the predicate.
func (d *DeltaOverlayLookup) visitFieldMatches(ctx context.Context, buckets [][]string, kind, field, startID string, match func(string) bool, visit func(string) (bool, error)) error {
	var changed []string
	for id, entity := range d.Delta.UpsertedEntities {
		if err := ctx.Err(); err != nil {
			return err
		}
		if id < startID || (kind != "" && entity.Kind != kind) {
			continue
		}
		if val, has := entity.Fields[field]; has {
			if key, scalar := graph.ScalarIndexKey(val); scalar && match(key) {
				changed = append(changed, id)
			}
		}
	}
	if len(changed) > 0 {
		sort.Strings(changed)
		buckets = append(buckets, changed)
	}
	return visitFieldBuckets(ctx, buckets, startID, func(id string) (bool, error) {
		if _, touched := d.Delta.TouchedEntityIDs[id]; touched {
			if _, matches := slices.BinarySearch(changed, id); !matches {
				return true, nil
			}
		}
		return visit(id)
	})
}

func (d *DeltaOverlayLookup) ScanFieldIndex(ctx context.Context, kind string, field string) (map[string][]string, bool, error) {
	if d == nil || d.Base == nil {
		return nil, false, nil
	}
	postings, ok, err := d.Base.ScanFieldIndex(ctx, kind, field)
	if err != nil || !ok {
		return nil, ok, err
	}
	return d.mergeFieldPostings(postings, kind, field, nil), true, nil
}

func (d *DeltaOverlayLookup) ScanFieldIndexWithFilters(ctx context.Context, kind string, field string, filters []query.Filter) (map[string][]string, bool, error) {
	if d == nil || d.Base == nil {
		return nil, false, nil
	}
	postings, ok, err := d.Base.ScanFieldIndexWithFilters(ctx, kind, field, filters)
	if err != nil || !ok {
		return nil, ok, err
	}
	return d.mergeFieldPostings(postings, kind, field, query.IndexScanKeyMatcher(filters)), true, nil
}

func (d *DeltaOverlayLookup) mergeFieldPostings(base map[string][]string, kind, field string, match func(string) bool) map[string][]string {
	if d.Delta == nil {
		return base
	}
	out := make(map[string][]string, len(base))
	for k, ids := range base {
		filtered := make([]string, 0, len(ids))
		for _, id := range ids {
			if _, touched := d.Delta.TouchedEntityIDs[id]; !touched {
				filtered = append(filtered, id)
			}
		}
		if len(filtered) > 0 {
			out[k] = filtered
		}
	}
	for id, ent := range d.Delta.UpsertedEntities {
		if kind != "" && ent.Kind != kind {
			continue
		}
		if val, has := ent.Fields[field]; has {
			if k, scalar := graph.ScalarIndexKey(val); scalar && (match == nil || match(k)) {
				out[k] = append(out[k], id)
			}
		}
	}
	for k := range out {
		sort.Strings(out[k])
	}
	return out
}

func (d *DeltaOverlayLookup) EntityPageOrder() string {
	if d != nil && d.Base != nil {
		return d.Base.EntityPageOrder()
	}
	return query.EntityPageOrderShard
}

func entityShardOrderLess(aID, bID string) bool {
	sa, sb := entityShardID(aID), entityShardID(bID)
	if sa != sb {
		return sa < sb
	}
	return aID < bID
}

// VisitEntities streams entities in exact (entityShardID(id), id) shard order by
// merge-interleaving Delta.UpsertedEntities with Base.VisitEntities, ensuring
// limit/cursor pagination never loses or reorders entities.
func (d *DeltaOverlayLookup) VisitEntities(ctx context.Context, kind string, fields []string, afterID string, visit func(graph.Entity) (bool, error)) (bool, error) {
	if d == nil || d.Base == nil {
		return false, nil
	}
	if d.Delta == nil {
		return d.Base.VisitEntities(ctx, kind, fields, afterID, visit)
	}
	upserted := make([]graph.Entity, 0, len(d.Delta.UpsertedEntities))
	for _, ent := range d.Delta.UpsertedEntities {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if kind != "" && ent.Kind != kind {
			continue
		}
		// The query engine must see the cursor row to validate it.
		if afterID != "" && entityShardOrderLess(ent.ID, afterID) {
			continue
		}
		upserted = append(upserted, ent)
	}
	sort.Slice(upserted, func(i, j int) bool {
		return entityShardOrderLess(upserted[i].ID, upserted[j].ID)
	})

	emit := func(ent graph.Entity) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		return visit(trimEntityFields(ent, fields))
	}
	uIdx := 0
	stopped := false
	ok, err := d.Base.VisitEntities(ctx, kind, fields, afterID, func(ent graph.Entity) (bool, error) {
		if _, touched := d.Delta.TouchedEntityIDs[ent.ID]; touched {
			return true, nil
		}
		for uIdx < len(upserted) && entityShardOrderLess(upserted[uIdx].ID, ent.ID) {
			keep, vErr := emit(upserted[uIdx])
			uIdx++
			if vErr != nil || !keep {
				stopped = true
				return false, vErr
			}
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		keep, vErr := visit(ent)
		if !keep {
			stopped = true
		}
		return keep, vErr
	})
	if err != nil || !ok || stopped {
		return ok, err
	}
	for ; uIdx < len(upserted); uIdx++ {
		keep, vErr := emit(upserted[uIdx])
		if vErr != nil || !keep {
			return true, vErr
		}
	}
	return true, nil
}
