package storage

import (
	"context"
	"errors"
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
	tenantID      string
	baseVersion   int64
	targetVersion int64
	headCommitID  string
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
	cacheKey := deltaOverlayCacheKey{
		tenantID:      tenantID,
		baseVersion:   baseLookup.Version,
		targetVersion: manifest.Version,
		headCommitID:  manifest.HeadCommitID,
	}
	if cached, hit := s.getCachedDeltaOverlay(cacheKey); hit {
		return cached, true, nil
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
			return nil, false, nil
		}
		for _, ent := range m.UpsertEntities {
			id := strings.TrimSpace(ent.ID)
			if id == "" || (ent.ExternalID != "" && (!certified || ent.ExternalID != id)) || len(ent.Identity) > 0 || len(ent.Sources) > 0 || len(ent.MergedFrom) > 0 {
				return nil, false, nil
			}
			mutatedEntityIDs[id] = struct{}{}
			neededEntityIDs[id] = struct{}{}
			totalOps++
		}
		for _, rawID := range m.DeleteEntities {
			id := strings.TrimSpace(rawID)
			if id == "" {
				return nil, false, nil
			}
			mutatedEntityIDs[id] = struct{}{}
			neededEntityIDs[id] = struct{}{}
			deletedEntityIDs[id] = struct{}{}
			totalOps++
		}
		for _, req := range m.DeleteEntityRequests {
			id := strings.TrimSpace(req.ID)
			if id == "" || req.Source != "" || req.ExternalID != "" {
				return nil, false, nil
			}
			mutatedEntityIDs[id] = struct{}{}
			neededEntityIDs[id] = struct{}{}
			deletedEntityIDs[id] = struct{}{}
			totalOps++
		}
		for _, edge := range m.UpsertEdges {
			eid := strings.TrimSpace(edge.ID)
			from := strings.TrimSpace(edge.From)
			to := strings.TrimSpace(edge.To)
			if eid == "" || from == "" || to == "" || (edge.ExternalID != "" && (!certified || edge.ExternalID != eid)) || len(edge.Sources) > 0 {
				return nil, false, nil
			}
			touchedEdgeIDs[eid] = struct{}{}
			neededEntityIDs[from] = struct{}{}
			neededEntityIDs[to] = struct{}{}
			edgeSourceIDs[from] = struct{}{}
			totalOps++
		}
		for _, id := range m.DeleteEdges {
			if strings.TrimSpace(id) == "" {
				return nil, false, nil
			}
			// Deleting an edge by ID alone requires knowing its From/To endpoints; fail closed.
			return nil, false, nil
		}
		for _, req := range m.DeleteEdgeRequests {
			eid := strings.TrimSpace(req.ID)
			from := strings.TrimSpace(req.From)
			to := strings.TrimSpace(req.To)
			if eid == "" || from == "" || to == "" || req.Source != "" {
				return nil, false, nil
			}
			touchedEdgeIDs[eid] = struct{}{}
			neededEntityIDs[from] = struct{}{}
			neededEntityIDs[to] = struct{}{}
			edgeSourceIDs[from] = struct{}{}
			totalOps++
		}
		if totalOps > defaultIndexDeltaOverlayMaxMutations {
			return nil, false, nil
		}
	}

	// If any entity is deleted, we MUST have the reverse index to accurately
	// discover and cascade-delete all incoming base edges!
	if len(deletedEntityIDs) > 0 && (baseLookup.ReverseCatalog == nil || baseLookup.ReverseCatalog.Version != baseLookup.Version) {
		return nil, false, nil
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
	schemaSnapshot, hasSchema, err := s.loadTenantSchemaForOverlayAtVersion(ctx, tenantID, baseLookup.Version, manifest)
	if err != nil || !hasSchema {
		return nil, false, err
	}
	for _, ct := range schemaSnapshot.CITypes {
		if len(ct.IdentityKeys) > 0 {
			return nil, false, nil
		}
		for _, fs := range ct.Fields {
			if fs.Unique {
				return nil, false, nil
			}
		}
	}
	impactDirs := make(map[string]string, len(schemaSnapshot.RelationTypes))
	for _, rt := range schemaSnapshot.RelationTypes {
		if rt.Cardinality != "" && rt.Cardinality != graph.ManyToMany {
			return nil, false, nil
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
		if len(ent.MergedFrom) > 0 || len(ent.Identity) > 0 || ((ent.ExternalID != "" || len(ent.Sources) > 0) && !allCertified) {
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
		inEdges, ok, err := baseLookup.InEdges(ctx, id, nil)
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

func (s *TenantStore) loadContiguousCommitTailRange(ctx context.Context, tenantID string, manifest Manifest, startVer, endVer int64) ([]graph.Commit, bool, error) {
	if startVer > endVer {
		return nil, false, nil
	}
	var found []graph.Commit
	for _, seg := range manifest.CommitSegments {
		if seg.LastVersion < startVer || seg.FirstVersion > endVer {
			continue
		}
		items, err := s.loadCommitSegment(ctx, tenantID, seg)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				return nil, false, nil
			}
			return nil, false, err
		}
		for _, item := range items {
			if item.Commit.Version >= startVer && item.Commit.Version <= endVer {
				found = append(found, item.Commit)
			}
		}
	}
	for _, key := range manifest.CommitKeys {
		// Pre-filter loose commit keys by version before issuing an S3 GET.
		if ver, _, ok := commitIdentityFromKey(key); ok && (ver < startVer || ver > endVer) {
			continue
		}
		c, err := s.getCommitObject(ctx, key)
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
	expected := startVer
	out := make([]graph.Commit, 0, endVer-startVer+1)
	for _, c := range found {
		if c.Version != expected {
			return nil, false, nil
		}
		out = append(out, c)
		expected++
	}
	if expected != endVer+1 {
		return nil, false, nil
	}
	return out, true, nil
}

type overlaySchemaSnapshot struct {
	CITypes       []graph.CIType
	RelationTypes []graph.RelationType
}

func (s *TenantStore) loadTenantSchemaForOverlayAtVersion(ctx context.Context, tenantID string, baseVersion int64, manifest Manifest) (overlaySchemaSnapshot, bool, error) {
	if schemaGraph, ok, err := s.ReadSchemaAtVersion(ctx, tenantID, baseVersion); err != nil {
		return overlaySchemaSnapshot{}, false, err
	} else if ok && schemaGraph != nil {
		snap := schemaGraph.Snapshot()
		return overlaySchemaSnapshot{CITypes: snap.CITypes, RelationTypes: snap.RelationTypes}, true, nil
	}
	if manifest.SnapshotVersion == baseVersion {
		if manifest.SnapshotCatalogKey != "" {
			cat, err := s.getShardedSnapshotCatalog(ctx, tenantID, manifest.SnapshotCatalogKey)
			if err == nil {
				if raw, err := s.Objects.Get(ctx, cat.Schema.Key); err == nil {
					if schema, err := decodeSnapshotSchemaObject(ctx, raw); err == nil {
						return overlaySchemaSnapshot{CITypes: schema.CITypes, RelationTypes: schema.RelationTypes}, true, nil
					}
				}
			}
		}
		if manifest.SnapshotKey != "" {
			if rec, err := s.loadSnapshotRecord(ctx, manifest.SnapshotKey); err == nil {
				return overlaySchemaSnapshot{CITypes: rec.Snapshot.CITypes, RelationTypes: rec.Snapshot.RelationTypes}, true, nil
			}
		}
	}
	return overlaySchemaSnapshot{}, false, nil
}

// --- DeltaOverlayLookup methods ---

func (d *DeltaOverlayLookup) GetEntity(ctx context.Context, id string, fields []string) (graph.Entity, bool, error) {
	if d == nil || d.Base == nil {
		return graph.Entity{}, false, nil
	}
	if d.Delta != nil {
		if _, del := d.Delta.DeletedEntities[id]; del {
			return graph.Entity{}, false, nil
		}
		if ent, ok := d.Delta.UpsertedEntities[id]; ok {
			return trimEntityFields(ent, fields), true, nil
		}
	}
	return d.Base.GetEntity(ctx, id, fields)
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

func (d *DeltaOverlayLookup) mergeEdges(base []graph.Edge, added []graph.Edge, allowed map[string]struct{}) []graph.Edge {
	out := make([]graph.Edge, 0, len(base)+len(added))
	for _, e := range base {
		if d.Delta != nil {
			if _, touched := d.Delta.TouchedEdgeIDs[e.ID]; touched {
				continue
			}
			if _, delFrom := d.Delta.DeletedEntities[e.From]; delFrom {
				continue
			}
			if _, delTo := d.Delta.DeletedEntities[e.To]; delTo {
				continue
			}
		}
		if relationAllowedForLookup(e.Type, allowed) {
			out = append(out, e)
		}
	}
	for _, e := range added {
		if relationAllowedForLookup(e.Type, allowed) {
			out = append(out, e)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (d *DeltaOverlayLookup) OutEdges(ctx context.Context, from string, allowed map[string]struct{}) ([]graph.Edge, bool, error) {
	if d == nil || d.Base == nil {
		return nil, false, nil
	}
	if d.Delta != nil {
		if _, del := d.Delta.DeletedEntities[from]; del {
			return []graph.Edge{}, true, nil
		}
	}
	base, ok, err := d.Base.OutEdges(ctx, from, allowed)
	if err != nil || !ok {
		return nil, ok, err
	}
	var added []graph.Edge
	if d.Delta != nil {
		added = d.Delta.OutEdgesAdded[from]
	}
	return d.mergeEdges(base, added, allowed), true, nil
}

func (d *DeltaOverlayLookup) InEdges(ctx context.Context, to string, allowed map[string]struct{}) ([]graph.Edge, bool, error) {
	if d == nil || d.Base == nil {
		return nil, false, nil
	}
	if d.Delta != nil {
		if _, del := d.Delta.DeletedEntities[to]; del {
			return []graph.Edge{}, true, nil
		}
	}
	base, ok, err := d.Base.InEdges(ctx, to, allowed)
	if err != nil || !ok {
		return nil, ok, err
	}
	var added []graph.Edge
	if d.Delta != nil {
		added = d.Delta.InEdgesAdded[to]
	}
	return d.mergeEdges(base, added, allowed), true, nil
}

func (d *DeltaOverlayLookup) VisitOutEdges(ctx context.Context, from string, allowed map[string]struct{}, startEdgeID string, visit func(graph.Edge) (bool, error)) (bool, error) {
	edges, ok, err := d.OutEdges(ctx, from, allowed)
	if err != nil || !ok {
		return ok, err
	}
	for _, e := range edges {
		if startEdgeID != "" && e.ID < startEdgeID {
			continue
		}
		keep, err := visit(e)
		if err != nil || !keep {
			return true, err
		}
	}
	return true, nil
}

func (d *DeltaOverlayLookup) VisitInEdges(ctx context.Context, to string, allowed map[string]struct{}, startEdgeID string, visit func(graph.Edge) (bool, error)) (bool, error) {
	edges, ok, err := d.InEdges(ctx, to, allowed)
	if err != nil || !ok {
		return ok, err
	}
	for _, e := range edges {
		if startEdgeID != "" && e.ID < startEdgeID {
			continue
		}
		keep, err := visit(e)
		if err != nil || !keep {
			return true, err
		}
	}
	return true, nil
}

func (d *DeltaOverlayLookup) VisitBothEdges(ctx context.Context, entityID string, allowed map[string]struct{}, startEdgeID string, visit func(graph.Edge, string) (bool, error)) (bool, error) {
	outEdges, ok, err := d.OutEdges(ctx, entityID, allowed)
	if err != nil || !ok {
		return ok, err
	}
	inEdges, ok, err := d.InEdges(ctx, entityID, allowed)
	if err != nil || !ok {
		return ok, err
	}
	type dirEdge struct {
		edge graph.Edge
		dir  string
	}
	merged := make([]dirEdge, 0, len(outEdges)+len(inEdges))
	for _, e := range outEdges {
		merged = append(merged, dirEdge{edge: e, dir: "out"})
	}
	for _, e := range inEdges {
		merged = append(merged, dirEdge{edge: e, dir: "in"})
	}
	sort.Slice(merged, func(i, j int) bool {
		if merged[i].edge.ID != merged[j].edge.ID {
			return merged[i].edge.ID < merged[j].edge.ID
		}
		return merged[i].dir < merged[j].dir
	})
	for _, item := range merged {
		if startEdgeID != "" && item.edge.ID < startEdgeID {
			continue
		}
		keep, err := visit(item.edge, item.dir)
		if err != nil || !keep {
			return true, err
		}
	}
	return true, nil
}

func (d *DeltaOverlayLookup) MatchFieldIndex(ctx context.Context, kind string, field string, values []any) ([]string, bool, error) {
	if d == nil || d.Base == nil {
		return nil, false, nil
	}
	baseIDs, ok, err := d.Base.MatchFieldIndex(ctx, kind, field, values)
	if err != nil || !ok {
		return nil, ok, err
	}
	if d.Delta == nil {
		return baseIDs, true, nil
	}
	wantKeys := make(map[string]struct{}, len(values))
	for _, v := range values {
		if keys, supported := secondaryIndexLookupKeys(v); supported {
			for _, k := range keys {
				wantKeys[k] = struct{}{}
			}
		}
	}
	return d.mergeFieldIDs(baseIDs, kind, field, func(k string) bool {
		_, match := wantKeys[k]
		return match
	}), true, nil
}

func (d *DeltaOverlayLookup) VisitFieldIndex(ctx context.Context, kind, field string, values []any, startID string, visit func(string) (bool, error)) (bool, error) {
	ids, ok, err := d.MatchFieldIndex(ctx, kind, field, values)
	if err != nil || !ok {
		return ok, err
	}
	for _, id := range ids {
		if startID != "" && id < startID {
			continue
		}
		keep, err := visit(id)
		if err != nil || !keep {
			return true, err
		}
	}
	return true, nil
}

func (d *DeltaOverlayLookup) VisitFilteredFieldIndex(ctx context.Context, kind, field string, filters []query.Filter, startID string, visit func(string) (bool, error)) (bool, error) {
	if d == nil || d.Base == nil {
		return false, nil
	}
	if d.Delta == nil {
		return d.Base.VisitFilteredFieldIndex(ctx, kind, field, filters, startID, visit)
	}
	var baseIDs []string
	ok, err := d.Base.VisitFilteredFieldIndex(ctx, kind, field, filters, "", func(id string) (bool, error) {
		baseIDs = append(baseIDs, id)
		return true, nil
	})
	if err != nil || !ok {
		return ok, err
	}
	merged := d.mergeFieldIDs(baseIDs, kind, field, query.IndexScanKeyMatcher(filters))
	for _, id := range merged {
		if startID != "" && id < startID {
			continue
		}
		keep, err := visit(id)
		if err != nil || !keep {
			return true, err
		}
	}
	return true, nil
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

func (d *DeltaOverlayLookup) mergeFieldIDs(baseIDs []string, kind, field string, match func(string) bool) []string {
	if d.Delta == nil {
		return baseIDs
	}
	seen := make(map[string]struct{}, len(baseIDs)+len(d.Delta.UpsertedEntities))
	out := make([]string, 0, len(baseIDs))
	for _, id := range baseIDs {
		if _, touched := d.Delta.TouchedEntityIDs[id]; touched {
			continue
		}
		if _, dup := seen[id]; !dup {
			seen[id] = struct{}{}
			out = append(out, id)
		}
	}
	for id, ent := range d.Delta.UpsertedEntities {
		if kind != "" && ent.Kind != kind {
			continue
		}
		if val, has := ent.Fields[field]; has {
			if k, scalar := graph.ScalarIndexKey(val); scalar && match(k) {
				if _, dup := seen[id]; !dup {
					seen[id] = struct{}{}
					out = append(out, id)
				}
			}
		}
	}
	sort.Strings(out)
	return out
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
		if kind != "" && ent.Kind != kind {
			continue
		}
		if afterID != "" && !entityShardOrderLess(afterID, ent.ID) {
			continue
		}
		upserted = append(upserted, ent)
	}
	sort.Slice(upserted, func(i, j int) bool {
		return entityShardOrderLess(upserted[i].ID, upserted[j].ID)
	})

	uIdx := 0
	stopped := false
	ok, err := d.Base.VisitEntities(ctx, kind, fields, afterID, func(ent graph.Entity) (bool, error) {
		if _, touched := d.Delta.TouchedEntityIDs[ent.ID]; touched {
			return true, nil
		}
		for uIdx < len(upserted) && entityShardOrderLess(upserted[uIdx].ID, ent.ID) {
			keep, vErr := visit(trimEntityFields(upserted[uIdx], fields))
			uIdx++
			if vErr != nil || !keep {
				stopped = true
				return false, vErr
			}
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
		keep, vErr := visit(trimEntityFields(upserted[uIdx], fields))
		if vErr != nil || !keep {
			return true, vErr
		}
	}
	return true, nil
}
