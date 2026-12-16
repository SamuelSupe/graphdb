package storage

import (
	"context"
	"fmt"
	"slices"
	"sort"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func cloneNonNilRelationTypes(items []graph.RelationType) []graph.RelationType {
	out := make([]graph.RelationType, len(items))
	copy(out, items)
	return out
}

// An advancing reader may need the same catalog's schema many times.
// Only hash-verified, contiguous history can stand in for replay. Versioned
// snapshot keys alone do not prove that their contents survived a restore.
type readerSchemaPrefix struct {
	segments []CommitSegmentRef
	schema   *graph.Graph
}

func (s *TenantStore) readDeltaSchema(ctx context.Context, tenant string, m Manifest, target int64) (*graph.Graph, bool, error) {
	var prefix []CommitSegmentRef
	if s.manifestVersions != nil && m.TenantID == tenant {
		prefix = deltaSchemaPrefix(m, target)
	}
	if len(prefix) == 0 {
		return s.readSchemaFromManifestAtVersion(ctx, tenant, m, target)
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	s.deltaOverlayMu.Lock()
	cached := s.readerSchemas[tenant]
	s.deltaOverlayMu.Unlock()
	var start *graph.Graph
	if cached != nil && len(cached.segments) <= len(prefix) && slices.Equal(cached.segments, prefix[:len(cached.segments)]) {
		start = cached.schema.Clone()
		if start.Version == target {
			return start, true, nil
		}
		m.CommitSegments = m.CommitSegments[len(cached.segments):]
	} else {
		start = graph.New()
	}
	g, ok, err := s.replaySchemaTail(ctx, tenant, m, target, start)
	if err != nil || !ok {
		return g, ok, err
	}
	// Bound retained logical schema and references separately. Callers
	// retain ownership of both the manifest slice and the returned graph.
	if _, size, hashErr := g.ContentHashWithLogicalSize(); hashErr == nil && size <= 256<<10 {
		item := &readerSchemaPrefix{segments: slices.Clone(prefix), schema: g.Clone()}
		s.deltaOverlayMu.Lock()
		if s.readerSchemas == nil {
			s.readerSchemas = make(map[string]*readerSchemaPrefix)
		}
		if len(s.readerSchemas) >= 8 && s.readerSchemas[tenant] == nil {
			clear(s.readerSchemas)
		}
		s.readerSchemas[tenant] = item
		s.deltaOverlayMu.Unlock()
	}
	return g, true, nil
}

func deltaSchemaPrefix(m Manifest, target int64) []CommitSegmentRef {
	if m.SnapshotVersion != 0 || m.SnapshotKey != "" || m.SnapshotCatalogKey != "" || len(m.CommitKeys) != 0 || target <= 0 || target > m.Version {
		return nil
	}
	var last int64
	remaining := 256 << 10
	end := 0
	for i, ref := range m.CommitSegments {
		if ref.FirstVersion != last+1 || ref.LastVersion < ref.FirstVersion || ref.LastVersion > m.Version || ref.ContentHash == "" || ref.Key == "" || int64(ref.Count) != ref.LastVersion-last {
			return nil
		}
		last = ref.LastVersion
		if last <= target {
			remaining -= 96 + len(ref.Key) + len(ref.ContentHash) + len(ref.Codec)
			if remaining < 0 {
				return nil
			}
			if last == target {
				end = i + 1
			}
		}
	}
	if last != m.Version {
		return nil
	}
	return m.CommitSegments[:end]
}

// ReadCurrentSchema replays only schema mutations. A sharded snapshot does not
// require loading its entity or edge pages into the control process.
func (s *TenantStore) ReadCurrentSchema(ctx context.Context, tenant string) (*graph.Graph, Manifest, error) {
	manifest, err := s.CurrentManifest(ctx, tenant)
	if err != nil {
		return nil, manifest, err
	}
	g, ok, err := s.readSchemaFromManifestAtVersion(ctx, tenant, manifest, manifest.Version)
	if err != nil {
		return nil, manifest, err
	}
	if !ok {
		return nil, manifest, fmt.Errorf("schema replay did not reach the published version")
	}
	return g, manifest, nil
}

// ReadSchemaAtVersion reconstructs the tenant schema at targetVersion from the
// current manifest's base snapshot and commit tail. Returns ok=false if
// targetVersion is older than manifest.SnapshotVersion or beyond manifest.Version
// so indexed snapshot streaming never mixes schema and data across versions (P1-R7-26).
func (s *TenantStore) ReadSchemaAtVersion(ctx context.Context, tenant string, targetVersion int64) (*graph.Graph, bool, error) {
	manifest, err := s.queryManifestBody(ctx, tenant)
	if err != nil {
		return nil, false, err
	}
	return s.readSchemaFromManifestAtVersion(ctx, tenant, manifest, targetVersion)
}

func (s *TenantStore) readSchemaFromManifestAtVersion(ctx context.Context, tenant string, manifest Manifest, targetVersion int64) (*graph.Graph, bool, error) {
	if targetVersion < 0 || targetVersion > manifest.Version {
		return nil, false, nil
	}
	if manifest.SnapshotVersion > targetVersion {
		return nil, false, nil
	}
	if err := checkManifestCoverage(manifest); err != nil {
		return nil, false, err
	}
	g := graph.New()
	if manifest.SnapshotCatalogKey != "" {
		catalog, err := s.getShardedSnapshotCatalog(ctx, tenant, manifest.SnapshotCatalogKey)
		if err != nil {
			return nil, false, err
		}
		if catalog.Version != manifest.SnapshotVersion || catalog.Version > manifest.Version || s.validateTenantObjectKey(tenant, catalog.Schema.Key) != nil {
			return nil, false, fmt.Errorf("invalid schema snapshot reference")
		}
		data, err := s.Objects.Get(ctx, catalog.Schema.Key)
		if err != nil {
			return nil, false, err
		}
		schema, err := decodeSnapshotSchemaObject(ctx, data)
		if err != nil {
			return nil, false, err
		}
		if schema.TenantID != tenant || schema.Version != catalog.Version || snapshotSchemaContentHash(schema) != catalog.Schema.ContentHash {
			return nil, false, fmt.Errorf("schema snapshot integrity mismatch")
		}
		g, err = graph.FromSnapshot(graph.Snapshot{Version: schema.Version, CITypes: schema.CITypes, RelationTypes: cloneNonNilRelationTypes(schema.RelationTypes)})
		if err != nil {
			return nil, false, err
		}
	} else if manifest.SnapshotKey != "" {
		if err := s.validateTenantObjectKey(tenant, manifest.SnapshotKey); err != nil {
			return nil, false, err
		}
		objects, err := s.Objects.List(ctx, manifest.SnapshotKey)
		if err != nil {
			return nil, false, err
		}
		found := false
		for _, object := range objects {
			if object.Key == manifest.SnapshotKey {
				found = true
				if object.Size > 64<<20 {
					return nil, false, fmt.Errorf("%w: compact the legacy snapshot into sharded pages before conversion", ErrInvalidArgument)
				}
			}
		}
		if !found {
			return nil, false, fmt.Errorf("schema snapshot is missing")
		}
		record, err := s.loadSnapshotRecord(ctx, manifest.SnapshotKey)
		if err != nil {
			return nil, false, err
		}
		if record.TenantID != tenant || record.Version != manifest.SnapshotVersion {
			return nil, false, fmt.Errorf("schema snapshot identity mismatch")
		}
		g, err = graph.FromSnapshot(graph.Snapshot{Version: record.Version, CITypes: record.CITypes, RelationTypes: cloneNonNilRelationTypes(record.RelationTypes)})
		if err != nil {
			return nil, false, err
		}
	}
	return s.replaySchemaTail(ctx, tenant, manifest, targetVersion, g)
}

func (s *TenantStore) replaySchemaTail(ctx context.Context, tenant string, manifest Manifest, targetVersion int64, g *graph.Graph) (*graph.Graph, bool, error) {
	if g.Version == targetVersion {
		return g, true, nil
	}
	apply := func(key string, commit graph.Commit) error {
		if commit.TenantID != tenant {
			return errTenantCommitMismatch(tenant, key, commit.TenantID)
		}
		commit.Mutations = graph.Mutations{UpsertCITypes: commit.Mutations.UpsertCITypes, DeleteCITypes: commit.Mutations.DeleteCITypes, UpsertRelationTypes: commit.Mutations.UpsertRelationTypes, DeleteRelationTypes: commit.Mutations.DeleteRelationTypes}
		return applyManifestCommit(g, key, commit, 0)
	}
	segments := append([]CommitSegmentRef(nil), manifest.CommitSegments...)
	sort.Slice(segments, func(i, j int) bool { return segments[i].FirstVersion < segments[j].FirstVersion })
	for i, ref := range segments {
		if ref.FirstVersion > targetVersion {
			segments = segments[:i]
			break
		}
		if ref.LastVersion >= targetVersion {
			segments = segments[:i+1]
			break
		}
	}
	err := s.visitCommitSegments(ctx, tenant, segments, s.querySegmentWorkers(ctx, segments), func(items []commitSegmentItem) error {
		if err := checkSegmentHead(manifest, items); err != nil {
			return err
		}
		for _, item := range items {
			if item.Commit.Version <= g.Version {
				continue
			}
			if item.Commit.Version > targetVersion {
				break
			}
			if err := apply(item.Key, item.Commit); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	if g.Version == targetVersion {
		return g, true, nil
	}
	for _, key := range manifest.CommitKeys {
		if err := s.validateTenantObjectKey(tenant, key); err != nil {
			return nil, false, err
		}
		commit, err := s.getCommitObject(ctx, key)
		if err != nil {
			return nil, false, err
		}
		if commit.Version <= g.Version {
			continue
		}
		if commit.Version > targetVersion {
			break
		}
		if err := apply(key, commit); err != nil {
			return nil, false, err
		}
		if g.Version == targetVersion {
			return g, true, nil
		}
	}
	if g.Version != targetVersion {
		return nil, false, nil
	}
	return g, true, nil
}
