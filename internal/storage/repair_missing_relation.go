package storage

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

// loadManifestGraphDroppingMissingRelationTypeEdges replays the complete
// manifest while omitting only edge records that cannot be valid because their
// relation type does not exist at the point where they are loaded.
func (s *TenantStore) loadManifestGraphDroppingMissingRelationTypeEdges(
	ctx context.Context,
	tenantID string,
	manifest Manifest,
	meta ObjectMeta,
) (loadedGraph, []graph.Edge, error) {
	g := graph.New()
	dropped := make([]graph.Edge, 0)
	if manifest.SnapshotCatalogKey != "" {
		if err := s.validateTenantObjectKey(tenantID, manifest.SnapshotCatalogKey); err != nil {
			return loadedGraph{}, nil, err
		}
		catalog, err := s.getShardedSnapshotCatalog(ctx, tenantID, manifest.SnapshotCatalogKey)
		if err != nil {
			return loadedGraph{}, nil, err
		}
		if manifest.SnapshotVersion != 0 && catalog.Version != manifest.SnapshotVersion {
			return loadedGraph{}, nil, fmt.Errorf(
				"snapshot catalog version mismatch: manifest snapshot version %d catalog version %d",
				manifest.SnapshotVersion,
				catalog.Version,
			)
		}
		if catalog.Version > manifest.Version {
			return loadedGraph{}, nil, fmt.Errorf(
				"snapshot catalog version %d is ahead of manifest version %d",
				catalog.Version,
				manifest.Version,
			)
		}
		snapshot, _, err := s.loadSnapshotFromCatalog(ctx, tenantID, catalog)
		if err != nil {
			return loadedGraph{}, nil, err
		}
		g, dropped, err = graph.FromSnapshotDroppingMissingRelationTypeEdges(snapshot)
		if err != nil {
			return loadedGraph{}, dropped, err
		}
	} else if manifest.SnapshotKey != "" {
		if err := s.validateTenantObjectKey(tenantID, manifest.SnapshotKey); err != nil {
			return loadedGraph{}, nil, err
		}
		record, err := s.loadSnapshotRecord(ctx, manifest.SnapshotKey)
		if err != nil {
			return loadedGraph{}, nil, err
		}
		if record.TenantID != "" && record.TenantID != tenantID {
			return loadedGraph{}, nil, fmt.Errorf(
				"snapshot tenant mismatch: key tenant %q object %q contains tenant %q",
				tenantID,
				manifest.SnapshotKey,
				record.TenantID,
			)
		}
		if err := validateSnapshotObjectIdentity(manifest.SnapshotKey, record.Snapshot); err != nil {
			return loadedGraph{}, nil, err
		}
		if manifest.SnapshotVersion != 0 && record.Snapshot.Version != manifest.SnapshotVersion {
			return loadedGraph{}, nil, fmt.Errorf(
				"snapshot version mismatch: manifest snapshot version %d object version %d",
				manifest.SnapshotVersion,
				record.Snapshot.Version,
			)
		}
		if record.Snapshot.Version > manifest.Version {
			return loadedGraph{}, nil, fmt.Errorf(
				"snapshot version %d is ahead of manifest version %d",
				record.Snapshot.Version,
				manifest.Version,
			)
		}
		g, dropped, err = graph.FromSnapshotDroppingMissingRelationTypeEdges(record.Snapshot)
		if err != nil {
			return loadedGraph{}, dropped, err
		}
	}

	for _, segment := range manifest.CommitSegments {
		items, err := s.loadCommitSegment(ctx, tenantID, segment)
		if err != nil {
			return loadedGraph{}, dropped, err
		}
		for _, item := range items {
			removed, err := applyManifestCommitDroppingMissingRelationTypeEdges(g, item.Key, item.Commit, manifest.LegacyMergeThrough)
			dropped = append(dropped, removed...)
			if err != nil {
				return loadedGraph{}, dropped, err
			}
		}
	}
	for _, commitKey := range manifest.CommitKeys {
		if err := s.validateTenantObjectKey(tenantID, commitKey); err != nil {
			return loadedGraph{}, dropped, err
		}
		commit, err := s.getCommitObject(ctx, commitKey)
		if err != nil {
			return loadedGraph{}, dropped, fmt.Errorf("load commit %q: %w", commitKey, err)
		}
		if commit.TenantID != tenantID {
			return loadedGraph{}, dropped, errTenantCommitMismatch(tenantID, commitKey, commit.TenantID)
		}
		removed, err := applyManifestCommitDroppingMissingRelationTypeEdges(g, commitKey, commit, manifest.LegacyMergeThrough)
		dropped = append(dropped, removed...)
		if err != nil {
			return loadedGraph{}, dropped, err
		}
	}
	if g.Version != manifest.Version {
		return loadedGraph{}, dropped, fmt.Errorf(
			"manifest version mismatch: manifest version %d loaded graph version %d",
			manifest.Version,
			g.Version,
		)
	}
	if _, err := g.ContentFingerprint(); err != nil {
		return loadedGraph{}, dropped, err
	}
	return loadedGraph{
		Graph:    g,
		Manifest: manifest,
		Meta:     meta,
		DataHash: manifest.DataHash,
	}, uniqueDroppedEdges(dropped), nil
}

func applyManifestCommitDroppingMissingRelationTypeEdges(g *graph.Graph, commitKey string, commit graph.Commit, legacyMergeThrough int64) ([]graph.Edge, error) {
	if err := validateCommitObjectIdentity(commitKey, commit); err != nil {
		return nil, err
	}
	if commit.Version <= g.Version {
		return nil, nil
	}
	if commit.Version != g.Version+1 {
		return nil, fmt.Errorf(
			"non-contiguous commit version %d after graph version %d in %q",
			commit.Version,
			g.Version,
			commitKey,
		)
	}
	return g.ApplyCommitInPlaceForStorageDroppingMissingRelationTypeEdges(commit, graph.ApplyOptions{
		LegacyUntaggedMergeSemantics: commit.Version <= legacyMergeThrough,
	})
}

func uniqueDroppedEdges(edges []graph.Edge) []graph.Edge {
	if len(edges) < 2 {
		return edges
	}
	byID := make(map[string]graph.Edge, len(edges))
	for _, edge := range edges {
		byID[edge.ID] = edge
	}
	out := make([]graph.Edge, 0, len(byID))
	for _, edge := range byID {
		out = append(out, edge)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

func missingRelationTypeRepairIssues(edges []graph.Edge) []RepairIssue {
	issues := make([]RepairIssue, 0, len(edges))
	for _, edge := range edges {
		issues = append(issues, RepairIssue{
			Code:         "missing_relation_type",
			Severity:     "error",
			ResourceType: "edge",
			ResourceID:   edge.ID,
			Message:      "edge references a missing relation type",
			Repairable:   true,
			Details: map[string]any{
				"type": edge.Type,
				"from": edge.From,
				"to":   edge.To,
			},
		})
	}
	return issues
}

func (s *TenantStore) repairMissingRelationTypeEdges(ctx context.Context, tenantID string) (Manifest, int, error) {
	unlock, err := s.lockTenantMaintenance(ctx, tenantID)
	if err != nil {
		return Manifest{}, 0, err
	}
	defer unlock()
	boundCtx, err := s.acquireAndBindWriterFence(ctx, tenantID)
	if err != nil {
		return Manifest{}, 0, err
	}
	ctx = boundCtx
	if err := s.EnsureTenantWritable(ctx, tenantID); err != nil {
		return Manifest{}, 0, err
	}
	s.clearWriterObjectCacheKey(s.manifestKey(tenantID))
	manifest, meta, err := s.getManifest(ctx, tenantID)
	if err != nil {
		return Manifest{}, 0, err
	}
	loaded, dropped, err := s.loadManifestGraphDroppingMissingRelationTypeEdges(ctx, tenantID, manifest, meta)
	if err != nil {
		return Manifest{}, len(dropped), err
	}
	if len(dropped) == 0 {
		return manifest, 0, nil
	}

	repairVersion := manifest.Version + 1
	loaded.Graph.Version = repairVersion
	dataMD5, logicalBytes, err := loaded.Graph.ContentHashWithLogicalSize()
	if err != nil {
		return Manifest{}, len(dropped), err
	}
	snapshot := loaded.Graph.Snapshot()
	catalog, err := s.putShardedSnapshot(ctx, tenantID, snapshot)
	if err != nil {
		return Manifest{}, len(dropped), err
	}
	snapshotKey := s.snapshotKey(tenantID, repairVersion)
	record := snapshotRecord{
		LayoutVersion: CurrentObjectLayoutVersion,
		TenantID:      tenantID,
		Snapshot:      snapshot,
	}
	if err := s.putSnapshotRecordIfAbsentOrEquivalent(ctx, snapshotKey, record); err != nil {
		return Manifest{}, len(dropped), err
	}

	manifest.LayoutVersion = CurrentObjectLayoutVersion
	manifest.TenantID = tenantID
	manifest.Version = repairVersion
	manifest.HeadCommitID = ""
	manifest.SnapshotKey = snapshotKey
	manifest.SnapshotCatalogKey = catalog.Key
	manifest.SnapshotVersion = repairVersion
	manifest.LegacyMergeThrough = 0
	manifest.CommitSegments = nil
	manifest.CommitKeys = nil
	manifest.UpdatedAt = time.Now().UTC()
	manifest.DataHash = dataMD5
	nextMeta, err := s.putManifestMeta(ctx, tenantID, manifest, meta)
	if err != nil {
		s.deleteWriteCache(tenantID)
		return Manifest{}, len(dropped), err
	}
	s.deleteWriteCache(tenantID)
	s.setWriteCacheContext(ctx, tenantID, loadedGraph{
		Graph:      loaded.Graph,
		Manifest:   manifest,
		Meta:       nextMeta,
		DataHash:   dataMD5,
		CacheBytes: writeCacheBytesForGraph(loaded.Graph, logicalBytes),
	})
	return manifest, len(dropped), nil
}
