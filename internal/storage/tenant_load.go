package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"go.opentelemetry.io/otel/attribute"
)

const manifestObjectMissingReloads = 2

var errGraphContentHashMismatch = errors.New("graph content hash mismatch")

func (s *TenantStore) Load(ctx context.Context, tenantID string) (*graph.Graph, Manifest, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return nil, Manifest{}, err
	}
	return s.loadAtLeast(ctx, tenantID, 0)
}

func (s *TenantStore) LoadAtLeast(ctx context.Context, tenantID string, minVersion int64) (*graph.Graph, Manifest, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return nil, Manifest{}, err
	}
	return s.loadAtLeast(ctx, tenantID, minVersion)
}

func (s *TenantStore) loadAtLeast(ctx context.Context, tenantID string, minVersion int64) (*graph.Graph, Manifest, error) {
	if cached, ok := s.getWriteCache(tenantID); ok {
		if cached.Manifest.Version >= minVersion {
			{
				manifest, meta, err := s.getManifest(ctx, tenantID)
				if err != nil {
					return nil, Manifest{}, err
				}
				if cachedManifestMatches(cached, manifest, meta) {
					return cloneLoadedGraph(cached)
				}
				// Versions restart after a tenant is purged and recreated.
				// Discard a cache entry whose manifest identity changed even
				// when its version is equal to or above the current manifest.
				s.deleteWriteCache(tenantID)
			}
		}
	}
	loaded, err := s.loadWithMeta(ctx, tenantID)
	if err != nil {
		return nil, Manifest{}, err
	}
	if minVersion > 0 && loaded.Manifest.Version < minVersion {
		return nil, Manifest{}, fmt.Errorf("loaded graph version %d is below required version %d", loaded.Manifest.Version, minVersion)
	}
	return loaded.Graph, loaded.Manifest, nil
}

func (s *TenantStore) advanceGraphToManifest(ctx context.Context, tenantID string, base *graph.Graph, baseManifest Manifest, target Manifest) (advanced *graph.Graph, available bool, err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.load_incremental",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.incremental.base_version", baseManifest.Version),
		attribute.Int64("graphdb.incremental.target_version", target.Version),
		attribute.Int64("graphdb.incremental.snapshot_version", target.SnapshotVersion),
	)
	reason := "available"
	applied := 0
	cloneDuration := time.Duration(0)
	replayStarted := time.Time{}
	defer func() {
		span.SetAttributes(
			attribute.Bool("graphdb.incremental.available", available),
			attribute.String("graphdb.incremental.reason", reason),
			attribute.Int("graphdb.incremental.applied_commits", applied),
			attribute.Int64("graphdb.incremental.clone_ms", cloneDuration.Milliseconds()),
		)
		if !replayStarted.IsZero() {
			span.SetAttributes(attribute.Int64("graphdb.incremental.replay_ms", time.Since(replayStarted).Milliseconds()))
		}
		endStorageSpan(span, err)
	}()
	if err := ValidateTenantID(tenantID); err != nil {
		return nil, false, err
	}
	if base == nil || base.Version != baseManifest.Version {
		reason = "invalid_base"
		return nil, false, nil
	}
	if target.TenantID != "" && target.TenantID != tenantID {
		return nil, false, fmt.Errorf("manifest tenant mismatch: path tenant %q contains tenant %q", tenantID, target.TenantID)
	}
	if target.Version <= base.Version {
		reason = "target_not_newer"
		return nil, false, nil
	}
	if target.SnapshotVersion > base.Version {
		reason = "snapshot_advanced"
		return nil, false, nil
	}
	if target.LegacyEntityMergeThrough == 0 && baseManifest.LegacyEntityMergeThrough > target.SnapshotVersion {
		// The base needed legacy replay. Resolve an unmarked newer head from
		// its own snapshot and hash before letting a writer reuse the graph.
		reason = "legacy_replay_boundary_missing"
		return nil, false, nil
	}
	cloneStarted := time.Now()
	advanced = base.Clone()
	cloneDuration = time.Since(cloneStarted)
	replayStarted = time.Now()
	for _, segment := range target.CommitSegments {
		if segment.LastVersion <= base.Version {
			continue
		}
		items, loadErr := s.loadCommitSegment(ctx, tenantID, segment)
		if loadErr != nil {
			return nil, false, loadErr
		}
		for _, item := range items {
			if item.Commit.Version > advanced.Version+1 {
				reason = "commit_gap"
				return nil, false, nil
			}
			before := advanced.Version
			if applyErr := applyManifestCommit(advanced, item.Key, item.Commit, target.LegacyEntityMergeThrough); applyErr != nil {
				return nil, false, applyErr
			}
			if advanced.Version > before {
				applied++
			}
		}
	}
	for _, commitKey := range target.CommitKeys {
		if version, _, ok := commitIdentityFromKey(commitKey); ok && version <= base.Version {
			continue
		}
		if err := s.validateTenantObjectKey(tenantID, commitKey); err != nil {
			return nil, false, err
		}
		commit, loadErr := s.getCommitObject(ctx, commitKey)
		if loadErr != nil {
			return nil, false, fmt.Errorf("load commit %q: %w", commitKey, loadErr)
		}
		if commit.TenantID != tenantID {
			return nil, false, errTenantCommitMismatch(tenantID, commitKey, commit.TenantID)
		}
		if commit.Version > advanced.Version+1 {
			reason = "commit_gap"
			return nil, false, nil
		}
		before := advanced.Version
		if applyErr := applyManifestCommit(advanced, commitKey, commit, target.LegacyEntityMergeThrough); applyErr != nil {
			return nil, false, applyErr
		}
		if advanced.Version > before {
			applied++
		}
	}
	if advanced.Version != target.Version {
		reason = "commit_gap"
		return nil, false, nil
	}
	if hasGraphContentHash(target) {
		digest, err := advanced.ContentHash()
		if err != nil {
			return nil, false, err
		}
		if digest != target.DataHash {
			reason = "content_hash_mismatch"
			return nil, false, nil
		}
	} else if _, err := advanced.ContentFingerprint(); err != nil {
		return nil, false, err
	}
	available = true
	return advanced, true, nil
}

func cloneLoadedGraph(loaded loadedGraph) (*graph.Graph, Manifest, error) {
	g, err := cloneGraph(loaded.Graph)
	if err != nil {
		return nil, Manifest{}, err
	}
	return g, loaded.Manifest, nil
}

func (s *TenantStore) CurrentManifest(ctx context.Context, tenantID string) (Manifest, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return Manifest{}, err
	}
	manifest, _, err := s.getManifest(ctx, tenantID)
	return manifest, err
}

func (s *TenantStore) CurrentVersion(ctx context.Context, tenantID string) (int64, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return 0, err
	}
	if files := s.localFileStore(); files != nil {
		if version, ok, err := files.cachedManifestVersion(ctx, s.manifestKey(tenantID)); err != nil || ok {
			return version, err
		}
	}

	manifest, _, err := s.getManifest(ctx, tenantID)
	return manifest.Version, err
}

func (s *TenantStore) loadWithMeta(ctx context.Context, tenantID string) (loaded loadedGraph, err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.load_with_meta", tenantTraceAttr(tenantID))
	defer func() {
		if err == nil {
			span.SetAttributes(append(manifestTraceAttrs("graphdb.manifest", loaded.Manifest), graphTraceAttrs("graphdb.graph", loaded.Graph)...)...)
		}
		endStorageSpan(span, err)
	}()
	if err := ValidateTenantID(tenantID); err != nil {
		return loadedGraph{}, err
	}

	manifestCtx, manifestSpan := startStorageSpan(ctx, "graphdb.storage.load.get_manifest", tenantTraceAttr(tenantID))
	manifest, meta, err := s.getManifest(manifestCtx, tenantID)
	if err == nil {
		manifestSpan.SetAttributes(manifestTraceAttrs("graphdb.manifest", manifest)...)
	}
	endStorageSpan(manifestSpan, err)
	if err != nil {
		return loadedGraph{}, err
	}
	for attempt := 0; ; attempt++ {
		span.SetAttributes(attribute.Int("graphdb.load.manifest_attempt", attempt+1))
		loaded, err = s.loadManifestGraph(ctx, tenantID, manifest, meta)
		if err == nil {
			return loaded, nil
		}
		if !errors.Is(err, ErrNotFound) || attempt >= manifestObjectMissingReloads {
			return loadedGraph{}, err
		}
		reloadCtx, reloadSpan := startStorageSpan(ctx, "graphdb.storage.load.reload_manifest_after_missing_object",
			tenantTraceAttr(tenantID),
			attribute.Int("graphdb.load.manifest_attempt", attempt+1),
		)
		s.clearWriterTenantObjectCache(tenantID)
		nextManifest, nextMeta, manifestErr := s.getManifest(reloadCtx, tenantID)
		if manifestErr == nil {
			reloadSpan.SetAttributes(append(
				manifestTraceAttrs("graphdb.manifest", nextManifest),
				attribute.Bool("graphdb.load.manifest_changed", !sameManifestReadSet(manifest, nextManifest)),
			)...)
		}
		endStorageSpan(reloadSpan, manifestErr)
		if manifestErr != nil {
			return loadedGraph{}, manifestErr
		}
		manifest, meta = nextManifest, nextMeta
	}
}

func (s *TenantStore) loadManifestGraph(ctx context.Context, tenantID string, manifest Manifest, meta ObjectMeta) (loaded loadedGraph, err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.load_manifest_graph",
		append([]attribute.KeyValue{
			tenantTraceAttr(tenantID),
		}, manifestTraceAttrs("graphdb.manifest", manifest)...)...,
	)
	defer func() {
		if err == nil {
			span.SetAttributes(graphTraceAttrs("graphdb.graph", loaded.Graph)...)
		} else {
			// These objects are required by an already-published manifest.
			// A missing or malformed dependency is a replica failure, even
			// when a task converts the returned error into a failed outcome.
			recordReplicationFailure(ctx, fmt.Errorf("load persisted graph for tenant %q: %v", tenantID, err))
		}
		endStorageSpan(span, err)
	}()

	loaded, err = s.replayManifestGraph(ctx, tenantID, manifest, meta)
	if !errors.Is(err, errGraphContentHashMismatch) || manifest.LegacyEntityMergeThrough != 0 ||
		manifestCommitTailLength(manifest) == 0 {
		return loaded, err
	}

	// Old writers did not mark their source ownership rules. Try those rules
	// only after verifying that replay with the current rules diverges. The
	// retry must pass the original hash before the boundary can be carried
	// forward by a writer. Both attempts start from the same snapshot.
	manifest.LegacyEntityMergeThrough = manifest.Version
	legacy, legacyErr := s.replayManifestGraph(ctx, tenantID, manifest, meta)
	if legacyErr != nil {
		if ctx.Err() != nil {
			return loadedGraph{}, ctx.Err()
		}
		if errors.Is(legacyErr, ErrNotFound) {
			return loadedGraph{}, legacyErr
		}
		return loadedGraph{}, err
	}
	span.SetAttributes(attribute.Int64("graphdb.manifest.legacy_entity_merge_through", manifest.LegacyEntityMergeThrough))
	return legacy, nil
}

func (s *TenantStore) replayManifestGraph(ctx context.Context, tenantID string, manifest Manifest, meta ObjectMeta) (loadedGraph, error) {
	g := graph.New()
	var err error
	if manifest.SnapshotCatalogKey != "" {
		snapshotCtx, snapshotSpan := startStorageSpan(ctx, "graphdb.storage.load_snapshot_catalog",
			tenantTraceAttr(tenantID),
			attribute.Int64("graphdb.snapshot.version", manifest.SnapshotVersion),
		)
		if err := s.validateTenantObjectKey(tenantID, manifest.SnapshotCatalogKey); err != nil {
			endStorageSpan(snapshotSpan, err)
			return loadedGraph{}, err
		}
		catalog, err := s.getShardedSnapshotCatalog(snapshotCtx, tenantID, manifest.SnapshotCatalogKey)
		if err != nil {
			endStorageSpan(snapshotSpan, err)
			return loadedGraph{}, err
		}
		snapshotSpan.SetAttributes(
			attribute.Int64("graphdb.snapshot.catalog_version", catalog.Version),
			attribute.Int("graphdb.snapshot.entity_pages", len(catalog.EntityPages)),
			attribute.Int("graphdb.snapshot.edge_shards", len(catalog.EdgeShards)),
		)
		if manifest.SnapshotVersion != 0 && catalog.Version != manifest.SnapshotVersion {
			err := fmt.Errorf("snapshot catalog version mismatch: manifest snapshot version %d catalog version %d", manifest.SnapshotVersion, catalog.Version)
			endStorageSpan(snapshotSpan, err)
			return loadedGraph{}, err
		}
		if catalog.Version > manifest.Version {
			err := fmt.Errorf("snapshot catalog version %d is ahead of manifest version %d", catalog.Version, manifest.Version)
			endStorageSpan(snapshotSpan, err)
			return loadedGraph{}, err
		}
		snapshot, loadStats, err := s.loadSnapshotFromCatalog(snapshotCtx, tenantID, catalog)
		if err != nil {
			endStorageSpan(snapshotSpan, err)
			return loadedGraph{}, err
		}
		_, buildSpan := startStorageSpan(snapshotCtx, "graphdb.storage.load_snapshot_graph_build",
			tenantTraceAttr(tenantID),
			attribute.Int("graphdb.snapshot.entities", len(snapshot.Entities)),
			attribute.Int("graphdb.snapshot.edges", len(snapshot.Edges)),
		)
		buildStarted := time.Now()
		g, err = graph.FromSnapshot(snapshot)
		buildDuration := time.Since(buildStarted)
		buildSpan.SetAttributes(attribute.Int64("graphdb.snapshot.graph_build_ms", buildDuration.Milliseconds()))
		endStorageSpan(buildSpan, err)
		snapshotSpan.SetAttributes(
			attribute.Int("graphdb.snapshot.entities", loadStats.entities),
			attribute.Int("graphdb.snapshot.edges", loadStats.edges),
			attribute.Int("graphdb.snapshot.cache_hits", loadStats.cacheHits),
			attribute.Int("graphdb.snapshot.load_concurrency", s.snapshotLoadConcurrency()),
			attribute.Int64("graphdb.snapshot.object_load_total_ms", loadStats.objectLoadDuration.Milliseconds()),
			attribute.Int64("graphdb.snapshot.parquet_decode_total_ms", loadStats.decodeDuration.Milliseconds()),
			attribute.Int64("graphdb.snapshot.sort_ms", loadStats.sortDuration.Milliseconds()),
			attribute.Int64("graphdb.snapshot.graph_build_ms", buildDuration.Milliseconds()),
		)
		snapshotSpan.SetAttributes(snapshotDecodeTimingAttrs(loadStats)...)
		endStorageSpan(snapshotSpan, err)
		if err != nil {
			return loadedGraph{}, err
		}
	} else if manifest.SnapshotKey != "" {
		snapshotCtx, snapshotSpan := startStorageSpan(ctx, "graphdb.storage.load_snapshot_record",
			tenantTraceAttr(tenantID),
			attribute.Int64("graphdb.snapshot.version", manifest.SnapshotVersion),
		)
		if err := s.validateTenantObjectKey(tenantID, manifest.SnapshotKey); err != nil {
			endStorageSpan(snapshotSpan, err)
			return loadedGraph{}, err
		}
		record, err := s.loadSnapshotRecord(snapshotCtx, manifest.SnapshotKey)
		if err != nil {
			endStorageSpan(snapshotSpan, err)
			return loadedGraph{}, err
		}
		if record.TenantID != "" && record.TenantID != tenantID {
			err := fmt.Errorf("snapshot tenant mismatch: key tenant %q object %q contains tenant %q", tenantID, manifest.SnapshotKey, record.TenantID)
			endStorageSpan(snapshotSpan, err)
			return loadedGraph{}, err
		}
		snapshot := record.Snapshot
		if err := validateSnapshotObjectIdentity(manifest.SnapshotKey, snapshot); err != nil {
			endStorageSpan(snapshotSpan, err)
			return loadedGraph{}, err
		}
		if manifest.SnapshotVersion != 0 && snapshot.Version != manifest.SnapshotVersion {
			err := fmt.Errorf("snapshot version mismatch: manifest snapshot version %d object version %d", manifest.SnapshotVersion, snapshot.Version)
			endStorageSpan(snapshotSpan, err)
			return loadedGraph{}, err
		}
		if snapshot.Version > manifest.Version {
			err := fmt.Errorf("snapshot version %d is ahead of manifest version %d", snapshot.Version, manifest.Version)
			endStorageSpan(snapshotSpan, err)
			return loadedGraph{}, err
		}
		g, err = graph.FromSnapshot(snapshot)
		snapshotSpan.SetAttributes(
			attribute.Int64("graphdb.snapshot.version", snapshot.Version),
			attribute.Int("graphdb.snapshot.entities", len(snapshot.Entities)),
			attribute.Int("graphdb.snapshot.edges", len(snapshot.Edges)),
		)
		endStorageSpan(snapshotSpan, err)
		if err != nil {
			return loadedGraph{}, err
		}
	}

	segmentsCtx, segmentsSpan := startStorageSpan(ctx, "graphdb.storage.load_commit_segments",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.commit_segments.count", len(manifest.CommitSegments)),
		attribute.Int("graphdb.commit_segments.load_concurrency", s.commitSegmentLoadConcurrency()),
	)
	segmentItems, err := s.applyCommitSegments(
		segmentsCtx, tenantID, manifest.CommitSegments, g, manifest.LegacyEntityMergeThrough,
	)
	segmentsSpan.SetAttributes(attribute.Int("graphdb.commit_segments.items", segmentItems))
	endStorageSpan(segmentsSpan, err)
	if err != nil {
		return loadedGraph{}, err
	}

	commitsCtx, commitsSpan := startStorageSpan(ctx, "graphdb.storage.load_commit_tail",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.commit_keys.count", len(manifest.CommitKeys)),
		attribute.Int("graphdb.commit_keys.load_concurrency", min(commitTailLoadConcurrency, len(manifest.CommitKeys))),
	)
	looseCommits, appliedCommits, err := s.applyCommitTail(
		commitsCtx, tenantID, manifest.CommitKeys, g, manifest.LegacyEntityMergeThrough,
	)
	commitsSpan.SetAttributes(attribute.Int("graphdb.commit_keys.applied", appliedCommits))
	endStorageSpan(commitsSpan, err)
	if err != nil {
		return loadedGraph{}, err
	}

	if g.Version != manifest.Version {
		return loadedGraph{}, fmt.Errorf("manifest version mismatch: manifest version %d loaded graph version %d", manifest.Version, g.Version)
	}
	// Legacy heads may have an empty digest or a different hash algorithm.
	var logicalBytes int64
	if hasGraphContentHash(manifest) {
		digest, size, err := g.ContentHashWithLogicalSize()
		if err != nil {
			return loadedGraph{}, err
		}
		if digest != manifest.DataHash {
			return loadedGraph{}, fmt.Errorf("%w for tenant %q at version %d", errGraphContentHashMismatch, tenantID, manifest.Version)
		}
		logicalBytes = size
	}
	commitTail := buildCommitTailCache(
		looseCommits, manifest.CommitKeys,
	)
	return loadedGraph{
		Graph: g, Manifest: manifest, Meta: meta,
		DataHash: manifest.DataHash,
		CacheBytes: writeCacheBytesForGraphWithCommitTail(
			g, logicalBytes, commitTail,
		),
		CommitTail: commitTail,
	}, nil
}

func hasGraphContentHash(manifest Manifest) bool {
	return strings.HasPrefix(manifest.DataHash, graph.ContentHashAlgorithm+":")
}

func sameManifestReadSet(a, b Manifest) bool {
	if a.Version != b.Version ||
		a.SnapshotKey != b.SnapshotKey ||
		a.SnapshotCatalogKey != b.SnapshotCatalogKey ||
		a.SnapshotVersion != b.SnapshotVersion {
		return false
	}
	if !commitSegmentsEqual(a.CommitSegments, b.CommitSegments) || len(a.CommitKeys) != len(b.CommitKeys) {
		return false
	}
	for i := range a.CommitKeys {
		if a.CommitKeys[i] != b.CommitKeys[i] {
			return false
		}
	}
	return true
}

func applyManifestCommit(g *graph.Graph, commitKey string, commit graph.Commit, legacyEntityMergeThrough int64) error {
	if err := validateCommitObjectIdentity(commitKey, commit); err != nil {
		return err
	}
	if commit.Version <= g.Version {
		return nil
	}
	if commit.Version != g.Version+1 {
		return fmt.Errorf("non-contiguous commit version %d after graph version %d in %q", commit.Version, g.Version, commitKey)
	}
	return g.ReplayCommitInPlaceForStorage(commit, commit.Version <= legacyEntityMergeThrough)
}
