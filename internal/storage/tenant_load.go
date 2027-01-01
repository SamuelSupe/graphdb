package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const manifestObjectMissingReloads = 2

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
	var loaded loadedGraph
	var err error
	if cached, ok := s.getWriteCache(tenantID); ok && cached.Manifest.Version >= minVersion {
		manifest, meta, manifestErr := s.getManifest(ctx, tenantID)
		if manifestErr != nil {
			return nil, Manifest{}, manifestErr
		}
		if cachedManifestMatches(cached, manifest, meta) {
			return cloneLoadedGraph(cached)
		}
		// Versions can restart after purge. Reuse the authoritative head,
		// never the stale graph, even when the version numbers are equal.
		s.deleteWriteCache(tenantID)
		loaded, err = s.loadGraphWithManifestRetry(ctx, tenantID, manifest, meta)
	} else {
		loaded, err = s.loadWithMeta(ctx, tenantID)
	}
	if err != nil {
		return nil, Manifest{}, err
	}
	if minVersion > 0 && loaded.Manifest.Version < minVersion {
		return nil, Manifest{}, &VersionBelowRequiredError{
			Subject:         "loaded graph",
			VisibleVersion:  loaded.Manifest.Version,
			RequiredVersion: minVersion,
		}
	}
	return loaded.Graph, loaded.Manifest, nil
}

// A short, strictly appended tail can share the unchanged parts of an
// immutable reader graph. Repacked histories and legacy commits keep the
// general replay path. The resulting graph still needs full hash verification.
func (s *TenantStore) readerAppendSegments(base, target Manifest) []CommitSegmentRef {
	if s.manifestVersions == nil || base.TenantID != target.TenantID || base.Version <= 0 || target.Version <= base.Version ||
		base.SnapshotVersion != target.SnapshotVersion || base.SnapshotKey != target.SnapshotKey || base.SnapshotCatalogKey != target.SnapshotCatalogKey ||
		target.Version-base.Version > defaultIndexDeltaOverlayMaxLag || len(base.CommitKeys) != 0 || len(target.CommitKeys) != 0 ||
		base.LegacyMergeThrough != target.LegacyMergeThrough || target.LegacyMergeThrough > base.Version ||
		!strings.HasPrefix(target.DataHash, graph.ContentHashAlgorithm+":") || base.DataHash == "" || target.HeadCommitID == "" {
		return nil
	}
	n := len(base.CommitSegments)
	if n >= len(target.CommitSegments) || !commitSegmentsEqual(base.CommitSegments, target.CommitSegments[:n]) {
		return nil
	}
	if n == 0 && base.SnapshotVersion != base.Version || n > 0 && base.CommitSegments[n-1].LastVersion != base.Version {
		return nil
	}
	refs := target.CommitSegments[n:]
	v := base.Version
	for _, ref := range refs {
		if ref.Size <= 0 || ref.Size > 256<<10 || ref.ContentHash == "" || ref.FirstVersion != v+1 || ref.LastVersion < ref.FirstVersion || ref.LastVersion > target.Version || int64(ref.Count) != ref.LastVersion-v {
			return nil
		}
		v = ref.LastVersion
	}
	if v != target.Version {
		return nil
	}
	return refs
}

func (s *TenantStore) advanceReaderSegments(ctx context.Context, tenant string, base *graph.Graph, refs []CommitSegmentRef, headID string) (*graph.Graph, error) {
	commits := make([]graph.Commit, 0, refs[len(refs)-1].LastVersion-base.Version)
	err := s.visitCommitSegments(ctx, tenant, refs, s.querySegmentWorkers(ctx, refs), func(items []commitSegmentItem) error {
		for _, item := range items {
			if item.Commit.Version != base.Version+int64(len(commits))+1 {
				return fmt.Errorf("non-contiguous incremental commit %d", item.Commit.Version)
			}
			commits = append(commits, item.Commit)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(commits) == 0 || commits[len(commits)-1].ID != headID {
		return nil, nil
	}
	next, _, err := base.ApplyCommitBatchStorageCopyWithOptions(commits, nil)
	if errors.Is(err, graph.ErrBatchApplyRequiresIsolation) {
		return nil, nil
	}
	return next, err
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
	// Paths and version numbers can be reused after a restore. Old hash
	// formats cannot certify the result of replay on a cached prefix.
	if !hasVerifiableGraphHash(target) {
		reason = "unverifiable_target"
		return nil, false, nil
	}
	if target.SnapshotVersion > base.Version {
		reason = "snapshot_advanced"
		return nil, false, nil
	}
	if err := checkManifestCoverage(target); err != nil {
		reason = "invalid_commit_tail"
		return nil, false, nil
	}
	if target.SnapshotVersion != baseManifest.SnapshotVersion ||
		target.SnapshotKey != baseManifest.SnapshotKey ||
		target.SnapshotCatalogKey != baseManifest.SnapshotCatalogKey {
		reason = "snapshot_lineage_changed"
		return nil, false, nil
	}
	if baseManifest.Version > baseManifest.SnapshotVersion {
		baseInSegment := false
		for _, segment := range target.CommitSegments {
			if segment.FirstVersion <= baseManifest.Version && baseManifest.Version <= segment.LastVersion {
				baseInSegment = true
				break
			}
		}
		baseInCommitKeys := false
		for _, commitKey := range target.CommitKeys {
			if version, commitID, ok := commitIdentityFromKey(commitKey); ok && version == baseManifest.Version {
				if baseManifest.HeadCommitID != "" && commitID != baseManifest.HeadCommitID {
					reason = "lineage_mismatch"
					return nil, false, nil
				}
				baseInCommitKeys = true
				break
			}
		}
		if !baseInSegment && !baseInCommitKeys {
			reason = "lineage_mismatch"
			return nil, false, nil
		}
	}
	if refs := s.readerAppendSegments(baseManifest, target); len(refs) > 0 {
		replayStarted = time.Now()
		advanced, err = s.advanceReaderSegments(ctx, tenantID, base, refs, target.HeadCommitID)
		if err != nil {
			return nil, false, err
		}
		if advanced == nil {
			reason = "isolated_replay_required"
			return nil, false, nil
		}
		applied = int(advanced.Version - base.Version)
	} else {
		cloneStarted := time.Now()
		advanced = base.Clone()
		cloneDuration = time.Since(cloneStarted)
		replayStarted = time.Now()
		sawUntagged := false
		for _, segment := range target.CommitSegments {
			if segment.LastVersion <= base.Version {
				continue
			}
			items, loadErr := s.loadCommitSegment(ctx, tenantID, segment)
			if loadErr != nil {
				return nil, false, loadErr
			}
			if err := checkSegmentHead(target, items); err != nil {
				return nil, false, err
			}
			for _, item := range items {
				if item.Commit.Version == baseManifest.Version && baseManifest.HeadCommitID != "" && item.Commit.ID != baseManifest.HeadCommitID {
					reason = "lineage_mismatch"
					return nil, false, nil
				}
				if item.Commit.Version > advanced.Version+1 {
					reason = "commit_gap"
					return nil, false, nil
				}
				before := advanced.Version
				if item.Commit.Version > before && item.Commit.MergeSemantics == 0 {
					sawUntagged = true
				}
				if applyErr := applyManifestCommit(advanced, item.Key, item.Commit, target.LegacyMergeThrough); applyErr != nil {
					if sawUntagged {
						reason = "untagged_replay_fallback"
						return nil, false, nil
					}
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
			if commit.Version > before && commit.MergeSemantics == 0 {
				sawUntagged = true
			}
			if applyErr := applyManifestCommit(advanced, commitKey, commit, target.LegacyMergeThrough); applyErr != nil {
				if sawUntagged {
					reason = "untagged_replay_fallback"
					return nil, false, nil
				}
				return nil, false, applyErr
			}
			if advanced.Version > before {
				applied++
			}
		}
	}
	if advanced.Version != target.Version {
		reason = "commit_gap"
		return nil, false, nil
	}
	digest, hashErr := advanced.ContentHash()
	if hashErr != nil {
		return nil, false, hashErr
	}
	if digest != target.DataHash {
		reason = "hash_mismatch"
		return nil, false, nil
	}
	if _, err := advanced.ContentFingerprint(); err != nil {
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
	return g, cloneManifest(loaded.Manifest), nil
}

func (s *TenantStore) CurrentManifest(ctx context.Context, tenantID string) (Manifest, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return Manifest{}, err
	}
	manifest, _, err := s.getManifest(ctx, tenantID)
	return manifest, err
}

func (s *TenantStore) CurrentVersion(ctx context.Context, tenantID string) (int64, error) {
	probe, err := s.currentVersionProbe(ctx, tenantID)
	return probe.Version, err
}

// A cached version or a 304 may have no read set. Complete manifests are
// only needed for rebuilding, never for verifying a cached delta.
func (s *TenantStore) currentVersionProbe(ctx context.Context, tenantID string) (manifestObservation, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return manifestObservation{}, err
	}
	if cache, ok := s.Objects.(*WriterObjectCache); ok {
		if err := objectContextErr(ctx); err != nil {
			return manifestObservation{}, err
		}
		if version, hit := cache.cachedManifestVersion(s.manifestKey(tenantID), tenantID); hit {
			return manifestObservation{Manifest: Manifest{TenantID: tenantID, Version: version}}, nil
		}
	}
	if s.manifestVersions != nil {
		return s.readerVersionProbe(ctx, tenantID)
	}
	manifest, meta, err := s.getManifest(ctx, tenantID)
	return manifestObservation{Manifest: manifest, meta: meta}, err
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
	return s.loadGraphWithManifestRetry(ctx, tenantID, manifest, meta)
}

// A cache miss already has an authoritative manifest. Only a disappearing
// dependency requires another read of the head and a fresh writer object view.
func (s *TenantStore) loadGraphWithManifestRetry(ctx context.Context, tenantID string, manifest Manifest, meta ObjectMeta) (loadedGraph, error) {
	span := trace.SpanFromContext(ctx)
	for attempt := 0; ; attempt++ {
		span.SetAttributes(attribute.Int("graphdb.load.manifest_attempt", attempt+1))
		loaded, err := s.loadManifestGraph(ctx, tenantID, manifest, meta)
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
		}
		endStorageSpan(span, err)
	}()
	if err := checkManifestCoverage(manifest); err != nil {
		return loadedGraph{}, err
	}
	basePreset, hasCachedPreset := s.cachedTenantSchemaPreset(tenantID)
	loaded, sawUntagged, err := s.loadManifestGraphThroughWithPreset(ctx, tenantID, manifest, meta, manifest.LegacyMergeThrough, basePreset)
	if err == nil {
		return loaded, nil
	}
	if manifest.SnapshotCatalogKey == "" && manifest.SnapshotKey == "" && !hasCachedPreset &&
		strings.HasPrefix(manifest.DataHash, graph.ContentHashAlgorithm+":") &&
		!errors.Is(err, ErrNotFound) &&
		!errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded) {
		if metaInfo, configured, _, metaErr := s.getTenantMetadataWithMeta(ctx, tenantID); metaErr == nil && configured && metaInfo.SchemaPreset != "" {
			if metaPreset, parseErr := graph.ParseSchemaPreset(metaInfo.SchemaPreset); parseErr == nil && metaPreset != graph.DefaultSchemaPreset() {
				basePreset = metaPreset
				if presetLoaded, presetUntagged, presetErr := s.loadManifestGraphThroughWithPreset(ctx, tenantID, manifest, meta, manifest.LegacyMergeThrough, basePreset); presetErr == nil {
					return presetLoaded, nil
				} else {
					sawUntagged = presetUntagged
					err = presetErr
				}
			}
		}
	}
	if manifest.LegacyMergeThrough == 0 && sawUntagged &&
		strings.HasPrefix(manifest.DataHash, graph.ContentHashAlgorithm+":") &&
		!errors.Is(err, ErrNotFound) &&
		!errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded) {
		fallbackLoaded, _, fallbackErr := s.loadManifestGraphThroughWithPreset(
			ctx,
			tenantID,
			manifest,
			meta,
			manifest.Version,
			basePreset,
		)
		if fallbackErr == nil {
			fallbackLoaded.verifiedLegacyMergeThrough = manifest.Version
			span.SetAttributes(attribute.Bool("graphdb.load.legacy_untagged_merge_fallback", true))
			return fallbackLoaded, nil
		}
	}
	return loadedGraph{}, err
}

func (s *TenantStore) loadManifestGraphThrough(
	ctx context.Context,
	tenantID string,
	manifest Manifest,
	meta ObjectMeta,
	legacyMergeThrough int64,
) (loadedGraph, bool, error) {
	return s.loadManifestGraphThroughWithPreset(ctx, tenantID, manifest, meta, legacyMergeThrough, "")
}

func (s *TenantStore) loadManifestGraphThroughWithPreset(
	ctx context.Context,
	tenantID string,
	manifest Manifest,
	meta ObjectMeta,
	legacyMergeThrough int64,
	basePreset graph.SchemaPreset,
) (loadedGraph, bool, error) {
	g := graph.NewWithOptions(graph.GraphOptions{RelationPreset: basePreset})
	if manifest.SnapshotCatalogKey != "" {
		snapshotCtx, snapshotSpan := startStorageSpan(ctx, "graphdb.storage.load_snapshot_catalog",
			tenantTraceAttr(tenantID),
			attribute.Int64("graphdb.snapshot.version", manifest.SnapshotVersion),
		)
		if err := s.validateTenantObjectKey(tenantID, manifest.SnapshotCatalogKey); err != nil {
			endStorageSpan(snapshotSpan, err)
			return loadedGraph{}, false, err
		}
		catalog, err := s.getShardedSnapshotCatalog(snapshotCtx, tenantID, manifest.SnapshotCatalogKey)
		if err != nil {
			endStorageSpan(snapshotSpan, err)
			return loadedGraph{}, false, err
		}
		snapshotSpan.SetAttributes(
			attribute.Int64("graphdb.snapshot.catalog_version", catalog.Version),
			attribute.Int("graphdb.snapshot.entity_pages", len(catalog.EntityPages)),
			attribute.Int("graphdb.snapshot.edge_shards", len(catalog.EdgeShards)),
		)
		if manifest.SnapshotVersion != 0 && catalog.Version != manifest.SnapshotVersion {
			err := fmt.Errorf("snapshot catalog version mismatch: manifest snapshot version %d catalog version %d", manifest.SnapshotVersion, catalog.Version)
			endStorageSpan(snapshotSpan, err)
			return loadedGraph{}, false, err
		}
		if catalog.Version > manifest.Version {
			err := fmt.Errorf("snapshot catalog version %d is ahead of manifest version %d", catalog.Version, manifest.Version)
			endStorageSpan(snapshotSpan, err)
			return loadedGraph{}, false, err
		}
		snapshot, loadStats, err := s.loadSnapshotFromCatalog(snapshotCtx, tenantID, catalog)
		if err != nil {
			endStorageSpan(snapshotSpan, err)
			return loadedGraph{}, false, err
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
			return loadedGraph{}, false, err
		}
	} else if manifest.SnapshotKey != "" {
		snapshotCtx, snapshotSpan := startStorageSpan(ctx, "graphdb.storage.load_snapshot_record",
			tenantTraceAttr(tenantID),
			attribute.Int64("graphdb.snapshot.version", manifest.SnapshotVersion),
		)
		record, err := s.loadTenantSnapshotRecord(snapshotCtx, tenantID, manifest.SnapshotKey)
		if err != nil {
			endStorageSpan(snapshotSpan, err)
			return loadedGraph{}, false, err
		}
		snapshot := record.Snapshot
		if manifest.SnapshotVersion != 0 && snapshot.Version != manifest.SnapshotVersion {
			err := fmt.Errorf("snapshot version mismatch: manifest snapshot version %d object version %d", manifest.SnapshotVersion, snapshot.Version)
			endStorageSpan(snapshotSpan, err)
			return loadedGraph{}, false, err
		}
		if snapshot.Version > manifest.Version {
			err := fmt.Errorf("snapshot version %d is ahead of manifest version %d", snapshot.Version, manifest.Version)
			endStorageSpan(snapshotSpan, err)
			return loadedGraph{}, false, err
		}
		g, err = graph.FromSnapshot(snapshot)
		snapshotSpan.SetAttributes(
			attribute.Int64("graphdb.snapshot.version", snapshot.Version),
			attribute.Int("graphdb.snapshot.entities", len(snapshot.Entities)),
			attribute.Int("graphdb.snapshot.edges", len(snapshot.Edges)),
		)
		endStorageSpan(snapshotSpan, err)
		if err != nil {
			return loadedGraph{}, false, err
		}
	}

	segmentsCtx, segmentsSpan := startStorageSpan(ctx, "graphdb.storage.load_commit_segments",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.commit_segments.count", len(manifest.CommitSegments)),
		attribute.Int("graphdb.commit_segments.load_concurrency", s.commitSegmentLoadConcurrency()),
	)
	segments, segmentUntagged, err := s.applyCommitSegments(
		segmentsCtx, tenantID, manifest, g, legacyMergeThrough,
	)
	segmentsSpan.SetAttributes(attribute.Int("graphdb.commit_segments.items", segments.total))
	endStorageSpan(segmentsSpan, err)
	if err != nil {
		return loadedGraph{}, segmentUntagged, err
	}

	commitsCtx, commitsSpan := startStorageSpan(ctx, "graphdb.storage.load_commit_tail",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.commit_keys.count", len(manifest.CommitKeys)),
		attribute.Int("graphdb.commit_keys.load_concurrency", min(commitTailLoadConcurrency, len(manifest.CommitKeys))),
	)
	looseCommits, appliedCommits, tailUntagged, err := s.applyCommitTail(
		commitsCtx, tenantID, manifest.CommitKeys, g, legacyMergeThrough,
	)
	commitsSpan.SetAttributes(attribute.Int("graphdb.commit_keys.applied", appliedCommits))
	endStorageSpan(commitsSpan, err)
	sawUntagged := segmentUntagged || tailUntagged
	if err != nil {
		return loadedGraph{}, sawUntagged, err
	}

	if g.Version != manifest.Version {
		return loadedGraph{}, sawUntagged, fmt.Errorf("manifest version mismatch: manifest version %d loaded graph version %d", manifest.Version, g.Version)
	}
	// Legacy heads may have an empty digest or a different hash algorithm.
	var logicalBytes int64
	if strings.HasPrefix(manifest.DataHash, graph.ContentHashAlgorithm+":") {
		digest, size, err := g.ContentHashWithLogicalSize()
		if err != nil {
			return loadedGraph{}, sawUntagged, err
		}
		if digest != manifest.DataHash {
			return loadedGraph{}, sawUntagged, fmt.Errorf("graph content hash mismatch for tenant %q at version %d", tenantID, manifest.Version)
		}
		logicalBytes = size
	} else if s.StrictContentHash && manifest.DataHash != "" {
		return loadedGraph{}, sawUntagged, fmt.Errorf("unsupported content hash algorithm for tenant %q at version %d", tenantID, manifest.Version)
	}
	head := segments.head
	for i := len(looseCommits) - 1; i >= 0; i-- {
		if c := looseCommits[i].Commit; c.Version == manifest.Version && c.Version > manifest.SnapshotVersion {
			head = replayedHead{id: c.ID, at: c.CreatedAt}
			break
		}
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
		CommitTail:   commitTail,
		replayedHead: head,
	}, sawUntagged, nil
}

func sameManifestReadSet(a, b Manifest) bool {
	if a.LayoutVersion != b.LayoutVersion || a.TenantID != b.TenantID ||
		a.Version != b.Version || a.HeadCommitID != b.HeadCommitID || a.DataHash != b.DataHash ||
		a.LegacyMergeThrough != b.LegacyMergeThrough ||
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

func applyManifestCommit(g *graph.Graph, commitKey string, commit graph.Commit, legacyMergeThrough int64) error {
	if err := validateCommitObjectIdentity(commitKey, commit); err != nil {
		return err
	}
	if commit.Version <= g.Version {
		return nil
	}
	if commit.Version != g.Version+1 {
		return fmt.Errorf("non-contiguous commit version %d after graph version %d in %q", commit.Version, g.Version, commitKey)
	}
	return g.ApplyCommitInPlaceForStorageWithOptions(commit, graph.ApplyOptions{
		LegacyUntaggedMergeSemantics: commit.Version <= legacyMergeThrough,
	})
}
