package storage

import (
	"context"
	"fmt"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"

	"go.opentelemetry.io/otel/attribute"
)

const (
	defaultCITypeCatalogTTL            = time.Minute
	defaultCITypeCatalogRefreshTimeout = 30 * time.Second
)

type cachedCITypeCatalog struct {
	manifest Manifest
	meta     ObjectMeta
	catalog  graph.CITypeCatalog
	cachedAt time.Time
}

type ciTypeCatalogLoadStats struct {
	source           string
	cacheHit         bool
	baseVersion      int64
	manifestVersion  int64
	snapshotObjects  int
	segmentsLoaded   int
	commitsLoaded    int
	commitsReplayed  int
	ciTypeCommits    int
	ciTypes          int
	loadShared       bool
	loadWaitMS       int64
	cacheAgeMS       int64
	tailSkipped      int
	refreshScheduled bool
}

// ListCITypesAtLeast returns a lightweight CI type projection. A request with
// minVersion == 0 may use a stale in-memory result without reading the
// manifest; callers that require a version force an authoritative refresh.
func (s *TenantStore) ListCITypesAtLeast(ctx context.Context, tenantID string, minVersion int64) (items []graph.CIType, manifest Manifest, err error) {
	items, manifest, err = s.ListCITypesForRead(ctx, tenantID, minVersion, true)
	if err == nil && manifest.Version < minVersion {
		return nil, manifest, fmt.Errorf("CI type catalog version %d is below required version %d", manifest.Version, minVersion)
	}
	return items, manifest, err
}

// ListCITypesForRead returns a lightweight CI type projection with explicit
// freshness semantics. Without allowStale it validates the current manifest and
// replays the schema commit tail, even when minVersion is zero. Best-effort reads
// retain the cache/snapshot fast path only when no minimum version is required.
// This method returns the actual visible version for callers that distinguish
// lag from read errors. ListCITypesAtLeast also enforces the requested floor.
func (s *TenantStore) ListCITypesForRead(ctx context.Context, tenantID string, minVersion int64, allowStale bool) (items []graph.CIType, manifest Manifest, err error) {
	bestEffort := allowStale && minVersion == 0
	ctx, span := startStorageSpan(ctx, "graphdb.storage.load_ci_type_catalog",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.ci_type_catalog.min_version", minVersion),
		attribute.Bool("graphdb.ci_type_catalog.stale_cache_allowed", bestEffort),
	)
	stats := ciTypeCatalogLoadStats{}
	defer func() {
		span.SetAttributes(ciTypeCatalogTraceAttrs(stats)...)
		endStorageSpan(span, err)
	}()

	if err = ValidateTenantID(tenantID); err != nil {
		return nil, Manifest{}, err
	}
	if bestEffort {
		if cached, ok := s.getCachedCITypeCatalog(tenantID); ok {
			if !cached.cachedAt.IsZero() {
				stats.cacheAgeMS = time.Since(cached.cachedAt).Milliseconds()
			}
			stats.source = "ci_type_catalog_cache_best_effort"
			stats.cacheHit = true
			stats.baseVersion = cached.manifest.Version
			stats.manifestVersion = cached.manifest.Version
			stats.ciTypes = cached.catalog.Len()
			if !s.ciTypeCatalogCacheFresh(cached, time.Now()) {
				stats.source = "ci_type_catalog_cache_stale"
				stats.refreshScheduled = s.startCITypeCatalogSnapshotRefresh(ctx, tenantID)
			}
			return cached.catalog.List(), cached.manifest, nil
		}
	}

	var waitStarted time.Time
	for {
		wait, leader := s.beginCITypeCatalogLoad(tenantID)
		if leader {
			defer s.finishCITypeCatalogLoad(tenantID, wait)
			break
		}
		stats.loadShared = true
		if waitStarted.IsZero() {
			waitStarted = time.Now()
		}
		select {
		case <-ctx.Done():
			stats.loadWaitMS = time.Since(waitStarted).Milliseconds()
			return nil, Manifest{}, ctx.Err()
		case <-wait:
			stats.loadWaitMS = time.Since(waitStarted).Milliseconds()
		}
		if bestEffort {
			if cached, ok := s.getCachedCITypeCatalog(tenantID); ok {
				if !cached.cachedAt.IsZero() {
					stats.cacheAgeMS = time.Since(cached.cachedAt).Milliseconds()
				}
				if s.ciTypeCatalogCacheFresh(cached, time.Now()) {
					stats.source = "ci_type_catalog_cache_shared"
					stats.cacheHit = true
					stats.baseVersion = cached.manifest.Version
					stats.manifestVersion = cached.manifest.Version
					stats.ciTypes = cached.catalog.Len()
					return cached.catalog.List(), cached.manifest, nil
				}
			}
		}
	}

	manifest, meta, err := s.getManifest(ctx, tenantID)
	if err != nil {
		return nil, Manifest{}, err
	}
	if err := checkManifestCoverage(manifest); err != nil {
		return nil, Manifest{}, err
	}
	stats.manifestVersion = manifest.Version
	if cached, ok := s.getCachedCITypeCatalog(tenantID); ok &&
		ciTypeCatalogMatchesManifest(cached, manifest, meta) {
		stats.source = "ci_type_catalog_cache_validated"
		stats.cacheHit = true
		stats.baseVersion = manifest.Version
		stats.ciTypes = cached.catalog.Len()
		cached.cachedAt = time.Now()
		s.setCachedCITypeCatalog(tenantID, cached)
		return cached.catalog.List(), cached.manifest, nil
	}

	var catalog graph.CITypeCatalog
	if cached, ok := s.getCachedCITypeCatalog(tenantID); ok &&
		ciTypeCatalogCanAdvance(cached.manifest, manifest) {
		catalog = cached.catalog.Clone()
		stats.source = "ci_type_catalog_incremental"
		stats.cacheHit = true
		stats.baseVersion = cached.manifest.Version
	}
	if stats.source == "" {
		if loaded, ok := s.getWriteCache(tenantID); ok && cachedManifestMatches(loaded, manifest, meta) {
			catalog, err = graph.NewCITypeCatalog(loaded.Graph.ListCITypes())
			if err != nil {
				return nil, Manifest{}, err
			}
			stats.source = "write_cache"
			stats.cacheHit = true
			stats.baseVersion = manifest.Version
		} else {
			catalog, stats.baseVersion, stats.snapshotObjects, err = s.loadSnapshotCITypeCatalog(ctx, tenantID, manifest)
			if err != nil {
				return nil, Manifest{}, err
			}
			stats.source = "snapshot_schema"
		}
	}
	if stats.baseVersion < manifest.Version && (!bestEffort || stats.baseVersion == 0) {
		if err = s.advanceCITypeCatalog(ctx, tenantID, manifest, stats.baseVersion, &catalog, &stats); err != nil {
			return nil, Manifest{}, err
		}
	}
	if bestEffort && stats.baseVersion > 0 && stats.baseVersion < manifest.Version {
		stats.tailSkipped = int(manifest.Version - stats.baseVersion)
		stats.source = "snapshot_schema_best_effort"
		manifest = schemaSnapshotManifest(manifest, stats.baseVersion)
	}
	stats.ciTypes = catalog.Len()
	s.setCachedCITypeCatalog(tenantID, cachedCITypeCatalog{
		manifest: manifest,
		meta:     meta,
		catalog:  catalog.Clone(),
		cachedAt: time.Now(),
	})
	return catalog.List(), manifest, nil
}

func (s *TenantStore) loadSnapshotCITypeCatalog(ctx context.Context, tenantID string, manifest Manifest) (catalogResult graph.CITypeCatalog, version int64, objects int, err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.load_ci_type_catalog.snapshot_schema",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.ci_type_catalog.manifest_version", manifest.Version),
		attribute.Int64("graphdb.ci_type_catalog.snapshot_version", manifest.SnapshotVersion),
		attribute.Bool("graphdb.ci_type_catalog.sharded_snapshot", manifest.SnapshotCatalogKey != ""),
	)
	defer func() {
		span.SetAttributes(
			attribute.Int64("graphdb.ci_type_catalog.base_version", version),
			attribute.Int("graphdb.ci_type_catalog.snapshot_objects", objects),
			attribute.Int("graphdb.ci_type_catalog.ci_types", catalogResult.Len()),
		)
		endStorageSpan(span, err)
	}()

	if manifest.SnapshotCatalogKey != "" {
		catalog, loadErr := s.getShardedSnapshotCatalog(ctx, tenantID, manifest.SnapshotCatalogKey)
		err = loadErr
		if err != nil {
			return graph.CITypeCatalog{}, 0, 0, err
		}
		if catalog.Version != manifest.SnapshotVersion {
			return graph.CITypeCatalog{}, 0, 1, fmt.Errorf("snapshot catalog version mismatch: manifest snapshot version %d catalog version %d", manifest.SnapshotVersion, catalog.Version)
		}
		if err := s.validateTenantObjectKey(tenantID, catalog.Schema.Key); err != nil {
			return graph.CITypeCatalog{}, 0, 1, err
		}
		data, err := s.Objects.Get(ctx, catalog.Schema.Key)
		if err != nil {
			return graph.CITypeCatalog{}, 0, 1, err
		}
		schema, err := decodeSnapshotSchemaObject(ctx, data)
		if err != nil {
			return graph.CITypeCatalog{}, 0, 2, err
		}
		if err := validateSnapshotSchema(tenantID, catalog, schema); err != nil {
			return graph.CITypeCatalog{}, 0, 2, err
		}
		catalogResult, err = graph.NewCITypeCatalog(schema.CITypes)
		return catalogResult, catalog.Version, 2, err
	}
	if manifest.SnapshotKey != "" {
		record, err := s.loadTenantSnapshotRecord(ctx, tenantID, manifest.SnapshotKey)
		if err != nil {
			return graph.CITypeCatalog{}, 0, 0, err
		}
		if manifest.SnapshotVersion != 0 && record.Snapshot.Version != manifest.SnapshotVersion {
			return graph.CITypeCatalog{}, 0, 1, fmt.Errorf("snapshot version mismatch: manifest snapshot version %d object version %d", manifest.SnapshotVersion, record.Snapshot.Version)
		}
		if record.Snapshot.Version > manifest.Version {
			return graph.CITypeCatalog{}, 0, 1, fmt.Errorf("snapshot version %d is ahead of manifest version %d", record.Snapshot.Version, manifest.Version)
		}
		catalogResult, err = graph.NewCITypeCatalog(record.Snapshot.CITypes)
		return catalogResult, record.Snapshot.Version, 1, err
	}
	catalogResult, err = graph.NewCITypeCatalog(nil)
	return catalogResult, 0, 0, err
}

func (s *TenantStore) advanceCITypeCatalog(ctx context.Context, tenantID string, manifest Manifest, baseVersion int64, catalog *graph.CITypeCatalog, stats *ciTypeCatalogLoadStats) (err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.load_ci_type_catalog.replay_tail",
		tenantTraceAttr(tenantID),
		attribute.Int64("graphdb.ci_type_catalog.base_version", baseVersion),
		attribute.Int64("graphdb.ci_type_catalog.manifest_version", manifest.Version),
		attribute.Int("graphdb.ci_type_catalog.commit_segments", len(manifest.CommitSegments)),
		attribute.Int("graphdb.ci_type_catalog.commit_keys", len(manifest.CommitKeys)),
	)
	defer func() {
		span.SetAttributes(
			attribute.Int("graphdb.ci_type_catalog.segments_loaded", stats.segmentsLoaded),
			attribute.Int("graphdb.ci_type_catalog.commits_loaded", stats.commitsLoaded),
			attribute.Int("graphdb.ci_type_catalog.commits_replayed", stats.commitsReplayed),
			attribute.Int("graphdb.ci_type_catalog.schema_commits", stats.ciTypeCommits),
		)
		endStorageSpan(span, err)
	}()

	replayed := baseVersion
	apply := func(key string, commit graph.Commit) error {
		if commit.Version <= baseVersion || commit.Version > manifest.Version {
			return nil
		}
		if commit.Version-1 != replayed {
			return fmt.Errorf("non-contiguous commit version %d after ci type catalog version %d in %q", commit.Version, replayed, key)
		}
		if commit.TenantID != tenantID {
			return errTenantCommitMismatch(tenantID, key, commit.TenantID)
		}
		if len(commit.Mutations.UpsertCITypes) > 0 || len(commit.Mutations.DeleteCITypes) > 0 {
			if err := catalog.ApplyMutations(commit.Mutations); err != nil {
				return err
			}
			stats.ciTypeCommits++
		}
		stats.commitsReplayed++
		replayed = commit.Version
		return nil
	}
	for _, segment := range manifest.CommitSegments {
		if segment.LastVersion <= baseVersion {
			continue
		}
		items, err := s.loadCommitSegment(ctx, tenantID, segment)
		if err != nil {
			return err
		}
		if err := checkSegmentHead(manifest, items); err != nil {
			return err
		}
		stats.segmentsLoaded++
		for _, item := range items {
			if err := apply(item.Key, item.Commit); err != nil {
				return err
			}
		}
	}
	for _, commitKey := range manifest.CommitKeys {
		if version, _, ok := commitIdentityFromKey(commitKey); ok && version <= baseVersion {
			continue
		}
		commit, err := s.loadTenantCommit(ctx, tenantID, commitKey)
		if err != nil {
			return fmt.Errorf("load commit %q: %w", commitKey, err)
		}
		stats.commitsLoaded++
		if err := apply(commitKey, commit); err != nil {
			return err
		}
	}
	if replayed != manifest.Version {
		return fmt.Errorf("manifest version mismatch: manifest version %d ci type catalog version %d", manifest.Version, replayed)
	}
	return nil
}

func ciTypeCatalogTraceAttrs(stats ciTypeCatalogLoadStats) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("graphdb.ci_type_catalog.source", stats.source),
		attribute.Bool("graphdb.ci_type_catalog.cache_hit", stats.cacheHit),
		attribute.Int64("graphdb.ci_type_catalog.base_version", stats.baseVersion),
		attribute.Int64("graphdb.ci_type_catalog.manifest_version", stats.manifestVersion),
		attribute.Int("graphdb.ci_type_catalog.snapshot_objects", stats.snapshotObjects),
		attribute.Int("graphdb.ci_type_catalog.segments_loaded", stats.segmentsLoaded),
		attribute.Int("graphdb.ci_type_catalog.commits_loaded", stats.commitsLoaded),
		attribute.Int("graphdb.ci_type_catalog.commits_replayed", stats.commitsReplayed),
		attribute.Int("graphdb.ci_type_catalog.schema_commits", stats.ciTypeCommits),
		attribute.Int("graphdb.ci_type_catalog.ci_types", stats.ciTypes),
		attribute.Bool("graphdb.ci_type_catalog.load_shared", stats.loadShared),
		attribute.Int64("graphdb.ci_type_catalog.load_wait_ms", stats.loadWaitMS),
		attribute.Int64("graphdb.ci_type_catalog.cache_age_ms", stats.cacheAgeMS),
		attribute.Int("graphdb.ci_type_catalog.commit_tail_skipped", stats.tailSkipped),
		attribute.Bool("graphdb.ci_type_catalog.refresh_scheduled", stats.refreshScheduled),
	}
}

func (s *TenantStore) ciTypeCatalogCacheFresh(cached cachedCITypeCatalog, now time.Time) bool {
	ttl := s.CITypeCatalogTTL
	if ttl <= 0 {
		ttl = defaultCITypeCatalogTTL
	}
	return !cached.cachedAt.IsZero() && now.Sub(cached.cachedAt) < ttl
}

func (s *TenantStore) startCITypeCatalogSnapshotRefresh(parent context.Context, tenantID string) bool {
	wait, leader := s.beginCITypeCatalogLoad(tenantID)
	if !leader {
		return false
	}
	go func() {
		defer s.finishCITypeCatalogLoad(tenantID, wait)
		ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), defaultCITypeCatalogRefreshTimeout)
		defer cancel()
		_ = s.refreshCITypeCatalogFromSnapshot(ctx, tenantID)
	}()
	return true
}

func (s *TenantStore) refreshCITypeCatalogFromSnapshot(ctx context.Context, tenantID string) (err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.load_ci_type_catalog.refresh_snapshot",
		tenantTraceAttr(tenantID),
	)
	source := ""
	version := int64(0)
	defer func() {
		span.SetAttributes(
			attribute.String("graphdb.ci_type_catalog.refresh_source", source),
			attribute.Int64("graphdb.ci_type_catalog.refresh_version", version),
		)
		endStorageSpan(span, err)
	}()

	manifest, meta, err := s.getManifest(ctx, tenantID)
	if err != nil {
		return err
	}
	if err := checkManifestCoverage(manifest); err != nil {
		return err
	}
	if loaded, ok := s.getWriteCache(tenantID); ok && cachedManifestMatches(loaded, manifest, meta) {
		catalog, catalogErr := graph.NewCITypeCatalog(loaded.Graph.ListCITypes())
		err = catalogErr
		if err != nil {
			return err
		}
		source = "write_cache"
		version = manifest.Version
		s.setCachedCITypeCatalog(tenantID, cachedCITypeCatalog{
			manifest: manifest,
			meta:     meta,
			catalog:  catalog,
			cachedAt: time.Now(),
		})
		return nil
	}
	if cached, ok := s.getCachedCITypeCatalog(tenantID); ok &&
		ciTypeCatalogMatchesManifest(cached, manifest, meta) {
		cached.cachedAt = time.Now()
		source = "unchanged_snapshot"
		version = manifest.Version
		s.setCachedCITypeCatalog(tenantID, cached)
		return nil
	}
	catalog, snapshotVersion, _, err := s.loadSnapshotCITypeCatalog(ctx, tenantID, manifest)
	if err != nil {
		return err
	}
	// A tenant without a snapshot has no cheap authoritative schema source.
	// Keep a proven prefix. Drop an incompatible catalog so the next
	// synchronous read can reconstruct the newly observed history.
	if snapshotVersion == 0 && manifest.Version > 0 {
		if cached, ok := s.getCachedCITypeCatalog(tenantID); ok && !ciTypeCatalogCanAdvance(cached.manifest, manifest) {
			s.deleteCachedCITypeCatalog(tenantID)
		}
		source = "no_snapshot"
		return nil
	}
	source = "snapshot_schema"
	version = snapshotVersion
	manifest = schemaSnapshotManifest(manifest, snapshotVersion)
	s.setCachedCITypeCatalog(tenantID, cachedCITypeCatalog{
		manifest: manifest,
		meta:     meta,
		catalog:  catalog,
		cachedAt: time.Now(),
	})
	return nil
}

// Skipping a tail gives us the snapshot's schema only. No head identity
// or digest from the later commits can describe that earlier projection.
func schemaSnapshotManifest(m Manifest, version int64) Manifest {
	if m.Version != version {
		m.Version = version
		m.SnapshotVersion = version
		m.HeadCommitID, m.DataHash = "", ""
		m.CommitSegments, m.CommitKeys = nil, nil
		m.UpdatedAt = time.Time{}
		m.LegacyMergeThrough = min(m.LegacyMergeThrough, version)
	}
	return m
}

func ciTypeCatalogMatchesManifest(cached cachedCITypeCatalog, manifest Manifest, meta ObjectMeta) bool {
	return cached.manifest.Version == manifest.Version &&
		cached.meta.Exists == meta.Exists &&
		cached.meta.ETag == meta.ETag &&
		sameManifestReadSet(cached.manifest, manifest)
}

func (s *TenantStore) beginCITypeCatalogLoad(tenantID string) (<-chan struct{}, bool) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	if wait, ok := s.ciTypeCatalogLoading[tenantID]; ok {
		return wait, false
	}
	wait := make(chan struct{})
	s.ciTypeCatalogLoading[tenantID] = wait
	return wait, true
}

func (s *TenantStore) finishCITypeCatalogLoad(tenantID string, wait <-chan struct{}) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	current, ok := s.ciTypeCatalogLoading[tenantID]
	if !ok || current != wait {
		return
	}
	delete(s.ciTypeCatalogLoading, tenantID)
	close(current)
}

func (s *TenantStore) getCachedCITypeCatalog(tenantID string) (cachedCITypeCatalog, bool) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	cached, ok := s.ciTypeCatalogCache[tenantID]
	if !ok {
		return cachedCITypeCatalog{}, false
	}
	if element := s.ciTypeCatalogLRU[tenantID]; element != nil {
		s.ciTypeCatalogOrder.MoveToBack(element)
	}
	cached.manifest = cloneManifest(cached.manifest)
	cached.catalog = cached.catalog.Clone()
	return cached, true
}

func (s *TenantStore) setCachedCITypeCatalog(tenantID string, cached cachedCITypeCatalog) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	if s.MaxCITypeCatalogTenants <= 0 {
		delete(s.ciTypeCatalogCache, tenantID)
		s.removeCITypeCatalogLRULocked(tenantID)
		return
	}
	cached.manifest = cloneManifest(cached.manifest)
	cached.catalog = cached.catalog.Clone()
	s.ciTypeCatalogCache[tenantID] = cached
	if element := s.ciTypeCatalogLRU[tenantID]; element != nil {
		s.ciTypeCatalogOrder.MoveToBack(element)
	} else {
		s.ciTypeCatalogLRU[tenantID] = s.ciTypeCatalogOrder.PushBack(tenantID)
	}
	for len(s.ciTypeCatalogCache) > s.MaxCITypeCatalogTenants {
		oldestElement := s.ciTypeCatalogOrder.Front()
		oldest := oldestElement.Value.(string)
		delete(s.ciTypeCatalogCache, oldest)
		delete(s.ciTypeCatalogLRU, oldest)
		s.ciTypeCatalogOrder.Remove(oldestElement)
	}
}

func (s *TenantStore) deleteCachedCITypeCatalog(tenantID string) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	delete(s.ciTypeCatalogCache, tenantID)
	s.removeCITypeCatalogLRULocked(tenantID)
}

func (s *TenantStore) removeCITypeCatalogLRULocked(tenantID string) {
	if element := s.ciTypeCatalogLRU[tenantID]; element != nil {
		s.ciTypeCatalogOrder.Remove(element)
		delete(s.ciTypeCatalogLRU, tenantID)
	}
}

func ciTypeCatalogCanAdvance(cached Manifest, target Manifest) bool {
	// A purge can reuse a snapshot path and graph version. An unchanged
	// writer fence distinguishes an append from a new tenant incarnation.
	if cached.WriterFence == "" || cached.WriterFence != target.WriterFence || cached.WriterFenceEpoch != target.WriterFenceEpoch ||
		cached.Version >= target.Version ||
		cached.SnapshotVersion != target.SnapshotVersion ||
		cached.SnapshotKey != target.SnapshotKey ||
		cached.SnapshotCatalogKey != target.SnapshotCatalogKey ||
		len(cached.CommitSegments) > len(target.CommitSegments) ||
		len(cached.CommitKeys) > len(target.CommitKeys) {
		return false
	}
	for i := range cached.CommitSegments {
		if cached.CommitSegments[i] != target.CommitSegments[i] {
			return false
		}
	}
	for i := range cached.CommitKeys {
		if cached.CommitKeys[i] != target.CommitKeys[i] {
			return false
		}
	}
	return true
}
