package storage

import (
	"context"
	"fmt"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"

	"go.opentelemetry.io/otel/attribute"
)

type cachedRelationTypeCatalog struct {
	manifest Manifest
	meta     ObjectMeta
	catalog  graph.RelationTypeCatalog
}

type relationTypeCatalogLoadStats struct {
	source          string
	cacheHit        bool
	baseVersion     int64
	segmentsLoaded  int
	commitsLoaded   int
	commitsApplied  int
	relationTypes   int
	manifestVersion int64
	loadShared      bool
	loadWaitMS      int64
}

// ValidateMutationRelationReferences checks only the relation-type state needed
// by async commit admission. The authoritative commit path still validates the
// complete graph while holding the tenant write lock.
func (s *TenantStore) ValidateMutationRelationReferences(ctx context.Context, tenantID string, mutations graph.Mutations) (err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.validate_mutation_relation_references",
		tenantTraceAttr(tenantID),
		attribute.Bool("graphdb.relation_validation.required", graph.MutationsNeedRelationValidation(mutations)),
		attribute.Int("graphdb.relation_validation.edges", len(mutations.UpsertEdges)),
		attribute.Int("graphdb.relation_validation.upsert_relation_types", len(mutations.UpsertRelationTypes)),
		attribute.Int("graphdb.relation_validation.delete_relation_types", len(mutations.DeleteRelationTypes)),
	)
	defer func() { endStorageSpan(span, err) }()

	if err := ValidateTenantID(tenantID); err != nil {
		return err
	}
	if !graph.MutationsNeedRelationValidation(mutations) {
		span.SetAttributes(
			attribute.Bool("graphdb.relation_validation.skipped", true),
			attribute.String("graphdb.relation_validation.skip_reason", "no_relation_mutations"),
		)
		return nil
	}

	// Conditional and relation-type definitions can be validated without
	// consulting persisted graph state when no edge references a type.
	if len(mutations.UpsertEdges) == 0 {
		catalog, catalogErr := graph.NewRelationTypeCatalog(nil)
		if catalogErr != nil {
			return catalogErr
		}
		span.SetAttributes(
			attribute.Bool("graphdb.relation_validation.skipped", false),
			attribute.String("graphdb.relation_validation.catalog_source", "syntax_only"),
			attribute.Bool("graphdb.relation_validation.tenant_lock_acquired", false),
		)
		return catalog.ValidateMutationReferences(mutations)
	}

	span.SetAttributes(
		attribute.Int64("graphdb.relation_validation.tenant_lock_wait_ms", 0),
		attribute.Bool("graphdb.relation_validation.tenant_lock_acquired", false),
	)

	catalog, stats, err := s.loadRelationTypeCatalog(ctx, tenantID)
	span.SetAttributes(relationTypeCatalogTraceAttrs(stats)...)
	if err != nil {
		return err
	}
	return catalog.ValidateMutationReferences(mutations)
}

func (s *TenantStore) loadRelationTypeCatalog(ctx context.Context, tenantID string) (catalog graph.RelationTypeCatalog, stats relationTypeCatalogLoadStats, err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.load_relation_type_catalog", tenantTraceAttr(tenantID))
	defer func() {
		span.SetAttributes(relationTypeCatalogTraceAttrs(stats)...)
		endStorageSpan(span, err)
	}()

	var manifest Manifest
	var meta ObjectMeta
	var waitStarted time.Time
	for {
		manifest, meta, err = s.getManifest(ctx, tenantID)
		if err != nil {
			return graph.RelationTypeCatalog{}, stats, err
		}
		stats.manifestVersion = manifest.Version
		if cached, ok := s.getCachedRelationTypeCatalog(tenantID); ok &&
			relationTypeCatalogMatchesManifest(cached, manifest, meta) {
			stats.source = "relation_catalog_cache"
			stats.cacheHit = true
			stats.baseVersion = manifest.Version
			stats.relationTypes = cached.catalog.Len()
			return cached.catalog.Clone(), stats, nil
		}
		wait, leader := s.beginRelationTypeCatalogLoad(tenantID)
		if leader {
			defer s.finishRelationTypeCatalogLoad(tenantID, wait)
			break
		}
		stats.loadShared = true
		if waitStarted.IsZero() {
			waitStarted = time.Now()
		}
		select {
		case <-ctx.Done():
			stats.loadWaitMS = time.Since(waitStarted).Milliseconds()
			return graph.RelationTypeCatalog{}, stats, ctx.Err()
		case <-wait:
			stats.loadWaitMS = time.Since(waitStarted).Milliseconds()
		}
	}

	if cached, ok := s.getCachedRelationTypeCatalog(tenantID); ok {
		if relationTypeCatalogMatchesManifest(cached, manifest, meta) {
			stats.source = "relation_catalog_cache"
			stats.cacheHit = true
			stats.baseVersion = manifest.Version
			stats.relationTypes = cached.catalog.Len()
			return cached.catalog.Clone(), stats, nil
		}
		if relationTypeCatalogCanAdvance(cached.manifest, manifest) {
			catalog = cached.catalog.Clone()
			stats.source = "relation_catalog_incremental"
			stats.cacheHit = true
			stats.baseVersion = cached.manifest.Version
		}
	}

	if stats.source == "" {
		if loaded, ok := s.getWriteCache(tenantID); ok && cachedManifestMatches(loaded, manifest, meta) {
			relationTypes := loaded.Graph.ListRelationTypes()
			catalog, err = graph.NewRelationTypeCatalog(relationTypes)
			if err != nil {
				return graph.RelationTypeCatalog{}, stats, err
			}
			stats.source = "write_cache"
			stats.cacheHit = true
			stats.baseVersion = manifest.Version
		} else {
			catalog, stats.baseVersion, err = s.loadSnapshotRelationTypeCatalog(ctx, tenantID, manifest)
			if err != nil {
				return graph.RelationTypeCatalog{}, stats, err
			}
			stats.source = "snapshot_schema"
		}
	}

	if stats.baseVersion < manifest.Version {
		if err := s.advanceRelationTypeCatalog(ctx, tenantID, manifest, stats.baseVersion, &catalog, &stats); err != nil {
			return graph.RelationTypeCatalog{}, stats, err
		}
	}
	stats.relationTypes = catalog.Len()
	s.setCachedRelationTypeCatalog(tenantID, cachedRelationTypeCatalog{
		manifest: cloneManifestForRelationCatalog(manifest),
		meta:     meta,
		catalog:  catalog.Clone(),
	})
	return catalog, stats, nil
}

func (s *TenantStore) loadSnapshotRelationTypeCatalog(ctx context.Context, tenantID string, manifest Manifest) (graph.RelationTypeCatalog, int64, error) {
	catalog, err := graph.NewRelationTypeCatalog(graph.StandardRelationTypes())
	if err != nil {
		return graph.RelationTypeCatalog{}, 0, err
	}
	if manifest.SnapshotCatalogKey != "" {
		snapshotCatalog, err := s.getShardedSnapshotCatalog(ctx, tenantID, manifest.SnapshotCatalogKey)
		if err != nil {
			return graph.RelationTypeCatalog{}, 0, err
		}
		if snapshotCatalog.Version != manifest.SnapshotVersion {
			return graph.RelationTypeCatalog{}, 0, fmt.Errorf("snapshot catalog version mismatch: manifest snapshot version %d catalog version %d", manifest.SnapshotVersion, snapshotCatalog.Version)
		}
		if err := s.validateTenantObjectKey(tenantID, snapshotCatalog.Schema.Key); err != nil {
			return graph.RelationTypeCatalog{}, 0, err
		}
		data, err := s.Objects.Get(ctx, snapshotCatalog.Schema.Key)
		if err != nil {
			return graph.RelationTypeCatalog{}, 0, err
		}
		schema, err := decodeSnapshotSchemaObject(ctx, data)
		if err != nil {
			return graph.RelationTypeCatalog{}, 0, err
		}
		if snapshotCatalog.Schema.ContentHash != "" &&
			snapshotSchemaContentHash(schema) != snapshotCatalog.Schema.ContentHash {
			return graph.RelationTypeCatalog{}, 0, fmt.Errorf("snapshot schema content hash mismatch")
		}
		if schema.TenantID != "" && schema.TenantID != tenantID {
			return graph.RelationTypeCatalog{}, 0, fmt.Errorf("snapshot schema tenant mismatch: path tenant %q contains tenant %q", tenantID, schema.TenantID)
		}
		if schema.Version != snapshotCatalog.Version {
			return graph.RelationTypeCatalog{}, 0, fmt.Errorf("snapshot schema version mismatch: catalog version %d schema version %d", snapshotCatalog.Version, schema.Version)
		}
		if err := catalog.ApplyMutations(graph.Mutations{UpsertRelationTypes: schema.RelationTypes}); err != nil {
			return graph.RelationTypeCatalog{}, 0, err
		}
		return catalog, snapshotCatalog.Version, nil
	}
	if manifest.SnapshotKey != "" {
		if err := s.validateTenantObjectKey(tenantID, manifest.SnapshotKey); err != nil {
			return graph.RelationTypeCatalog{}, 0, err
		}
		record, err := s.loadSnapshotRecord(ctx, manifest.SnapshotKey)
		if err != nil {
			return graph.RelationTypeCatalog{}, 0, err
		}
		if record.TenantID != "" && record.TenantID != tenantID {
			return graph.RelationTypeCatalog{}, 0, fmt.Errorf("snapshot tenant mismatch: path tenant %q contains tenant %q", tenantID, record.TenantID)
		}
		if err := validateSnapshotObjectIdentity(manifest.SnapshotKey, record.Snapshot); err != nil {
			return graph.RelationTypeCatalog{}, 0, err
		}
		if manifest.SnapshotVersion != 0 && record.Snapshot.Version != manifest.SnapshotVersion {
			return graph.RelationTypeCatalog{}, 0, fmt.Errorf("snapshot version mismatch: manifest snapshot version %d object version %d", manifest.SnapshotVersion, record.Snapshot.Version)
		}
		if record.Snapshot.Version > manifest.Version {
			return graph.RelationTypeCatalog{}, 0, fmt.Errorf("snapshot version %d is ahead of manifest version %d", record.Snapshot.Version, manifest.Version)
		}
		if err := catalog.ApplyMutations(graph.Mutations{UpsertRelationTypes: record.Snapshot.RelationTypes}); err != nil {
			return graph.RelationTypeCatalog{}, 0, err
		}
		return catalog, record.Snapshot.Version, nil
	}
	return catalog, 0, nil
}

func (s *TenantStore) advanceRelationTypeCatalog(ctx context.Context, tenantID string, manifest Manifest, baseVersion int64, catalog *graph.RelationTypeCatalog, stats *relationTypeCatalogLoadStats) error {
	nextVersion := baseVersion + 1
	for _, segment := range manifest.CommitSegments {
		if segment.LastVersion <= baseVersion {
			continue
		}
		items, err := s.loadCommitSegment(ctx, tenantID, segment)
		if err != nil {
			return err
		}
		stats.segmentsLoaded++
		for _, item := range items {
			if item.Commit.Version <= baseVersion || item.Commit.Version > manifest.Version {
				continue
			}
			if item.Commit.Version != nextVersion {
				return fmt.Errorf("non-contiguous commit version %d after relation catalog version %d in %q", item.Commit.Version, nextVersion-1, item.Key)
			}
			if item.Commit.TenantID != tenantID {
				return errTenantCommitMismatch(tenantID, item.Key, item.Commit.TenantID)
			}
			if err := catalog.ApplyMutations(item.Commit.Mutations); err != nil {
				return err
			}
			stats.commitsApplied++
			nextVersion++
		}
	}
	for _, commitKey := range manifest.CommitKeys {
		if version, _, ok := commitIdentityFromKey(commitKey); ok && version <= baseVersion {
			continue
		}
		if err := s.validateTenantObjectKey(tenantID, commitKey); err != nil {
			return err
		}
		commit, err := s.getCommitObject(ctx, commitKey)
		if err != nil {
			return fmt.Errorf("load commit %q: %w", commitKey, err)
		}
		stats.commitsLoaded++
		if commit.Version <= baseVersion || commit.Version > manifest.Version {
			continue
		}
		if err := validateCommitObjectIdentity(commitKey, commit); err != nil {
			return err
		}
		if commit.Version != nextVersion {
			return fmt.Errorf("non-contiguous commit version %d after relation catalog version %d in %q", commit.Version, nextVersion-1, commitKey)
		}
		if commit.TenantID != tenantID {
			return errTenantCommitMismatch(tenantID, commitKey, commit.TenantID)
		}
		if err := catalog.ApplyMutations(commit.Mutations); err != nil {
			return err
		}
		stats.commitsApplied++
		nextVersion++
	}
	if nextVersion-1 != manifest.Version {
		return fmt.Errorf("manifest version mismatch: manifest version %d relation catalog version %d", manifest.Version, nextVersion-1)
	}
	return nil
}

func relationTypeCatalogTraceAttrs(stats relationTypeCatalogLoadStats) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("graphdb.relation_catalog.source", stats.source),
		attribute.Bool("graphdb.relation_catalog.cache_hit", stats.cacheHit),
		attribute.Int64("graphdb.relation_catalog.base_version", stats.baseVersion),
		attribute.Int64("graphdb.relation_catalog.manifest_version", stats.manifestVersion),
		attribute.Int("graphdb.relation_catalog.segments_loaded", stats.segmentsLoaded),
		attribute.Int("graphdb.relation_catalog.commits_loaded", stats.commitsLoaded),
		attribute.Int("graphdb.relation_catalog.commits_applied", stats.commitsApplied),
		attribute.Int("graphdb.relation_catalog.relation_types", stats.relationTypes),
		attribute.Bool("graphdb.relation_catalog.load_shared", stats.loadShared),
		attribute.Int64("graphdb.relation_catalog.load_wait_ms", stats.loadWaitMS),
	}
}

func relationTypeCatalogMatchesManifest(cached cachedRelationTypeCatalog, manifest Manifest, meta ObjectMeta) bool {
	return cached.manifest.Version == manifest.Version &&
		cached.meta.Exists == meta.Exists &&
		cached.meta.ETag == meta.ETag &&
		sameManifestReadSet(cached.manifest, manifest)
}

func relationTypeCatalogCanAdvance(cached Manifest, target Manifest) bool {
	if cached.Version >= target.Version ||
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

func (s *TenantStore) beginRelationTypeCatalogLoad(tenantID string) (<-chan struct{}, bool) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	if wait, ok := s.relationTypeCatalogLoading[tenantID]; ok {
		return wait, false
	}
	wait := make(chan struct{})
	s.relationTypeCatalogLoading[tenantID] = wait
	return wait, true
}

func (s *TenantStore) finishRelationTypeCatalogLoad(tenantID string, wait <-chan struct{}) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	current, ok := s.relationTypeCatalogLoading[tenantID]
	if !ok || current != wait {
		return
	}
	delete(s.relationTypeCatalogLoading, tenantID)
	close(current)
}

func (s *TenantStore) getCachedRelationTypeCatalog(tenantID string) (cachedRelationTypeCatalog, bool) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	cached, ok := s.relationTypeCatalogCache[tenantID]
	if !ok {
		return cachedRelationTypeCatalog{}, false
	}
	if element := s.relationTypeCatalogLRU[tenantID]; element != nil {
		s.relationTypeCatalogOrder.MoveToBack(element)
	}
	cached.catalog = cached.catalog.Clone()
	return cached, true
}

func (s *TenantStore) setCachedRelationTypeCatalog(tenantID string, cached cachedRelationTypeCatalog) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	if s.MaxRelationCatalogTenants <= 0 {
		delete(s.relationTypeCatalogCache, tenantID)
		s.removeRelationTypeCatalogLRULocked(tenantID)
		return
	}
	cached.catalog = cached.catalog.Clone()
	s.relationTypeCatalogCache[tenantID] = cached
	if element := s.relationTypeCatalogLRU[tenantID]; element != nil {
		s.relationTypeCatalogOrder.MoveToBack(element)
	} else {
		s.relationTypeCatalogLRU[tenantID] = s.relationTypeCatalogOrder.PushBack(tenantID)
	}
	for len(s.relationTypeCatalogCache) > s.MaxRelationCatalogTenants {
		oldestElement := s.relationTypeCatalogOrder.Front()
		oldest := oldestElement.Value.(string)
		delete(s.relationTypeCatalogCache, oldest)
		delete(s.relationTypeCatalogLRU, oldest)
		s.relationTypeCatalogOrder.Remove(oldestElement)
	}
}

func (s *TenantStore) deleteCachedRelationTypeCatalog(tenantID string) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	delete(s.relationTypeCatalogCache, tenantID)
	s.removeRelationTypeCatalogLRULocked(tenantID)
}

func (s *TenantStore) removeRelationTypeCatalogLRULocked(tenantID string) {
	if element := s.relationTypeCatalogLRU[tenantID]; element != nil {
		s.relationTypeCatalogOrder.Remove(element)
		delete(s.relationTypeCatalogLRU, tenantID)
	}
}

func cloneManifestForRelationCatalog(manifest Manifest) Manifest {
	manifest.CommitSegments = append([]CommitSegmentRef(nil), manifest.CommitSegments...)
	manifest.CommitKeys = append([]string(nil), manifest.CommitKeys...)
	return manifest
}
