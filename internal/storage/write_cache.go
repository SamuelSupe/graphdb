package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
	"go.opentelemetry.io/otel/attribute"
)

const minimumWriteCacheBytes = int64(4 * 1024)
const writeCacheLogicalBytesMultiplier = int64(4)

func (s *TenantStore) loadForWriteLocked(ctx context.Context, tenantID string) (loaded loadedGraph, err error) {
	// Publication must be able to load its base graph while cold query scans
	// occupy bulk decode capacity. It still shares the process-wide total.
	ctx = parquetio.WithControlDecode(ctx)
	ctx, span := startStorageSpan(ctx, "graphdb.storage.load_for_write", tenantTraceAttr(tenantID))
	cacheStatus := "miss"
	defer func() {
		if err != nil {
			s.recordIndexCache(tenantID, "write", "error")
		} else {
			s.recordIndexCache(tenantID, "write", cacheStatus)
		}
		if span.IsRecording() {
			s.writeCacheMu.Lock()
			span.SetAttributes(
				attribute.Int("graphdb.write_cache.tenants", len(s.writeCache)),
				attribute.Int64("graphdb.write_cache.bytes", s.writeCacheBytes),
				attribute.Int64("graphdb.write_cache.max_bytes", s.MaxWriteCacheBytes),
				attribute.Int("graphdb.write_cache.max_tenants", s.MaxWriteCacheTenants),
				attribute.Int64("graphdb.write_cache.capacity_evictions", int64(s.writeCacheEvictions)),
				attribute.Int64("graphdb.write_cache.oversized_rejections", int64(s.writeCacheOversized)),
			)
			s.writeCacheMu.Unlock()
		}
		if err == nil {
			span.SetAttributes(manifestTraceAttrs("graphdb.manifest", loaded.Manifest)...)
		}
		endStorageSpan(span, err)
	}()

	if cached, ok := s.getWriteCache(tenantID); ok {
		cacheStatus = "hit"
		span.SetAttributes(
			attribute.Bool("graphdb.write_cache.found", true),
			attribute.Bool("graphdb.write_cache.hit", true),
			attribute.Int64("graphdb.write_cache.version", cached.Manifest.Version),
			attribute.Int64("graphdb.write_cache.current_manifest_version", cached.Manifest.Version),
		)
		return cached, nil
	}
	span.SetAttributes(
		attribute.Bool("graphdb.write_cache.found", false),
		attribute.Bool("graphdb.write_cache.hit", false),
	)
	if len(s.readerCaches()) > 0 {
		if err := ValidateTenantID(tenantID); err != nil {
			return loadedGraph{}, err
		}
		manifest, meta, manifestErr := s.getManifest(ctx, tenantID)
		if manifestErr != nil {
			return loadedGraph{}, manifestErr
		}
		if cached, ok := s.readerGraphForWrite(tenantID, manifest, meta); ok {
			return cached, nil
		}
		loaded, err = s.loadGraphWithManifestRetry(ctx, tenantID, manifest, meta)
	} else {
		loaded, err = s.loadWithMeta(ctx, tenantID)
	}
	if err == nil {
		span.SetAttributes(attribute.Int64("graphdb.write_cache.current_manifest_version", loaded.Manifest.Version))
	}
	return loaded, err
}

func (s *TenantStore) loadForExpectedVersionLocked(ctx context.Context, tenantID string, expectedVersion int64, manifest Manifest, meta ObjectMeta) (loadedGraph, error) {
	ctx = parquetio.WithControlDecode(ctx)
	for attempt := 0; ; attempt++ {
		if cached, ok := s.getWriteCache(tenantID); ok && cachedManifestMatches(cached, manifest, meta) {
			return cached, nil
		}
		if cached, ok := s.readerGraphForWrite(tenantID, manifest, meta); ok {
			return cached, nil
		}
		loaded, err := s.loadManifestGraph(ctx, tenantID, manifest, meta)
		if err == nil || !errors.Is(err, ErrNotFound) || attempt >= manifestObjectMissingReloads {
			return loaded, err
		}
		s.clearWriterTenantObjectCache(tenantID)
		nextManifest, nextMeta, manifestErr := s.getManifest(ctx, tenantID)
		if manifestErr != nil {
			return loadedGraph{}, manifestErr
		}
		if nextManifest.Version != expectedVersion {
			return loadedGraph{}, fmt.Errorf("expected version %d, current version %d", expectedVersion, nextManifest.Version)
		}
		manifest, meta = nextManifest, nextMeta
	}
}

// Readers retain immutable graphs. Reuse only the exact authoritative read set;
// later writes use storage copy-on-write and cannot modify the borrowed view.
func (s *TenantStore) readerGraphForWrite(tenantID string, manifest Manifest, meta ObjectMeta) (loadedGraph, bool) {
	for _, cache := range s.readerCaches() {
		cache.mu.RLock()
		entry, ok := cache.entries[tenantID]
		cache.mu.RUnlock()
		if !ok || entry.graph == nil || entry.graph.Version != manifest.Version {
			continue
		}
		loaded := loadedGraph{Graph: entry.graph, Manifest: entry.manifest, Meta: entry.meta}
		matched := cachedManifestMatches(loaded, manifest, meta)
		if !matched {
			// Writer lease takeover updates only the manifest's WriterFence and
			// ETag via publishWriterFence while keeping the exact same read set
			// and logical graph digest. Adopt the freshly fetched manifest/meta
			// so subsequent CAS publication preserves the new fence.
			matched = hasVerifiableGraphHash(manifest) && sameManifestReadSet(entry.manifest, manifest)
		}
		if matched {
			// A legacy manifest can carry an older hash format; the writer's
			// loaded graph uses the current logical hash, just like a disk load.
			dataHash, err := entry.graph.ContentHash()
			if err != nil {
				continue
			}
			if strings.HasPrefix(manifest.DataHash, graph.ContentHashAlgorithm+":") && dataHash != manifest.DataHash {
				continue
			}
			loaded.Manifest = manifest
			loaded.Meta = meta
			loaded.verifiedLegacyMergeThrough = entry.verifiedLegacyMergeThrough
			loaded.DataHash = dataHash
			loaded.CacheBytes = normalizedWriteCacheBytes(loaded)
			return loaded, true
		}
	}
	return loadedGraph{}, false
}

// Keep the verified replay boundary in the same publication as the new head.
// This also lets older Raft protocols append untagged commits with current rules.
func (loaded loadedGraph) legacyMergeThrough() int64 {
	manifest := loaded.Manifest
	if manifest.LegacyMergeThrough == 0 && loaded.verifiedLegacyMergeThrough > manifest.SnapshotVersion {
		return loaded.verifiedLegacyMergeThrough
	}
	return manifest.LegacyMergeThrough
}

func cachedManifestMatches(cached loadedGraph, manifest Manifest, meta ObjectMeta) bool {
	if cached.Meta.Exists != meta.Exists || cached.Meta.ETag != meta.ETag {
		return false
	}
	// putManifestMeta fills the fence on its private copy. An exact
	// object ETag covers that metadata even when the publisher didn't
	// retain it. Without an ETag we need the actual fence to agree.
	if meta.ETag == "" && (cached.Manifest.WriterFence != manifest.WriterFence ||
		cached.Manifest.WriterFenceEpoch != manifest.WriterFenceEpoch) {
		return false
	}
	return sameManifestReadSet(cached.Manifest, manifest)
}

func (s *TenantStore) getWriteCache(tenantID string) (loadedGraph, bool) {
	s.writeCacheMu.Lock()
	defer s.writeCacheMu.Unlock()
	cached, ok := s.writeCache[tenantID]
	if ok {
		s.touchWriteCacheLocked(tenantID)
	}
	return cached, ok
}

// setWriteCache publishes an already-durable immutable graph to attached
// readers, even when the writer cache has no capacity to retain it.
func (s *TenantStore) setWriteCache(tenantID string, loaded loadedGraph) {
	s.setWriteCacheContext(context.Background(), tenantID, loaded)
}

func (s *TenantStore) setWriteCacheContext(ctx context.Context, tenantID string, loaded loadedGraph) {
	loaded.CacheBytes = normalizedWriteCacheBytes(loaded)
	publish := true
	dropReadView := false
	defer func() {
		if publish {
			s.publishGraph(tenantID, loaded)
		} else if dropReadView {
			s.invalidateReadViews(tenantID, false)
		}
	}()
	s.writeCacheMu.Lock()
	defer s.writeCacheMu.Unlock()
	previous, exists := s.writeCache[tenantID]
	if exists && previous.Manifest.Version > loaded.Manifest.Version {
		publish = false
		return
	}
	outOfCoreEntities := s.OutOfCoreWriteThresholdEntities > 0 && loaded.Graph != nil && loaded.Graph.Entities.Len() >= s.OutOfCoreWriteThresholdEntities
	if s.MaxWriteCacheTenants <= 0 || s.MaxWriteCacheBytes <= 0 || loaded.CacheBytes > s.MaxWriteCacheBytes || outOfCoreEntities {
		if (s.MaxWriteCacheBytes > 0 && loaded.CacheBytes > s.MaxWriteCacheBytes) || outOfCoreEntities {
			s.writeCacheOversized++
		}
		if outOfCoreEntities {
			publish = false
			dropReadView = true
		}
		s.removeWriteCacheLocked(tenantID)
		return
	}
	if exists {
		s.writeCacheBytes -= previous.CacheBytes
	}
	s.writeCache[tenantID] = loaded
	s.writeCacheBytes += loaded.CacheBytes
	s.touchWriteCacheLocked(tenantID)
	for len(s.writeCache) > s.MaxWriteCacheTenants || s.writeCacheBytes > s.MaxWriteCacheBytes {
		oldest := s.writeCacheOrder[0]
		s.removeWriteCacheLocked(oldest)
		s.writeCacheEvictions++
	}
}

func (s *TenantStore) deleteWriteCache(tenantID string) {
	s.writeCacheMu.Lock()
	defer s.writeCacheMu.Unlock()
	s.removeWriteCacheLocked(tenantID)
}

func (s *TenantStore) deleteWriteCacheIfOlderCoordRev(tenantID string, rev uint64) {
	s.writeCacheMu.Lock()
	defer s.writeCacheMu.Unlock()
	cached, ok := s.writeCache[tenantID]
	if !ok {
		return
	}
	if rev > 0 {
		if cachedRev, ok := parseCoordETag(cached.Meta.ETag); ok && cachedRev >= rev {
			return
		}
	}
	s.removeWriteCacheLocked(tenantID)
}

func (s *TenantStore) clearWriteCache() {
	s.writeCacheMu.Lock()
	defer s.writeCacheMu.Unlock()
	clear(s.writeCache)
	s.writeCacheOrder = nil
	s.writeCacheBytes = 0
}

func (s *TenantStore) handleManifestPublishFailureCache(
	tenantID string,
	loaded loadedGraph,
	publishErr error,
) {
	s.deleteWriteCache(tenantID)
}

func (s *TenantStore) removeWriteCacheLocked(tenantID string) {
	if cached, ok := s.writeCache[tenantID]; ok {
		s.writeCacheBytes -= cached.CacheBytes
		if s.writeCacheBytes < 0 {
			s.writeCacheBytes = 0
		}
		delete(s.writeCache, tenantID)
	}
	s.removeWriteCacheOrderLocked(tenantID)
}

func (s *TenantStore) touchWriteCacheLocked(tenantID string) {
	s.removeWriteCacheOrderLocked(tenantID)
	s.writeCacheOrder = append(s.writeCacheOrder, tenantID)
}

func (s *TenantStore) removeWriteCacheOrderLocked(tenantID string) {
	for i, cachedTenantID := range s.writeCacheOrder {
		if cachedTenantID != tenantID {
			continue
		}
		copy(s.writeCacheOrder[i:], s.writeCacheOrder[i+1:])
		s.writeCacheOrder = s.writeCacheOrder[:len(s.writeCacheOrder)-1]
		return
	}
}

func cloneGraph(g *graph.Graph) (*graph.Graph, error) {
	return g.Clone(), nil
}

func normalizedWriteCacheBytes(loaded loadedGraph) int64 {
	if loaded.CacheBytes > 0 {
		return loaded.CacheBytes
	}
	if loaded.Graph == nil {
		return minimumWriteCacheBytes
	}
	_, logicalBytes, err := loaded.Graph.ContentHashWithLogicalSize()
	if err != nil {
		return int64(^uint64(0) >> 1)
	}
	return writeCacheBytesForGraphWithCommitTail(
		loaded.Graph, logicalBytes, loaded.CommitTail,
	)
}

func writeCacheBytesFromLogicalSize(logicalBytes int64) int64 {
	maxInt64 := int64(^uint64(0) >> 1)
	if logicalBytes > maxInt64/writeCacheLogicalBytesMultiplier {
		return maxInt64
	}
	weight := logicalBytes * writeCacheLogicalBytesMultiplier
	if weight < minimumWriteCacheBytes {
		return minimumWriteCacheBytes
	}
	return weight
}

func writeCacheBytesForGraph(g *graph.Graph, logicalBytes int64) int64 {
	variableWeight := writeCacheBytesFromLogicalSize(logicalBytes)
	if g == nil {
		return variableWeight
	}
	maxInt64 := int64(^uint64(0) >> 1)
	structuralWeight := minimumWriteCacheBytes
	parts := []struct {
		count int
		bytes int64
	}{
		{g.Entities.Len(), 1024},
		{g.Edges.Len(), 768},
		{len(g.CITypes) + len(g.RelationTypes), 2048},
	}
	for _, part := range parts {
		if int64(part.count) > (maxInt64-structuralWeight)/part.bytes {
			return maxInt64
		}
		structuralWeight += int64(part.count) * part.bytes
	}
	if structuralWeight > variableWeight {
		return structuralWeight
	}
	return variableWeight
}

func writeCacheBytesForGraphWithCommitTail(
	g *graph.Graph,
	logicalBytes int64,
	tail commitTailCache,
) int64 {
	return addWriteCacheBytes(
		writeCacheBytesForGraph(g, logicalBytes), tail.bytes,
	)
}

func addWriteCacheBytes(left, right int64) int64 {
	maxInt64 := int64(^uint64(0) >> 1)
	if left < 0 || right < 0 || left > maxInt64-right {
		return maxInt64
	}
	return left + right
}

func writeCacheBytesWithoutCommitTail(loaded loadedGraph) int64 {
	if loaded.CacheBytes <= loaded.CommitTail.bytes {
		return 0
	}
	return loaded.CacheBytes - loaded.CommitTail.bytes
}

func (s *TenantStore) clearWriterTenantObjectCache(tenantID string) {
	if cache := FindWriterObjectCache(s.Objects); cache != nil {
		cache.ClearPrefix(s.tenantObjectPrefix(tenantID))
	}
}
