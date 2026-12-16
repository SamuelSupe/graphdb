package storage

import (
	"container/list"
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultIndexCacheMaxBytes         = 512 << 20
	defaultIndexDiskCacheMaxBytes     = 4 << 30
	defaultIndexDiskCacheTTL          = 7 * 24 * time.Hour
	defaultIndexRevalidateTTL         = 30 * time.Second
	defaultIndexObjectPrefetchTimeout = 30 * time.Second
	maxIndexObjectPrefetches          = 16
)

type IndexObjectCacheConfig struct {
	MaxEntries    int
	MaxBytes      int64
	DiskDir       string
	DiskMaxBytes  int64
	DiskTTL       time.Duration
	RevalidateTTL time.Duration
	// Zero preserves decoded-cache sizing derived from MaxEntries and MaxBytes.
	// Decoded entity pages and snapshot edge shards share this separate budget.
	EntityPageCacheEntries  int
	EntityPageCacheMaxBytes int64
}

type indexObjectCache struct {
	mu            sync.Mutex
	generation    uint64
	max           int
	maxBytes      int64
	bytes         int64
	data          map[string]*indexObjectMemoryEntry
	lru           *list.List
	prefetching   map[string]struct{}
	disk          *indexDiskCache
	revalidateTTL time.Duration
}

type indexObjectMemoryEntry struct {
	value           cachedIndexObject
	size            int64
	elem            *list.Element
	verifiedContent map[string]struct{}
}

type cachedIndexObject struct {
	data        []byte
	meta        ObjectMeta
	validatedAt time.Time
	verified    bool
}

func newIndexObjectCache(max int) *indexObjectCache {
	if max < 0 {
		max = 0
	}
	return &indexObjectCache{
		max:         max,
		maxBytes:    indexCacheByteLimit(max, defaultIndexCacheMaxBytes),
		data:        map[string]*indexObjectMemoryEntry{},
		lru:         list.New(),
		prefetching: map[string]struct{}{},
	}
}

func indexCacheByteLimit(entries int, ceiling int64) int64 {
	if entries <= 0 {
		return 0
	}
	limit := int64(entries) << 20
	if limit > ceiling {
		return ceiling
	}
	return limit
}

func (s *TenantStore) ConfigureIndexObjectCache(config IndexObjectCacheConfig) {
	cache := newIndexObjectCache(config.MaxEntries)
	if config.RevalidateTTL < 0 {
		cache.revalidateTTL = 0
	} else if config.RevalidateTTL == 0 {
		cache.revalidateTTL = defaultIndexRevalidateTTL
	} else {
		cache.revalidateTTL = config.RevalidateTTL
	}
	if config.MaxBytes > 0 {
		cache.maxBytes = config.MaxBytes
	}
	if config.DiskDir != "" && cache.max > 0 {
		diskMaxBytes := config.DiskMaxBytes
		if diskMaxBytes <= 0 {
			diskMaxBytes = indexCacheByteLimit(cache.max*4, defaultIndexDiskCacheMaxBytes)
		}
		ttl := config.DiskTTL
		if ttl <= 0 {
			ttl = defaultIndexDiskCacheTTL
		}
		cache.disk = newIndexDiskCache(config.DiskDir, cache.max, diskMaxBytes, ttl)
	}
	s.indexCache = cache
	pageEntries := config.EntityPageCacheEntries
	if pageEntries == 0 {
		pageEntries = config.MaxEntries
	}
	s.entityPageCache = newConfiguredEntityPageCache(pageEntries)
	if config.EntityPageCacheMaxBytes > 0 {
		s.entityPageCache.maxBytes = config.EntityPageCacheMaxBytes
	} else if config.MaxBytes > 0 {
		entityMax := config.MaxBytes / 2
		s.entityPageCache.maxBytes = min(s.entityPageCache.maxBytes, entityMax)
	}
	s.edgeLookupCache = configuredEdgeLookupCache(
		config.MaxEntries, config.MaxBytes,
	)
	fieldBytes := config.MaxBytes / 4
	if config.MaxBytes <= 0 {
		fieldBytes = indexCacheByteLimit(config.MaxEntries, defaultEdgeLookupCacheMaxBytes) / 4
	}
	adjacencyBytes := min(fieldBytes/4, 16<<20)
	s.fieldLookupCache = newDecodedLookupCache(config.MaxEntries, fieldBytes-adjacencyBytes, estimateFieldLookupBytes)
	s.adjacencyCache = newDecodedLookupCache(min(config.MaxEntries, 256), adjacencyBytes, adjacencyNodeBytes)
}

func (s *TenantStore) cachedIndexObject(ctx context.Context, kind string, tenantID string, version int64, objectKey string, contentHash string, schemaHash string) ([]byte, ObjectMeta, bool, error) {
	data, meta, _, ok, err := s.cachedIndexObjectWithVerification(ctx, kind, tenantID, version, objectKey, contentHash, schemaHash)
	return data, meta, ok, err
}

func (s *TenantStore) cachedIndexObjectWithVerification(ctx context.Context, kind string, tenantID string, version int64, objectKey string, contentHash string, schemaHash string) ([]byte, ObjectMeta, bool, bool, error) {
	if s.indexCache == nil || contentHash == "" || schemaHash == "" {
		return nil, ObjectMeta{}, false, false, nil
	}
	cacheKey := indexObjectCacheKey(kind, tenantID, s.indexObjectCacheVersion(tenantID, version, objectKey), objectKey, contentHash, schemaHash)
	entry, ok, err := s.indexCache.getForContent(ctx, cacheKey, objectKey, contentHash)
	s.recordIndexCache(tenantID, kind, cacheStatus(ok, err))
	if err != nil || !ok {
		return nil, ObjectMeta{}, false, ok, err
	}
	if s.indexCache.needsRevalidation(entry.validatedAt) {
		meta, metaErr := s.revalidateIndexMeta(ctx, objectKey)
		if errors.Is(metaErr, ErrNotFound) || (metaErr == nil && meta.ETag != entry.meta.ETag) {
			s.invalidateStaleIndex(kind, tenantID, version, objectKey, contentHash, schemaHash)
			s.recordIndexCache(tenantID, kind, "stale")
			return nil, ObjectMeta{}, false, false, nil
		}
		if metaErr != nil {
			s.recordIndexCache(tenantID, kind, "error")
			return nil, ObjectMeta{}, false, false, metaErr
		}
		cachedETag := entry.meta.ETag
		entry.meta = meta
		entry.validatedAt = time.Now()
		if cachedETag == "" || meta.ETag == "" {
			entry.verified = false
			s.indexCache.markContentUnverified(cacheKey)
		}
		s.indexCache.markValidated(cacheKey, meta, entry.validatedAt)
	}
	return entry.data, entry.meta, entry.verified, true, nil
}

func cacheStatus(ok bool, err error) string {
	if err != nil {
		return "error"
	}
	if ok {
		return "hit"
	}
	return "miss"
}

func (s *TenantStore) recordIndexCache(tenantID string, kind string, status string) {
	if s.cacheObserver != nil {
		s.cacheObserver.RecordReaderCache(tenantID, kind+"_"+status)
	}
}

func (s *TenantStore) putCachedIndexObject(kind string, tenantID string, version int64, objectKey string, contentHash string, schemaHash string, data []byte, meta ObjectMeta) {
	if len(data) == 0 {
		return
	}
	s.putCachedIndexObjectState(kind, tenantID, version, objectKey, contentHash, schemaHash, data, meta, false)
}

func (s *TenantStore) putVerifiedCachedIndexObject(kind string, tenantID string, version int64, objectKey string, contentHash string, schemaHash string, data []byte, meta ObjectMeta) {
	if len(data) == 0 {
		return
	}
	s.putCachedIndexObjectState(kind, tenantID, version, objectKey, contentHash, schemaHash, data, meta, true)
}

func (s *TenantStore) putCachedIndexObjectState(kind string, tenantID string, version int64, objectKey string, contentHash string, schemaHash string, data []byte, meta ObjectMeta, verified bool) {
	if s.indexCache == nil || contentHash == "" || schemaHash == "" || len(data) == 0 {
		return
	}
	cacheKey := indexObjectCacheKey(kind, tenantID, s.indexObjectCacheVersion(tenantID, version, objectKey), objectKey, contentHash, schemaHash)
	s.indexCache.putForContent(cacheKey, contentHash, cachedIndexObject{data: data, meta: meta, validatedAt: time.Now(), verified: verified})
}

func (s *TenantStore) markCachedIndexObjectVerified(kind string, tenantID string, version int64, objectKey string, contentHash string, schemaHash string, etag string) {
	if s.indexCache == nil {
		return
	}
	s.indexCache.markContentVerified(
		indexObjectCacheKey(kind, tenantID, s.indexObjectCacheVersion(tenantID, version, objectKey), objectKey, contentHash, schemaHash),
		contentHash, etag,
	)
}

// Raw and decoded entries have independent TTLs. A confirmed change
// invalidates both tiers, including any decode or prefetch still in flight.
// Stale observations are rare, so one epoch per store bounds the bookkeeping.
func (s *TenantStore) invalidateStaleIndex(kind, tenantID string, version int64, key, contentHash, schemaHash string) {
	s.indexFills.invalidate(func() {
		if kind == "entity_page" {
			s.dropCachedEntityPage(tenantID, version, key, contentHash, schemaHash)
		}
		s.dropCachedIndexObject(kind, tenantID, version, key, contentHash, schemaHash)
		s.invalidateDirectObjectChange(key)
	})
}

func (s *TenantStore) dropCachedIndexObject(kind string, tenantID string, version int64, objectKey string, contentHash string, schemaHash string) {
	if s.indexCache == nil || contentHash == "" || schemaHash == "" || objectKey == "" {
		return
	}
	s.indexCache.drop(indexObjectCacheKey(kind, tenantID, s.indexObjectCacheVersion(tenantID, version, objectKey), objectKey, contentHash, schemaHash))
}

// Unchanged immutable index objects are shared by later catalogs. Key them by
// the object's own version, not the moving catalog version. Mutable/legacy and
// future-object paths keep the old version isolation. Tenant, path, content,
// schema and existing ETag revalidation remain part of cache validation.
func (s *TenantStore) indexObjectCacheVersion(tenantID string, version int64, key string) int64 {
	if objectVersion, ok := s.parquetVersionFromKey(tenantID, key); ok && objectVersion >= 0 && objectVersion <= version {
		return objectVersion
	}
	return version
}

func (s *TenantStore) prefetchIndexObject(ctx context.Context, kind string, tenantID string, version int64, objectKey string, contentHash string, schemaHash string) {
	if s.indexCache == nil || s.indexCache.max == 0 ||
		contentHash == "" || schemaHash == "" || objectKey == "" {
		return
	}
	cacheKey := indexObjectCacheKey(kind, tenantID, version, objectKey, contentHash, schemaHash)
	fill := s.indexFills.observe()
	gen, started := s.indexCache.beginPrefetchGeneration(cacheKey)
	if !started {
		return
	}
	if s.indexCache.has(cacheKey) {
		s.indexCache.finishPrefetch(cacheKey)
		return
	}
	go func() {
		defer s.indexCache.finishPrefetch(cacheKey)
		parent := ctx
		if parent == nil {
			parent = context.Background()
		}
		timeout := s.IndexPrefetchTimeout
		if timeout <= 0 {
			timeout = defaultIndexObjectPrefetchTimeout
		}
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(parent), timeout)
		defer cancel()
		data, meta, err := s.Objects.GetWithMeta(loadCtx, objectKey)
		if err == nil {
			fill.publish(func() {
				s.indexCache.putIfGeneration(gen, cacheKey, cachedIndexObject{data: data, meta: meta, validatedAt: time.Now()})
			})
		}
	}()
}

func (s *TenantStore) prefetchParquetEntityPageObject(ctx context.Context, tenantID string, version int64, spec EntityPageSpec) {
	key := s.entityPageObjectKey(tenantID, version, spec)
	s.prefetchIndexObject(ctx, "entity_page", tenantID, version, key, spec.ContentHash, spec.SchemaHash)
}

func (s *TenantStore) prefetchParquetEdgeShardObject(ctx context.Context, tenantID string, version int64, spec EdgeShard) {
	key := firstIndexObjectKey(spec.Objects, "shard", s.parquetEdgeShardVersionKey(tenantID, version, spec.RelationType, spec.Shard))
	s.prefetchIndexObject(ctx, "edge_shard", tenantID, version, key, spec.ContentHash, spec.SchemaHash)
}

func indexObjectCacheKey(kind string, tenantID string, version int64, objectKey string, contentHash string, schemaHash string) string {
	if strings.Contains(objectKey, "/packs/") {
		contentHash = ""
	}
	return kind + "\x00" + tenantID + "\x00" + strconv.FormatInt(indexObjectVersion(version, objectKey), 10) + "\x00" + objectKey + "\x00" + contentHash + "\x00" + schemaHash
}

func (c *indexObjectCache) get(ctx context.Context, cacheKey string, objectKey string) (cachedIndexObject, bool, error) {
	return c.getForContent(ctx, cacheKey, objectKey, "")
}

func (c *indexObjectCache) getForContent(ctx context.Context, cacheKey string, objectKey string, contentHash string) (cachedIndexObject, bool, error) {
	if err := objectContextErr(ctx); err != nil {
		return cachedIndexObject{}, false, err
	}
	c.mu.Lock()
	if entry := c.data[cacheKey]; entry != nil {
		c.lru.MoveToFront(entry.elem)
		value := entry.value
		_, value.verified = entry.verifiedContent[contentHash]
		c.mu.Unlock()
		// Cache payloads are immutable after insertion. All callers are internal
		// decoders, so lending the slice avoids a full Parquet copy on every hit.
		value.meta = normalizeObjectMeta(objectKey, value.meta)
		return value, true, nil
	}
	disk, gen := c.disk, c.generation
	c.mu.Unlock()
	if disk == nil {
		return cachedIndexObject{}, false, nil
	}
	entry, ok, err := disk.get(cacheKey, objectKey)
	if err != nil || !ok {
		return cachedIndexObject{}, ok, err
	}
	c.putMemoryForContentWithGeneration(gen, true, cacheKey, contentHash, entry)
	return entry, true, objectContextErr(ctx)
}

func (c *indexObjectCache) put(cacheKey string, entry cachedIndexObject) {
	c.putForContent(cacheKey, "", entry)
}

func (c *indexObjectCache) putIfGeneration(gen uint64, cacheKey string, entry cachedIndexObject) {
	if c == nil || len(entry.data) == 0 {
		return
	}
	changed, disk := c.putMemoryForContentWithGeneration(gen, true, cacheKey, "", entry)
	if changed && disk != nil {
		// Re-check generation before writing to disk cache so a concurrent
		// clear() cannot be repopulated by a stale prefetch.
		c.mu.Lock()
		stale := c.generation != gen
		c.mu.Unlock()
		if !stale {
			_ = disk.put(cacheKey, entry)
		}
	}
}

func (c *indexObjectCache) putForContent(cacheKey string, contentHash string, entry cachedIndexObject) {
	if c == nil || len(entry.data) == 0 {
		return
	}
	changed, disk := c.putMemoryForContentWithGeneration(0, false, cacheKey, contentHash, entry)
	if changed && disk != nil {
		_ = disk.put(cacheKey, entry)
	}
}

func (c *indexObjectCache) putMemoryForContentWithGeneration(gen uint64, checkGen bool, cacheKey string, contentHash string, entry cachedIndexObject) (bool, *indexDiskCache) {
	if c.max == 0 || len(entry.data) == 0 {
		return false, nil
	}
	c.mu.Lock()
	if checkGen && c.generation != gen {
		c.mu.Unlock()
		return false, nil
	}
	if existing := c.data[cacheKey]; reuseCachedIndexObject(existing, contentHash, entry) {
		c.lru.MoveToFront(existing.elem)
		c.mu.Unlock()
		return false, nil
	}
	c.mu.Unlock()

	verified := entry.verified
	entry.verified = false
	entry.data = append([]byte(nil), entry.data...)
	size := int64(len(entry.data) + len(cacheKey) + len(entry.meta.Key) + len(entry.meta.ETag) + 96)
	if c.maxBytes > 0 && size > c.maxBytes {
		return false, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if checkGen && c.generation != gen {
		return false, nil
	}
	if existing := c.data[cacheKey]; reuseCachedIndexObject(existing, contentHash, entry) {
		if verified {
			markCachedIndexContentVerified(existing, contentHash)
		}
		c.lru.MoveToFront(existing.elem)
		return false, nil
	}
	verifiedContent := map[string]struct{}{}
	if verified {
		verifiedContent[contentHash] = struct{}{}
	}
	if existing := c.data[cacheKey]; existing != nil {
		c.bytes -= existing.size
		existing.value = entry
		existing.size = size
		existing.verifiedContent = verifiedContent
		c.bytes += size
		c.lru.MoveToFront(existing.elem)
	} else {
		memoryEntry := &indexObjectMemoryEntry{
			value: entry, size: size, verifiedContent: verifiedContent,
		}
		memoryEntry.elem = c.lru.PushFront(cacheKey)
		c.data[cacheKey] = memoryEntry
		c.bytes += size
	}
	c.evictMemoryLocked()
	return true, c.disk
}

func (c *indexObjectCache) freshVerifiedContent(key, hash string) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry := c.data[key]
	if entry == nil || c.needsRevalidation(entry.value.validatedAt) {
		return false
	}
	if _, ok := entry.verifiedContent[hash]; !ok {
		return false
	}
	c.lru.MoveToFront(entry.elem)
	return true
}

func (c *indexObjectCache) needsRevalidation(validatedAt time.Time) bool {
	return c.revalidateTTL <= 0 || validatedAt.IsZero() || time.Since(validatedAt) >= c.revalidateTTL
}

func (c *indexObjectCache) markValidated(cacheKey string, meta ObjectMeta, at time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// HEAD and decoding run outside the lock. A replacement at the same
	// physical key must not inherit the previous object's validation.
	if entry := c.data[cacheKey]; entry != nil && entry.value.meta.ETag == meta.ETag && at.After(entry.value.validatedAt) {
		entry.value.meta = meta
		entry.value.validatedAt = at
	}
}

func (c *indexObjectCache) markContentVerified(cacheKey, contentHash, etag string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry := c.data[cacheKey]; entry != nil && etag != "" && entry.value.meta.ETag == etag {
		markCachedIndexContentVerified(entry, contentHash)
	}
}

func (c *indexObjectCache) markContentUnverified(cacheKey string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry := c.data[cacheKey]; entry != nil && entry.value.meta.ETag == "" {
		entry.verifiedContent = nil
	}
}

func (c *indexObjectCache) evictMemoryLocked() {
	for len(c.data) > c.max || (c.maxBytes > 0 && c.bytes > c.maxBytes) {
		elem := c.lru.Back()
		if elem == nil {
			return
		}
		c.removeMemoryLocked(elem.Value.(string))
	}
}

func (c *indexObjectCache) removeMemoryLocked(cacheKey string) {
	entry := c.data[cacheKey]
	if entry == nil {
		return
	}
	c.bytes -= entry.size
	c.lru.Remove(entry.elem)
	delete(c.data, cacheKey)
}

func (c *indexObjectCache) has(cacheKey string) bool {
	c.mu.Lock()
	entry := c.data[cacheKey]
	if entry != nil {
		c.lru.MoveToFront(entry.elem)
		c.mu.Unlock()
		return true
	}
	disk := c.disk
	c.mu.Unlock()
	return disk != nil && disk.has(cacheKey)
}

func (c *indexObjectCache) drop(cacheKey string) {
	c.mu.Lock()
	c.generation++
	c.removeMemoryLocked(cacheKey)
	disk := c.disk
	c.mu.Unlock()
	if disk != nil {
		disk.drop(cacheKey)
	}
}

func (c *indexObjectCache) clear() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.generation++
	clear(c.data)
	c.lru.Init()
	c.bytes = 0
	disk := c.disk
	c.mu.Unlock()
	if disk != nil {
		disk.clear()
	}
}

func (c *indexObjectCache) beginPrefetch(cacheKey string) bool {
	_, ok := c.beginPrefetchGeneration(cacheKey)
	return ok
}

func (c *indexObjectCache) beginPrefetchGeneration(cacheKey string) (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.prefetching[cacheKey]; ok {
		return 0, false
	}
	if len(c.prefetching) >= maxIndexObjectPrefetches {
		return 0, false
	}
	c.prefetching[cacheKey] = struct{}{}
	return c.generation, true
}

func (c *indexObjectCache) finishPrefetch(cacheKey string) {
	c.mu.Lock()
	delete(c.prefetching, cacheKey)
	c.mu.Unlock()
}
