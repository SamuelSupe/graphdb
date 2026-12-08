package storage

import (
	"container/list"
	"context"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

type entityPageCache struct {
	mu              sync.Mutex
	max             int
	maxBytes        int64
	bytes           int64
	generation      uint64
	revalidateAfter time.Duration
	data            map[string]cachedEntityPage
	order           *list.List
	nodes           map[string]*list.Element
	loading         map[string]*entityPageLoad
	evictions       int64
	oversized       int64
}

type entityPageLoad struct {
	done      chan struct{}
	entry     cachedEntityPage
	available bool
	readable  bool
	err       error
	canceled  bool
}

type cachedEntityPage struct {
	page EntityPageData
	// Snapshot edge shards share the existing decoded-page LRU and byte budget;
	// adding edge reuse must not silently double retained decode memory.
	edgeShard   *EdgeShardData
	etag        string
	validatedAt time.Time
	size        int64
}

func newEntityPageCache(max int) *entityPageCache {
	return newEntityPageCacheWithRevalidation(max, 0)
}

func newConfiguredEntityPageCache(max int) *entityPageCache {
	return newEntityPageCacheWithRevalidation(max, 30*time.Second)
}

func newEntityPageCacheWithRevalidation(max int, revalidateAfter time.Duration) *entityPageCache {
	return &entityPageCache{
		max:             max,
		maxBytes:        entityPageCacheByteLimit(max),
		revalidateAfter: revalidateAfter,
		data:            map[string]cachedEntityPage{},
		order:           list.New(),
		nodes:           map[string]*list.Element{},
		loading:         map[string]*entityPageLoad{},
	}
}

func entityPageCacheKey(tenantID string, version int64, objectKey string, contentHash string, schemaHash string) string {
	// Snapshot decoding validates the requested snapshot version itself.
	// Only index catalogs may reuse an unchanged object across versions.
	if !strings.Contains(objectKey, "/snapshots/sharded/") {
		version = indexObjectVersion(version, objectKey)
	}
	return tenantID + "\x00" + strconv.FormatInt(version, 10) + "\x00" + objectKey + "\x00" + contentHash + "\x00" + schemaHash
}

func (s *TenantStore) cachedEntityPage(tenantID string, version int64, objectKey string, contentHash string, schemaHash string) (EntityPageData, string, bool) {
	page, etag, _, ok := s.cachedEntityPageForRead(tenantID, version, objectKey, contentHash, schemaHash)
	return page, etag, ok
}

func (s *TenantStore) cachedEntityPageForRead(tenantID string, version int64, objectKey string, contentHash string, schemaHash string) (EntityPageData, string, bool, bool) {
	entry, revalidate, ok := s.borrowCachedEntityPage(tenantID, version, objectKey, contentHash, schemaHash)
	if !ok {
		return EntityPageData{}, "", false, false
	}
	return copyEntityPage(entry.page), entry.etag, revalidate, true
}

func (s *TenantStore) borrowCachedEntityPage(tenantID string, version int64, objectKey string, contentHash string, schemaHash string) (cachedEntityPage, bool, bool) {
	if s.entityPageCache == nil || contentHash == "" || schemaHash == "" || objectKey == "" {
		return cachedEntityPage{}, false, false
	}
	entry, ok := s.entityPageCache.get(s.entityPageObjectCacheKey(tenantID, version, objectKey, contentHash, schemaHash))
	if !ok || entry.edgeShard != nil || entry.page.Version > version {
		return cachedEntityPage{}, false, false
	}
	return entry, exclusiveFileStore(s.Objects) == nil && s.entityPageCache.needsRevalidation(entry), true
}

func (s *TenantStore) dropCachedEntityPage(tenantID string, version int64, objectKey string, contentHash string, schemaHash string) {
	if s.entityPageCache == nil || contentHash == "" || schemaHash == "" || objectKey == "" {
		return
	}
	s.entityPageCache.drop(s.entityPageObjectCacheKey(tenantID, version, objectKey, contentHash, schemaHash))
}

func (s *TenantStore) putCachedEntityPage(tenantID string, version int64, objectKey string, contentHash string, schemaHash string, page EntityPageData, etag string) {
	if s.entityPageCache == nil || s.entityPageCache.max <= 0 || contentHash == "" || schemaHash == "" || objectKey == "" {
		return
	}
	key := s.entityPageObjectCacheKey(tenantID, version, objectKey, contentHash, schemaHash)
	entry := cachedEntityPage{page: page, etag: etag, validatedAt: time.Now(), size: estimateEntityPageBytes(page)}
	// Do not deep-copy a page that cannot fit. put still removes an older value
	// for this key, but never evicts other entries to accommodate an oversized page.
	if entry.size <= s.entityPageCache.maxBytes {
		entry.page = copyEntityPage(page)
	}
	s.entityPageCache.put(key, entry)
}

// putOwnedCachedEntityPage caches a freshly decoded immutable entity page
// without repeating a defensive deep copy of every entity in the page.
func (s *TenantStore) putOwnedCachedEntityPage(tenantID string, version int64, objectKey string, contentHash string, schemaHash string, page EntityPageData, etag string) {
	if s.entityPageCache == nil || s.entityPageCache.max <= 0 || contentHash == "" || schemaHash == "" || objectKey == "" {
		return
	}
	key := s.entityPageObjectCacheKey(tenantID, version, objectKey, contentHash, schemaHash)
	s.entityPageCache.put(key, cachedEntityPage{page: page, etag: etag, validatedAt: time.Now(), size: estimateEntityPageBytes(page)})
}

func (s *TenantStore) hasFastCachedEntityPage(tenantID string, version int64, objectKey string, contentHash string, schemaHash string) bool {
	if s.entityPageCache == nil || contentHash == "" || schemaHash == "" || objectKey == "" {
		return false
	}
	key := s.entityPageObjectCacheKey(tenantID, version, objectKey, contentHash, schemaHash)
	c := s.entityPageCache
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.data[key]
	if !ok || entry.edgeShard != nil || entry.page.Version > version {
		return false
	}
	return exclusiveFileStore(s.Objects) != nil || !c.needsRevalidation(entry)
}

func (c *entityPageCache) get(key string) (cachedEntityPage, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.data[key]
	if !ok {
		return cachedEntityPage{}, false
	}
	c.order.MoveToBack(c.nodes[key])
	return entry, true
}

func (c *entityPageCache) load(
	ctx context.Context,
	key string,
	allowCacheHit bool,
	loader func() (cachedEntityPage, bool, bool, error),
) (cachedEntityPage, bool, bool, error) {
	if c == nil || c.max <= 0 || c.maxBytes <= 0 || key == "" {
		return loader()
	}
	for {
		c.mu.Lock()
		if allowCacheHit {
			if entry, ok := c.data[key]; ok {
				c.order.MoveToBack(c.nodes[key])
				c.mu.Unlock()
				return entry, true, true, nil
			}
		}
		if active := c.loading[key]; active != nil {
			c.mu.Unlock()
			select {
			case <-active.done:
				if active.canceled && ctx.Err() == nil {
					allowCacheHit = true
					continue
				}
				return active.entry, active.available, active.readable, active.err
			case <-ctx.Done():
				return cachedEntityPage{}, false, false, ctx.Err()
			}
		}
		if c.loading == nil {
			c.loading = map[string]*entityPageLoad{}
		}
		active := &entityPageLoad{done: make(chan struct{})}
		gen := c.generation
		c.loading[key] = active
		c.mu.Unlock()

		return func() (entry cachedEntityPage, available bool, readable bool, err error) {
			completed := false
			defer func() {
				c.mu.Lock()
				active.entry, active.available, active.readable, active.err = entry, available, readable, err
				active.canceled = !completed || loadCanceledByContext(ctx, err)
				if c.loading[key] == active {
					delete(c.loading, key)
				}
				close(active.done)
				c.mu.Unlock()
			}()
			entry, available, readable, err = loader()
			if err == nil && available && readable {
				c.putForGeneration(key, entry, gen)
			}
			completed = true
			return
		}()
	}
}

func (c *entityPageCache) clear() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	clear(c.data)
	clear(c.nodes)
	clear(c.loading)
	c.order.Init()
	c.bytes = 0
}

func (c *entityPageCache) put(key string, entry cachedEntityPage) {
	if c == nil || c.max <= 0 || c.maxBytes <= 0 {
		return
	}
	c.mu.Lock()
	gen := c.generation
	c.mu.Unlock()
	c.putForGeneration(key, entry, gen)
}

func (c *entityPageCache) putForGeneration(key string, entry cachedEntityPage, gen uint64) {
	if c == nil || c.max <= 0 || c.maxBytes <= 0 {
		return
	}
	// Sizing walks the decoded object; keep it outside the shared LRU lock.
	if entry.size == 0 {
		entry.size = estimateEntityPageBytes(entry.page)
		if entry.edgeShard != nil {
			entry.size = estimateSnapshotEdgeShardBytes(*entry.edgeShard, key)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.generation != gen {
		return
	}
	if entry.size > c.maxBytes {
		c.oversized++
		c.dropLocked(key)
		c.evictToBudgetLocked()
		return
	}
	if previous, ok := c.data[key]; ok {
		c.bytes -= previous.size
	}
	if node := c.nodes[key]; node != nil {
		c.order.MoveToBack(node)
	} else {
		c.nodes[key] = c.order.PushBack(key)
	}
	c.data[key] = entry
	c.bytes += entry.size
	c.evictToBudgetLocked()
}

func (c *entityPageCache) drop(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dropLocked(key)
}

func (c *entityPageCache) needsRevalidation(entry cachedEntityPage) bool {
	return c.revalidateAfter <= 0 || entry.validatedAt.IsZero() || time.Since(entry.validatedAt) >= c.revalidateAfter
}

func (c *entityPageCache) markValidated(key string, etag string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.data[key]
	if !ok {
		return
	}
	entry.validatedAt = time.Now()
	if etag != "" {
		entry.etag = etag
	}
	c.data[key] = entry
}

func entityPageCacheByteLimit(entries int) int64 {
	if entries <= 0 {
		return 0
	}
	const ceiling = int64(512 << 20)
	limit := int64(entries) << 20
	if limit > ceiling {
		return ceiling
	}
	return limit
}

func (s *TenantStore) entityPageObjectCacheKey(tenantID string, version int64, objectKey, contentHash, schemaHash string) string {
	return entityPageCacheKey(tenantID, s.indexObjectCacheVersion(tenantID, version, objectKey), objectKey, contentHash, schemaHash)
}

func (c *entityPageCache) evictToBudgetLocked() {
	for len(c.data) > c.max || c.bytes > c.maxBytes {
		front := c.order.Front()
		if front == nil {
			break
		}
		evicted := front.Value.(string)
		c.order.Remove(front)
		delete(c.nodes, evicted)
		c.bytes -= c.data[evicted].size
		delete(c.data, evicted)
		c.evictions++
	}
}

func estimateSnapshotEdgeShardBytes(shard EdgeShardData, key string) int64 {
	size := estimateEdgeLookupBytes(map[string][]graph.Edge{"": shard.Edges}) + int64(len(key)+len(shard.TenantID)+len(shard.RelationType)+len(shard.Shard))
	// Use the same conservative structural-to-heap multiplier as entity pages
	// when charging the shared decoded-object budget.
	if size > (1<<63-1)/5 {
		return 1<<63 - 1
	}
	return size * 5
}

func (c *entityPageCache) dropLocked(key string) {
	c.bytes -= c.data[key].size
	delete(c.data, key)
	if node := c.nodes[key]; node != nil {
		c.order.Remove(node)
		delete(c.nodes, key)
	}
}

type entityPageCacheState struct {
	entries, maxEntries                   int
	bytes, maxBytes, evictions, oversized int64
}

func (c *entityPageCache) state() entityPageCacheState {
	if c == nil {
		return entityPageCacheState{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return entityPageCacheState{
		entries: len(c.data), maxEntries: c.max,
		bytes: c.bytes, maxBytes: c.maxBytes,
		evictions: c.evictions, oversized: c.oversized,
	}
}
