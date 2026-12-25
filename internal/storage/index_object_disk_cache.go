package storage

import (
	"container/list"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/storage/codec"
)

type indexDiskCache struct {
	mu         sync.Mutex
	ioLocks    [64]sync.Mutex
	generation uint64
	dir        string
	maxEntries int
	maxBytes   int64
	ttl        time.Duration
	bytes      int64
	entries    map[string]*indexDiskEntry
	lru        *list.List
}

func (c *indexDiskCache) idLock(id string) *sync.Mutex {
	var h byte
	for i := 0; i < len(id); i++ {
		h = h*31 + id[i]
	}
	return &c.ioLocks[h%byte(len(c.ioLocks))]
}

type indexDiskEntry struct {
	id       string
	size     int64
	modified time.Time
	elem     *list.Element
}

type indexObjectDiskMeta struct {
	Key  string `json:"key"`
	ETag string `json:"etag"`
}

func newIndexDiskCache(dir string, maxEntries int, maxBytes int64, ttl time.Duration) *indexDiskCache {
	cache := &indexDiskCache{
		dir:        dir,
		maxEntries: maxEntries,
		maxBytes:   maxBytes,
		ttl:        ttl,
		entries:    map[string]*indexDiskEntry{},
		lru:        list.New(),
	}
	cache.loadExisting()
	return cache
}

func (c *indexDiskCache) loadExisting() {
	items, err := os.ReadDir(c.dir)
	if err != nil {
		return
	}
	type candidate struct {
		id       string
		size     int64
		modified time.Time
	}
	now := time.Now()
	parquetPresent := make(map[string]struct{}, len(items)/2)
	for _, item := range items {
		if item.IsDir() {
			continue
		}
		name := item.Name()
		if strings.Contains(name, ".tmp-") {
			_ = os.Remove(filepath.Join(c.dir, name))
			continue
		}
		if strings.HasSuffix(name, ".parquet") {
			parquetPresent[name] = struct{}{}
		}
	}
	candidates := make([]candidate, 0, len(parquetPresent))
	for _, item := range items {
		if item.IsDir() {
			continue
		}
		name := item.Name()
		if strings.HasSuffix(name, ".parquet.meta") {
			base := strings.TrimSuffix(name, ".meta")
			if _, ok := parquetPresent[base]; !ok {
				_ = os.Remove(filepath.Join(c.dir, name))
			}
			continue
		}
		if !strings.HasSuffix(name, ".parquet") {
			continue
		}
		dataInfo, dataErr := item.Info()
		metaInfo, metaErr := os.Stat(filepath.Join(c.dir, name+".meta"))
		if dataErr != nil || metaErr != nil {
			c.removeFiles(name)
			continue
		}
		modified := dataInfo.ModTime()
		if metaInfo.ModTime().After(modified) {
			modified = metaInfo.ModTime()
		}
		if c.ttl > 0 && now.Sub(modified) > c.ttl {
			c.removeFiles(name)
			continue
		}
		candidates = append(candidates, candidate{id: name, size: dataInfo.Size() + metaInfo.Size(), modified: modified})
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].modified.Before(candidates[j].modified) })
	c.mu.Lock()
	for _, item := range candidates {
		entry := &indexDiskEntry{id: item.id, size: item.size, modified: item.modified}
		entry.elem = c.lru.PushFront(item.id)
		c.entries[item.id] = entry
		c.bytes += item.size
	}
	evicted := c.evictLocked()
	c.mu.Unlock()
	c.removeEvictedFiles(evicted)
}

func (c *indexDiskCache) get(cacheKey string, objectKey string) (cachedIndexObject, bool, error) {
	id := indexDiskCacheID(cacheKey)
	lock := c.idLock(id)
	lock.Lock()
	c.mu.Lock()
	gen := c.generation
	if tracked := c.entries[id]; tracked != nil && c.ttl > 0 && time.Since(tracked.modified) >= c.ttl {
		c.removeLocked(id)
		c.mu.Unlock()
		c.removeFiles(id)
		lock.Unlock()
		return cachedIndexObject{}, false, nil
	}
	c.mu.Unlock()
	entry, ok, err := readIndexObjectCacheFile(c.dir, id, objectKey)
	if err != nil || !ok {
		c.mu.Lock()
		c.removeLocked(id)
		c.mu.Unlock()
		c.removeFiles(id)
		lock.Unlock()
		return cachedIndexObject{}, ok, err
	}
	c.mu.Lock()
	if c.generation != gen {
		if c.entries[id] == nil {
			c.mu.Unlock()
			c.removeFiles(id)
			lock.Unlock()
			return cachedIndexObject{}, false, nil
		}
		c.mu.Unlock()
		lock.Unlock()
		return cachedIndexObject{}, false, nil
	}
	var evicted []string
	if tracked := c.entries[id]; tracked != nil {
		c.lru.MoveToFront(tracked.elem)
		c.mu.Unlock()
		lock.Unlock()
		return entry, true, nil
	}
	c.mu.Unlock()
	dataInfo, dataErr := os.Stat(filepath.Join(c.dir, id))
	metaInfo, metaErr := os.Stat(filepath.Join(c.dir, id+".meta"))
	c.mu.Lock()
	if c.generation != gen {
		stillAbsent := c.entries[id] == nil
		c.mu.Unlock()
		if stillAbsent {
			c.removeFiles(id)
		}
		lock.Unlock()
		return cachedIndexObject{}, false, nil
	}
	if tracked := c.entries[id]; tracked != nil {
		c.lru.MoveToFront(tracked.elem)
	} else if dataErr == nil && metaErr == nil {
		size := dataInfo.Size() + metaInfo.Size()
		if c.maxBytes <= 0 || size <= c.maxBytes {
			tracked := &indexDiskEntry{id: id, size: size, modified: time.Now()}
			tracked.elem = c.lru.PushFront(id)
			c.entries[id] = tracked
			c.bytes += tracked.size
			evicted = c.evictLocked()
		}
	}
	c.mu.Unlock()
	lock.Unlock()
	c.removeEvictedFiles(evicted)
	return entry, true, nil
}

func (c *indexDiskCache) put(cacheKey string, entry cachedIndexObject) error {
	id := indexDiskCacheID(cacheKey)
	if c.maxBytes > 0 && int64(len(entry.data)) > c.maxBytes {
		c.dropID(id)
		return nil
	}
	lock := c.idLock(id)
	lock.Lock()
	c.mu.Lock()
	gen := c.generation
	c.mu.Unlock()
	if err := writeIndexObjectCacheFile(c.dir, id, entry); err != nil {
		lock.Unlock()
		return err
	}
	dataInfo, err := os.Stat(filepath.Join(c.dir, id))
	if err != nil {
		lock.Unlock()
		return err
	}
	metaInfo, err := os.Stat(filepath.Join(c.dir, id+".meta"))
	if err != nil {
		lock.Unlock()
		return err
	}
	size := dataInfo.Size() + metaInfo.Size()
	if c.maxBytes > 0 && size > c.maxBytes {
		c.mu.Lock()
		c.removeLocked(id)
		c.mu.Unlock()
		c.removeFiles(id)
		lock.Unlock()
		return nil
	}
	c.mu.Lock()
	if c.generation != gen {
		stillAbsent := c.entries[id] == nil
		c.mu.Unlock()
		if stillAbsent {
			c.removeFiles(id)
		}
		lock.Unlock()
		return nil
	}
	if previous := c.entries[id]; previous != nil {
		c.bytes -= previous.size
		previous.size = size
		previous.modified = time.Now()
		c.bytes += size
		c.lru.MoveToFront(previous.elem)
	} else {
		tracked := &indexDiskEntry{id: id, size: size, modified: time.Now()}
		tracked.elem = c.lru.PushFront(id)
		c.entries[id] = tracked
		c.bytes += size
	}
	evicted := c.evictLocked()
	c.mu.Unlock()
	lock.Unlock()
	c.removeEvictedFiles(evicted)
	return nil
}

func (c *indexDiskCache) has(cacheKey string) bool {
	id := indexDiskCacheID(cacheKey)
	lock := c.idLock(id)
	lock.Lock()
	c.mu.Lock()
	entry := c.entries[id]
	if entry != nil {
		if c.ttl > 0 && time.Since(entry.modified) >= c.ttl {
			c.removeLocked(id)
			c.mu.Unlock()
			c.removeFiles(id)
			lock.Unlock()
			return false
		}
		c.lru.MoveToFront(entry.elem)
	}
	c.mu.Unlock()
	lock.Unlock()
	return entry != nil
}

func (c *indexDiskCache) drop(cacheKey string) {
	c.dropID(indexDiskCacheID(cacheKey))
}

func (c *indexDiskCache) dropID(id string) {
	lock := c.idLock(id)
	lock.Lock()
	c.mu.Lock()
	c.removeLocked(id)
	c.mu.Unlock()
	c.removeFiles(id)
	lock.Unlock()
}

func (c *indexDiskCache) clear() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.generation++
	ids := make([]string, 0, len(c.entries))
	for id := range c.entries {
		ids = append(ids, id)
	}
	clear(c.entries)
	c.lru.Init()
	c.bytes = 0
	c.mu.Unlock()
	c.removeEvictedFiles(ids)
}

func (c *indexDiskCache) removeEvictedFiles(ids []string) {
	for _, id := range ids {
		lock := c.idLock(id)
		lock.Lock()
		c.mu.Lock()
		stillAbsent := c.entries[id] == nil
		c.mu.Unlock()
		if stillAbsent {
			c.removeFiles(id)
		}
		lock.Unlock()
	}
}

func (c *indexDiskCache) evictLocked() []string {
	var evicted []string
	for len(c.entries) > c.maxEntries || (c.maxBytes > 0 && c.bytes > c.maxBytes) {
		elem := c.lru.Back()
		if elem == nil {
			return evicted
		}
		id := elem.Value.(string)
		c.removeLocked(id)
		evicted = append(evicted, id)
	}
	return evicted
}

func (c *indexDiskCache) removeLocked(id string) {
	entry := c.entries[id]
	if entry != nil {
		c.bytes -= entry.size
		c.lru.Remove(entry.elem)
		delete(c.entries, id)
	}
}

func (c *indexDiskCache) removeFiles(id string) {
	_ = os.Remove(filepath.Join(c.dir, id))
	_ = os.Remove(filepath.Join(c.dir, id+".meta"))
}

func indexDiskCacheID(cacheKey string) string {
	return codec.ContentHash([]byte(cacheKey)) + ".parquet"
}

func readIndexObjectCacheFile(dir string, id string, objectKey string) (cachedIndexObject, bool, error) {
	data, err := os.ReadFile(filepath.Join(dir, id))
	if errors.Is(err, os.ErrNotExist) {
		return cachedIndexObject{}, false, nil
	}
	if err != nil {
		return cachedIndexObject{}, false, err
	}
	metaData, err := os.ReadFile(filepath.Join(dir, id+".meta"))
	if errors.Is(err, os.ErrNotExist) {
		return cachedIndexObject{}, false, nil
	}
	if err != nil {
		return cachedIndexObject{}, false, err
	}
	var diskMeta indexObjectDiskMeta
	if err := json.Unmarshal(metaData, &diskMeta); err != nil {
		return cachedIndexObject{}, false, nil
	}
	meta := ObjectMeta{Key: objectKey, ETag: diskMeta.ETag, Exists: true}
	if diskMeta.Key != "" {
		meta.Key = diskMeta.Key
	}
	// Disk bytes are never trusted across process lifetimes; the caller must
	// decode and verify their catalog content hash before enabling fast hits.
	return cachedIndexObject{data: data, meta: meta}, true, nil
}

func writeIndexObjectCacheFile(dir string, id string, entry cachedIndexObject) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if err := writeIndexCacheFileAtomic(filepath.Join(dir, id), entry.data); err != nil {
		return err
	}
	metaData, err := json.Marshal(indexObjectDiskMeta{Key: entry.meta.Key, ETag: entry.meta.ETag})
	if err != nil {
		return err
	}
	return writeIndexCacheFileAtomic(filepath.Join(dir, id+".meta"), metaData)
}

func writeIndexCacheFileAtomic(path string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".tmp-")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o644); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}
