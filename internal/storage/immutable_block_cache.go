package storage

import (
	"bytes"
	"container/list"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"hash/fnv"
	"hash/maphash"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultBlockCacheMaxDiskBytes  = 4 << 30  // 4 GiB local NVMe/disk LRU
	defaultBlockCacheMaxItemBytes  = 16 << 20 // cap single whole-object entry to 16 MiB
	defaultBlockCacheMaxMemEntries = 65536    // cap total RAM entries (protects against 0-byte flooding)
	defaultBlockCacheMaxDiskFiles  = 262144   // cap total disk files (protects inode exhaustion)
	maxImmMemShards                = 64
	immDiskHeaderVersion           = 1
)

var (
	immDiskMagic    = [4]byte{'G', 'D', 'B', 'C'}
	emptyImmPayload = []byte{}
)

// ImmutableBlockCacheConfig configures the unified two-tier (memory + optional
// local NVMe/disk) cache for strictly immutable 3.0 data-plane objects and
// aligned S3 Range blocks (snapshot pages, commit segments, Parquet footers,
// and index blocks).
type ImmutableBlockCacheConfig struct {
	Dir          string
	MaxMemBytes  int64
	MaxDiskBytes int64
	MaxItemBytes int64
}

// ImmutableBlockCacheStats reports live cache hit/miss and sizing telemetry.
type ImmutableBlockCacheStats struct {
	MemHits     uint64 `json:"mem_hits"`
	DiskHits    uint64 `json:"disk_hits"`
	Misses      uint64 `json:"misses"`
	BytesServed uint64 `json:"bytes_served"`
	Evictions   uint64 `json:"evictions"`
	MemBytes    int64  `json:"mem_bytes"`
	MemEntries  int    `json:"mem_entries"`
	DiskBytes   int64  `json:"disk_bytes"`
	DiskEntries int    `json:"disk_entries"`
	DiskEnabled bool   `json:"disk_enabled"`
}

type immCacheKind uint8

const (
	immKindObject immCacheKind = 1
	immKindBlock  immCacheKind = 2
	immKindTail   immCacheKind = 3
)

type immCacheKey struct {
	kind      immCacheKind
	objectKey string
	a         int64
	b         int64
}

type immMemEntry struct {
	key  immCacheKey
	data []byte
	etag string
	prev *immMemEntry
	next *immMemEntry
}

type immMemShard struct {
	mu      sync.Mutex
	maxMem  int64
	maxEnts int
	bytes   int64
	entries immutableEntries[immCacheKey, immMemEntry]
	head    *immMemEntry
	tail    *immMemEntry
}

func (sh *immMemShard) pushFrontLocked(e *immMemEntry) {
	e.prev = nil
	e.next = sh.head
	if sh.head != nil {
		sh.head.prev = e
	} else {
		sh.tail = e
	}
	sh.head = e
}

func (sh *immMemShard) removeLocked(e *immMemEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		sh.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		sh.tail = e.prev
	}
	e.prev = nil
	e.next = nil
}

func (sh *immMemShard) moveToFrontLocked(e *immMemEntry) {
	if sh.head == e {
		return
	}
	sh.removeLocked(e)
	sh.pushFrontLocked(e)
}

type immDiskEntry struct {
	fileID      string
	objectKey   string
	etag        string
	fileSize    int64
	payloadSize int64
	elem        *list.Element
}

// ImmutableBlockCache is safe for concurrent use by all S3Store readers and
// TenantStore data-plane loaders. Returned byte slices from Get* are immutable
// read-only views capped to len==cap so callers cannot mutate cached storage.
type ImmutableBlockCache struct {
	maxMemBytes  int64
	maxDiskBytes int64
	maxItemBytes int64
	dir          string

	memShards  []immMemShard
	objectSeed maphash.Seed
	fills      [1024]cacheEpoch

	// Lock ordering: ALWAYS acquire ioLocks[h] BEFORE diskMu. Never acquire ioLocks while holding diskMu.
	diskMu      sync.Mutex
	diskBytes   int64
	diskEntries immutableEntries[string, immDiskEntry]
	diskLRU     *list.List
	ioLocks     [64]sync.Mutex

	memHits     atomic.Uint64
	diskHits    atomic.Uint64
	misses      atomic.Uint64
	bytesServed atomic.Uint64
	evictions   atomic.Uint64
}

// NewImmutableBlockCache creates a unified memory + optional disk cache for
// immutable data-plane objects and S3 range blocks.
func NewImmutableBlockCache(cfg ImmutableBlockCacheConfig) (*ImmutableBlockCache, error) {
	maxMem := cfg.MaxMemBytes
	if maxMem < 0 {
		maxMem = 0
	}
	maxDisk := cfg.MaxDiskBytes
	if maxDisk <= 0 && strings.TrimSpace(cfg.Dir) != "" {
		maxDisk = defaultBlockCacheMaxDiskBytes
	}
	maxItem := cfg.MaxItemBytes
	if maxItem <= 0 {
		maxItem = defaultBlockCacheMaxItemBytes
	}
	dir := strings.TrimSpace(cfg.Dir)
	if dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create immutable block cache dir %q: %w", dir, err)
		}
	}
	c := &ImmutableBlockCache{
		maxMemBytes:  maxMem,
		maxDiskBytes: maxDisk,
		maxItemBytes: maxItem,
		dir:          dir,
		objectSeed:   maphash.MakeSeed(),

		diskLRU: list.New(),
	}
	if maxMem > 0 {
		// Give each shard room for one maximum-size item without borrowing
		// from other shards. Their independent LRU limits sum to maxMem.
		count := min(maxImmMemShards, max(1, maxMem/maxItem))
		c.memShards = make([]immMemShard, count)
		perShard := maxMem / count
		rem := maxMem % count
		for i := range c.memShards {
			limit := perShard
			if int64(i) < rem {
				limit++
			}
			c.memShards[i].maxMem = limit
			c.memShards[i].maxEnts = defaultBlockCacheMaxMemEntries / len(c.memShards)
			c.memShards[i].entries = newImmutableEntries[immCacheKey, immMemEntry](max(1, c.memShards[i].maxEnts/16))
		}
	}
	if dir != "" {
		c.diskEntries = newImmutableEntries[string, immDiskEntry](defaultBlockCacheMaxDiskFiles / 64)
		c.loadDiskIndex()
	}
	return c, nil
}

// isImmutableDataPlaneKey enforces a strict allowlist of strictly immutable 3.0
// data-plane object paths so mutable control-plane state and transient probe
// files can NEVER be cached here.
func isImmutableDataPlaneKey(key string) bool {
	if key == "" || strings.Contains(key, "..") {
		return false
	}
	base := path.Base(key)
	if strings.HasPrefix(base, ".graphdb-") || strings.Contains(base, ".tmp") {
		return false
	}
	var rest string
	if strings.HasPrefix(key, "tenants/") {
		rest = key[len("tenants/"):]
	} else {
		idx := strings.Index(key, "/tenants/")
		if idx < 0 {
			return false
		}
		prefix := key[:idx]
		// Reject nested control/coord/backup/wal subtrees that happen to embed a tenant path.
		for rem := prefix; rem != ""; {
			var seg string
			seg, rem, _ = strings.Cut(rem, "/")
			switch seg {
			case "control", "coord", "backups", "backup", "wal", "archives":
				return false
			}
		}
		rest = key[idx+len("/tenants/"):]
	}
	tenant, sub, ok := strings.Cut(rest, "/")
	if !ok || tenant == "" || sub == "" {
		return false
	}
	switch {
	case strings.HasPrefix(sub, "snapshots/"):
		return true
	case strings.HasPrefix(sub, "commits/"):
		return true
	case strings.HasPrefix(sub, "indexes/parquet/versions/"):
		return true
	case strings.HasPrefix(sub, "extensions/v1.1/reverse-index/v"):
		return true
	default:
		return false
	}
}

func (c *ImmutableBlockCache) memShard(k immCacheKey) *immMemShard {
	h := maphash.String(c.objectSeed, k.objectKey)
	const prime = 1099511628211
	h = (h ^ uint64(k.kind)) * prime
	h = (h ^ uint64(k.a)) * prime
	h = (h ^ uint64(k.b)) * prime
	return &c.memShards[h%uint64(len(c.memShards))]
}

func (c *ImmutableBlockCache) ioLock(id string) *sync.Mutex {
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return &c.ioLocks[h.Sum32()%uint32(len(c.ioLocks))]
}

func immDiskFileID(k immCacheKey) string {
	h := sha256.New()
	var hdr [17]byte
	hdr[0] = byte(k.kind)
	binary.LittleEndian.PutUint64(hdr[1:9], uint64(k.a))
	binary.LittleEndian.PutUint64(hdr[9:17], uint64(k.b))
	_, _ = h.Write(hdr[:])
	_, _ = h.Write([]byte(k.objectKey))
	return hex.EncodeToString(h.Sum(nil)) + ".blk"
}

func (c *ImmutableBlockCache) diskFilePath(id string) string {
	if len(id) >= 2 {
		return filepath.Join(c.dir, id[:2], id)
	}
	return filepath.Join(c.dir, id)
}

func encodeImmDiskFrame(k immCacheKey, etag string, payload []byte) []byte {
	const fixedHeader = 4 + 1 + 4 + 2 + 2 + 1 + 8 + 8 // magic + ver + crc + etagLen + keyLen + kind + a + b
	etagBytes := etag
	if len(etagBytes) > 0xFFFF {
		etagBytes = ""
	}
	keyBytes := k.objectKey
	if len(keyBytes) > 0xFFFF {
		keyBytes = ""
	}
	buf := make([]byte, fixedHeader+len(etagBytes)+len(keyBytes)+len(payload))
	copy(buf[0:4], immDiskMagic[:])
	buf[4] = immDiskHeaderVersion
	binary.LittleEndian.PutUint16(buf[9:11], uint16(len(etagBytes)))
	binary.LittleEndian.PutUint16(buf[11:13], uint16(len(keyBytes)))
	buf[13] = byte(k.kind)
	binary.LittleEndian.PutUint64(buf[14:22], uint64(k.a))
	binary.LittleEndian.PutUint64(buf[22:30], uint64(k.b))
	off := fixedHeader
	copy(buf[off:off+len(etagBytes)], etagBytes)
	off += len(etagBytes)
	copy(buf[off:off+len(keyBytes)], keyBytes)
	off += len(keyBytes)
	copy(buf[off:], payload)
	sum := crc32.ChecksumIEEE(buf[9:])
	binary.LittleEndian.PutUint32(buf[5:9], sum)
	return buf
}

func decodeImmDiskFrame(raw []byte) (immCacheKey, string, []byte, bool) {
	const fixedHeader = 4 + 1 + 4 + 2 + 2 + 1 + 8 + 8
	if len(raw) < fixedHeader || !bytes.Equal(raw[0:4], immDiskMagic[:]) || raw[4] != immDiskHeaderVersion {
		return immCacheKey{}, "", nil, false
	}
	wantCRC := binary.LittleEndian.Uint32(raw[5:9])
	if crc32.ChecksumIEEE(raw[9:]) != wantCRC {
		return immCacheKey{}, "", nil, false
	}
	etagLen := int(binary.LittleEndian.Uint16(raw[9:11]))
	keyLen := int(binary.LittleEndian.Uint16(raw[11:13]))
	off := fixedHeader
	if off+etagLen+keyLen > len(raw) {
		return immCacheKey{}, "", nil, false
	}
	k := immCacheKey{
		kind: immCacheKind(raw[13]),
		a:    int64(binary.LittleEndian.Uint64(raw[14:22])),
		b:    int64(binary.LittleEndian.Uint64(raw[22:30])),
	}
	etag := string(raw[off : off+etagLen])
	off += etagLen
	k.objectKey = string(raw[off : off+keyLen])
	off += keyLen
	payload := raw[off:]
	if len(payload) == 0 {
		payload = emptyImmPayload
	} else {
		payload = payload[:len(payload):len(payload)]
	}
	return k, etag, payload, true
}

func readImmDiskHeaderMeta(path string) (objectKey, etag string, payloadSize int64, ok bool) {
	f, err := os.Open(path)
	if err != nil {
		return "", "", 0, false
	}
	defer f.Close()
	const fixedHeader = 30
	var hdr [fixedHeader]byte
	if _, err := f.ReadAt(hdr[:], 0); err != nil {
		return "", "", 0, false
	}
	if !bytes.Equal(hdr[0:4], immDiskMagic[:]) || hdr[4] != immDiskHeaderVersion {
		return "", "", 0, false
	}
	etagLen := int(binary.LittleEndian.Uint16(hdr[9:11]))
	keyLen := int(binary.LittleEndian.Uint16(hdr[11:13]))
	metaBuf := make([]byte, etagLen+keyLen)
	if len(metaBuf) > 0 {
		if _, err := f.ReadAt(metaBuf, fixedHeader); err != nil {
			return "", "", 0, false
		}
	}
	info, err := f.Stat()
	if err != nil {
		return "", "", 0, false
	}
	payloadSize = info.Size() - int64(fixedHeader+etagLen+keyLen)
	if payloadSize < 0 {
		return "", "", 0, false
	}
	objectKey = string(metaBuf[etagLen:])
	k := immCacheKey{kind: immCacheKind(hdr[13]), objectKey: objectKey, a: int64(binary.LittleEndian.Uint64(hdr[14:22])), b: int64(binary.LittleEndian.Uint64(hdr[22:30]))}
	if !isImmutableDataPlaneKey(objectKey) || immDiskFileID(k) != filepath.Base(path) {
		return "", "", 0, false
	}
	return objectKey, string(metaBuf[:etagLen]), payloadSize, true
}

func (c *ImmutableBlockCache) loadDiskIndex() {
	type item struct {
		id          string
		fullPath    string
		objectKey   string
		etag        string
		fileSize    int64
		payloadSize int64
		modified    time.Time
	}
	var existing []item
	scanDir := func(dir string, removeLegacy bool) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return
		}
		for _, de := range entries {
			name := de.Name()
			full := filepath.Join(dir, name)
			if de.IsDir() {
				continue
			}
			if strings.Contains(name, ".tmp-") {
				_ = os.Remove(full)
				continue
			}
			if !strings.HasSuffix(name, ".blk") {
				continue
			}
			if removeLegacy || c.diskFilePath(name) != full {
				// Ignore legacy root files and misplaced duplicates of a framed block.
				_ = os.Remove(full)
				continue
			}
			info, err := de.Info()
			if err != nil {
				continue
			}
			objKey, etag, payloadSize, ok := readImmDiskHeaderMeta(full)
			if !ok {
				_ = os.Remove(full)
				continue
			}
			existing = append(existing, item{
				id:          name,
				fullPath:    full,
				objectKey:   objKey,
				etag:        etag,
				fileSize:    info.Size(),
				payloadSize: payloadSize,
				modified:    info.ModTime(),
			})
		}
	}
	rootEntries, err := os.ReadDir(c.dir)
	if err != nil {
		return
	}
	scanDir(c.dir, true)
	for _, de := range rootEntries {
		if de.IsDir() && len(de.Name()) == 2 {
			scanDir(filepath.Join(c.dir, de.Name()), false)
		}
	}
	sort.Slice(existing, func(i, j int) bool { return existing[i].modified.Before(existing[j].modified) })
	c.diskMu.Lock()
	for _, it := range existing {
		e := &immDiskEntry{
			fileID:      it.id,
			objectKey:   it.objectKey,
			etag:        it.etag,
			fileSize:    it.fileSize,
			payloadSize: it.payloadSize,
		}
		e.elem = c.diskLRU.PushFront(e)
		c.diskEntries.add(it.objectKey, it.id, e)
		c.diskBytes += it.fileSize
	}
	evicted := c.evictDiskLocked()
	c.diskMu.Unlock()
	c.removeEvictedDiskFiles(evicted)
}

func (c *ImmutableBlockCache) GetObject(key string) ([]byte, bool) {
	data, _, ok := c.GetObjectWithETag(key)
	return data, ok
}

func (c *ImmutableBlockCache) GetObjectWithETag(key string) ([]byte, string, bool) {
	if c == nil || !isImmutableDataPlaneKey(key) {
		return nil, "", false
	}
	return c.get(immCacheKey{kind: immKindObject, objectKey: key})
}

func (c *ImmutableBlockCache) PutObject(key string, data []byte) {
	c.PutObjectWithETag(key, data, "")
}

func (c *ImmutableBlockCache) PutObjectWithETag(key string, data []byte, etag string) {
	if c == nil || !isImmutableDataPlaneKey(key) {
		return
	}
	c.put(immCacheKey{kind: immKindObject, objectKey: key}, cleanS3ETag(etag), data)
}

func (c *ImmutableBlockCache) GetBlock(key string, blockIdx, blockBytes int64) ([]byte, bool) {
	data, _, ok := c.GetBlockWithETag(key, blockIdx, blockBytes)
	return data, ok
}

func (c *ImmutableBlockCache) GetBlockWithETag(key string, blockIdx, blockBytes int64) ([]byte, string, bool) {
	if c == nil || !isImmutableDataPlaneKey(key) || blockIdx < 0 || blockBytes <= 0 {
		return nil, "", false
	}
	return c.get(immCacheKey{kind: immKindBlock, objectKey: key, a: blockIdx, b: blockBytes})
}

func (c *ImmutableBlockCache) PutBlock(key string, blockIdx, blockBytes int64, data []byte) {
	c.PutBlockWithETag(key, blockIdx, blockBytes, data, "")
}

func (c *ImmutableBlockCache) PutBlockWithETag(key string, blockIdx, blockBytes int64, data []byte, etag string) {
	if c == nil || !isImmutableDataPlaneKey(key) || blockIdx < 0 || blockBytes <= 0 {
		return
	}
	c.put(immCacheKey{kind: immKindBlock, objectKey: key, a: blockIdx, b: blockBytes}, cleanS3ETag(etag), data)
}

func (c *ImmutableBlockCache) GetTail(key string, tailStart, size int64) ([]byte, bool) {
	data, _, ok := c.GetTailWithETag(key, tailStart, size)
	return data, ok
}

func (c *ImmutableBlockCache) GetTailWithETag(key string, tailStart, size int64) ([]byte, string, bool) {
	if c == nil || !isImmutableDataPlaneKey(key) || size <= 0 {
		return nil, "", false
	}
	return c.get(immCacheKey{kind: immKindTail, objectKey: key, a: tailStart, b: size})
}

func (c *ImmutableBlockCache) PutTail(key string, tailStart, size int64, data []byte) {
	c.PutTailWithETag(key, tailStart, size, data, "")
}

func (c *ImmutableBlockCache) PutTailWithETag(key string, tailStart, size int64, data []byte, etag string) {
	if c == nil || !isImmutableDataPlaneKey(key) || size <= 0 {
		return
	}
	c.put(immCacheKey{kind: immKindTail, objectKey: key, a: tailStart, b: size}, cleanS3ETag(etag), data)
}

// InvalidateKey evicts all cached whole-object, tail, and block entries for an
// exact object key across both memory and disk tiers (needed on overwrites,
// conflict rewrites, deletes, restores, and tenant purges).
func (c *ImmutableBlockCache) InvalidateKey(objectKey string) {
	c.beginFill(objectKey).replace(nil, "", false)
}

// InvalidatePrefix evicts all cached entries whose object key begins with prefix
// (or all entries when prefix == "") across both memory and disk tiers.
func (c *ImmutableBlockCache) InvalidatePrefix(prefix string) {
	if c == nil {
		return
	}
	// Prefix purges are rare. Lock in a fixed order and advance all
	// generations so even an uncached object being fetched is covered.
	for i := range c.fills {
		c.fills[i].mu.Lock()
	}
	c.invalidateMatch("", func(k string) bool { return prefix == "" || strings.HasPrefix(k, prefix) })
	for i := range c.fills {
		c.fills[i].version.Add(1)
		c.fills[i].mu.Unlock()
	}
}

func (c *ImmutableBlockCache) invalidateMatch(key string, match func(objectKey string) bool) {
	if c.maxMemBytes > 0 {
		for i := range c.memShards {
			sh := &c.memShards[i]
			sh.mu.Lock()
			for _, entries := range sh.entries.selectBuckets(key) {
				for k, e := range entries {
					if match(k.objectKey) {
						sh.removeLocked(e)
						sh.entries.remove(k.objectKey, k)
						sh.bytes -= int64(len(e.data))
					}
				}
			}
			sh.mu.Unlock()
		}
	}
	if c.dir != "" {
		var toRemove []*immDiskEntry
		c.diskMu.Lock()
		for _, entries := range c.diskEntries.selectBuckets(key) {
			for _, e := range entries {
				if match(e.objectKey) {
					c.removeDiskEntryLocked(e)
					toRemove = append(toRemove, e)
				}
			}
		}
		c.diskMu.Unlock()
		c.removeEvictedDiskFiles(toRemove)
	}
}

func (c *ImmutableBlockCache) get(k immCacheKey) ([]byte, string, bool) {
	if c.maxMemBytes > 0 {
		sh := c.memShard(k)
		sh.mu.Lock()
		if e := sh.entries.get(k.objectKey, k); e != nil {
			sh.moveToFrontLocked(e)
			out := e.data
			etag := e.etag
			sh.mu.Unlock()
			c.memHits.Add(1)
			c.bytesServed.Add(uint64(len(out)))
			return out, etag, true
		}
		sh.mu.Unlock()
	}
	if c.dir != "" {
		id := immDiskFileID(k)
		// Fast negative check before any filesystem syscall.
		c.diskMu.Lock()
		indexed := c.diskEntries.get(k.objectKey, id) != nil
		c.diskMu.Unlock()
		if indexed {
			fill := c.beginFill(k.objectKey)
			lock := c.ioLock(id)
			lock.Lock()
			fullPath := c.diskFilePath(id)
			raw, err := os.ReadFile(fullPath)
			if err != nil {
				c.diskMu.Lock()
				if e := c.diskEntries.get(k.objectKey, id); e != nil {
					c.removeDiskEntryLocked(e)
				}
				c.diskMu.Unlock()
				lock.Unlock()
				c.misses.Add(1)
				return nil, "", false
			}
			decKey, etag, payload, ok := decodeImmDiskFrame(raw)
			if !ok || decKey != k {
				// Corrupt/bitrot/hash-collision file: remove safely under ioLock -> diskMu.
				_ = os.Remove(fullPath)
				c.diskMu.Lock()
				if e := c.diskEntries.get(k.objectKey, id); e != nil {
					c.removeDiskEntryLocked(e)
				}
				c.diskMu.Unlock()
				lock.Unlock()
				c.misses.Add(1)
				return nil, "", false
			}
			c.diskMu.Lock()
			e := c.diskEntries.get(k.objectKey, id)
			if e == nil {
				c.diskMu.Unlock()
				lock.Unlock()
				c.misses.Add(1)
				return nil, "", false
			}
			c.diskLRU.MoveToFront(e.elem)
			c.diskMu.Unlock()
			lock.Unlock()

			// Copy payload out of framed buffer so we don't pin header slack in RAM.
			owned := immutableCopy(payload)
			fill.publish(func() { c.putMemOwned(k, etag, owned) })
			c.diskHits.Add(1)
			c.bytesServed.Add(uint64(len(owned)))
			return owned, etag, true
		}
	}
	c.misses.Add(1)
	return nil, "", false
}

func immutableCopy(data []byte) []byte {
	if len(data) == 0 {
		return emptyImmPayload
	}
	copied := make([]byte, len(data))
	copy(copied, data)
	return copied[:len(copied):len(copied)]
}

func (c *ImmutableBlockCache) put(k immCacheKey, etag string, data []byte) {
	if int64(len(data)) > c.maxItemBytes {
		return
	}
	if c.maxMemBytes > 0 && int64(len(data)) <= c.maxMemBytes {
		c.putMemOwned(k, etag, immutableCopy(data))
	}
	if c.dir != "" && (c.maxDiskBytes <= 0 || int64(len(data)) <= c.maxDiskBytes) {
		c.putDisk(k, etag, data)
	}
}

func (c *ImmutableBlockCache) putMemOwned(k immCacheKey, etag string, owned []byte) {
	if c.maxMemBytes <= 0 || int64(len(owned)) > min(c.maxMemBytes, c.maxItemBytes) {
		return
	}
	sh := c.memShard(k)
	sh.mu.Lock()
	if existing := sh.entries.get(k.objectKey, k); existing != nil {
		sh.bytes -= int64(len(existing.data))
		existing.data = owned
		existing.etag = etag
		sh.bytes += int64(len(owned))
		sh.moveToFrontLocked(existing)
	} else {
		e := &immMemEntry{key: k, data: owned, etag: etag}
		sh.pushFrontLocked(e)
		sh.entries.add(k.objectKey, k, e)
		sh.bytes += int64(len(owned))
	}
	for sh.bytes > sh.maxMem || sh.entries.count > sh.maxEnts {
		ev := sh.tail
		if ev == nil {
			break
		}
		sh.removeLocked(ev)
		sh.entries.remove(ev.key.objectKey, ev.key)
		sh.bytes -= int64(len(ev.data))
		c.evictions.Add(1)
	}
	sh.mu.Unlock()
}

func (c *ImmutableBlockCache) putDisk(k immCacheKey, etag string, data []byte) {
	id := immDiskFileID(k)
	// Fast skip when already persisted on disk with matching ETag and payload size.
	c.diskMu.Lock()
	if existing := c.diskEntries.get(k.objectKey, id); existing != nil && existing.objectKey == k.objectKey && existing.payloadSize == int64(len(data)) && etag != "" && existing.etag == etag {
		c.diskLRU.MoveToFront(existing.elem)
		c.diskMu.Unlock()
		return
	}
	c.diskMu.Unlock()

	framed := encodeImmDiskFrame(k, etag, data)
	dstPath := c.diskFilePath(id)
	subDir := filepath.Dir(dstPath)

	lock := c.ioLock(id)
	lock.Lock()
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		lock.Unlock()
		return
	}
	var nonce [6]byte
	_, _ = rand.Read(nonce[:])
	tmpPath := filepath.Join(subDir, id+".tmp-"+hex.EncodeToString(nonce[:]))
	if err := os.WriteFile(tmpPath, framed, 0o600); err != nil {
		_ = os.Remove(tmpPath)
		lock.Unlock()
		return
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		_ = os.Remove(tmpPath)
		lock.Unlock()
		return
	}

	// Update disk metadata while STILL holding ioLock(id) to maintain strict
	// ioLock -> diskMu ordering and eliminate eviction/quota races.
	fileSize := int64(len(framed))
	payloadSize := int64(len(data))
	c.diskMu.Lock()
	if existing := c.diskEntries.get(k.objectKey, id); existing != nil {
		c.diskBytes -= existing.fileSize
		existing.objectKey = k.objectKey
		existing.etag = etag
		existing.fileSize = fileSize
		existing.payloadSize = payloadSize
		c.diskBytes += fileSize
		c.diskLRU.MoveToFront(existing.elem)
	} else {
		e := &immDiskEntry{
			fileID:      id,
			objectKey:   k.objectKey,
			etag:        etag,
			fileSize:    fileSize,
			payloadSize: payloadSize,
		}
		e.elem = c.diskLRU.PushFront(e)
		c.diskEntries.add(k.objectKey, id, e)
		c.diskBytes += fileSize
	}
	evicted := c.evictDiskLocked()
	c.diskMu.Unlock()
	lock.Unlock()

	c.removeEvictedDiskFiles(evicted)
}

func (c *ImmutableBlockCache) removeDiskEntryLocked(e *immDiskEntry) {
	c.diskLRU.Remove(e.elem)
	c.diskEntries.remove(e.objectKey, e.fileID)
	c.diskBytes -= e.fileSize
}

func (c *ImmutableBlockCache) removeEvictedDiskFiles(evicted []*immDiskEntry) {
	for _, entry := range evicted {
		evID := entry.fileID
		evLock := c.ioLock(evID)
		evLock.Lock()
		c.diskMu.Lock()
		stillPresent := c.diskEntries.get(entry.objectKey, evID) != nil
		c.diskMu.Unlock()
		if !stillPresent {
			_ = os.Remove(c.diskFilePath(evID))
		}
		evLock.Unlock()
	}
}

func (c *ImmutableBlockCache) evictDiskLocked() []*immDiskEntry {
	if c.maxDiskBytes <= 0 {
		return nil
	}
	var evicted []*immDiskEntry
	for (c.diskBytes > c.maxDiskBytes || c.diskEntries.count > defaultBlockCacheMaxDiskFiles) && c.diskLRU.Len() > 0 {
		back := c.diskLRU.Back()
		if back == nil {
			break
		}
		ev := back.Value.(*immDiskEntry)
		c.removeDiskEntryLocked(ev)
		evicted = append(evicted, ev)
		c.evictions.Add(1)
	}
	return evicted
}

func (c *ImmutableBlockCache) Stats() ImmutableBlockCacheStats {
	if c == nil {
		return ImmutableBlockCacheStats{}
	}
	var memBytes int64
	var memEntries int
	if c.maxMemBytes > 0 {
		for i := range c.memShards {
			sh := &c.memShards[i]
			sh.mu.Lock()
			memBytes += sh.bytes
			memEntries += sh.entries.count
			sh.mu.Unlock()
		}
	}
	c.diskMu.Lock()
	diskBytes, diskEntries := c.diskBytes, c.diskEntries.count
	c.diskMu.Unlock()
	return ImmutableBlockCacheStats{
		MemHits:     c.memHits.Load(),
		DiskHits:    c.diskHits.Load(),
		Misses:      c.misses.Load(),
		BytesServed: c.bytesServed.Load(),
		Evictions:   c.evictions.Load(),
		MemBytes:    memBytes,
		MemEntries:  memEntries,
		DiskBytes:   diskBytes,
		DiskEntries: diskEntries,
		DiskEnabled: c.dir != "",
	}
}

// ImmutableCacheObjectStore wraps any ObjectStore to serve strictly immutable
// data-plane objects (snapshots, commits, versioned indexes) from an
// ImmutableBlockCache while invalidating on overwrites and deletes.
type ImmutableCacheObjectStore struct {
	Inner ObjectStore
	Cache *ImmutableBlockCache
}

func NewImmutableCacheObjectStore(inner ObjectStore, cache *ImmutableBlockCache) *ImmutableCacheObjectStore {
	return &ImmutableCacheObjectStore{Inner: inner, Cache: cache}
}

func (s *ImmutableCacheObjectStore) UnwrapObjectStore() ObjectStore { return s.Inner }

func (s *ImmutableCacheObjectStore) Put(ctx context.Context, key string, data []byte) error {
	fill := s.Cache.beginFill(key)
	if err := s.Inner.Put(ctx, key, data); err != nil {
		s.Cache.InvalidateKey(key)
		return err
	}
	fill.replace(data, "", true)
	return nil
}

func (s *ImmutableCacheObjectStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	fill := s.Cache.beginFill(key)
	meta, err := s.Inner.PutConditional(ctx, key, data, condition)
	if err == nil {
		fill.afterConditionalPut(ctx, data, meta.ETag)
	} else {
		s.Cache.InvalidateKey(key)
	}
	return meta, err
}

func (s *ImmutableCacheObjectStore) Get(ctx context.Context, key string) ([]byte, error) {
	if err := objectContextErr(ctx); err != nil {
		return nil, err
	}
	if s.Cache != nil && isImmutableDataPlaneKey(key) {
		if data, ok := s.Cache.GetObject(key); ok {
			return data, nil
		}
	}
	fill := s.Cache.beginFill(key)
	data, meta, err := s.Inner.GetWithMeta(ctx, key)
	if err == nil {
		fill.object(data, meta.ETag)
	}
	return data, err
}

func (s *ImmutableCacheObjectStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	if err := objectContextErr(ctx); err != nil {
		return nil, ObjectMeta{Key: key}, err
	}
	if s.Cache != nil && isImmutableDataPlaneKey(key) {
		if data, etag, ok := s.Cache.GetObjectWithETag(key); ok && etag != "" {
			return data, ObjectMeta{Key: key, ETag: etag, Exists: true}, nil
		}
	}
	fill := s.Cache.beginFill(key)
	data, meta, err := s.Inner.GetWithMeta(ctx, key)
	if err == nil {
		fill.object(data, meta.ETag)
	}
	return data, meta, err
}

func (s *ImmutableCacheObjectStore) Head(ctx context.Context, key string) (ObjectMeta, error) {
	return objectMeta(ctx, s.Inner, key)
}

func (s *ImmutableCacheObjectStore) Exists(ctx context.Context, key string) (bool, error) {
	return objectExists(ctx, s.Inner, key)
}

func (s *ImmutableCacheObjectStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	return s.Inner.List(ctx, prefix)
}

func (s *ImmutableCacheObjectStore) ListPage(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, string, error) {
	return listObjectPage(ctx, s.Inner, prefix, after, limit)
}

func (s *ImmutableCacheObjectStore) Delete(ctx context.Context, key string) error {
	err := s.Inner.Delete(ctx, key)
	s.Cache.InvalidateKey(key)
	return err
}

func (s *ImmutableCacheObjectStore) DeleteConditional(ctx context.Context, key string, condition PutCondition) error {
	cd, ok := s.Inner.(interface {
		DeleteConditional(context.Context, string, PutCondition) error
	})
	if !ok {
		return ErrConditionalDeleteUnsupported
	}
	err := cd.DeleteConditional(ctx, key, condition)
	s.Cache.InvalidateKey(key)
	return err
}

func (s *ImmutableCacheObjectStore) DeleteBatch(ctx context.Context, keys []string) error {
	err := deleteObjectBatch(ctx, s.Inner, keys)
	if s.Cache != nil {
		for _, k := range keys {
			s.Cache.InvalidateKey(k)
		}
	}
	return err
}

func (s *ImmutableCacheObjectStore) OpenReader(ctx context.Context, key string) (fileReader, error) {
	return s.OpenReaderWithSize(ctx, key, objectSizeHintFromContext(ctx, key))
}

func (s *ImmutableCacheObjectStore) OpenReaderWithSize(ctx context.Context, key string, knownSize int64) (fileReader, error) {
	if err := objectContextErr(ctx); err != nil {
		return nil, err
	}
	if s.Cache != nil && isImmutableDataPlaneKey(key) {
		if data, etag, ok := s.Cache.GetObjectWithETag(key); ok {
			if knownSize <= 0 || int64(len(data)) == knownSize {
				return &managedFileReader{
					ReaderAtSeeker: bytes.NewReader(data),
					ctx:            ctx,
					etag:           etag,
					close:          func() error { return nil },
				}, nil
			}
		}
	}
	return openFileReaderWithSize(ctx, s.Inner, key, knownSize)
}

func (s *ImmutableCacheObjectStore) Probe(ctx context.Context) error {
	if p, ok := s.Inner.(interface{ Probe(context.Context) error }); ok {
		return p.Probe(ctx)
	}
	return nil
}

// FindImmutableBlockCache locates the attached ImmutableBlockCache anywhere in an
// ObjectStore wrapper stack (including S3Store and ImmutableCacheObjectStore).
func FindImmutableBlockCache(objects ObjectStore) *ImmutableBlockCache {
	for objects != nil {
		switch typed := objects.(type) {
		case *ImmutableCacheObjectStore:
			if typed.Cache != nil {
				return typed.Cache
			}
		case BlockCacheProvider:
			if cache := typed.BlockCache(); cache != nil {
				return cache
			}
		}
		u, ok := objects.(objectStoreUnwrapper)
		if !ok {
			return nil
		}
		next := u.UnwrapObjectStore()
		if next == nil || next == objects {
			return nil
		}
		objects = next
	}
	return nil
}
