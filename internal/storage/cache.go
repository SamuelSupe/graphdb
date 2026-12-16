package storage

import (
	"context"
	"errors"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

type ReaderCache struct {
	Store            *TenantStore
	TTL              time.Duration
	IdleTTL          time.Duration
	MaxTenants       int
	MaxBytes         int64
	LoadTimeout      time.Duration
	LoadQueueTimeout time.Duration
	Observer         ReaderCacheObserver

	mu        sync.RWMutex
	closed    bool
	entries   map[string]cacheEntry
	loading   map[string]*cacheLoad
	loadSlots chan struct{}
	bytes     int64

	watchEvents atomic.Uint64
}

var ErrReaderLoadBusy = errors.New("reader graph load admission timeout")

type ReaderCacheObserver interface {
	RecordReaderCache(tenantID string, status string)
	RecordReaderVisibleVersion(tenantID string, version int64)
}

type cacheEntry struct {
	graph                      *graph.Graph
	manifest                   Manifest
	meta                       ObjectMeta
	cachedAt                   time.Time
	expiresAt                  time.Time
	lastAccess                 time.Time
	accessBaselineUnixNano     int64
	accessUnixNano             *atomic.Int64
	bytes                      int64
	entityScanOrder            *cachedEntityScanOrder
	verifiedLegacyMergeThrough int64
}

func (e *cacheEntry) initAccess(now time.Time) {
	e.lastAccess = now
	e.accessBaselineUnixNano = now.UnixNano()
	if e.accessUnixNano == nil {
		e.accessUnixNano = new(atomic.Int64)
	} else {
		e.accessUnixNano.Store(0)
	}
}

func (e cacheEntry) touchAccess(now time.Time) bool {
	if e.accessUnixNano == nil {
		return false
	}
	e.accessUnixNano.Store(now.UnixNano())
	return true
}

func (e cacheEntry) lastAccessTime() time.Time {
	if e.accessUnixNano != nil {
		if touched := e.accessUnixNano.Load(); touched != 0 && e.lastAccess.UnixNano() == e.accessBaselineUnixNano {
			return time.Unix(0, touched)
		}
	}
	return e.lastAccess
}

type cacheLoad struct {
	result     cacheEntry
	hasResult  bool
	generation uint64
	done       chan struct{}
	err        error
	bypass     bool
	published  *cacheEntry

	minVersion           int64
	phaseCtx             context.Context
	cancelPhase          context.CancelFunc
	cancel               context.CancelFunc
	independent          bool
	abandoned            bool
	superseded           bool
	supersededGeneration uint64
}

type ReaderCacheStatus struct {
	Cached     bool
	Loading    bool
	Version    int64
	Manifest   Manifest
	CachedAt   time.Time
	ExpiresAt  time.Time
	LastAccess time.Time
	TTL        time.Duration
	IdleTTL    time.Duration
}

func NewReaderCache(store *TenantStore, ttl time.Duration) *ReaderCache {
	if ttl <= 0 {
		ttl = 15 * time.Second
	}
	cache := &ReaderCache{
		Store:            store,
		TTL:              ttl,
		IdleTTL:          15 * time.Minute,
		MaxTenants:       defaultReaderCacheMaxTenants,
		MaxBytes:         defaultReaderCacheMaxBytes,
		LoadTimeout:      time.Minute,
		LoadQueueTimeout: 2 * time.Second,
		entries:          map[string]cacheEntry{},
		loading:          map[string]*cacheLoad{},
		loadSlots:        make(chan struct{}, 4),
	}
	if store != nil {
		store.viewsMu.Lock()
		store.readViews = append(store.readViews, cache)
		store.viewsMu.Unlock()
	}
	return cache
}

func (c *ReaderCache) ConfigureLoadAdmission(maxConcurrent int, queueTimeout time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.LoadQueueTimeout = queueTimeout
	if maxConcurrent <= 0 {
		c.loadSlots = nil
		return
	}
	c.loadSlots = make(chan struct{}, maxConcurrent)
}

func (c *ReaderCache) Start(ctx context.Context) {
	c.Store.StartBackground(ctx, func(ctx context.Context) {
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		defer c.Close()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				c.cachedTenantsForRefresh()
			}
		}
	})
	if cs := c.Store.coordStore(); cs != nil {
		c.Store.StartBackground(ctx, func(loopCtx context.Context) {
			c.runCoordWatch(loopCtx, cs)
		})
	}
}

// WatchEventsReceived reports the total number of coordinator Watch events
// processed by this ReaderCache instance.
func (c *ReaderCache) WatchEventsReceived() uint64 {
	if c == nil {
		return 0
	}
	return c.watchEvents.Load()
}

func (c *ReaderCache) runCoordWatch(ctx context.Context, cs coord.Store) {
	prefix := cleanPrefix(c.Store.Prefix)
	storeWatchPrefix := coordKVPrefix
	if prefix != "" {
		storeWatchPrefix = coordKVKey(prefix + "/")
	}
	tenantsWatchPrefix := coordKVKey(path.Join(prefix, "tenants") + "/")
	purgesWatchPrefix := coordKVKey(path.Join(prefix, "control", "tenant-purges") + "/")
	var lastRev uint64
	needsResync := false
	backoff := 100 * time.Millisecond

	for {
		if ctx.Err() != nil {
			return
		}
		resyncAfterConnect := needsResync || lastRev == 0
		ch, err := cs.Watch(ctx, storeWatchPrefix, lastRev)
		if err != nil {
			if errors.Is(err, coord.ErrWatchCompacted) {
				lastRev = 0
				needsResync = true
				c.expireAllEntries()
			}
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			backoff = min(backoff*2, 5*time.Second)
			continue
		}
		if resyncAfterConnect {
			// Expire cached entries and invalidate WriterObjectCache AFTER the
			// fresh since=0 watch stream is attached so mutations during the
			// disconnect/backoff gap cannot remain cached forever.
			c.expireAllEntries()
			needsResync = false
		}
		backoff = 100 * time.Millisecond
		for ev := range ch {
			if ev.Revision > lastRev {
				lastRev = ev.Revision
			}
			c.handleCoordWatchEvent(tenantsWatchPrefix, purgesWatchPrefix, ev)
		}
		if ctx.Err() != nil {
			return
		}
		// Watch stream closed unexpectedly (gap, compaction, or failover without anchor):
		// expire all cached entries and reset lastRev so reconnect resyncs cleanly.
		c.expireAllEntries()
		lastRev = 0
		needsResync = true
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

func (c *ReaderCache) handleCoordWatchEvent(tenantsWatchPrefix, purgesWatchPrefix string, ev coord.WatchEvent) {
	evRev := ev.Revision
	if ev.Entry.Revision > evRev {
		evRev = ev.Entry.Revision
	}
	if objectKey, ok := strings.CutPrefix(ev.Entry.Key, coordKVPrefix); ok && objectKey != "" {
		if ev.Type == coord.WatchEventDelete || evRev == 0 {
			c.Store.clearWriterObjectKey(objectKey)
		} else {
			c.Store.clearWriterObjectKeyIfOlderCoordRev(objectKey, evRev)
		}
	}
	if strings.HasPrefix(ev.Entry.Key, purgesWatchPrefix) {
		base := strings.TrimPrefix(ev.Entry.Key, purgesWatchPrefix)
		tenantID := strings.TrimSuffix(base, ".parquet")
		if tenantID != "" {
			c.Store.deleteCachedTenantPurgeTombstone(tenantID)
		}
		return
	}
	if !strings.HasPrefix(ev.Entry.Key, tenantsWatchPrefix) {
		return
	}
	rel := strings.TrimPrefix(ev.Entry.Key, tenantsWatchPrefix)
	if rel == "_registry.parquet" {
		c.Store.clearRegisteredTenantCache()
		return
	}
	tenantID, rest, ok := strings.Cut(rel, "/")
	if !ok || tenantID == "" {
		return
	}
	switch {
	case rest == "manifest.parquet":
		c.Store.deleteCachedCITypeCatalog(tenantID)
		if ev.Type == coord.WatchEventDelete {
			c.Store.deleteWriteCache(tenantID)
			c.Invalidate(tenantID)
			c.watchEvents.Add(1)
			return
		}
		c.Store.deleteWriteCacheIfOlderCoordRev(tenantID, evRev)
		c.expireTenantIfOlderCoordRev(tenantID, evRev)
		c.watchEvents.Add(1)
	case rest == "indexes/catalog.parquet":
		c.Store.deleteCachedIndexCatalog(tenantID)
		c.expireTenant(tenantID)
		c.watchEvents.Add(1)
	case rest == "extensions/v1.1/reverse-index/catalog.json":
		c.Store.deleteCachedReverseIndexCatalog(tenantID)
	case rest == "metadata.parquet":
		c.Store.deleteCachedTenantMetadata(tenantID)
	case rest == "config/tenant-config.parquet":
		c.Store.deleteCachedTenantConfig(tenantID)
	case rest == "config/source-policy.parquet":
		c.Store.deleteCachedSourcePolicy(tenantID)
	case strings.HasPrefix(rest, "tasks/") || strings.HasPrefix(rest, "indexes/tasks/"):
		c.Store.invalidateTenantTaskHeaders(tenantID)
		c.Store.taskMu.Lock()
		delete(c.Store.queuedTaskCatalogs, tenantID)
		c.Store.taskMu.Unlock()
	case strings.HasPrefix(rest, "ingest/") && strings.Contains(rest, "/collectors/"):
		c.Store.deleteCachedTenantCollectorStatuses(tenantID)
	}
}

func (c *ReaderCache) expireTenant(tenantID string) {
	if c.Store != nil {
		c.Store.readPublication(tenantID).generation.Add(1)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry, ok := c.entries[tenantID]; ok {
		// Use a non-zero past timestamp because cacheEntryFresh treats zero expiresAt as never-expiring.
		entry.expiresAt = time.Unix(1, 0)
		c.entries[tenantID] = entry
	}
}

func (c *ReaderCache) expireTenantIfOlderCoordRev(tenantID string, rev uint64) {
	c.mu.Lock()
	entry, ok := c.entries[tenantID]
	if ok && rev > 0 {
		if cachedRev, parsed := parseCoordETag(entry.meta.ETag); parsed && cachedRev >= rev {
			c.mu.Unlock()
			return
		}
	}
	// Increment readPublication generation WHILE holding c.mu so any concurrent
	// cold load in startStoreLoad observes the bumped generation before storing
	// a stale graph with a fresh TTL.
	if c.Store != nil {
		c.Store.readPublication(tenantID).generation.Add(1)
	}
	if ok {
		entry.expiresAt = time.Unix(1, 0)
		c.entries[tenantID] = entry
	}
	c.mu.Unlock()
}

func (c *ReaderCache) expireAllEntries() {
	c.mu.Lock()
	expired := time.Unix(1, 0)
	seen := make(map[string]struct{}, len(c.entries)+len(c.loading))
	for tenantID, entry := range c.entries {
		entry.expiresAt = expired
		c.entries[tenantID] = entry
		seen[tenantID] = struct{}{}
		if c.Store != nil {
			c.Store.readPublication(tenantID).generation.Add(1)
		}
	}
	for tenantID := range c.loading {
		if _, ok := seen[tenantID]; !ok {
			if c.Store != nil {
				c.Store.readPublication(tenantID).generation.Add(1)
			}
		}
	}
	c.mu.Unlock()
	if c.Store != nil {
		c.Store.clearAllControlCachesForWatchResync()
	}
}

// Close marks the cache closing and cancels any detached store loads so
// store shutdown does not block waiting on background read views.
func (c *ReaderCache) Close() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.closed = true
	clear(c.entries)
	c.bytes = 0
	cancels := make([]context.CancelFunc, 0, len(c.loading)*2)
	for _, load := range c.loading {
		if load == nil {
			continue
		}
		if load.cancel != nil {
			cancels = append(cancels, load.cancel)
		}
		if load.cancelPhase != nil {
			cancels = append(cancels, load.cancelPhase)
		}
	}
	c.mu.Unlock()
	if c.Store != nil {
		c.Store.viewsMu.Lock()
		for i, view := range c.Store.readViews {
			if view == c {
				c.Store.readViews = append(c.Store.readViews[:i], c.Store.readViews[i+1:]...)
				break
			}
		}
		c.Store.viewsMu.Unlock()
	}
	for _, cancel := range cancels {
		cancel()
	}
}

func (c *ReaderCache) Load(ctx context.Context, tenantID string) (*graph.Graph, Manifest, error) {
	return c.load(ctx, tenantID, 0, false)
}

func (c *ReaderCache) LoadAtLeast(ctx context.Context, tenantID string, minVersion int64) (*graph.Graph, Manifest, error) {
	return c.load(ctx, tenantID, minVersion, false)
}

// WithReadOnlyGraphAtLeast lends the immutable cache snapshot to fn without
// cloning it. The callback must not retain or mutate the graph. Public Load
// methods keep returning isolated copies for callers that need ownership.
func (c *ReaderCache) WithReadOnlyGraphAtLeast(ctx context.Context, tenantID string, minVersion int64, fn func(*graph.Graph, Manifest) error) error {
	if fn == nil {
		return nil
	}
	g, manifest, err := c.load(ctx, tenantID, minVersion, true)
	if err != nil {
		return err
	}
	return fn(g, manifest)
}

// WithCachedReadOnlyGraph lends a fresh immutable view only when it is already
// resident. A miss never loads the tenant; fn must not retain or mutate the view.
func (c *ReaderCache) WithCachedReadOnlyGraph(ctx context.Context, tenantID string, minVersion int64, fn func(*graph.Graph, Manifest) error) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	now := time.Now()
	c.mu.RLock()
	entry, ok := c.entries[tenantID]
	usable := ok && cacheEntryFresh(entry, now, minVersion)
	c.mu.RUnlock()
	if !usable || fn == nil {
		return false, nil
	}
	if !entry.touchAccess(now) {
		c.touch(tenantID)
	}
	c.recordCache(tenantID, "hit")
	c.recordVisible(tenantID, entry.manifest.Version)
	return true, fn(entry.graph, entry.manifest)
}

func (c *ReaderCache) load(ctx context.Context, tenantID string, minVersion int64, shared bool) (*graph.Graph, Manifest, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, Manifest{}, err
		}
		now := time.Now()
		c.mu.RLock()
		entry, ok := c.entries[tenantID]
		if ok && cacheEntryFresh(entry, now, minVersion) {
			c.mu.RUnlock()
			if !entry.touchAccess(now) {
				c.touch(tenantID)
			}
			c.recordCache(tenantID, "hit")
			c.recordVisible(tenantID, entry.manifest.Version)
			return cacheEntryGraph(entry, shared)
		}
		startGen := c.Store.readGeneration(tenantID)
		c.mu.RUnlock()

		load, acquired, err := c.beginLoad(ctx, tenantID, minVersion)
		if err != nil {
			return nil, Manifest{}, err
		}
		if !acquired {
			if result, usable, err := c.completedLoadEntry(ctx, tenantID, minVersion, load); err != nil {
				return nil, Manifest{}, err
			} else if usable {
				return cacheEntryGraph(result, shared)
			}
			c.recordCache(tenantID, "wait")
			continue
		}
		g, manifest, done, err := c.runAcquiredLoad(ctx, tenantID, minVersion, startGen, shared, load)
		if err != nil {
			return nil, Manifest{}, err
		}
		if done {
			return g, manifest, nil
		}
	}
}

func (c *ReaderCache) runAcquiredLoad(
	ctx context.Context,
	tenantID string,
	minVersion int64,
	startGen uint64,
	shared bool,
	load *cacheLoad,
) (*graph.Graph, Manifest, bool, error) {
	loadDone := false
	defer func() {
		if !loadDone {
			c.finishLoad(tenantID, load, errors.New("reader cache load aborted"))
		}
	}()
	entry, ok, startGen, fresh := c.cacheEntryAfterLoadAcquire(
		tenantID,
		minVersion,
	)
	if fresh {
		loadDone = true
		c.finishLoad(tenantID, load, nil)
		c.recordCache(tenantID, "hit")
		c.recordVisible(tenantID, entry.manifest.Version)
		g, manifest, err := cacheEntryGraph(entry, shared)
		return g, manifest, true, err
	}
	manifest, manifestMeta, err := c.manifestForLoad(load.phaseCtx, tenantID, minVersion, startGen, entry)
	if err != nil {
		loadDone = true
		if err = c.finishLoad(tenantID, load, err); err != nil {
			return nil, Manifest{}, true, err
		}
		return nil, Manifest{}, false, nil
	}
	c.mu.Lock()
	now := time.Now()
	entry, ok = c.entries[tenantID]
	if ok && cacheEntryFresh(entry, now, minVersion) {
		if entry.cachedAt.IsZero() {
			entry.cachedAt = now
		}
		entry.initAccess(now)
		c.entries[tenantID] = entry
		c.mu.Unlock()
		loadDone = true
		c.finishLoad(tenantID, load, nil)
		c.recordCache(tenantID, "hit")
		c.recordVisible(tenantID, entry.manifest.Version)
		g, m, err := cacheEntryGraph(entry, shared)
		return g, m, true, err
	}
	if startGen != c.Store.readGeneration(tenantID) {
		c.mu.Unlock()
		loadDone = true
		c.finishLoad(tenantID, load, nil)
		return nil, Manifest{}, false, nil
	}
	if ok &&
		cacheEntryMatchesManifest(entry, manifest, manifestMeta) &&
		entry.manifest.Version >= minVersion {
		if entry.cachedAt.IsZero() {
			entry.cachedAt = now
		}
		entry.expiresAt = c.expiry(now)
		entry.initAccess(now)
		c.entries[tenantID] = entry
		c.mu.Unlock()
		loadDone = true
		c.finishLoad(tenantID, load, nil)
		c.recordCache(tenantID, "revalidated")
		c.recordVisible(tenantID, entry.manifest.Version)
		g, m, err := cacheEntryGraph(entry, shared)
		return g, m, true, err
	}
	if ok &&
		cacheEntryMatchesLogicalGraph(entry, manifest) &&
		entry.manifest.Version >= minVersion {
		if entry.cachedAt.IsZero() {
			entry.cachedAt = now
		}
		entry.manifest = manifest
		entry.meta = manifestMeta
		entry.expiresAt = c.expiry(now)
		entry.initAccess(now)
		c.entries[tenantID] = entry
		c.mu.Unlock()
		loadDone = true
		c.finishLoad(tenantID, load, nil)
		c.recordCache(tenantID, "revalidated_logical_graph")
		c.recordVisible(tenantID, entry.manifest.Version)
		g, m, err := cacheEntryGraph(entry, shared)
		return g, m, true, err
	}
	c.mu.Unlock()

	c.recordCache(tenantID, "miss")
	loadDone = true
	if err := c.startStoreLoad(
		load.phaseCtx, tenantID, minVersion, startGen, load,
		manifest, manifestMeta,
	); err != nil {
		return nil, Manifest{}, true, err
	}
	if err := waitCacheLoad(ctx, load); err != nil {
		return nil, Manifest{}, true, err
	}
	if entry, ok, err := c.completedLoadEntry(ctx, tenantID, minVersion, load); err != nil {
		return nil, Manifest{}, true, err
	} else if ok {
		g, m, err := cacheEntryGraph(entry, shared)
		return g, m, true, err
	}
	now = time.Now()
	c.mu.RLock()
	entry, ok = c.entries[tenantID]
	if ok && cacheEntryFresh(entry, now, minVersion) {
		c.mu.RUnlock()
		if !entry.touchAccess(now) {
			c.touch(tenantID)
		}
		g, m, err := cacheEntryGraph(entry, shared)
		return g, m, true, err
	}
	c.mu.RUnlock()
	return nil, Manifest{}, false, nil
}
