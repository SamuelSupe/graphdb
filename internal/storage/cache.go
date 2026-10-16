package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"

	"go.opentelemetry.io/otel/attribute"
)

const (
	defaultReaderCacheTTL     = 15 * time.Second
	defaultReaderCacheIdleTTL = 5 * time.Minute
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
	entries   map[string]cacheEntry
	gens      map[string]uint64
	loading   map[string]*cacheLoad
	loadSlots chan struct{}
	bytes     int64
}

var ErrReaderLoadBusy = errors.New("reader graph load admission timeout")

type ReaderCacheObserver interface {
	RecordReaderCache(tenantID string, status string)
	RecordReaderVisibleVersion(tenantID string, version int64)
}

type cacheEntry struct {
	graph      *graph.Graph
	manifest   Manifest
	meta       ObjectMeta
	cachedAt   time.Time
	expiresAt  time.Time
	lastAccess time.Time
	bytes      int64
}

type cacheLoad struct {
	done       chan struct{}
	err        error
	result     cacheEntry
	generation uint64
	hasResult  bool
	bypass     bool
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
		ttl = defaultReaderCacheTTL
	}
	return &ReaderCache{
		Store:            store,
		TTL:              ttl,
		IdleTTL:          15 * time.Minute,
		MaxTenants:       defaultReaderCacheMaxTenants,
		MaxBytes:         defaultReaderCacheMaxBytes,
		LoadTimeout:      time.Minute,
		LoadQueueTimeout: 2 * time.Second,
		entries:          map[string]cacheEntry{},
		gens:             map[string]uint64{},
		loading:          map[string]*cacheLoad{},
		loadSlots:        make(chan struct{}, 4),
	}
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
	ticker := time.NewTicker(c.TTL)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				c.RefreshCached(ctx)
			}
		}
	}()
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
	c.mu.RLock()
	entry, ok := c.entries[tenantID]
	usable := ok && cacheEntryFresh(entry, time.Now(), minVersion)
	c.mu.RUnlock()
	if !usable || fn == nil {
		return false, nil
	}
	c.touch(tenantID)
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
			c.touch(tenantID)
			c.recordCache(tenantID, "hit")
			c.recordVisible(tenantID, entry.manifest.Version)
			return cacheEntryGraph(entry, shared)
		}
		startGen := c.gens[tenantID]
		c.mu.RUnlock()

		load, acquired, err := c.beginLoad(ctx, tenantID)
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
		entry, ok, startGen, fresh := c.cacheEntryAfterLoadAcquire(
			tenantID,
			minVersion,
		)
		if fresh {
			c.finishLoadResult(tenantID, load, entry, startGen, false)
			c.recordCache(tenantID, "hit")
			c.recordVisible(tenantID, entry.manifest.Version)
			return cacheEntryGraph(entry, shared)
		}
		manifest, manifestMeta, err := c.manifestForCacheEntry(
			ctx, tenantID, entry, ok,
		)
		if err != nil {
			if errors.Is(err, ErrCoordinatorUnavailable) {
				fallback, fallbackOK := c.extendStaleEntry(
					tenantID, minVersion, true,
				)
				if fallbackOK {
					c.finishLoad(tenantID, load, nil)
					c.recordCache(tenantID, "stale_coordinator_unavailable")
					c.recordVisible(tenantID, fallback.manifest.Version)
					return cacheEntryGraph(fallback, shared)
				}
				c.finishLoad(tenantID, load, err)
				return nil, Manifest{}, err
			}
			c.finishLoad(tenantID, load, err)
			return nil, Manifest{}, err
		}
		c.mu.Lock()
		now = time.Now()
		entry, ok = c.entries[tenantID]
		startGen = c.gens[tenantID]
		if ok && cacheEntryFresh(entry, now, minVersion) {
			if entry.cachedAt.IsZero() {
				entry.cachedAt = now
			}
			entry.lastAccess = now
			c.entries[tenantID] = entry
			c.mu.Unlock()
			c.finishLoadResult(tenantID, load, entry, startGen, false)
			c.recordCache(tenantID, "hit")
			c.recordVisible(tenantID, entry.manifest.Version)
			return cacheEntryGraph(entry, shared)
		}
		if ok &&
			cacheEntryMatchesManifest(entry, manifest, manifestMeta) &&
			entry.manifest.Version >= minVersion {
			if entry.cachedAt.IsZero() {
				entry.cachedAt = now
			}
			entry.expiresAt = now.Add(c.TTL)
			entry.lastAccess = now
			c.entries[tenantID] = entry
			c.mu.Unlock()
			c.finishLoadResult(tenantID, load, entry, startGen, false)
			c.recordCache(tenantID, "revalidated")
			c.recordVisible(tenantID, entry.manifest.Version)
			return cacheEntryGraph(entry, shared)
		}
		if ok &&
			cacheEntryMatchesLogicalGraph(entry, manifest) &&
			entry.manifest.Version >= minVersion {
			if entry.cachedAt.IsZero() {
				entry.cachedAt = now
			}
			entry.manifest = manifest
			entry.meta = manifestMeta
			entry.expiresAt = now.Add(c.TTL)
			entry.lastAccess = now
			c.entries[tenantID] = entry
			c.mu.Unlock()
			c.finishLoadResult(tenantID, load, entry, startGen, false)
			c.recordCache(tenantID, "revalidated_logical_graph")
			c.recordVisible(tenantID, entry.manifest.Version)
			return cacheEntryGraph(entry, shared)
		}
		c.mu.Unlock()

		c.recordCache(tenantID, "miss")
		if err := c.startStoreLoad(
			ctx, tenantID, minVersion, startGen, load,
			entry, ok, manifest, manifestMeta,
		); err != nil {
			return nil, Manifest{}, err
		}
		if err := waitCacheLoad(ctx, load); err != nil {
			return nil, Manifest{}, err
		}
		if result, usable, err := c.completedLoadEntry(ctx, tenantID, minVersion, load); err != nil {
			return nil, Manifest{}, err
		} else if usable {
			return cacheEntryGraph(result, shared)
		}
	}
}

func (c *ReaderCache) startStoreLoad(
	parent context.Context,
	tenantID string,
	minVersion int64,
	startGen uint64,
	load *cacheLoad,
	cached cacheEntry,
	cachedOK bool,
	manifest Manifest,
	manifestMeta ObjectMeta,
) error {
	release, err := c.acquireStoreLoad(parent)
	if err != nil {
		c.recordCache(tenantID, "miss_rejected")
		c.finishLoad(tenantID, load, err)
		return err
	}
	// A cold load is shared by later requests, so the first caller must not be
	// able to abandon it after admission. LoadTimeout still bounds the work.
	loadCtx := context.WithoutCancel(parent)
	cancel := func() {}
	if c.LoadTimeout > 0 {
		loadCtx, cancel = context.WithTimeout(loadCtx, c.LoadTimeout)
	}
	releaseStoreLoad := sync.OnceFunc(func() {
		cancel()
		release()
	})
	go func() {
		defer releaseStoreLoad()
		loaded, err := c.loadStoreAtLeastFromEntry(
			loadCtx, tenantID, minVersion,
			cached, cachedOK, manifest, manifestMeta,
		)
		var entryBytes int64
		if err == nil {
			// Sizing can hash the entire graph. Keep it outside the cache mutex,
			// but inside load admission so many cold tenants cannot size at once.
			entryBytes = prepareReaderCacheEntryBytes(loadCtx, tenantID, loaded)
			err = loadCtx.Err()
		}
		// Publish completion only after the global load slot is reusable. This
		// keeps a waiter from observing a finished load and immediately being
		// rejected by admission for work that has already stopped.
		releaseStoreLoad()
		if err != nil {
			c.recordCache(tenantID, "miss_error")
			c.finishLoad(tenantID, load, err)
			return
		}

		c.mu.Lock()
		entry, ok := c.entries[tenantID]
		if ok && cacheEntryNewerThanLoaded(entry, loaded) && entry.manifest.Version >= minVersion {
			generation := c.gens[tenantID]
			fresh := cacheEntryFresh(entry, time.Now(), minVersion)
			c.mu.Unlock()
			c.recordCache(tenantID, "hit_newer")
			c.recordVisible(tenantID, entry.manifest.Version)
			if fresh {
				c.finishLoadResult(tenantID, load, entry, generation, false)
			} else {
				c.finishLoad(tenantID, load, nil)
			}
			return
		}
		if c.gens[tenantID] != startGen {
			c.mu.Unlock()
			c.finishLoad(tenantID, load, nil)
			return
		}
		now := time.Now()
		next := cacheEntry{
			graph: loaded.Graph, manifest: loaded.Manifest, meta: loaded.Meta,
			cachedAt: now, expiresAt: now.Add(c.TTL), lastAccess: now,
			bytes: entryBytes,
		}
		if err := c.storeEntryLocked(tenantID, next); err != nil {
			c.mu.Unlock()
			if errors.Is(err, ErrReaderCacheEntryTooLarge) {
				c.recordCache(tenantID, "miss_uncached")
				c.recordVisible(tenantID, loaded.Manifest.Version)
				c.finishLoadResult(tenantID, load, next, startGen, true)
				return
			}
			c.recordCache(tenantID, "miss_error")
			c.finishLoad(tenantID, load, err)
			return
		}
		c.mu.Unlock()
		c.recordVisible(tenantID, loaded.Manifest.Version)
		c.finishLoadResult(tenantID, load, next, startGen, false)
	}()
	return nil
}

func (c *ReaderCache) acquireStoreLoad(parent context.Context) (func(), error) {
	c.mu.RLock()
	slots := c.loadSlots
	queueTimeout := c.LoadQueueTimeout
	c.mu.RUnlock()
	if slots == nil {
		return func() {}, nil
	}
	ctx := parent
	cancel := func() {}
	if queueTimeout > 0 {
		ctx, cancel = context.WithTimeout(parent, queueTimeout)
	}
	defer cancel()
	select {
	case slots <- struct{}{}:
		return func() { <-slots }, nil
	case <-ctx.Done():
		if parent.Err() != nil {
			return nil, parent.Err()
		}
		return nil, fmt.Errorf("%w after %s", ErrReaderLoadBusy, queueTimeout)
	}
}

func (c *ReaderCache) loadStoreAtLeast(
	ctx context.Context,
	tenantID string,
	minVersion int64,
) (loadedGraph, error) {
	loaded, err := c.Store.loadWithMeta(ctx, tenantID)
	if err != nil {
		return loadedGraph{}, err
	}
	if minVersion > 0 && loaded.Manifest.Version < minVersion {
		return loadedGraph{}, fmt.Errorf(
			"loaded graph version %d is below required version %d",
			loaded.Manifest.Version,
			minVersion,
		)
	}
	return loaded, nil
}

func (c *ReaderCache) loadStoreAtLeastFromEntry(
	ctx context.Context,
	tenantID string,
	minVersion int64,
	cached cacheEntry,
	cachedOK bool,
	manifest Manifest,
	manifestMeta ObjectMeta,
) (loadedGraph, error) {
	// A commit publishes this immutable graph after its manifest is durable,
	// before the slower index refresh finishes. Do not replay that commit again.
	if loaded, ok := c.Store.getWriteCache(tenantID); ok && loaded.Graph != nil &&
		cachedManifestMatches(loaded, manifest, manifestMeta) && loaded.Manifest.Version >= minVersion {
		c.recordCache(tenantID, "committed_graph_reuse")
		return loaded, nil
	}
	// Reader-cache entries intentionally do not retain the write cache's
	// commit-tail bookkeeping. Replay the manifest tail directly before trying
	// the write-cache catch-up path, otherwise an expired reader entry falls
	// back to a full snapshot load for every new commit.
	if !c.Store.coordinated() && cachedOK && cached.graph != nil && manifest.Version >= minVersion &&
		manifest.Version > cached.manifest.Version {
		advanced, available, err := c.Store.advanceGraphToManifest(
			ctx, tenantID, cached.graph, cached.manifest, manifest,
		)
		if err == nil && available {
			c.recordCache(tenantID, "incremental")
			return loadedGraph{
				Graph:      advanced,
				Manifest:   manifest,
				Meta:       manifestMeta,
				DataMD5:    manifest.DataMD5,
				CommitTail: emptyCommitTailCache(),
			}, nil
		}
	}
	if cachedOK && cached.graph != nil {
		cacheBytes := cached.bytes
		if cacheBytes <= 0 {
			cacheBytes = normalizedWriteCacheBytes(loadedGraph{Graph: cached.graph})
		}
		base := loadedGraph{
			Graph:      cached.graph,
			Manifest:   cached.manifest,
			Meta:       cached.meta,
			DataMD5:    cached.manifest.DataMD5,
			CommitTail: emptyCommitTailCache(),
			CacheBytes: cacheBytes,
		}
		if loaded, caughtUp, err := c.Store.catchUpWriteCache(
			ctx, tenantID, base, manifest, manifestMeta,
		); err == nil && caughtUp && (minVersion <= 0 || loaded.Manifest.Version >= minVersion) {
			if loaded.Manifest.Version != cached.manifest.Version {
				// Reader entries do not retain the commit-tail cache. Recompute the
				// changed graph's weight so large field updates cannot evade MaxBytes.
				loaded.CacheBytes = 0
				loaded.CommitTail = emptyCommitTailCache()
			}
			c.recordCache(tenantID, "incremental_catchup")
			return loaded, nil
		}
	}
	return c.loadStoreAtLeast(ctx, tenantID, minVersion)
}

func cacheEntryMatchesManifest(entry cacheEntry, manifest Manifest, meta ObjectMeta) bool {
	return cachedManifestMatches(
		loadedGraph{Manifest: entry.manifest, Meta: entry.meta},
		manifest,
		meta,
	)
}

func cacheEntryMatchesLogicalGraph(entry cacheEntry, manifest Manifest) bool {
	if entry.graph == nil || entry.graph.Version != manifest.Version ||
		entry.manifest.TenantID != manifest.TenantID ||
		entry.manifest.Version != manifest.Version ||
		entry.manifest.HeadCommitID != manifest.HeadCommitID {
		return false
	}
	return entry.manifest.DataMD5 != "" && entry.manifest.DataMD5 == manifest.DataMD5
}

func cacheEntryNewerThanLoaded(entry cacheEntry, loaded loadedGraph) bool {
	entryRevision := coordinatedMetaRevision(entry.meta)
	loadedRevision := coordinatedMetaRevision(loaded.Meta)
	if entryRevision > 0 || loadedRevision > 0 {
		return entryRevision > loadedRevision ||
			(entryRevision == loadedRevision && entry.manifest.Version > loaded.Manifest.Version)
	}
	return entry.manifest.Version > loaded.Manifest.Version
}

func (c *ReaderCache) recordCache(tenantID string, status string) {
	if c.Observer != nil {
		c.Observer.RecordReaderCache(tenantID, status)
	}
}

func (c *ReaderCache) recordVisible(tenantID string, version int64) {
	if c.Observer != nil {
		c.Observer.RecordReaderVisibleVersion(tenantID, version)
	}
}

func (c *ReaderCache) beginLoad(ctx context.Context, tenantID string) (*cacheLoad, bool, error) {
	c.mu.Lock()
	if current := c.loading[tenantID]; current != nil {
		c.mu.Unlock()
		waitCtx, span := startStorageSpan(
			ctx, "graphdb.storage.reader_cache.wait", tenantTraceAttr(tenantID),
		)
		started := time.Now()
		err := waitCacheLoad(waitCtx, current)
		span.SetAttributes(attribute.Int64(
			"graphdb.reader_cache.wait_ms", time.Since(started).Milliseconds(),
		))
		endStorageSpan(span, err)
		if err != nil {
			return nil, false, err
		}
		return current, false, nil
	}
	load := &cacheLoad{done: make(chan struct{}), generation: c.gens[tenantID]}
	if c.loading == nil {
		c.loading = map[string]*cacheLoad{}
	}
	c.loading[tenantID] = load
	c.mu.Unlock()
	return load, true, nil
}

func waitCacheLoad(ctx context.Context, load *cacheLoad) error {
	select {
	case <-load.done:
		if err := ctx.Err(); err != nil {
			return err
		}
		return load.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *ReaderCache) finishLoad(tenantID string, load *cacheLoad, err error) {
	c.mu.Lock()
	load.err = err
	if c.loading[tenantID] == load {
		delete(c.loading, tenantID)
	}
	close(load.done)
	c.mu.Unlock()
}

func (c *ReaderCache) finishLoadResult(tenantID string, load *cacheLoad, entry cacheEntry, generation uint64, bypass bool) {
	c.mu.Lock()
	load.result = entry
	load.generation = generation
	load.hasResult = true
	load.bypass = bypass
	if c.loading[tenantID] == load {
		delete(c.loading, tenantID)
	}
	close(load.done)
	c.mu.Unlock()
}

func cacheEntryFresh(entry cacheEntry, now time.Time, minVersion int64) bool {
	if !now.Before(entry.expiresAt) {
		return false
	}
	return minVersion <= 0 || entry.manifest.Version >= minVersion
}

func (c *ReaderCache) Refresh(ctx context.Context, tenantID string) (*graph.Graph, Manifest, error) {
	return c.refresh(ctx, tenantID, true)
}

func (c *ReaderCache) refresh(ctx context.Context, tenantID string, markAccess bool) (*graph.Graph, Manifest, error) {
	c.mu.RLock()
	startGen := c.gens[tenantID]
	revalidationEntry, revalidationOK := c.entries[tenantID]
	c.mu.RUnlock()
	if !revalidationOK && !markAccess {
		return nil, Manifest{}, nil
	}
	load, acquired, err := c.beginLoad(ctx, tenantID)
	if err != nil {
		return nil, Manifest{}, err
	}
	if !acquired {
		if !markAccess {
			return nil, Manifest{}, nil
		}
		if result, usable, err := c.completedLoadEntry(ctx, tenantID, 0, load); err != nil {
			return nil, Manifest{}, err
		} else if usable {
			return cloneCacheEntry(result)
		}
		return c.Load(ctx, tenantID)
	}
	manifest, manifestMeta, err := c.manifestForCacheEntry(
		ctx, tenantID, revalidationEntry, revalidationOK,
	)
	if err != nil {
		if errors.Is(err, ErrCoordinatorUnavailable) {
			if _, ok := c.extendStaleEntry(tenantID, 0, markAccess); ok {
				c.finishLoad(tenantID, load, nil)
				return nil, Manifest{}, err
			}
		}
		c.finishLoad(tenantID, load, err)
		return nil, Manifest{}, err
	}
	c.mu.RLock()
	entry, ok := c.entries[tenantID]
	c.mu.RUnlock()
	if !ok && !markAccess {
		c.finishLoad(tenantID, load, nil)
		return nil, Manifest{}, nil
	}
	if ok && cacheEntryMatchesManifest(entry, manifest, manifestMeta) {
		now := time.Now()
		if entry.cachedAt.IsZero() {
			entry.cachedAt = now
		}
		entry.expiresAt = now.Add(c.TTL)
		if markAccess {
			entry.lastAccess = now
		}
		c.mu.Lock()
		if c.gens[tenantID] != startGen {
			c.mu.Unlock()
			c.finishLoad(tenantID, load, nil)
			return c.reloadAfterGenerationChange(ctx, tenantID, markAccess)
		}
		c.entries[tenantID] = entry
		c.mu.Unlock()
		c.finishLoadResult(tenantID, load, entry, startGen, false)
		return cacheEntryGraph(entry, !markAccess)
	}
	if ok && cacheEntryMatchesLogicalGraph(entry, manifest) {
		now := time.Now()
		if entry.cachedAt.IsZero() {
			entry.cachedAt = now
		}
		entry.manifest = manifest
		entry.meta = manifestMeta
		entry.expiresAt = now.Add(c.TTL)
		if markAccess {
			entry.lastAccess = now
		}
		c.mu.Lock()
		if c.gens[tenantID] != startGen {
			c.mu.Unlock()
			c.finishLoad(tenantID, load, nil)
			return c.reloadAfterGenerationChange(ctx, tenantID, markAccess)
		}
		c.entries[tenantID] = entry
		c.mu.Unlock()
		c.finishLoadResult(tenantID, load, entry, startGen, false)
		c.recordCache(tenantID, "revalidated_logical_graph")
		return cacheEntryGraph(entry, !markAccess)
	}
	release, err := c.acquireStoreLoad(ctx)
	if err != nil {
		c.finishLoad(tenantID, load, err)
		return nil, Manifest{}, err
	}
	loadCtx := ctx
	cancel := func() {}
	if c.LoadTimeout > 0 {
		loadCtx, cancel = context.WithTimeout(ctx, c.LoadTimeout)
	}
	loaded, err := c.loadStoreAtLeastFromEntry(
		loadCtx, tenantID, 0,
		entry, ok, manifest, manifestMeta,
	)
	var entryBytes int64
	if err == nil {
		entryBytes = prepareReaderCacheEntryBytes(loadCtx, tenantID, loaded)
		err = loadCtx.Err()
	}
	cancel()
	release()
	if err != nil {
		c.finishLoad(tenantID, load, err)
		return nil, Manifest{}, err
	}
	c.mu.Lock()
	if c.gens[tenantID] != startGen {
		c.mu.Unlock()
		c.finishLoad(tenantID, load, nil)
		return c.reloadAfterGenerationChange(ctx, tenantID, markAccess)
	}
	now := time.Now()
	lastAccess := now
	if ok && !markAccess {
		lastAccess = entry.lastAccess
	}
	next := cacheEntry{
		graph: loaded.Graph, manifest: loaded.Manifest, meta: loaded.Meta,
		cachedAt: now, expiresAt: now.Add(c.TTL), lastAccess: lastAccess,
		bytes: entryBytes,
	}
	if err := c.storeEntryLocked(tenantID, next); err != nil {
		c.mu.Unlock()
		if errors.Is(err, ErrReaderCacheEntryTooLarge) {
			c.finishLoadResult(tenantID, load, next, startGen, true)
			c.recordCache(tenantID, "miss_uncached")
			c.recordVisible(tenantID, loaded.Manifest.Version)
			if !markAccess {
				return nil, Manifest{}, nil
			}
			return cacheEntryGraph(next, false)
		}
		c.finishLoad(tenantID, load, err)
		return nil, Manifest{}, err
	}
	c.mu.Unlock()
	c.finishLoadResult(tenantID, load, next, startGen, false)
	return cacheEntryGraph(next, !markAccess)
}

func (c *ReaderCache) touch(tenantID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[tenantID]
	if !ok {
		return
	}
	entry.lastAccess = time.Now()
	c.entries[tenantID] = entry
}

func (c *ReaderCache) reloadAfterGenerationChange(ctx context.Context, tenantID string, markAccess bool) (*graph.Graph, Manifest, error) {
	if !markAccess {
		return nil, Manifest{}, nil
	}
	return c.Load(ctx, tenantID)
}

func cloneCacheEntry(entry cacheEntry) (*graph.Graph, Manifest, error) {
	return cacheEntryGraph(entry, false)
}

func cacheEntryGraph(entry cacheEntry, shared bool) (*graph.Graph, Manifest, error) {
	if entry.graph == nil {
		return nil, entry.manifest, nil
	}
	if shared {
		return entry.graph, entry.manifest, nil
	}
	return entry.graph.Clone(), entry.manifest, nil
}

func (c *ReaderCache) Invalidate(tenantID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deleteEntryLocked(tenantID)
	if c.gens == nil {
		c.gens = map[string]uint64{}
	}
	c.gens[tenantID]++
}

// PublishFromWriteCache makes an already-persisted copy-on-write graph visible
// to readers without decoding the same manifest again. Public cache loads still
// clone the graph, and shared callbacks retain their read-only contract.
func (c *ReaderCache) PublishFromWriteCache(tenantID string) bool {
	c.mu.RLock()
	startGen := c.gens[tenantID]
	c.mu.RUnlock()
	loaded, ok := c.Store.getWriteCache(tenantID)
	if !ok || loaded.Graph == nil {
		c.Invalidate(tenantID)
		return false
	}

	entryBytes := readerCacheEntryBytes(loaded)
	c.mu.Lock()
	if current, exists := c.entries[tenantID]; exists &&
		cacheEntryNewerThanLoaded(current, loaded) {
		c.mu.Unlock()
		return true
	}
	if c.gens[tenantID] != startGen {
		c.mu.Unlock()
		return false
	}
	now := time.Now()
	if c.gens == nil {
		c.gens = map[string]uint64{}
	}
	c.gens[tenantID]++
	next := cacheEntry{
		graph:      loaded.Graph,
		manifest:   loaded.Manifest,
		meta:       loaded.Meta,
		cachedAt:   now,
		expiresAt:  now.Add(c.TTL),
		lastAccess: now,
		bytes:      entryBytes,
	}
	if err := c.storeEntryLocked(tenantID, next); err != nil {
		c.mu.Unlock()
		return false
	}
	c.mu.Unlock()
	c.recordCache(tenantID, "write_through")
	c.recordVisible(tenantID, loaded.Manifest.Version)
	return true
}

func (c *ReaderCache) CachedVersion(tenantID string) (int64, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	entry, ok := c.entries[tenantID]
	if !ok {
		return 0, false
	}
	return entry.manifest.Version, true
}

func (c *ReaderCache) CachedAtLeast(tenantID string, minVersion int64) (*graph.Graph, Manifest, bool, error) {
	c.mu.RLock()
	entry, ok := c.entries[tenantID]
	if !ok || entry.manifest.Version < minVersion {
		c.mu.RUnlock()
		return nil, Manifest{}, false, nil
	}
	c.mu.RUnlock()
	c.touch(tenantID)
	c.recordCache(tenantID, "hit_after_timeout")
	c.recordVisible(tenantID, entry.manifest.Version)
	g, manifest, err := cloneCacheEntry(entry)
	return g, manifest, true, err
}

func (c *ReaderCache) Status(tenantID string) ReaderCacheStatus {
	c.mu.RLock()
	defer c.mu.RUnlock()
	status := ReaderCacheStatus{TTL: c.TTL, IdleTTL: c.IdleTTL}
	if load := c.loading[tenantID]; load != nil {
		status.Loading = true
	}
	entry, ok := c.entries[tenantID]
	if !ok {
		return status
	}
	status.Cached = true
	status.Version = entry.manifest.Version
	status.Manifest = entry.manifest
	status.CachedAt = entry.cachedAt
	status.ExpiresAt = entry.expiresAt
	status.LastAccess = entry.lastAccess
	return status
}

func cacheEntryIdle(entry cacheEntry, now time.Time, ttl time.Duration) bool {
	if ttl <= 0 || entry.lastAccess.IsZero() {
		return false
	}
	return !now.Before(entry.lastAccess.Add(ttl))
}
