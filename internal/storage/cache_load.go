package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// An independent reader may fall back to a materialized graph after its
// strong query has already fetched this exact head. A 304 can only validate
// an existing copy with the same ETag. Never replay a version-only probe.
func (c *ReaderCache) manifestForLoad(ctx context.Context, tenantID string, minVersion int64, generation uint64, entry cacheEntry) (Manifest, ObjectMeta, error) {
	if minVersion > 0 && c.Store.manifestVersions != nil && entry.manifest.Version <= minVersion {
		p := c.Store.observedQueryHead(ctx, tenantID, minVersion)
		if p.validFor(c.Store, tenantID, generation) {
			if p.complete() {
				return p.Manifest, p.meta, ctx.Err()
			}
			if entry.meta.Exists && entry.meta.ETag == p.meta.ETag && cacheEntryMatchesLogicalGraph(entry, p.Manifest) {
				return entry.manifest, entry.meta, ctx.Err()
			}
		}
	}
	return c.Store.getManifest(ctx, tenantID)
}

func (c *ReaderCache) startStoreLoad(
	parent context.Context,
	tenantID string,
	minVersion int64,
	startGen uint64,
	load *cacheLoad,
	manifest Manifest,
	manifestMeta ObjectMeta,
) error {
	parent, releaseView, err := c.Store.ReadViewContext(parent, tenantID)
	if err != nil {
		return c.finishLoad(tenantID, load, err)
	}
	release, err := c.acquireStoreLoad(parent)
	if err != nil {
		releaseView()
		err = c.finishLoad(tenantID, load, err)
		if err != nil {
			c.recordCache(tenantID, "miss_rejected")
		}
		return err
	}
	// A cold load is shared by later requests, so the first caller must not be
	// able to abandon it after admission. LoadTimeout still bounds the work.
	loadCtx := context.WithoutCancel(parent)
	var cancel context.CancelFunc
	if c.LoadTimeout > 0 {
		loadCtx, cancel = context.WithTimeout(loadCtx, c.LoadTimeout)
	} else {
		loadCtx, cancel = context.WithCancel(loadCtx)
	}
	releaseStoreLoad := sync.OnceFunc(func() {
		cancel()
		release()
		releaseView()
	})
	c.setLoadCancel(load, cancel, true)
	go func() {
		finished := false
		defer func() {
			releaseStoreLoad()
			if !finished {
				c.finishLoad(tenantID, load, errors.New("reader cache store load aborted"))
			}
		}()
		loaded, err := c.loadStoreAtLeastFromEntry(
			loadCtx, tenantID, minVersion,
			manifest, manifestMeta,
		)
		var entryBytes int64
		if err == nil {
			entryBytes = prepareReaderCacheEntryBytes(loadCtx, tenantID, loaded)
		}
		// Publish completion only after the global load slot is reusable. This
		// keeps a waiter from observing a finished load and immediately being
		// rejected by admission for work that has already stopped.
		releaseStoreLoad()
		if err != nil {
			finished = true
			if c.finishLoad(tenantID, load, err) != nil {
				c.recordCache(tenantID, "miss_error")
			}
			return
		}

		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			finished = true
			c.finishLoad(tenantID, load, context.Canceled)
			return
		}
		now := time.Now()
		entry, ok := c.entries[tenantID]
		if ok && cacheEntryFresh(entry, now, minVersion) && cacheEntryNewerThanLoaded(entry, loaded) {
			c.mu.Unlock()
			finished = true
			c.recordCache(tenantID, "hit_newer")
			c.recordVisible(tenantID, entry.manifest.Version)
			c.finishLoad(tenantID, load, nil)
			return
		}
		if c.Store.readGeneration(tenantID) != startGen {
			c.mu.Unlock()
			finished = true
			c.finishLoad(tenantID, load, nil)
			return
		}
		next := cacheEntry{
			graph: loaded.Graph, manifest: loaded.Manifest, meta: loaded.Meta,
			verifiedLegacyMergeThrough: loaded.verifiedLegacyMergeThrough,
			cachedAt:                   now, expiresAt: c.expiry(now), lastAccess: now,
			bytes: entryBytes,
		}
		load.generation = startGen
		load.result, load.hasResult = next, true
		if err := c.storeEntryLocked(tenantID, next); err != nil {
			c.mu.Unlock()
			finished = true
			if errors.Is(err, ErrReaderCacheEntryTooLarge) {
				c.recordCache(tenantID, "miss_uncached")
				c.recordVisible(tenantID, loaded.Manifest.Version)
				c.completeLoad(tenantID, load, nil, &next, startGen)
				return
			}
			c.recordCache(tenantID, "miss_error")
			c.finishLoad(tenantID, load, err)
			return
		}
		c.mu.Unlock()
		finished = true
		c.recordVisible(tenantID, loaded.Manifest.Version)
		c.finishLoad(tenantID, load, nil)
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
	manifest Manifest,
	meta ObjectMeta,
) (loadedGraph, error) {
	var loaded loadedGraph
	var err error
	if c.Store.s3IndexOptimizations && meta.Exists && manifest.TenantID == tenantID && manifest.Version >= minVersion {
		if err := ValidateTenantID(tenantID); err != nil {
			return loadedGraph{}, err
		}
		// The cold path has the same complete head as incremental replay.
		// Re-read it if a dependency disappears during admission or decoding.
		loaded, err = c.Store.loadGraphWithManifestRetry(ctx, tenantID, manifest, meta)
	} else {
		loaded, err = c.Store.loadWithMeta(ctx, tenantID)
	}
	if err != nil {
		if errors.Is(err, ErrNotFound) || errors.Is(err, ErrTenantDeleted) {
			c.Invalidate(tenantID)
		}
		return loadedGraph{}, err
	}
	// If live storage regressed below a previously cached version (purge+recreate
	// or overwrite-restore), evict the stale high-version entry so fallback calls
	// to CachedAtLeast / WithCachedReadOnlyGraphAtLeast can never serve deleted data.
	c.mu.Lock()
	if existing, ok := c.entries[tenantID]; ok && loaded.Manifest.Version < existing.manifest.Version {
		c.deleteEntryLocked(tenantID)
	}
	c.mu.Unlock()
	if minVersion > 0 && loaded.Manifest.Version < minVersion {
		return loadedGraph{}, &VersionBelowRequiredError{
			Subject:         "loaded graph",
			VisibleVersion:  loaded.Manifest.Version,
			RequiredVersion: minVersion,
		}
	}
	return loaded, nil
}

func (c *ReaderCache) loadStoreAtLeastFromEntry(
	ctx context.Context,
	tenantID string,
	minVersion int64,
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

	c.mu.RLock()
	cached, cachedOK := c.entries[tenantID]
	c.mu.RUnlock()
	if cachedOK && cached.graph != nil && manifest.Version >= minVersion && manifest.Version > cached.manifest.Version {
		advanced, available, err := c.Store.advanceGraphToManifest(ctx, tenantID, cached.graph, cached.manifest, manifest)
		if err == nil && available {
			c.recordCache(tenantID, "incremental")
			return loadedGraph{Graph: advanced, Manifest: manifest, Meta: manifestMeta, DataHash: manifest.DataHash}, nil
		}
	}
	return c.loadStoreAtLeast(ctx, tenantID, minVersion, manifest, manifestMeta)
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
	return hasVerifiableGraphHash(manifest) && entry.manifest.DataHash == manifest.DataHash
}

func cacheEntryNewerThanLoaded(entry cacheEntry, loaded loadedGraph) bool {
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

func (c *ReaderCache) beginLoad(ctx context.Context, tenantID string, minVersion int64) (*cacheLoad, bool, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, false, context.Canceled
	}
	if current := c.loading[tenantID]; current != nil {
		c.mu.Unlock()
		if err := waitCacheLoad(ctx, current); err != nil {
			if ctx.Err() == nil && current.abandoned {
				return current, false, nil
			}
			return nil, false, err
		}
		return current, false, nil
	}
	phaseCtx, cancel := context.WithCancel(ctx)
	load := &cacheLoad{done: make(chan struct{}), phaseCtx: phaseCtx, cancelPhase: cancel, cancel: cancel, minVersion: minVersion, generation: c.Store.readGeneration(tenantID)}
	if c.loading == nil {
		c.loading = map[string]*cacheLoad{}
	}
	c.loading[tenantID] = load
	c.mu.Unlock()
	return load, true, nil
}

func waitCacheLoad(ctx context.Context, load *cacheLoad) error {
	if err := ctx.Err(); err != nil {
		return err
	}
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

func (c *ReaderCache) setLoadCancel(load *cacheLoad, cancel context.CancelFunc, independent bool) {
	c.mu.Lock()
	load.cancel = cancel
	load.independent = independent
	shouldCancel := load.superseded || c.closed
	c.mu.Unlock()
	if shouldCancel && cancel != nil {
		cancel()
	}
}

func (c *ReaderCache) finishLoad(tenantID string, load *cacheLoad, err error) error {
	return c.completeLoad(tenantID, load, err, nil, 0)
}

func (c *ReaderCache) completeLoad(tenantID string, load *cacheLoad, err error, uncached *cacheEntry, startGen uint64) error {
	// Publication across all caches must finish before handing the result to
	// waiters. A restore or a later commit can invalidate the candidate.
	publication := c.Store.readPublication(tenantID)
	publication.mu.RLock()
	defer publication.mu.RUnlock()
	c.mu.Lock()
	generation := publication.generation.Load()
	if !c.closed && load.published != nil && generation == load.supersededGeneration {
		load.result, load.hasResult, load.generation = *load.published, true, generation
		load.bypass = true
		err = nil
	} else if !c.closed && uncached != nil && generation == startGen {
		load.result, load.hasResult, load.generation = *uncached, true, startGen
		load.bypass = true
	}
	entry, exists := c.entries[tenantID]
	usable := exists && cacheEntryFresh(entry, time.Now(), load.minVersion) && generation == load.supersededGeneration
	if load.superseded && (errors.Is(err, context.Canceled) || usable) {
		err = nil
	}
	// Synchronous metadata/admission and refresh still follow their initiating
	// caller. Its cancellation must not fail a different live waiter.
	load.abandoned = !load.independent && load.phaseCtx.Err() != nil &&
		(errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded))
	if load.cancel != nil {
		load.cancel()
	}
	if load.cancelPhase != nil {
		load.cancelPhase()
	}
	load.err = err
	if c.loading[tenantID] == load {
		delete(c.loading, tenantID)
	}
	close(load.done)
	c.mu.Unlock()
	return err
}

func cacheEntryFresh(entry cacheEntry, now time.Time, minVersion int64) bool {
	if !entry.expiresAt.IsZero() && !now.Before(entry.expiresAt) {
		return false
	}
	return minVersion <= 0 || entry.manifest.Version >= minVersion
}
