package storage

import (
	"context"
	"errors"
	"time"
)

type catalogSingleflightLoad[T any] struct {
	done       chan struct{}
	generation uint64
	catalog    T
	meta       ObjectMeta
	err        error
	canceled   bool
}

type indexCatalogLoad = catalogSingleflightLoad[IndexCatalog]

type catalogSingleflightOps[T any] struct {
	forceRefresh bool
	abortMessage string
	getFresh     func(tenantID string, now time.Time) (T, ObjectMeta, bool)
	getLoads     func() map[string]*catalogSingleflightLoad[T]
	setLoads     func(map[string]*catalogSingleflightLoad[T])
	getGen       func(tenantID string) uint64
	fetch        func(ctx context.Context, tenantID string) (T, ObjectMeta, error)
	prepare      func(catalog *T, err error)
	store        func(tenantID string, catalog T, meta ObjectMeta, err error, now time.Time)
	copyValue    func(T) T
}

func catalogCacheResult[T any](catalog T, meta ObjectMeta) (T, ObjectMeta, error) {
	if !meta.Exists {
		var zero T
		return zero, meta, ErrNotFound
	}
	return catalog, meta, nil
}

func loadSingleflightCatalog[T any](
	s *TenantStore,
	ctx context.Context,
	tenantID string,
	ops catalogSingleflightOps[T],
) (T, ObjectMeta, error) {
	for {
		if err := ctx.Err(); err != nil {
			var zero T
			return zero, ObjectMeta{}, err
		}
		s.lockMu.Lock()
		if catalog, meta, ok := ops.getFresh(tenantID, time.Now()); ok && !ops.forceRefresh {
			s.lockMu.Unlock()
			return catalogCacheResult(catalog, meta)
		}
		loads := ops.getLoads()
		if load := loads[tenantID]; !ops.forceRefresh && load != nil {
			s.lockMu.Unlock()
			select {
			case <-load.done:
				if load.canceled && ctx.Err() == nil {
					continue
				}
				return ops.copyValue(load.catalog), load.meta, load.err
			case <-ctx.Done():
				var zero T
				return zero, ObjectMeta{}, ctx.Err()
			}
		}
		load := &catalogSingleflightLoad[T]{
			done:       make(chan struct{}),
			generation: ops.getGen(tenantID),
		}
		if loads == nil {
			loads = map[string]*catalogSingleflightLoad[T]{}
			ops.setLoads(loads)
		}
		loads[tenantID] = load
		s.lockMu.Unlock()

		catalog, meta, err := runSingleflightCatalogLoad(s, ctx, tenantID, load, ops)
		if load.canceled && ctx.Err() == nil {
			continue
		}
		return catalog, meta, err
	}
}

func runSingleflightCatalogLoad[T any](
	s *TenantStore,
	ctx context.Context,
	tenantID string,
	load *catalogSingleflightLoad[T],
	ops catalogSingleflightOps[T],
) (T, ObjectMeta, error) {
	finished := false
	defer func() {
		if !finished {
			var zero T
			finishSingleflightCatalogLoad(
				s, tenantID, load, zero, ObjectMeta{},
				errors.New(ops.abortMessage), true, ops,
			)
		}
	}()
	catalog, meta, err := ops.fetch(ctx, tenantID)
	finishSingleflightCatalogLoad(
		s, tenantID, load, catalog, meta, err,
		loadCanceledByContext(ctx, err), ops,
	)
	finished = true
	return ops.copyValue(load.catalog), load.meta, load.err
}

func finishSingleflightCatalogLoad[T any](
	s *TenantStore,
	tenantID string,
	load *catalogSingleflightLoad[T],
	catalog T,
	meta ObjectMeta,
	err error,
	canceled bool,
	ops catalogSingleflightOps[T],
) {
	if ops.prepare != nil {
		ops.prepare(&catalog, err)
	}
	s.lockMu.Lock()
	now := time.Now()
	genChanged := ops.getGen(tenantID) != load.generation
	superseded := ops.getLoads()[tenantID] != load
	if genChanged {
		if cached, cachedMeta, ok := ops.getFresh(tenantID, now); ok && !ops.forceRefresh {
			catalog, meta = cached, cachedMeta
			_, _, err = catalogCacheResult(cached, cachedMeta)
			canceled = false
		} else {
			canceled = true
		}
	} else if cached, cachedMeta, ok := ops.getFresh(tenantID, now); ok && !ops.forceRefresh {
		catalog, meta = cached, cachedMeta
		_, _, err = catalogCacheResult(cached, cachedMeta)
		canceled = false
	} else if !canceled && !superseded {
		ops.store(tenantID, catalog, meta, err, now)
	}
	load.catalog = ops.copyValue(catalog)
	load.meta = meta
	load.err = err
	load.canceled = canceled
	loads := ops.getLoads()
	if loads[tenantID] == load {
		delete(loads, tenantID)
	}
	close(load.done)
	s.lockMu.Unlock()
}

type indexCatalogRead struct {
	forceRefresh bool
	minimum      int64
	borrow       bool
}

func (s *TenantStore) loadIndexCatalog(
	ctx context.Context,
	tenantID string,
	forceRefresh bool,
) (IndexCatalog, ObjectMeta, error) {
	return s.readIndexCatalog(ctx, tenantID, indexCatalogRead{forceRefresh: forceRefresh})
}

func (s *TenantStore) readIndexCatalog(ctx context.Context, tenantID string, read indexCatalogRead) (IndexCatalog, ObjectMeta, error) {
	return loadSingleflightCatalog(s, ctx, tenantID, catalogSingleflightOps[IndexCatalog]{
		forceRefresh: read.forceRefresh,
		abortMessage: "index catalog load aborted",
		getFresh: func(id string, now time.Time) (IndexCatalog, ObjectMeta, bool) {
			// A cached older catalog can force a full graph load even after
			// the writer has caught up. Join one revalidation on a reader.
			// If still behind, respect the usual TTL while writes continue.
			c, ok := s.indexCatalogCache[id]
			if read.forceRefresh || !ok || now.Sub(c.checkedAt) >= s.lifecycleCacheTTL() {
				return IndexCatalog{}, ObjectMeta{}, false
			}
			if s.ReadOnly && read.minimum > 0 && c.meta.Exists && !c.checkedBehind && c.catalog.Version < read.minimum {
				return IndexCatalog{}, ObjectMeta{}, false
			}
			// Entries are replaced, never edited. Only internal scans and the
			// request's immutable query view may retain a shared catalog.
			if !read.borrow {
				c.catalog = copyIndexCatalog(c.catalog)
			}
			return c.catalog, c.meta, true
		},
		getLoads: func() map[string]*indexCatalogLoad { return s.indexCatalogLoads },
		setLoads: func(m map[string]*indexCatalogLoad) { s.indexCatalogLoads = m },
		getGen:   func(tenantID string) uint64 { return s.indexCatalogGeneration[tenantID] },
		fetch:    s.getIndexCatalogWithMeta,
		prepare: func(catalog *IndexCatalog, err error) {
			if err == nil && catalog.contentHash == "" {
				catalog.contentHash, _ = indexCatalogContentHash(*catalog)
			}
		},
		store: func(tenantID string, catalog IndexCatalog, meta ObjectMeta, err error, now time.Time) {
			if err == nil {
				s.setCachedIndexCatalogEntryLocked(tenantID, cachedIndexCatalog{
					checkedBehind: catalog.Version < read.minimum,
					catalog:       copyIndexCatalog(catalog),
					meta:          meta,
					contentHash:   catalog.contentHash,
					checkedAt:     now,
				})
			} else if errors.Is(err, ErrNotFound) {
				s.setCachedIndexCatalogEntryLocked(tenantID, cachedIndexCatalog{
					meta:      meta,
					checkedAt: now,
				})
			}
		},
		copyValue: copyIndexCatalog,
	})
}
