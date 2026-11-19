package storage

import (
	"context"
	"errors"
	"time"
)

type indexCatalogLoad struct {
	done    chan struct{}
	catalog IndexCatalog
	meta    ObjectMeta
	err     error
	retry   bool
}

func (s *TenantStore) getCachedIndexCatalogFreshLocked(
	tenantID string,
	now time.Time,
) (IndexCatalog, ObjectMeta, bool) {
	cached, ok := s.indexCatalogCache[tenantID]
	if !ok || now.Sub(cached.checkedAt) >= s.lifecycleCacheTTL() {
		return IndexCatalog{}, ObjectMeta{}, false
	}
	return copyIndexCatalog(cached.catalog), cached.meta, true
}

func (s *TenantStore) loadIndexCatalog(
	ctx context.Context,
	tenantID string,
	forceRefresh bool,
) (IndexCatalog, ObjectMeta, error) {
	for {
		if err := ctx.Err(); err != nil {
			return IndexCatalog{}, ObjectMeta{}, err
		}
		s.lockMu.Lock()
		if !forceRefresh {
			if catalog, meta, ok := s.getCachedIndexCatalogFreshLocked(tenantID, time.Now()); ok {
				s.lockMu.Unlock()
				return indexCatalogCacheResult(catalog, meta)
			}
			if load := s.indexCatalogLoads[tenantID]; load != nil {
				s.lockMu.Unlock()
				select {
				case <-load.done:
					if load.retry {
						continue
					}
					return copyIndexCatalog(load.catalog), load.meta, load.err
				case <-ctx.Done():
					return IndexCatalog{}, ObjectMeta{}, ctx.Err()
				}
			}
		}
		// An authoritative read (e.g. GC under a tenant lock) must start its
		// own storage read. Only the most recently registered load may fill
		// the cache; publication or tenant replacement detaches it.
		load := &indexCatalogLoad{done: make(chan struct{})}
		s.indexCatalogLoads[tenantID] = load
		s.lockMu.Unlock()

		catalog, meta, err := s.getIndexCatalogWithMeta(ctx, tenantID)
		s.finishIndexCatalogLoad(
			tenantID, load, catalog, meta, err,
			loadCanceledByContext(ctx, err),
		)
		if load.retry {
			if err := ctx.Err(); err != nil {
				return IndexCatalog{}, ObjectMeta{}, err
			}
			if forceRefresh {
				// Another refresh or publication overtook us. Return a fresh
				// backing-store read without displacing its in-flight load.
				return s.getIndexCatalogWithMeta(ctx, tenantID)
			}
			continue
		}
		return copyIndexCatalog(load.catalog), load.meta, load.err
	}
}

func (s *TenantStore) finishIndexCatalogLoad(
	tenantID string,
	load *indexCatalogLoad,
	catalog IndexCatalog,
	meta ObjectMeta,
	err error,
	canceled bool,
) {
	contentHash := catalog.contentHash
	if err == nil && contentHash == "" {
		contentHash, _ = indexCatalogContentHash(catalog)
	}

	s.lockMu.Lock()
	current := s.indexCatalogLoads[tenantID] == load
	if current {
		delete(s.indexCatalogLoads, tenantID)
		if err == nil || errors.Is(err, ErrNotFound) {
			catalog.contentHash = contentHash
			s.setCachedIndexCatalogEntryLocked(tenantID, cachedIndexCatalog{
				catalog: catalog, meta: meta, contentHash: contentHash, checkedAt: time.Now(),
			})
		}
	}
	load.catalog = catalog
	load.meta = meta
	load.err = err
	load.retry = canceled || !current
	close(load.done)
	s.lockMu.Unlock()
}

func indexCatalogCacheResult(
	catalog IndexCatalog,
	meta ObjectMeta,
) (IndexCatalog, ObjectMeta, error) {
	if !meta.Exists {
		return IndexCatalog{}, meta, ErrNotFound
	}
	return catalog, meta, nil
}
