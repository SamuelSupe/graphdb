package storage

import (
	"context"
	"errors"
	"time"
)

type cachedReverseIndexCatalog struct {
	catalog ReverseIndexCatalog
	meta    ObjectMeta
	checked time.Time
}

type reverseIndexCatalogLoad = catalogSingleflightLoad[ReverseIndexCatalog]

func (s *TenantStore) getCachedReverseIndexCatalog(tenantID string) (ReverseIndexCatalog, ObjectMeta, bool) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	cached, ok := s.reverseIndexCatalogCache[tenantID]
	if !ok || !cached.meta.Exists {
		return ReverseIndexCatalog{}, ObjectMeta{}, false
	}
	return copyReverseIndexCatalog(cached.catalog), cached.meta, true
}

func (s *TenantStore) getReverseIndexCatalogForWriteWithMeta(
	ctx context.Context,
	tenantID string,
) (ReverseIndexCatalog, ObjectMeta, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return ReverseIndexCatalog{}, ObjectMeta{}, err
	}
	if catalog, meta, ok := s.getCachedReverseIndexCatalog(tenantID); ok {
		return catalog, meta, nil
	}
	return s.loadReverseIndexCatalogMode(ctx, tenantID, true)
}

func (s *TenantStore) getCachedReverseIndexCatalogLocked(
	tenantID string,
	now time.Time,
) (ReverseIndexCatalog, ObjectMeta, bool) {
	cached, ok := s.reverseIndexCatalogCache[tenantID]
	if !ok || now.Sub(cached.checked) >= s.lifecycleCacheTTL() {
		return ReverseIndexCatalog{}, ObjectMeta{}, false
	}
	return copyReverseIndexCatalog(cached.catalog), cached.meta, true
}

func (s *TenantStore) loadReverseIndexCatalog(
	ctx context.Context,
	tenantID string,
) (ReverseIndexCatalog, ObjectMeta, error) {
	return s.loadReverseIndexCatalogMode(ctx, tenantID, false)
}

func (s *TenantStore) loadReverseIndexCatalogMode(
	ctx context.Context,
	tenantID string,
	forceRefresh bool,
) (ReverseIndexCatalog, ObjectMeta, error) {
	return loadSingleflightCatalog(s, ctx, tenantID, catalogSingleflightOps[ReverseIndexCatalog]{
		abortMessage: "reverse index catalog load aborted",
		forceRefresh: forceRefresh,
		getFresh:     s.getCachedReverseIndexCatalogLocked,
		getLoads:     func() map[string]*reverseIndexCatalogLoad { return s.reverseIndexCatalogLoads },
		setLoads:     func(m map[string]*reverseIndexCatalogLoad) { s.reverseIndexCatalogLoads = m },
		getGen:       func(tenantID string) uint64 { return s.reverseIndexCatalogGeneration[tenantID] },
		fetch:        s.getReverseIndexCatalogWithMeta,
		store: func(tenantID string, catalog ReverseIndexCatalog, meta ObjectMeta, err error, now time.Time) {
			if err == nil {
				s.setReverseIndexCatalogCacheEntryLocked(tenantID, cachedReverseIndexCatalog{
					catalog: copyReverseIndexCatalog(catalog),
					meta:    meta,
					checked: now,
				})
			} else if errors.Is(err, ErrNotFound) {
				s.setReverseIndexCatalogCacheEntryLocked(tenantID, cachedReverseIndexCatalog{
					meta:    meta,
					checked: now,
				})
			}
		},
		copyValue: copyReverseIndexCatalog,
	})
}

func (s *TenantStore) setCachedReverseIndexCatalog(
	tenantID string,
	catalog ReverseIndexCatalog,
	meta ObjectMeta,
) {
	entry := cachedReverseIndexCatalog{
		catalog: copyReverseIndexCatalog(catalog),
		meta:    meta,
		checked: time.Now(),
	}
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	s.bumpReverseIndexCatalogGenerationLocked(tenantID)
	s.setReverseIndexCatalogCacheEntryLocked(tenantID, entry)
}

func (s *TenantStore) setReverseIndexCatalogCacheEntry(
	tenantID string,
	entry cachedReverseIndexCatalog,
) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	s.bumpReverseIndexCatalogGenerationLocked(tenantID)
	s.setReverseIndexCatalogCacheEntryLocked(tenantID, entry)
}

func (s *TenantStore) setReverseIndexCatalogCacheEntryLocked(
	tenantID string,
	entry cachedReverseIndexCatalog,
) {
	evictOneCacheEntry(
		s.reverseIndexCatalogCache,
		tenantID,
		maxIndexCatalogCacheEntries,
	)
	s.reverseIndexCatalogCache[tenantID] = entry
}

func copyReverseIndexCatalog(
	catalog ReverseIndexCatalog,
) ReverseIndexCatalog {
	if catalog.compilation == nil {
		catalog.compilation = &reverseCatalogCompilation{}
	}
	catalog.EdgeShards = append([]EdgeShard(nil), catalog.EdgeShards...)
	for i := range catalog.EdgeShards {
		catalog.EdgeShards[i].Objects =
			append([]IndexObject(nil), catalog.EdgeShards[i].Objects...)
	}
	return catalog
}

func (s *TenantStore) invalidateReverseIndexCatalogLocked(tenantID string) {
	delete(s.reverseIndexCatalogCache, tenantID)
	delete(s.reverseIndexCatalogLoads, tenantID)
}
