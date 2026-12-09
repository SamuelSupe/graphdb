package storage

import (
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/storage/lease"
)

type cachedWriterLease struct {
	lease WriterLease
	meta  ObjectMeta
}

func (s *TenantStore) getCachedWriterLease(tenantID string) (WriterLease, ObjectMeta, bool) {
	return s.getCachedWriterLeaseAt(tenantID, time.Now().UTC())
}

func (s *TenantStore) getCachedWriterLeaseAt(tenantID string, now time.Time) (WriterLease, ObjectMeta, bool) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	cached, ok := s.writerLeaseCache[tenantID]
	if !ok {
		return WriterLease{}, ObjectMeta{}, false
	}
	if !s.cachedWriterLeaseUsable(cached.lease, now) {
		return WriterLease{}, ObjectMeta{}, false
	}
	return cached.lease, cached.meta, true
}

func (s *TenantStore) getCachedWriterLeaseAny(tenantID string) (WriterLease, ObjectMeta, bool) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	cached, ok := s.writerLeaseCache[tenantID]
	return cached.lease, cached.meta, ok
}

func (s *TenantStore) cachedWriterLeaseTenants() []string {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	out := make([]string, 0, len(s.writerLeaseCache))
	for tenantID, entry := range s.writerLeaseCache {
		if entry.lease.OwnerID != "" && entry.lease.OwnerID == s.InstanceID {
			out = append(out, tenantID)
		}
	}
	return out
}

func (s *TenantStore) setCachedWriterLease(tenantID string, lease WriterLease, meta ObjectMeta) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	evictOneCacheEntry(s.writerLeaseCache, tenantID, maxWriterMetadataCacheEntries)
	s.writerLeaseCache[tenantID] = cachedWriterLease{lease: lease, meta: meta}
}

func (s *TenantStore) deleteCachedWriterLease(tenantID string) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	delete(s.writerLeaseCache, tenantID)
}

func (s *TenantStore) evictCachedWriterLeaseIfMatches(tenantID string, expected writerFenceRef) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	if cached, ok := s.writerLeaseCache[tenantID]; ok && writerLeaseMatchesFence(cached.lease, expected) {
		delete(s.writerLeaseCache, tenantID)
	}
}

func (s *TenantStore) updateCachedWriterLeaseIfMatches(tenantID string, expected writerFenceRef, next WriterLease, meta ObjectMeta) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	if cached, ok := s.writerLeaseCache[tenantID]; ok && writerLeaseMatchesFence(cached.lease, expected) {
		s.writerLeaseCache[tenantID] = cachedWriterLease{lease: next, meta: meta}
	}
}

func (s *TenantStore) setCachedWriterLeaseIfMissingOrMatches(tenantID string, expected writerFenceRef, next WriterLease, meta ObjectMeta) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	if cached, ok := s.writerLeaseCache[tenantID]; ok && !writerLeaseMatchesFence(cached.lease, expected) {
		return
	}
	evictOneCacheEntry(s.writerLeaseCache, tenantID, maxWriterMetadataCacheEntries)
	s.writerLeaseCache[tenantID] = cachedWriterLease{lease: next, meta: meta}
}

func (s *TenantStore) cachedWriterLeaseUsable(l WriterLease, now time.Time) bool {
	return lease.UsableForOwner(l, s.InstanceID, now, s.writerLeaseRenewMargin())
}

func (s *TenantStore) invalidateWriterTakeoverState(tenantID string) {
	s.invalidateTenantStateWithReadView(tenantID, true)
}

func (s *TenantStore) invalidateTenantState(tenantID string) {
	s.invalidateTenantStateWithReadView(tenantID, false)
}

func (s *TenantStore) invalidateTenantStateWithReadView(tenantID string, keepGraph bool) {
	s.ingestReceiptHints.invalidatePrefix(s.tenantObjectPrefix(tenantID))
	s.taskMu.Lock()
	delete(s.queuedTaskCatalogs, tenantID)
	s.taskMu.Unlock()

	s.queryMu.Lock()
	delete(s.queryUnavailable, tenantID)
	s.queryMu.Unlock()

	s.invalidateReadViews(tenantID, keepGraph)
	s.invalidateTenantObjectCaches(tenantID)
}

func (s *TenantStore) InvalidateTenantCaches(tenantID string) {
	s.invalidateTenantState(tenantID)
}

func (s *TenantStore) invalidateTenantObjectCaches(tenantID string) {
	s.invalidateTenantTaskHeaders(tenantID)
	s.deleteWriteCache(tenantID)
	s.deleteCachedTenantMetadata(tenantID)
	s.deleteCachedTenantConfig(tenantID)
	s.deleteCachedSourcePolicy(tenantID)
	s.deleteCachedIndexCatalog(tenantID)
	s.deleteCachedReverseIndexCatalog(tenantID)
	s.deleteCachedCITypeCatalog(tenantID)
	s.deleteCachedTenantCollectorStatuses(tenantID)
	s.deleteCachedTenantPurgeTombstone(tenantID)
	s.clearObjectKeyPrefix(s.tenantObjectPrefix(tenantID))
	if cache := FindWriterObjectCache(s.Objects); cache != nil {
		cache.ClearPrefix(s.tenantObjectPrefix(tenantID))
	}
	s.clearWriterObjectKey(s.tenantPurgeTombstoneKey(tenantID))
}

func (s *TenantStore) clearAllControlCachesForWatchResync() {
	s.clearWriteCache()
	s.lockMu.Lock()
	for tenantID := range s.indexCatalogCache {
		s.bumpIndexCatalogGenerationLocked(tenantID)
	}
	for tenantID := range s.indexCatalogLoads {
		s.bumpIndexCatalogGenerationLocked(tenantID)
	}
	for tenantID := range s.reverseIndexCatalogCache {
		s.bumpReverseIndexCatalogGenerationLocked(tenantID)
	}
	for tenantID := range s.reverseIndexCatalogLoads {
		s.bumpReverseIndexCatalogGenerationLocked(tenantID)
	}
	clear(s.registeredTenantCache)
	clear(s.tenantMetadataCache)
	clear(s.tenantConfigCache)
	clear(s.sourcePolicyCache)
	clear(s.purgeTombstoneCache)
	clear(s.collectorStatusCache)
	clear(s.indexCatalogCache)
	clear(s.indexCatalogLoads)
	clear(s.reverseIndexCatalogCache)
	clear(s.reverseIndexCatalogLoads)
	clear(s.compiledScanCatalogCache)
	clear(s.ciTypeCatalogCache)
	clear(s.ciTypeCatalogLRU)
	if s.ciTypeCatalogOrder != nil {
		s.ciTypeCatalogOrder.Init()
	}
	s.lockMu.Unlock()
	s.taskMu.Lock()
	s.taskHeaderEpoch++
	clear(s.terminalTaskHeaders)
	clear(s.queuedTaskCatalogs)
	s.taskMu.Unlock()
	if cache := FindWriterObjectCache(s.Objects); cache != nil {
		prefix := cleanPrefix(s.Prefix)
		if prefix != "" {
			cache.ClearPrefix(prefix + "/")
		} else {
			cache.ClearPrefix("")
		}
	}
}
