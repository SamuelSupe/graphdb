package storage

import "github.com/SamuelSupe/graphdb/v2/internal/storage/lease"

type cachedWriterLease struct {
	lease WriterLease
	meta  ObjectMeta
}

func (s *TenantStore) getCachedWriterLease(tenantID string) (WriterLease, ObjectMeta, bool) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	cached, ok := s.writerLeaseCache[tenantID]
	if !ok {
		return WriterLease{}, ObjectMeta{}, false
	}
	if !s.cachedWriterLeaseUsable(cached.lease) {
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

func (s *TenantStore) cachedWriterLeaseUsable(l WriterLease) bool {
	return lease.UsableForOwner(l, s.InstanceID)
}

func (s *TenantStore) invalidateWriterTakeoverState(tenantID string) {
	// Taking over the writer lease does not change the graph. Expire the
	// reader cache so readers revalidate the current manifest instead of
	// discarding an already-warmed immutable graph.
	s.invalidateTenantStateWithReadView(tenantID, true)
}

func (s *TenantStore) invalidateTenantState(tenantID string) {
	s.invalidateTenantStateWithReadView(tenantID, false)
}

func (s *TenantStore) invalidateTenantStateWithReadView(tenantID string, keepGraph bool) {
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
