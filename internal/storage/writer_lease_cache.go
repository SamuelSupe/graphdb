package storage

import (
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/storage/lease"
)

type cachedWriterLease struct {
	lease          WriterLease
	meta           ObjectMeta
	lastActivityAt time.Time
	generation     *atomic.Int64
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
	cached.lastActivityAt = time.Now().UTC()
	s.writerLeaseCache[tenantID] = cached
	return cached.lease, cached.meta, true
}

func (s *TenantStore) getCachedWriterLeaseWithActivity(tenantID string) (WriterLease, ObjectMeta, time.Time, bool, bool) {
	activeTask := s.hasActiveTaskForTenant(tenantID)
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	cached, ok := s.writerLeaseCache[tenantID]
	if !ok {
		return WriterLease{}, ObjectMeta{}, time.Time{}, false, false
	}
	busy := activeTask || s.tenantLocks[tenantID] != nil || s.writerFencePins[tenantID] > 0
	if busy {
		cached.lastActivityAt = time.Now().UTC()
		s.writerLeaseCache[tenantID] = cached
	}
	return cached.lease, cached.meta, cached.lastActivityAt, busy, true
}

func (s *TenantStore) pinWriterLease(tenantID string) func() {
	if s == nil || tenantID == "" {
		return func() {}
	}
	s.lockMu.Lock()
	if s.writerFencePins == nil {
		s.writerFencePins = map[string]int{}
	}
	s.writerFencePins[tenantID]++
	if cached, ok := s.writerLeaseCache[tenantID]; ok {
		cached.lastActivityAt = time.Now().UTC()
		s.writerLeaseCache[tenantID] = cached
	}
	s.lockMu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			s.lockMu.Lock()
			if n := s.writerFencePins[tenantID] - 1; n > 0 {
				s.writerFencePins[tenantID] = n
			} else {
				delete(s.writerFencePins, tenantID)
			}
			if cached, ok := s.writerLeaseCache[tenantID]; ok {
				cached.lastActivityAt = time.Now().UTC()
				s.writerLeaseCache[tenantID] = cached
			}
			s.lockMu.Unlock()
		})
	}
}

func (s *TenantStore) touchCachedWriterLease(tenantID string) {
	if s == nil || tenantID == "" {
		return
	}
	s.lockMu.Lock()
	if cached, ok := s.writerLeaseCache[tenantID]; ok {
		cached.lastActivityAt = time.Now().UTC()
		s.writerLeaseCache[tenantID] = cached
	}
	s.lockMu.Unlock()
}

func (s *TenantStore) hasActiveTaskForTenant(tenantID string) bool {
	if s == nil || tenantID == "" {
		return false
	}
	prefix := tenantID + "\x00"
	s.taskMu.Lock()
	defer s.taskMu.Unlock()
	for k := range s.taskCancels {
		if strings.HasPrefix(k, prefix) {
			return true
		}
	}
	for k, t := range s.taskActive {
		if strings.HasPrefix(k, prefix) && taskStillActive(t) {
			return true
		}
	}
	return false
}

func (s *TenantStore) tryBeginIdleLeaseRelease(tenantID string, now time.Time, idleTTL time.Duration) (WriterLease, ObjectMeta, writerFenceRef, func(), bool) {
	if idleTTL <= 0 || s.hasActiveTaskForTenant(tenantID) {
		return WriterLease{}, ObjectMeta{}, writerFenceRef{}, nil, false
	}
	s.lockMu.Lock()
	cached, ok := s.writerLeaseCache[tenantID]
	if !ok || cached.lease.OwnerID == "" || cached.lease.OwnerID != s.InstanceID {
		s.lockMu.Unlock()
		return WriterLease{}, ObjectMeta{}, writerFenceRef{}, nil, false
	}
	if s.tenantLocks[tenantID] != nil || s.writerFencePins[tenantID] > 0 {
		cached.lastActivityAt = time.Now().UTC()
		s.writerLeaseCache[tenantID] = cached
		s.lockMu.Unlock()
		return WriterLease{}, ObjectMeta{}, writerFenceRef{}, nil, false
	}
	if cached.lastActivityAt.IsZero() || now.Sub(cached.lastActivityAt) < idleTTL {
		s.lockMu.Unlock()
		return WriterLease{}, ObjectMeta{}, writerFenceRef{}, nil, false
	}
	// Atomically claim the local tenant lock and remove the cached lease before
	// releasing remotely so concurrent foreground writes wait cleanly instead of
	// racing with idle retirement (P0-R7-14).
	lock := &tenantLock{held: true, refs: 1}
	s.tenantLocks[tenantID] = lock
	delete(s.writerLeaseCache, tenantID)
	s.lockMu.Unlock()
	expected := writerFenceRef{
		ownerID: cached.lease.OwnerID,
		token:   cached.lease.FenceToken,
		epoch:   cached.lease.FenceEpoch,
	}
	return cached.lease, cached.meta, expected, s.tenantUnlock(tenantID, lock), true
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
	s.writerLeaseCache[tenantID] = cachedWriterLease{lease: lease, meta: meta, lastActivityAt: time.Now().UTC()}
}

func (s *TenantStore) deleteCachedWriterLease(tenantID string) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	delete(s.writerLeaseCache, tenantID)
}

func (s *TenantStore) evictCachedWriterLeaseIfMatchesETag(tenantID string, expected writerFenceRef, etag string) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	if cached, ok := s.writerLeaseCache[tenantID]; ok && writerLeaseMatchesFence(cached.lease, expected) && (etag == "" || cached.meta.ETag == etag) {
		delete(s.writerLeaseCache, tenantID)
	}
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
		// Preserve lastActivityAt so background renewals do not keep idle leases alive indefinitely.
		if !writerLeaseMatchesFence(next, expected) {
			cached.generation = nil
		}
		cached.lease, cached.meta = next, meta
		s.writerLeaseCache[tenantID] = cached
	}
}

func (s *TenantStore) setCachedWriterLeaseIfMissingOrMatches(tenantID string, expected writerFenceRef, next WriterLease, meta ObjectMeta) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	cached, ok := s.writerLeaseCache[tenantID]
	if ok && !writerLeaseMatchesFence(cached.lease, expected) {
		return
	}
	evictOneCacheEntry(s.writerLeaseCache, tenantID, maxWriterMetadataCacheEntries)
	if !writerLeaseMatchesFence(next, expected) {
		cached.generation = nil
	}
	cached.lease, cached.meta, cached.lastActivityAt = next, meta, time.Now().UTC()
	s.writerLeaseCache[tenantID] = cached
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
	s.clearWriterGeneration(tenantID)
	s.invalidateTenantTaskHeaders(tenantID)
	s.deleteWriteCache(tenantID)
	s.deleteCachedTenantMetadata(tenantID)
	s.deleteCachedTenantConfig(tenantID)
	s.deleteCachedSourcePolicy(tenantID)
	s.deleteCachedIndexCatalog(tenantID)
	s.deleteCachedReverseIndexCatalog(tenantID)
	s.invalidateDeltaOverlayTenant(tenantID)
	s.deleteCachedCITypeCatalog(tenantID)
	s.deleteCachedTenantCollectorStatuses(tenantID)
	s.deleteCachedTenantPurgeTombstone(tenantID)
	s.gcResumeSessions.invalidate(s.tenantObjectPrefix(tenantID))
	s.clearGCRetiredPrefix(s.tenantObjectPrefix(tenantID))
	s.clearObjectKeyPrefix(s.tenantObjectPrefix(tenantID))
	if cache := FindWriterObjectCache(s.Objects); cache != nil {
		cache.ClearPrefix(s.tenantObjectPrefix(tenantID))
	}
	if bc := FindImmutableBlockCache(s.Objects); bc != nil {
		bc.InvalidatePrefix(s.tenantObjectPrefix(tenantID))
	}
	s.clearWriterObjectKey(s.tenantPurgeTombstoneKey(tenantID))
}

func (s *TenantStore) clearAllControlCachesForWatchResync() {
	s.clearWriteCache()
	s.invalidateDeltaOverlayTenant("")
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
