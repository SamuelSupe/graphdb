package storage

import (
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

const (
	maxWriterMetadataCacheEntries = 4_096
	maxIndexCatalogCacheEntries   = 512
)

type cachedSourcePolicy struct {
	policy     graph.SourcePolicy
	configured bool
	meta       ObjectMeta
}

type cachedTenantConfig struct {
	ready          bool
	indexGCEnabled bool
	config         TenantConfig
	configured     bool
	meta           ObjectMeta
}

type cachedTenantMetadata struct {
	metadata   TenantMetadata
	configured bool
	meta       ObjectMeta
	checkedAt  time.Time
}

type cachedIndexCatalog struct {
	missingSnapshotVersion int64
	checkedBehind          bool
	catalog                IndexCatalog
	meta                   ObjectMeta
	contentHash            string
	checkedAt              time.Time
}

func (s *TenantStore) getCachedSourcePolicy(tenantID string) (graph.SourcePolicy, bool, ObjectMeta, bool) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	cached, ok := s.sourcePolicyCache[tenantID]
	if !ok {
		return graph.SourcePolicy{}, false, ObjectMeta{}, false
	}
	return copySourcePolicy(cached.policy), cached.configured, cached.meta, true
}

func (s *TenantStore) setCachedSourcePolicy(tenantID string, policy graph.SourcePolicy, configured bool, meta ObjectMeta) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	evictOneCacheEntry(s.sourcePolicyCache, tenantID, maxWriterMetadataCacheEntries)
	s.sourcePolicyCache[tenantID] = cachedSourcePolicy{policy: copySourcePolicy(policy), configured: configured, meta: meta}
}

func (s *TenantStore) deleteCachedSourcePolicy(tenantID string) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	delete(s.sourcePolicyCache, tenantID)
}

func (s *TenantStore) setCachedTenantConfig(tenant string, config TenantConfig, configured bool, meta ObjectMeta) {
	// Values supplied by PutTenantConfig/CreateTenant contain pointers owned
	// by the caller. Cache the same independent values a fresh reader sees.
	var owned TenantConfig
	for _, entry := range tenantConfigEntries(config) {
		if err := applyTenantConfigEntry(&owned, entry); err != nil {
			s.deleteCachedTenantConfig(tenant)
			return
		}
	}
	cached := newCachedTenantConfig(owned, configured, meta)
	s.lockMu.Lock()
	evictOneCacheEntry(s.tenantConfigCache, tenant, maxWriterMetadataCacheEntries)
	s.tenantConfigCache[tenant] = cached
	s.lockMu.Unlock()
	if !cached.indexGCEnabled {
		s.indexGCCandidates.discardTenant(tenant)
	}
}

func (s *TenantStore) deleteCachedTenantConfig(tenantID string) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	delete(s.tenantConfigCache, tenantID)
}

func (s *TenantStore) setCachedTenantMetadata(tenantID string, metadata TenantMetadata, configured bool, meta ObjectMeta) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	evictOneCacheEntry(s.tenantMetadataCache, tenantID, maxWriterMetadataCacheEntries)
	s.tenantMetadataCache[tenantID] = &cachedTenantMetadata{metadata: metadata, configured: configured, meta: meta, checkedAt: time.Now().UTC()}
}

func (s *TenantStore) getCachedTenantMetadataFresh(tenantID string, now time.Time) (TenantMetadata, bool, ObjectMeta, bool) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	cached, ok := s.tenantMetadataCache[tenantID]
	if !ok || cached.checkedAt.IsZero() || now.Sub(cached.checkedAt) >= s.lifecycleCacheTTL() {
		return TenantMetadata{}, false, ObjectMeta{}, false
	}
	return cached.metadata, cached.configured, cached.meta, true
}

func (s *TenantStore) deleteCachedTenantMetadata(tenantID string) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	delete(s.tenantMetadataCache, tenantID)
}

func copySourcePolicy(policy graph.SourcePolicy) graph.SourcePolicy {
	policy.Sources = append([]graph.SourcePolicyItem(nil), policy.Sources...)
	policy.FieldAliases = append([]graph.FieldAliasRule(nil), policy.FieldAliases...)
	for i := range policy.FieldAliases {
		policy.FieldAliases[i].Aliases = copyStringMap(policy.FieldAliases[i].Aliases)
	}
	policy.FieldPriorities = append([]graph.FieldPriorityRule(nil), policy.FieldPriorities...)
	for i := range policy.FieldPriorities {
		policy.FieldPriorities[i].Fields = copyIntMap(policy.FieldPriorities[i].Fields)
	}
	return policy
}

func copyStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func copyIntMap(in map[string]int) map[string]int {
	if in == nil {
		return nil
	}
	out := make(map[string]int, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func (s *TenantStore) getCachedIndexCatalog(tenantID string) (IndexCatalog, ObjectMeta, bool) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	cached, ok := s.indexCatalogCache[tenantID]
	if !ok || !cached.meta.Exists {
		return IndexCatalog{}, ObjectMeta{}, false
	}
	return copyIndexCatalog(cached.catalog), cached.meta, true
}

func (s *TenantStore) setCachedIndexCatalogWithHash(tenantID string, catalog IndexCatalog, meta ObjectMeta, contentHash string) {
	catalog.contentHash = contentHash
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	delete(s.indexCatalogLoads, tenantID)
	s.bumpIndexCatalogGenerationLocked(tenantID)
	s.setCachedIndexCatalogEntryLocked(tenantID, cachedIndexCatalog{
		catalog:     copyIndexCatalog(catalog),
		meta:        meta,
		contentHash: contentHash,
		checkedAt:   time.Now(),
	})
}

func (s *TenantStore) bumpIndexCatalogGenerationLocked(tenantID string) {
	if s.indexCatalogGeneration == nil {
		s.indexCatalogGeneration = map[string]uint64{}
	}
	s.indexCatalogGeneration[tenantID]++
	delete(s.indexCatalogLoads, tenantID)
}

func (s *TenantStore) bumpReverseIndexCatalogGenerationLocked(tenantID string) {
	if s.reverseIndexCatalogGeneration == nil {
		s.reverseIndexCatalogGeneration = map[string]uint64{}
	}
	s.reverseIndexCatalogGeneration[tenantID]++
	delete(s.reverseIndexCatalogLoads, tenantID)
}

func (s *TenantStore) setCachedIndexCatalogEntryLocked(
	tenantID string,
	entry cachedIndexCatalog,
) {
	evictOneCacheEntry(s.indexCatalogCache, tenantID, maxIndexCatalogCacheEntries)
	s.indexCatalogCache[tenantID] = entry
}

func (s *TenantStore) getCachedIndexCatalogSnapshot(tenantID string, version int64, contentHash string) (IndexCatalog, bool) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	cached, ok := s.indexCatalogCache[tenantID]
	if !ok || cached.catalog.Version != version || cached.contentHash == "" || cached.contentHash != contentHash {
		return IndexCatalog{}, false
	}
	return copyIndexCatalog(cached.catalog), true
}

func evictOneCacheEntry[T any](cache map[string]T, incoming string, max int) {
	if _, exists := cache[incoming]; exists || len(cache) < max {
		return
	}
	for key := range cache {
		delete(cache, key)
		return
	}
}

func (s *TenantStore) deleteCachedIndexCatalog(tenantID string) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	s.bumpIndexCatalogGenerationLocked(tenantID)
	s.bumpReverseIndexCatalogGenerationLocked(tenantID)
	delete(s.indexCatalogCache, tenantID)
	delete(s.indexCatalogLoads, tenantID)
	s.invalidateReverseIndexCatalogLocked(tenantID)
	for key := range s.compiledScanCatalogCache {
		if strings.HasPrefix(key, tenantID+"\x00") {
			delete(s.compiledScanCatalogCache, key)
		}
	}
}

func (s *TenantStore) deleteCachedReverseIndexCatalog(tenantID string) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	s.bumpReverseIndexCatalogGenerationLocked(tenantID)
	delete(s.reverseIndexCatalogCache, tenantID)
}

func copyEdgeShards(shards []EdgeShard) []EdgeShard {
	out := append([]EdgeShard(nil), shards...)
	for i := range out {
		out[i].Objects = append([]IndexObject(nil), out[i].Objects...)
		if root := out[i].AdjacencyRoot; root != nil {
			ref := *root
			out[i].AdjacencyRoot = &ref
		}
	}
	return out
}

func copyIndexCatalog(catalog IndexCatalog) IndexCatalog {
	catalog.Indexes = append([]IndexSpec(nil), catalog.Indexes...)
	for i := range catalog.Indexes {
		catalog.Indexes[i].Objects = append([]IndexObject(nil), catalog.Indexes[i].Objects...)
		catalog.Indexes[i].TopValues = append([]IndexValueStat(nil), catalog.Indexes[i].TopValues...)
	}
	catalog.EdgeShards = copyEdgeShards(catalog.EdgeShards)
	catalog.EntityPages = append([]EntityPageSpec(nil), catalog.EntityPages...)
	for i := range catalog.EntityPages {
		catalog.EntityPages[i].Objects = append([]IndexObject(nil), catalog.EntityPages[i].Objects...)
	}
	return catalog
}

// Missing config reads also get an identity. A concurrent config write, restore
// or eviction replaces it so a slow read cannot refill the cache with old policy.
func (s *TenantStore) tenantConfigReadToken(tenant string) *cachedTenantConfig {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	if token := s.tenantConfigCache[tenant]; token != nil {
		return token
	}
	evictOneCacheEntry(s.tenantConfigCache, tenant, maxWriterMetadataCacheEntries)
	token := &cachedTenantConfig{}
	s.tenantConfigCache[tenant] = token
	return token
}

func newCachedTenantConfig(config TenantConfig, configured bool, meta ObjectMeta) *cachedTenantConfig {
	return &cachedTenantConfig{config: config, configured: configured, meta: meta, ready: true, indexGCEnabled: config.Maintenance.indexCandidateGCEnabled()}
}

// The entry identity fences reads across mutations, invalidation and eviction.
// A placeholder also protects a read which began with an empty cache, without
// retaining an unbounded per-tenant generation map.
func (s *TenantStore) tenantMetadataReadToken(tenantID string) *cachedTenantMetadata {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	if cached := s.tenantMetadataCache[tenantID]; cached != nil {
		return cached
	}
	evictOneCacheEntry(s.tenantMetadataCache, tenantID, maxWriterMetadataCacheEntries)
	token := &cachedTenantMetadata{}
	s.tenantMetadataCache[tenantID] = token
	return token
}

func (s *TenantStore) cacheTenantMetadataRead(tenantID string, token *cachedTenantMetadata, metadata TenantMetadata, configured bool, meta ObjectMeta) bool {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	if s.tenantMetadataCache[tenantID] != token {
		return false
	}
	s.tenantMetadataCache[tenantID] = &cachedTenantMetadata{metadata: metadata, configured: configured, meta: meta, checkedAt: time.Now().UTC()}
	return true
}
