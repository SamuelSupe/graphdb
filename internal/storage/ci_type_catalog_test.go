package storage

import (
	"context"
	"strings"
	"sync"
	"testing"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestListCITypesAtLeastUsesSchemaOnlyAndStaleCache(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	writer := NewTenantStore(base, "test")
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes:  []graph.CIType{{Name: "host"}},
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("seed commit: %v", err)
	}
	if _, err := writer.Compact(ctx, "tenant-a"); err != nil {
		t.Fatalf("compact: %v", err)
	}

	reads := newCITypeCatalogReadStore(base)
	reader := NewTenantStore(reads, "test")
	items, manifest, err := reader.ListCITypesAtLeast(ctx, "tenant-a", 0)
	if err != nil {
		t.Fatalf("cold list: %v", err)
	}
	if manifest.Version != 1 || len(items) != 1 || items[0].Name != "host" {
		t.Fatalf("cold list manifest=%#v items=%#v", manifest, items)
	}
	if got := reads.countContains("/snapshots/sharded/v1/catalog.parquet"); got != 1 {
		t.Fatalf("snapshot catalog reads = %d, want 1", got)
	}
	if got := reads.countContains("/snapshots/sharded/v1/schema.parquet"); got != 1 {
		t.Fatalf("snapshot schema reads = %d, want 1", got)
	}
	if got := reads.countContains("/entities/pages/"); got != 0 {
		t.Fatalf("entity page reads = %d, want 0", got)
	}
	if got := reads.countContains("/edges/"); got != 0 {
		t.Fatalf("edge shard reads = %d, want 0", got)
	}

	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "service"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("schema commit: %v", err)
	}
	reads.reset()
	items, manifest, err = reader.ListCITypesAtLeast(ctx, "tenant-a", 0)
	if err != nil {
		t.Fatalf("stale cached list: %v", err)
	}
	if manifest.Version != 1 || len(items) != 1 || items[0].Name != "host" {
		t.Fatalf("stale cached list manifest=%#v items=%#v", manifest, items)
	}
	if got := reads.total(); got != 0 {
		t.Fatalf("stale cache object reads = %d, want 0", got)
	}

	items, manifest, err = reader.ListCITypesAtLeast(ctx, "tenant-a", 2)
	if err != nil {
		t.Fatalf("versioned list: %v", err)
	}
	if manifest.Version != 2 || len(items) != 2 || items[0].Name != "host" || items[1].Name != "service" {
		t.Fatalf("versioned list manifest=%#v items=%#v", manifest, items)
	}
	if got := reads.countContains("/snapshots/"); got != 0 {
		t.Fatalf("incremental snapshot reads = %d, want 0", got)
	}
	if got := reads.countContains("/commits/"); got != 1 {
		t.Fatalf("incremental commit reads = %d, want 1", got)
	}
}

func TestCITypeCatalogCacheEvictsLeastRecentlyUsedTenant(t *testing.T) {
	store := NewTenantStore(nil, "test")
	store.MaxCITypeCatalogTenants = 2
	catalog, err := graph.NewCITypeCatalog([]graph.CIType{{Name: "host"}})
	if err != nil {
		t.Fatalf("new catalog: %v", err)
	}
	cache := func(tenantID string) {
		store.setCachedCITypeCatalog(tenantID, cachedCITypeCatalog{
			manifest: Manifest{TenantID: tenantID, Version: 1},
			catalog:  catalog,
		})
	}
	cache("tenant-a")
	cache("tenant-b")
	if _, ok := store.getCachedCITypeCatalog("tenant-a"); !ok {
		t.Fatal("tenant-a cache miss")
	}
	cache("tenant-c")
	if _, ok := store.getCachedCITypeCatalog("tenant-b"); ok {
		t.Fatal("least recently used tenant-b was not evicted")
	}
}

type ciTypeCatalogReadStore struct {
	ObjectStore
	mu   sync.Mutex
	gets map[string]int
}

func newCITypeCatalogReadStore(inner ObjectStore) *ciTypeCatalogReadStore {
	return &ciTypeCatalogReadStore{ObjectStore: inner, gets: map[string]int{}}
}

func (s *ciTypeCatalogReadStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.record(key)
	return s.ObjectStore.Get(ctx, key)
}

func (s *ciTypeCatalogReadStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	s.record(key)
	return s.ObjectStore.GetWithMeta(ctx, key)
}

func (s *ciTypeCatalogReadStore) record(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gets[key]++
}

func (s *ciTypeCatalogReadStore) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gets = map[string]int{}
}

func (s *ciTypeCatalogReadStore) total() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for _, count := range s.gets {
		total += count
	}
	return total
}

func (s *ciTypeCatalogReadStore) countContains(fragment string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for key, count := range s.gets {
		if strings.Contains(key, fragment) {
			total += count
		}
	}
	return total
}
