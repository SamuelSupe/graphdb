package storage

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func BenchmarkEntityPageCacheWarmRead(b *testing.B) {
	store := NewTenantStore(NewMemoryStore(), "test")
	store.ConfigureIndexObjectCache(IndexObjectCacheConfig{MaxEntries: 16})
	page := EntityPageData{TenantID: "a", Version: 1, Shard: "00"}
	for i := 0; i < 256; i++ {
		page.Entities = append(page.Entities, graph.Entity{ID: "host:a", Fields: graph.Fields{"payload": strings.Repeat("x", 4096)}})
	}
	spec := EntityPageSpec{Shard: "00", ContentHash: "content", SchemaHash: "schema", Objects: []IndexObject{{Role: "page", Key: "page"}}}
	store.putCachedEntityPage("a", 1, "page", "content", "schema", page, "etag")
	for _, borrow := range []bool{false, true} {
		name := "copy_whole_page"
		if borrow {
			name = "borrow_immutable_page"
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				var ok bool
				var err error
				if borrow {
					_, _, ok, err = store.borrowValidatedParquetEntityPageObject(context.Background(), "a", 1, spec)
				} else {
					_, _, ok, err = store.loadValidatedParquetEntityPageObject(context.Background(), "a", 1, spec)
				}
				if err != nil || !ok {
					b.Fatalf("warm read: ok=%v err=%v", ok, err)
				}
			}
		})
	}
}

func TestOversizedEntityPageDoesNotEvictWorkingSet(t *testing.T) {
	cache := newEntityPageCache(8)
	small := cachedEntityPage{page: EntityPageData{Entities: []graph.Entity{{ID: "host:a", Kind: "host"}}}}
	cache.maxBytes = estimateEntityPageBytes(small.page) * 2
	cache.put("hot", small)
	large := cachedEntityPage{page: EntityPageData{Entities: []graph.Entity{{ID: "host:large", Fields: graph.Fields{"payload": strings.Repeat("x", 4096)}}}}}
	cache.put("oversized", large)
	if _, ok := cache.get("hot"); !ok {
		t.Fatal("an oversized page evicted an unrelated hot page")
	}
	if _, ok := cache.get("oversized"); ok {
		t.Fatal("oversized page was retained")
	}
	// Replacing an existing key with an oversized value must not retain the old value.
	cache.put("hot", large)
	if _, ok := cache.get("hot"); ok || cache.bytes != 0 {
		t.Fatal("oversized replacement retained stale data or accounting")
	}
}

func BenchmarkEntityPageCacheOversizedAdmission(b *testing.B) {
	store := NewTenantStore(NewMemoryStore(), "test")
	store.entityPageCache.maxBytes = 64 << 10
	page := EntityPageData{TenantID: "tenant-a", Version: 1}
	for i := 0; i < 256; i++ {
		page.Entities = append(page.Entities, graph.Entity{ID: "host:a", Fields: graph.Fields{"payload": strings.Repeat("x", 4096)}})
	}
	for _, precheck := range []bool{false, true} {
		name := "copy_before_reject"
		if precheck {
			name = "reject_before_copy"
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if precheck {
					store.putCachedEntityPage("tenant-a", 1, "page", "content", "schema", page, "etag")
				} else {
					// The previous admission path always copied before checking size.
					key := store.entityPageObjectCacheKey("tenant-a", 1, "page", "content", "schema")
					store.entityPageCache.put(key, cachedEntityPage{page: copyEntityPage(page), etag: "etag", validatedAt: time.Now()})
				}
			}
		})
	}
}

func TestEntityPageCacheIndependentCapacity(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	store.ConfigureIndexObjectCache(IndexObjectCacheConfig{MaxEntries: 16, MaxBytes: 1 << 20})
	if store.entityPageCache.max != 16 || store.entityPageCache.maxBytes != 1<<19 {
		t.Fatal("zero overrides must inherit entry and byte limits from the shared cache configuration")
	}
	store.ConfigureIndexObjectCache(IndexObjectCacheConfig{MaxEntries: 16, MaxBytes: 1 << 20, EntityPageCacheEntries: 8192, EntityPageCacheMaxBytes: 4 << 30})
	if store.entityPageCache.max != 8192 || store.entityPageCache.maxBytes != 4<<30 || store.indexCache.max != 16 || store.indexCache.maxBytes != 1<<20 {
		t.Fatal("decoded and raw byte cache limits are not independent")
	}
	store.ConfigureIndexObjectCache(IndexObjectCacheConfig{})
	if store.entityPageCache.max != 0 {
		t.Fatal("zero overrides must preserve disabled cache behavior")
	}
}

func TestEntityPageCacheLRUAndCounters(t *testing.T) {
	cache := newEntityPageCache(2)
	entry := cachedEntityPage{page: EntityPageData{Entities: []graph.Entity{{ID: "host:a"}}}}
	cache.put("a", entry)
	cache.put("b", entry)
	cache.get("a")
	cache.put("c", entry)
	if _, ok := cache.get("b"); ok {
		t.Fatal("least recently used page survived eviction")
	}
	cache.put("large", cachedEntityPage{page: EntityPageData{Entities: []graph.Entity{{Fields: graph.Fields{"large": strings.Repeat("x", 1<<20)}}}}})
	state := cache.state()
	if state.entries != 2 || state.evictions != 1 || state.oversized != 1 || state.bytes != 2*estimateEntityPageBytes(entry.page) {
		t.Fatalf("cache accounting: %+v", state)
	}
}

func TestEntityPageCacheUsesByteBound(t *testing.T) {
	cache := newEntityPageCache(10)
	cache.maxBytes = 64
	cache.put("large", cachedEntityPage{
		page: EntityPageData{Entities: []graph.Entity{{ID: "host:a", Kind: "host"}}},
	})
	if len(cache.data) != 0 || cache.bytes != 0 {
		t.Fatalf("oversized page retained: entries=%d bytes=%d", len(cache.data), cache.bytes)
	}
}

func TestEntityPageCacheRevalidationPolicy(t *testing.T) {
	strict := newEntityPageCache(1)
	entry := cachedEntityPage{validatedAt: time.Now()}
	if !strict.needsRevalidation(entry) {
		t.Fatal("default cache must revalidate every hit")
	}
	configured := newConfiguredEntityPageCache(1)
	if configured.needsRevalidation(entry) {
		t.Fatal("configured cache revalidated a fresh immutable object")
	}
	entry.validatedAt = time.Now().Add(-time.Minute)
	if !configured.needsRevalidation(entry) {
		t.Fatal("configured cache did not revalidate an expired object")
	}
}

func TestEntityPageCacheSingleflightDeduplicatesConcurrentColdLoads(t *testing.T) {
	cache := newConfiguredEntityPageCache(16)
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32

	const waiters = 8
	var wg sync.WaitGroup
	errs := make(chan error, waiters)
	wg.Add(waiters)
	for range waiters {
		go func() {
			defer wg.Done()
			entry, available, readable, err := cache.load(context.Background(), "page-00", true, func() (cachedEntityPage, bool, bool, error) {
				if calls.Add(1) == 1 {
					close(started)
				}
				<-release
				return cachedEntityPage{
					page:        EntityPageData{Shard: "00", Entities: []graph.Entity{{ID: "host:a", Kind: "host"}}},
					validatedAt: time.Now(),
				}, true, true, nil
			})
			if err != nil || !available || !readable || len(entry.page.Entities) != 1 || entry.page.Entities[0].ID != "host:a" {
				errs <- context.DeadlineExceeded
			}
		}()
	}
	<-started
	time.Sleep(20 * time.Millisecond)
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("unexpected waiter result: %v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("concurrent cold entity page loads invoked loader %d times, want 1", got)
	}
}
