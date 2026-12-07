package storage

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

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
