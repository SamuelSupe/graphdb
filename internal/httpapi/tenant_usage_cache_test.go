package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

func TestTenantUsageCacheCoalescesConcurrentFullScans(t *testing.T) {
	objects := &blockingTenantUsageStore{
		ObjectStore: storage.NewMemoryStore(),
		entered:     make(chan struct{}, 16),
		release:     make(chan struct{}),
	}
	server := &Server{
		Store:      storage.NewTenantStore(objects, "test"),
		usageCache: newTenantUsageCache(time.Minute),
	}
	const callers = 16
	start := make(chan struct{})
	var ready sync.WaitGroup
	var done sync.WaitGroup
	errs := make(chan error, callers)
	ready.Add(callers)
	done.Add(callers)
	for range callers {
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			_, err := server.cachedTenantUsage(
				context.Background(), "tenant-a", time.Now().UTC(),
			)
			errs <- err
		}()
	}
	ready.Wait()
	close(start)
	select {
	case <-objects.entered:
	case <-time.After(time.Second):
		t.Fatal("tenant usage scan did not start")
	}
	select {
	case <-objects.entered:
	case <-time.After(100 * time.Millisecond):
	}
	close(objects.release)
	done.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("tenant usage: %v", err)
		}
	}
	objects.mu.Lock()
	calls := objects.calls
	objects.mu.Unlock()
	if calls != 1 {
		t.Fatalf("tenant usage full scans = %d, want one shared scan", calls)
	}
}

func TestTenantUsageCacheWaiterRetriesCanceledLeader(t *testing.T) {
	objects := &cancelFirstTenantUsageStore{
		ObjectStore: storage.NewMemoryStore(),
		started:     make(chan struct{}),
	}
	server := &Server{
		Store:      storage.NewTenantStore(objects, "test"),
		usageCache: newTenantUsageCache(time.Minute),
	}
	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	leaderDone := make(chan error, 1)
	go func() {
		_, err := server.cachedTenantUsage(
			leaderCtx, "tenant-a", time.Now().UTC(),
		)
		leaderDone <- err
	}()
	select {
	case <-objects.started:
	case <-time.After(time.Second):
		t.Fatal("leader usage scan did not start")
	}

	waiterCtx := &usageDoneObservedContext{
		Context:  context.Background(),
		observed: make(chan struct{}),
	}
	waiterDone := make(chan error, 1)
	go func() {
		_, err := server.cachedTenantUsage(
			waiterCtx, "tenant-a", time.Now().UTC(),
		)
		waiterDone <- err
	}()
	select {
	case <-waiterCtx.observed:
	case <-time.After(time.Second):
		t.Fatal("healthy waiter did not join active usage scan")
	}
	cancelLeader()
	if err := <-leaderDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("leader error = %v, want context.Canceled", err)
	}
	select {
	case err := <-waiterDone:
		if err != nil {
			t.Fatalf("healthy waiter inherited canceled scan: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("healthy waiter did not retry canceled usage scan")
	}
	objects.mu.Lock()
	calls := objects.calls
	objects.mu.Unlock()
	if calls != 2 {
		t.Fatalf("tenant usage scans = %d, want canceled scan plus retry", calls)
	}
}

func TestTenantUsageCacheBoundsTenantEntries(t *testing.T) {
	cache := newTenantUsageCache(time.Minute)
	now := time.Now().UTC()
	cache.mu.Lock()
	for i := 0; i <= maxTenantUsageCacheEntries; i++ {
		cache.putLocked(
			fmt.Sprintf("tenant-%05d", i),
			storage.TenantUsageReport{TenantID: fmt.Sprintf("tenant-%05d", i)},
			now.Add(time.Duration(i)*time.Millisecond),
		)
	}
	entryCount := len(cache.entries)
	_, newestCached := cache.entries[fmt.Sprintf("tenant-%05d", maxTenantUsageCacheEntries)]
	cache.mu.Unlock()
	if entryCount != maxTenantUsageCacheEntries {
		t.Fatalf(
			"cache entries = %d, want %d",
			entryCount,
			maxTenantUsageCacheEntries,
		)
	}
	if !newestCached {
		t.Fatal("newest tenant usage report was not cached")
	}
}

type blockingTenantUsageStore struct {
	storage.ObjectStore
	mu      sync.Mutex
	calls   int
	entered chan struct{}
	release chan struct{}
}

func (s *blockingTenantUsageStore) ListPage(
	ctx context.Context,
	prefix string,
	_ string,
	_ int,
) ([]storage.ObjectInfo, string, error) {
	if prefix != "test/tenants/tenant-a/" {
		items, err := s.ObjectStore.List(ctx, prefix)
		return items, "", err
	}
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
	s.entered <- struct{}{}
	select {
	case <-s.release:
		return nil, "", nil
	case <-ctx.Done():
		return nil, "", ctx.Err()
	}
}

type cancelFirstTenantUsageStore struct {
	storage.ObjectStore
	mu      sync.Mutex
	calls   int
	started chan struct{}
	once    sync.Once
}

func (s *cancelFirstTenantUsageStore) ListPage(
	ctx context.Context,
	prefix string,
	_ string,
	_ int,
) ([]storage.ObjectInfo, string, error) {
	if prefix != "test/tenants/tenant-a/" {
		items, err := s.ObjectStore.List(ctx, prefix)
		return items, "", err
	}
	s.mu.Lock()
	s.calls++
	call := s.calls
	s.mu.Unlock()
	if call != 1 {
		return nil, "", nil
	}
	s.once.Do(func() { close(s.started) })
	<-ctx.Done()
	return nil, "", ctx.Err()
}

type usageDoneObservedContext struct {
	context.Context
	observed chan struct{}
	once     sync.Once
}

func (c *usageDoneObservedContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.observed) })
	return c.Context.Done()
}

func TestTenantUsageRefreshDoesNotBlockReadersOrUndoInvalidation(t *testing.T) {
	objects := &blockingTenantUsageStore{ObjectStore: storage.NewMemoryStore(), entered: make(chan struct{}, 1), release: make(chan struct{})}
	server := &Server{Store: storage.NewTenantStore(objects, "test"), usageCache: newTenantUsageCache(time.Minute)}
	defer server.Store.StopBackground()
	now := time.Now().UTC()
	c := server.usageCache
	const tenant = "tenant-a"
	c.putLocked(tenant, storage.TenantUsageReport{TenantID: tenant, ObjectCount: 5000}, now.Add(-50*time.Second))
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for i := 0; i < 2; i++ {
		sample, err := server.cachedTenantUsage(ctx, tenant, now)
		if err != nil || !sample.Cached || sample.Stale || sample.ObjectCount != 5000 {
			t.Fatalf("sample=%+v error=%v", sample, err)
		}
		if i == 0 {
			select {
			case <-objects.entered:
			case <-ctx.Done():
				t.Fatal("no refresh")
			}
		}
	}
	c.invalidate(tenant)
	close(objects.release)
	server.Store.StopBackground()
	if _, ok := c.stale(tenant, now, "failure"); ok {
		t.Fatal("refresh resurrected invalidated sample")
	}
}

func TestTenantUsageSlowRefreshReturnsMarkedSampleAndFinishesInBackground(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const tenant = "tenant-a"
		objects := &blockingTenantUsageStore{
			ObjectStore: storage.NewMemoryStore(), entered: make(chan struct{}, 2), release: make(chan struct{}),
		}
		server := &Server{Store: storage.NewTenantStore(objects, "test"), Mode: "all"}
		defer server.Store.StopBackground()
		handler := server.Handler()
		server.usageCache.putLocked(tenant, storage.TenantUsageReport{TenantID: tenant, ObjectCount: 5000}, time.Now().Add(-90*time.Second))
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		request := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/tenant-usage", nil)
		request.Header.Set("X-Tenant-ID", tenant)
		slow := httptest.NewRecorder()
		handler.ServeHTTP(slow, request)
		var report storage.TenantUsageReport
		decodeResponse(t, slow, &report)
		if ctx.Err() != nil || slow.Code != http.StatusOK || !report.Cached || !report.Stale ||
			report.StaleReason == "" || report.ObjectCount != 5000 || report.CacheAgeMS < 150000 {
			t.Fatalf("slow listing fallback: %+v, caller error: %v", report, ctx.Err())
		}
		close(objects.release)
		synctest.Wait()
		response := serveJSON(handler, http.MethodGet, "/v1/tenant-usage", tenant, nil)
		var fresh storage.TenantUsageReport
		decodeResponse(t, response, &fresh)
		if response.Code != http.StatusOK || !fresh.Cached || fresh.Stale || fresh.ObjectCount != 0 || fresh.TenantID != tenant {
			t.Fatalf("background refresh did not replace stale sample: %+v", fresh)
		}
	})
}
