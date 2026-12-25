package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/storage"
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

type failListTenantUsageStore struct {
	storage.ObjectStore
	fail bool
	err  error
}

func (s *failListTenantUsageStore) ListPage(ctx context.Context, prefix, cursor string, limit int) ([]storage.ObjectInfo, string, error) {
	if s.fail {
		return nil, "", s.err
	}
	items, err := s.ObjectStore.List(ctx, prefix)
	return items, "", err
}

func TestTenantUsageStaleReasonSanitizesInternalErrors(t *testing.T) {
	objects := &failListTenantUsageStore{
		ObjectStore: storage.NewMemoryStore(),
		err:         errors.New("open /private/storage/secret-node/tenant-a: permission denied"),
	}
	store := storage.NewTenantStore(objects, "test")
	cache := newTenantUsageCache(time.Millisecond)
	srv := &Server{Store: store, usageCache: cache}
	// Prime cache with an already-expired timestamp.
	cache.mu.Lock()
	cache.putLocked("tenant-a", storage.TenantUsageReport{TenantID: "tenant-a", ObjectCount: 3}, time.Now().UTC().Add(-time.Minute))
	cache.mu.Unlock()

	objects.fail = true
	req := httptest.NewRequest(http.MethodGet, "/v1/tenant-usage", nil)
	req.Header.Set("X-Tenant-ID", "tenant-a")
	rr := httptest.NewRecorder()
	srv.tenantUsage(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rr.Code, rr.Body.String())
	}
	var report storage.TenantUsageReport
	if err := json.Unmarshal(rr.Body.Bytes(), &report); err != nil {
		t.Fatalf("decode usage: %v", err)
	}
	if !report.Stale || report.StaleReason != "internal storage error" || strings.Contains(report.StaleReason, "/private/") {
		t.Fatalf("unexpected stale report: %+v", report)
	}

	// Classified storage errors preserve their safe message in stale_reason.
	objects.err = fmt.Errorf("%w: backend busy", storage.ErrObjectStoreUnavailable)
	rr2 := httptest.NewRecorder()
	srv.tenantUsage(rr2, req)
	if rr2.Code != http.StatusOK {
		t.Fatalf("classified status = %d, body=%s", rr2.Code, rr2.Body.String())
	}
	var report2 storage.TenantUsageReport
	if err := json.Unmarshal(rr2.Body.Bytes(), &report2); err != nil {
		t.Fatalf("decode classified usage: %v", err)
	}
	if !report2.Stale || !strings.Contains(report2.StaleReason, storage.ErrObjectStoreUnavailable.Error()) {
		t.Fatalf("unexpected classified stale report: %+v", report2)
	}
}
