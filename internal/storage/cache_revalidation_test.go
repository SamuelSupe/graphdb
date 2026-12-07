package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

type pausedManifestReadStore struct {
	ObjectStore
	block   atomic.Bool
	started chan struct{}
	release chan struct{}
	failure error
}

func TestReaderCacheTTLRevalidatesExternalPublication(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	writer := NewTenantStore(objects, "test")
	reader := NewTenantStore(objects, "test")
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "one", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	cache := NewReaderCache(reader, 5*time.Millisecond)
	if _, _, err := cache.Load(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	expiry := cache.Status("tenant-a").ExpiresAt
	if expiry.IsZero() {
		t.Fatal("cache entry has no revalidation deadline")
	}
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "two", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(max(0, time.Until(expiry)))
	g, manifest, err := cache.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := g.GetEntity("two"); !ok || manifest.Version != 2 {
		t.Fatalf("external publication remained stale: version=%d present=%v", manifest.Version, ok)
	}
}

func (s *pausedManifestReadStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	data, meta, err := s.ObjectStore.GetWithMeta(ctx, key)
	if err == nil && strings.HasSuffix(key, "/manifest.parquet") && s.block.Swap(false) {
		close(s.started)
		select {
		case <-ctx.Done():
			if s.failure != nil {
				return nil, ObjectMeta{}, s.failure
			}
			return nil, ObjectMeta{}, ctx.Err()
		case <-s.release:
		}
		if s.failure != nil {
			return nil, ObjectMeta{}, s.failure
		}
	}
	return data, meta, err
}

func TestReaderCachePublicationSupersedesManifestFailure(t *testing.T) {
	for _, refresh := range []bool{false, true} {
		t.Run(fmt.Sprint(refresh), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			base := NewMemoryStore()
			writer := NewTenantStore(base, "test")
			if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "one", Kind: "host"}}}, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			published, _ := writer.getWriteCache("tenant-a")
			blocked := &pausedManifestReadStore{ObjectStore: base, started: make(chan struct{}), release: make(chan struct{}), failure: errors.New("old manifest reader closed")}
			blocked.block.Store(true)
			release := sync.OnceFunc(func() { close(blocked.release) })
			defer release()
			reader := NewTenantStore(blocked, "test")
			cache := NewReaderCache(reader, time.Minute)
			done := make(chan error, 1)
			go func() {
				var g *graph.Graph
				var manifest Manifest
				var err error
				if refresh {
					g, manifest, err = cache.Refresh(ctx, "tenant-a")
				} else {
					g, manifest, err = cache.Load(ctx, "tenant-a")
				}
				if err == nil && (g == nil || manifest.Version != 1) {
					err = errors.New("missing published graph")
				}
				done <- err
			}()
			select {
			case <-blocked.started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			reader.setWriteCache("tenant-a", published)
			release()
			if err := <-done; err != nil {
				t.Fatalf("manifest failure escaped after publication: %v", err)
			}
		})
	}
}

func TestReaderCachePublicationSupersedesQueuedLoad(t *testing.T) {
	for _, tc := range []struct {
		name    string
		timeout time.Duration
		bytes   int64
	}{
		{"bounded wait", time.Second, defaultReaderCacheMaxBytes},
		{"unbounded wait", 0, defaultReaderCacheMaxBytes},
		{"oversized", time.Second, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			files, err := OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			writer := NewTenantStore(files, "test")
			if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "one", Kind: "host"}}}, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			published, _ := writer.getWriteCache("tenant-a")
			reader := NewTenantStore(files, "test")
			cache := NewReaderCache(reader, time.Minute)
			cache.ConfigureCapacity(1, tc.bytes)
			cache.ConfigureLoadAdmission(1, tc.timeout)
			releaseSlot, err := cache.acquireStoreLoad(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer releaseSlot()
			done := make(chan error, 1)
			go func() {
				g, manifest, err := cache.Load(ctx, "tenant-a")
				if err == nil {
					if _, ok := g.GetEntity("one"); !ok || manifest.Version != published.Manifest.Version {
						err = fmt.Errorf("published graph missing from version %d", manifest.Version)
					}
				}
				done <- err
			}()
			for {
				files.runtime.mu.Lock()
				views := len(files.runtime.views)
				files.runtime.mu.Unlock()
				if views != 0 {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(time.Millisecond):
				}
			}
			reader.setWriteCache("tenant-a", published)
			if err := <-done; err != nil {
				t.Fatalf("publication did not bypass obsolete admission: %v", err)
			}
			if cache.Status("tenant-a").Cached != (tc.bytes > 1) {
				t.Fatal("reader cache did not enforce its configured size")
			}
			if cache.Status("tenant-a").Loading || len(cache.loadSlots) != 1 {
				t.Fatal("publication retained load registration or changed another load's admission")
			}
			files.runtime.mu.Lock()
			views := len(files.runtime.views)
			files.runtime.mu.Unlock()
			if views != 0 {
				t.Fatal("queued load retained its read view")
			}
		})
	}
}

func TestReaderCachePublicationSupersedesRefresh(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	base := NewMemoryStore()
	writer := NewTenantStore(base, "test")
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "one", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Compact(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	published, _ := writer.getWriteCache("tenant-a")
	blocked := &blockingGraphReadStore{ObjectStore: base, started: make(chan struct{}), release: make(chan struct{}), cancelError: errors.New("obsolete object reader closed")}
	release := sync.OnceFunc(func() { close(blocked.release) })
	defer release()
	reader := NewTenantStore(blocked, "test")
	cache := NewReaderCache(reader, time.Minute)
	cache.LoadTimeout = 100 * time.Millisecond
	done := make(chan error, 1)
	go func() { _, _, err := cache.Refresh(ctx, "tenant-a"); done <- err }()
	select {
	case <-blocked.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	reader.setWriteCache("tenant-a", published)
	if err := <-done; err != nil {
		t.Fatalf("refresh ignored publication: %v", err)
	}
	if cache.Status("tenant-a").Loading || len(cache.loadSlots) != 0 {
		t.Fatal("obsolete refresh retained registration or admission")
	}
}

func TestReaderCacheCanceledHotLoadDoesNotInvokeCallback(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	cache := NewReaderCache(store, time.Minute)
	if _, err := store.Commit(context.Background(), "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "one", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	err := cache.WithReadOnlyGraphAtLeast(ctx, "tenant-a", 1, func(*graph.Graph, Manifest) error { called = true; return nil })
	if !errors.Is(err, context.Canceled) || called {
		t.Fatalf("canceled hot load: callback=%v err=%v", called, err)
	}
}

type cacheWaitContext struct {
	context.Context
	entered chan struct{}
	once    sync.Once
}

func (c *cacheWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.entered) })
	return c.Context.Done()
}

func TestReaderCacheInitiatorCancellationDoesNotFailLiveWaiter(t *testing.T) {
	for _, phase := range []string{"load-metadata", "refresh-metadata", "refresh-graph"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			base := NewMemoryStore()
			writer := NewTenantStore(base, "test")
			if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "one", Kind: "host"}}}, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			started, release := make(chan struct{}), make(chan struct{})
			var objects ObjectStore
			if phase == "refresh-graph" {
				objects = &blockingGraphReadStore{ObjectStore: base, started: started, release: release}
			} else {
				blocked := &pausedManifestReadStore{ObjectStore: base, started: started, release: release}
				blocked.block.Store(true)
				objects = blocked
			}
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			cache := NewReaderCache(NewTenantStore(objects, "test"), time.Minute)
			ownerCtx, cancelOwner := context.WithCancel(ctx)
			defer cancelOwner()
			owner := make(chan error, 1)
			go func() {
				var err error
				if phase == "load-metadata" {
					_, _, err = cache.Load(ownerCtx, "tenant-a")
				} else {
					_, _, err = cache.Refresh(ownerCtx, "tenant-a")
				}
				owner <- err
			}()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			waitCtx := &cacheWaitContext{Context: ctx, entered: make(chan struct{})}
			waiter := make(chan error, 1)
			go func() {
				g, manifest, err := cache.Load(waitCtx, "tenant-a")
				if err == nil && (g == nil || manifest.Version != 1) {
					err = errors.New("waiter did not load its own valid view")
				}
				waiter <- err
			}()
			select {
			case <-waitCtx.entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			cancelOwner()
			if err := <-owner; !errors.Is(err, context.Canceled) {
				t.Fatalf("initiator cancellation lost: %v", err)
			}
			unblock()
			if err := <-waiter; err != nil {
				t.Fatalf("another caller's cancellation failed the live waiter: %v", err)
			}
		})
	}
}

func TestReaderCacheRevalidationPreservesConcurrentPublication(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	objects := &pausedManifestReadStore{ObjectStore: NewMemoryStore(), started: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(objects.release) })
	defer release()
	store := NewTenantStore(objects, "test")
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "one", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	cache := NewReaderCache(store, time.Hour)
	if _, _, err := cache.Load(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	cache.expirePublishedView("tenant-a")
	objects.block.Store(true)
	done := make(chan error, 1)
	go func() {
		_, _, err := cache.Load(ctx, "tenant-a")
		done <- err
	}()
	select {
	case <-objects.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "two", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	// MemoryStore has no publication notifications; deliver the event that a
	// local manifest publication sends while the old manifest read is paused.
	cache.expirePublishedView("tenant-a")
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	g, manifest, err := cache.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	_, present := g.GetEntity("two")
	if manifest.Version != 2 || !present {
		t.Fatalf("lost publication: version=%d new_entity=%v", manifest.Version, present)
	}
}

type delayedGraphReadStore struct {
	ObjectStore
	delay time.Duration
}

type blockingGraphReadStore struct {
	ObjectStore
	started      chan struct{}
	release      chan struct{}
	once         sync.Once
	cancelError  error
	holdCanceled bool
}

func (s *delayedGraphReadStore) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.Contains(key, "/commits/") || strings.Contains(key, "/snapshots/") {
		timer := time.NewTimer(s.delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	return s.ObjectStore.Get(ctx, key)
}

func (s *blockingGraphReadStore) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.Contains(key, "/commits/") || strings.Contains(key, "/snapshots/") {
		s.once.Do(func() { close(s.started) })
		select {
		case <-ctx.Done():
			if s.holdCanceled {
				<-s.release
			}
			if s.cancelError != nil {
				return nil, s.cancelError
			}
			return nil, ctx.Err()
		case <-s.release:
		}
		if s.cancelError != nil {
			return nil, s.cancelError
		}
	}
	return s.ObjectStore.Get(ctx, key)
}

func (s *blockingGraphReadStore) UnwrapObjectStore() ObjectStore { return s.ObjectStore }

func TestReaderCachePublicationReleasesObsoleteSharedLoad(t *testing.T) {
	for _, timeout := range []time.Duration{0, time.Minute} {
		for _, cancelError := range []error{nil, errors.New("read on closed connection")} {
			t.Run(fmt.Sprintf("%s/%v", timeout, cancelError), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				files, err := OpenFileStore(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				defer files.Close()
				writer := NewTenantStore(files, "test")
				defer writer.ShutdownTasks(context.Background())
				if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "one", Kind: "host"}}}, CommitOptions{}); err != nil {
					t.Fatal(err)
				}
				if cancelError != nil {
					if _, err := writer.Compact(ctx, "tenant-a"); err != nil {
						t.Fatal(err)
					}
				}
				published, ok := writer.getWriteCache("tenant-a")
				if !ok {
					t.Fatal("committed graph was not retained")
				}
				blocked := &blockingGraphReadStore{ObjectStore: files, started: make(chan struct{}), release: make(chan struct{}), cancelError: cancelError}
				release := sync.OnceFunc(func() { close(blocked.release) })
				defer release()
				reader := NewTenantStore(blocked, "test")
				defer reader.ShutdownTasks(context.Background())
				cache := NewReaderCache(reader, time.Minute)
				cache.LoadTimeout = timeout
				cache.ConfigureLoadAdmission(1, time.Second)
				done := make(chan error, 2)
				read := func() {
					err := cache.WithReadOnlyGraphAtLeast(ctx, "tenant-a", 1, func(g *graph.Graph, manifest Manifest) error {
						if _, ok := g.GetEntity("one"); !ok || manifest.Version != 1 {
							return errors.New("published graph was not returned")
						}
						return nil
					})
					done <- err
				}
				go read()
				select {
				case <-blocked.started:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				go read()
				// Deliver the same durable graph publication used by direct/WAL
				// commits while the shared disk read still owns its view and slot.
				reader.setWriteCache("tenant-a", published)
				for range 2 {
					if err := <-done; err != nil {
						t.Fatalf("read waited for obsolete disk work despite publication: %v", err)
					}
				}
				if cache.Status("tenant-a").Loading || len(cache.loadSlots) != 0 {
					t.Fatal("obsolete shared load retained registration or global admission")
				}
				files.runtime.mu.Lock()
				views := len(files.runtime.views)
				files.runtime.mu.Unlock()
				if views != 0 {
					t.Fatal("obsolete shared load retained its local read view")
				}
			})
		}
	}
}

func TestReaderCacheIdleRetentionIsIndependentFromRefreshTTL(t *testing.T) {
	cache := NewReaderCache(nil, time.Second)
	cache.IdleTTL = time.Hour
	cache.entries["tenant-a"] = cacheEntry{
		graph:      graph.New(),
		manifest:   Manifest{TenantID: "tenant-a", Version: 1},
		expiresAt:  time.Now().Add(-time.Minute),
		lastAccess: time.Now().Add(-time.Minute),
	}

	if tenants := cache.cachedTenantsForRefresh(); len(tenants) != 1 || tenants[0] != "tenant-a" {
		t.Fatalf("cached tenants = %#v, want tenant-a retained", tenants)
	}
	cache.IdleTTL = 30 * time.Second
	if tenants := cache.cachedTenantsForRefresh(); len(tenants) != 0 {
		t.Fatalf("cached tenants = %#v, want idle tenant evicted", tenants)
	}
}

func TestReaderCacheReusesLogicalGraphAfterCompaction(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("commit: %v", err)
	}
	observer := &testCacheObserver{}
	cache := NewReaderCache(store, time.Minute)
	cache.Observer = observer
	var before *graph.Graph
	if err := cache.WithReadOnlyGraphAtLeast(ctx, "tenant-a", 1, func(g *graph.Graph, _ Manifest) error {
		before = g
		return nil
	}); err != nil {
		t.Fatalf("warm cache: %v", err)
	}
	if _, err := store.Compact(ctx, "tenant-a"); err != nil {
		t.Fatalf("compact: %v", err)
	}
	cache.mu.Lock()
	entry := cache.entries["tenant-a"]
	entry.expiresAt = time.Now().Add(-time.Second)
	cache.entries["tenant-a"] = entry
	cache.mu.Unlock()

	if err := cache.WithReadOnlyGraphAtLeast(ctx, "tenant-a", 1, func(g *graph.Graph, manifest Manifest) error {
		if g != before {
			t.Fatal("compaction rebuilt a logically identical cached graph")
		}
		if manifest.SnapshotVersion != manifest.Version || manifest.SnapshotCatalogKey == "" {
			t.Fatalf("cache manifest was not revalidated after compact: %#v", manifest)
		}
		return nil
	}); err != nil {
		t.Fatalf("load after compact: %v", err)
	}

}

func TestReaderCacheColdLoadContinuesAfterCallerTimeout(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	writer := NewTenantStore(base, "test")
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("commit: %v", err)
	}
	reader := NewTenantStore(&delayedGraphReadStore{ObjectStore: base, delay: 50 * time.Millisecond}, "test")
	cache := NewReaderCache(reader, time.Minute)
	cache.LoadTimeout = 5 * time.Second
	requestCtx, cancel := context.WithTimeout(ctx, 5*time.Millisecond)
	defer cancel()
	if _, _, err := cache.LoadAtLeast(requestCtx, "tenant-a", 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timed load err = %v, want deadline exceeded", err)
	}

	warmCtx, cancelWarm := context.WithTimeout(ctx, 10*time.Second)
	defer cancelWarm()
	if _, _, err := cache.LoadAtLeast(warmCtx, "tenant-a", 1); err != nil {
		t.Fatalf("wait for shared cold load: %v", err)
	}
	if version, ok := cache.CachedVersion("tenant-a"); !ok || version != 1 {
		t.Fatalf("cached version = %d, %v; want 1, true", version, ok)
	}
}

func TestReaderCacheBoundsColdLoadsAcrossTenants(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	writer := NewTenantStore(base, "test")
	for _, tenantID := range []string{"tenant-a", "tenant-b"} {
		if _, err := writer.Commit(ctx, tenantID, graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:" + tenantID, Kind: "host"}},
		}, CommitOptions{}); err != nil {
			t.Fatalf("commit %s: %v", tenantID, err)
		}
	}
	blocked := &blockingGraphReadStore{
		ObjectStore: base,
		started:     make(chan struct{}),
		release:     make(chan struct{}),
	}
	cache := NewReaderCache(NewTenantStore(blocked, "test"), time.Minute)
	cache.ConfigureLoadAdmission(1, 10*time.Millisecond)
	firstDone := make(chan error, 1)
	go func() {
		_, _, err := cache.Load(ctx, "tenant-a")
		firstDone <- err
	}()
	select {
	case <-blocked.started:
	case <-time.After(time.Second):
		t.Fatal("first cold load did not start")
	}

	if _, _, err := cache.Load(ctx, "tenant-b"); !errors.Is(err, ErrReaderLoadBusy) {
		t.Fatalf("second cold load err = %v, want ErrReaderLoadBusy", err)
	}
	cache.mu.RLock()
	_, queued := cache.loading["tenant-b"]
	cache.mu.RUnlock()
	if queued {
		t.Fatal("rejected cold load remained queued in the background")
	}

	close(blocked.release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first cold load: %v", err)
	}
	if _, _, err := cache.Load(ctx, "tenant-b"); err != nil {
		t.Fatalf("second cold load after release: %v", err)
	}
}

func TestReaderCacheRefreshLoadTimeoutReleasesAdmission(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	writer := NewTenantStore(base, "test")
	for _, tenantID := range []string{"tenant-a", "tenant-b"} {
		if _, err := writer.Commit(ctx, tenantID, graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:" + tenantID, Kind: "host"}},
		}, CommitOptions{}); err != nil {
			t.Fatalf("commit %s: %v", tenantID, err)
		}
	}
	cache := NewReaderCache(NewTenantStore(base, "test"), time.Minute)
	if _, _, err := cache.Load(ctx, "tenant-a"); err != nil {
		t.Fatalf("prime tenant-a: %v", err)
	}
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:updated", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("advance tenant-a: %v", err)
	}
	blocked := &blockingGraphReadStore{
		ObjectStore: base,
		started:     make(chan struct{}),
		release:     make(chan struct{}),
	}
	cache.Store = NewTenantStore(blocked, "test")
	cache.LoadTimeout = 20 * time.Millisecond
	cache.ConfigureLoadAdmission(1, 10*time.Millisecond)

	started := time.Now()
	refreshCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if _, _, err := cache.Refresh(refreshCtx, "tenant-a"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("refresh err = %v, want deadline exceeded", err)
	}
	if elapsed := time.Since(started); elapsed >= 200*time.Millisecond {
		t.Fatalf("refresh elapsed = %s, want load timeout before parent deadline", elapsed)
	}

	cache.Store = NewTenantStore(base, "test")
	cache.LoadTimeout = 5 * time.Second
	loadCtx, loadCancel := context.WithTimeout(ctx, 10*time.Second)
	defer loadCancel()
	if _, _, err := cache.Load(loadCtx, "tenant-b"); err != nil {
		t.Fatalf("tenant-b load after timed out refresh: %v", err)
	}
}

func TestReaderCacheFailedLoadRequiresValidReplacement(t *testing.T) {
	for _, scenario := range []struct {
		invalidate, refresh, tooOld bool
	}{{}, {invalidate: true}, {refresh: true}, {refresh: true, invalidate: true}, {tooOld: true}} {
		t.Run(fmt.Sprintf("invalidate=%v/refresh=%v/tooOld=%v", scenario.invalidate, scenario.refresh, scenario.tooOld), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			base := NewMemoryStore()
			writer := NewTenantStore(base, "test")
			if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := writer.Compact(ctx, "tenant-a"); err != nil {
				t.Fatal(err)
			}
			published, ok := writer.getWriteCache("tenant-a")
			if !ok {
				t.Fatal("missing graph")
			}
			failure := errors.New("object read failed")
			blocked := &blockingGraphReadStore{ObjectStore: base, started: make(chan struct{}), release: make(chan struct{}), cancelError: failure, holdCanceled: true}
			release := sync.OnceFunc(func() { close(blocked.release) })
			defer release()
			reader := NewTenantStore(blocked, "test")
			cache := NewReaderCache(reader, time.Minute)
			done := make(chan error, 1)
			go func() {
				var err error
				if scenario.refresh {
					_, _, err = cache.Refresh(ctx, "tenant-a")
				} else if scenario.tooOld {
					_, _, err = cache.LoadAtLeast(ctx, "tenant-a", 2)
				} else {
					_, _, err = cache.Load(ctx, "tenant-a")
				}
				done <- err
			}()
			select {
			case <-blocked.started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if scenario.invalidate || scenario.tooOld {
				reader.setWriteCache("tenant-a", published)
			}
			if scenario.invalidate {
				reader.invalidateReadViews("tenant-a", false)
			}
			release()
			if err := <-done; !errors.Is(err, failure) {
				t.Fatalf("real failure without usable replacement was hidden: %v", err)
			}
			if cache.Status("tenant-a").Loading || len(cache.loadSlots) != 0 {
				t.Fatal("failed load retained resources")
			}
		})
	}
}

func TestReaderCachePublicationFencesLoadErrorAcrossCaches(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	base := NewMemoryStore()
	writer := NewTenantStore(base, "test")
	defer writer.ShutdownTasks(ctx)
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "one", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Compact(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	published, _ := writer.getWriteCache("tenant-a")
	blocked := &blockingGraphReadStore{ObjectStore: base, started: make(chan struct{}), release: make(chan struct{}), cancelError: errors.New("closed object reader"), holdCanceled: true}
	release := sync.OnceFunc(func() { close(blocked.release) })
	defer release()
	reader := NewTenantStore(blocked, "test")
	first := NewReaderCache(reader, time.Minute)
	cache := NewReaderCache(reader, time.Minute)
	done := make(chan error, 1)
	go func() { _, _, err := cache.Load(ctx, "tenant-a"); done <- err }()
	select {
	case <-blocked.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	first.mu.Lock()
	unlock := sync.OnceFunc(first.mu.Unlock)
	defer unlock()
	before := reader.readGeneration("tenant-a")
	publishedDone := make(chan struct{})
	go func() { reader.publishGraph("tenant-a", published); close(publishedDone) }()
	for reader.readGeneration("tenant-a") == before {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	release()
	var early error
	completed := false
	select {
	case early = <-done:
		completed = true
	case <-time.After(200 * time.Millisecond):
	}
	unlock()
	select {
	case <-publishedDone:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !completed {
		select {
		case early = <-done:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if early != nil {
		t.Fatalf("publication leaked obsolete read failure: %v", early)
	}
	if cache.Status("tenant-a").Loading {
		t.Fatal("load registration retained")
	}
}
