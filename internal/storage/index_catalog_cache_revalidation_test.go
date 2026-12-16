package storage

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/query"
)

type blockingIndexCatalogStore struct {
	ObjectStore
	release chan struct{}
	started chan struct{}
	once    sync.Once
	calls   atomic.Int64
}

func (s *blockingIndexCatalogStore) GetWithMeta(
	ctx context.Context,
	key string,
) ([]byte, ObjectMeta, error) {
	if strings.Contains(key, "/indexes/catalog.parquet") {
		s.calls.Add(1)
		s.once.Do(func() { close(s.started) })
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ObjectMeta{}, ctx.Err()
		}
	}
	return s.ObjectStore.GetWithMeta(ctx, key)
}

func TestIndexCatalogAtVersionRevalidatesSameVersion(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	objects := newPathCountingStore(base)
	store := NewTenantStore(objects, "test")
	store.LifecycleCacheTTL = time.Hour
	putIndexCatalogCacheFixture(t, ctx, store, base, IndexCatalog{
		TenantID: "tenant-a",
		Version:  1,
	})

	first, err := store.GetIndexCatalogAtVersion(ctx, "tenant-a", 1)
	if err != nil || len(first.Indexes) != 0 {
		t.Fatalf("first catalog = %#v, err %v", first, err)
	}
	rawCursor := encodeScanCursor(scanCursor{Version: 1, After: "00\x00host:a", Query: "query"})
	oldBinding, err := store.GetScanCursorBinding(ctx, "tenant-a", 1)
	if err != nil {
		t.Fatal(err)
	}
	oldCursor, err := oldBinding.Pin(rawCursor)
	if err != nil {
		t.Fatal(err)
	}
	wantCursor, err := PinScanCursor(rawCursor, first)
	if err != nil || oldCursor != wantCursor {
		t.Fatalf("binding cursor differs: %v", err)
	}
	if _, err := store.GetScanCursorBinding(ctx, "tenant-a", 2); !errors.Is(err, ErrNotFound) {
		t.Fatalf("mismatched graph version: %v", err)
	}
	putIndexCatalogCacheFixture(t, ctx, store, base, IndexCatalog{
		TenantID: "tenant-a",
		Version:  1,
		Indexes: []IndexSpec{{
			Name:   "host.name",
			Kind:   "host",
			Field:  "name",
			Type:   "string",
			Status: "ready",
		}},
	})
	// Expire this entry explicitly so scheduler delays cannot expire the cache
	// between the initial read and cursor binding checks.
	store.lockMu.Lock()
	cached := store.indexCatalogCache["tenant-a"]
	cached.checkedAt = time.Now().Add(-2 * store.LifecycleCacheTTL)
	store.indexCatalogCache["tenant-a"] = cached
	store.lockMu.Unlock()

	refreshed, err := store.GetIndexCatalogAtVersion(ctx, "tenant-a", 1)
	if err != nil || len(refreshed.Indexes) != 1 {
		t.Fatalf("refreshed catalog = %#v, err %v", refreshed, err)
	}
	if reads := objects.countContains("/indexes/catalog.parquet"); reads != 2 {
		t.Fatalf("catalog reads = %d, want one initial and one refresh", reads)
	}
	newBinding, err := store.GetScanCursorBinding(ctx, "tenant-a", 1)
	if err != nil {
		t.Fatal(err)
	}
	newCursor, err := newBinding.Pin(rawCursor)
	if err != nil || newCursor == oldCursor {
		t.Fatalf("same-version rebuild retained old binding: %v", err)
	}
	stillOld, err := oldBinding.Pin(rawCursor)
	if err != nil || stillOld != oldCursor {
		t.Fatalf("old read binding changed: %v", err)
	}
	refreshed.Indexes[0].Field = "modified-by-caller"
	modified, err := PinScanCursor(rawCursor, refreshed)
	if err != nil || modified == newCursor {
		t.Fatalf("public catalog mutation reused verified hash: %v", err)
	}
}

func TestIndexCatalogVersionMismatchUsesBoundedRevalidation(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	objects := newPathCountingStore(base)
	store := NewTenantStore(objects, "test")
	store.LifecycleCacheTTL = time.Minute
	putIndexCatalogCacheFixture(t, ctx, store, base, IndexCatalog{
		TenantID: "tenant-a",
		Version:  1,
	})

	for range 2 {
		catalog, err := store.GetIndexCatalogAtVersion(
			ctx, "tenant-a", 2,
		)
		if err != nil || catalog.Version != 1 {
			t.Fatalf("stale catalog = %#v, err %v", catalog, err)
		}
	}
	if reads := objects.countContains("/indexes/catalog.parquet"); reads != 1 {
		t.Fatalf("catalog reads = %d, want one cached read", reads)
	}
}

func TestIndexCatalogMissingUsesBoundedRevalidation(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	objects := newPathCountingStore(base)
	store := NewTenantStore(objects, "test")
	store.LifecycleCacheTTL = 10 * time.Millisecond

	for range 2 {
		if _, err := store.GetIndexCatalogAtVersion(
			ctx, "tenant-a", 1,
		); !errors.Is(err, ErrNotFound) {
			t.Fatalf("missing catalog error = %v, want ErrNotFound", err)
		}
	}
	if reads := objects.countContains("/indexes/catalog.parquet"); reads != 1 {
		t.Fatalf("missing catalog reads = %d, want one cached read", reads)
	}

	putIndexCatalogCacheFixture(t, ctx, store, base, IndexCatalog{
		TenantID: "tenant-a",
		Version:  1,
	})
	time.Sleep(20 * time.Millisecond)
	catalog, err := store.GetIndexCatalogAtVersion(ctx, "tenant-a", 1)
	if err != nil || catalog.Version != 1 {
		t.Fatalf("revalidated catalog = %#v, err %v", catalog, err)
	}
	if reads := objects.countContains("/indexes/catalog.parquet"); reads != 2 {
		t.Fatalf("revalidated catalog reads = %d, want 2", reads)
	}
}

func TestScanCatalogReusesDecodedCatalogWithinTTL(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	objects := newPathCountingStore(base)
	store := NewTenantStore(objects, "test")
	store.LifecycleCacheTTL = time.Minute
	putIndexCatalogCacheFixture(t, ctx, store, base, IndexCatalog{
		TenantID: "tenant-a",
		Version:  1,
	})

	for range 2 {
		catalog, indexed, err := store.scanCatalog(ctx, "tenant-a", 1, 1)
		if err != nil || !indexed || catalog.Version != 1 {
			t.Fatalf(
				"scan catalog = %#v, indexed %t, err %v",
				catalog, indexed, err,
			)
		}
	}
	if reads := objects.countContains("/indexes/catalog.parquet"); reads != 1 {
		t.Fatalf("scan catalog reads = %d, want one cached read", reads)
	}
	// Only the first miss on a reader revalidates early. A stream of
	// moving minimums must not cause one GET for every scan.
	store.ReadOnly = true
	for version := int64(2); version <= 10; version++ {
		catalog, indexed, err := store.scanCatalog(ctx, "tenant-a", version, version)
		if err != nil || !indexed || catalog.Version != 1 {
			t.Fatalf("lagging index v%d: %v, %v", catalog.Version, indexed, err)
		}
	}
	if reads := objects.countContains("/indexes/catalog.parquet"); reads != 2 {
		t.Fatalf("lagging catalog reads = %d, want one extra check", reads)
	}
}

func TestReadCatalogIsolatedFromCallerChanges(t *testing.T) {
	const tenant = "tenant-a"
	ctx := WithQueryReadMemo(context.Background())
	store := newParquetIndexTenantStore(NewMemoryStore(), "test")
	store.LifecycleCacheTTL = time.Minute
	store.WriteIndexRangePages = true
	store.WriteIndexAdjacencyPages = true
	m := multiHostIndexMutations()
	edge := twoHostEdgeMutations()
	m.UpsertRelationTypes = edge.UpsertRelationTypes
	m.UpsertEntities = append(m.UpsertEntities, edge.UpsertEntities[0])
	m.UpsertEdges = edge.UpsertEdges
	if _, err := store.Commit(ctx, tenant, m, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	built, err := store.RebuildIndexes(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	if len(built.EdgeShards) == 0 || built.EdgeShards[0].AdjacencyRoot == nil {
		t.Fatal("expected adjacency data")
	}
	request := query.Request{Op: "match", Kind: "host", Filters: graph.Fields{"hostname": "app-01"}, Sort: []query.SortSpec{{Field: "hostname"}}}
	check := func(ctx context.Context) {
		t.Helper()
		selected, v, ok := store.SelectQueryRead(ctx, tenant, request, built.Version, built.Version, false)
		if !ok || v != built.Version {
			t.Fatalf("query unavailable at v%d", v)
		}
		lookup := selected.IndexLookup.(*PersistedIndexLookup)
		c := lookup.Catalog
		if c.Indexes[0].Objects[0].Key == "" || c.Indexes[0].TopValues[0].Count != 1 || c.EntityPages[0].Objects[0].Key == "" || c.EdgeShards[0].AdjacencyRoot.Key == "" {
			t.Fatal("caller changed cached index metadata")
		}
		ids, ok, err := lookup.MatchFieldIndex(ctx, "host", "hostname", []any{"app-01"})
		if err != nil || !ok || len(ids) != 1 || ids[0] != "host:app-01" {
			t.Fatalf("IDs %v, available %t, err %v", ids, ok, err)
		}
	}
	check(ctx)
	change := func(c IndexCatalog) {
		c.Indexes[0].Objects[0].Key = ""
		c.Indexes[0].TopValues[0].Count = 100
		c.EntityPages[0].Objects[0].Key = ""
		c.EdgeShards[0].AdjacencyRoot.Key = ""
	}
	c, err := store.QueryCatalog(ctx, tenant, built.Version)
	if err != nil {
		t.Fatal(err)
	}
	change(c)
	check(ctx)
	options, _, ok := store.QueryOptions(ctx, tenant, built.Version, false)
	if !ok {
		t.Fatal("no query options")
	}
	change(options.IndexLookup.(*PersistedIndexLookup).Catalog)
	scan, err := store.CurrentScanCatalog(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	change(scan)
	check(ctx)
	check(WithQueryReadMemo(context.Background()))
}

func TestIndexCatalogConcurrentMissSharesDecode(t *testing.T) {
	const readers = 16
	ctx := context.Background()
	base := NewMemoryStore()
	objects := &blockingIndexCatalogStore{
		ObjectStore: base,
		release:     make(chan struct{}),
		started:     make(chan struct{}),
	}
	store := NewTenantStore(objects, "test")
	putIndexCatalogCacheFixture(t, ctx, store, base, IndexCatalog{
		TenantID: "tenant-a",
		Version:  1,
	})

	start := make(chan struct{})
	errs := make(chan error, readers)
	var ready sync.WaitGroup
	var done sync.WaitGroup
	ready.Add(readers)
	done.Add(readers)
	for range readers {
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			_, err := store.GetIndexCatalogAtVersion(
				context.Background(), "tenant-a", 1,
			)
			errs <- err
		}()
	}
	ready.Wait()
	close(start)
	<-objects.started
	time.Sleep(50 * time.Millisecond)
	close(objects.release)
	done.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("load catalog: %v", err)
		}
	}
	if calls := objects.calls.Load(); calls != 1 {
		t.Fatalf("catalog object reads = %d, want one shared decode", calls)
	}
}

func TestIndexCatalogWaiterRetriesCanceledLeader(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	objects := &blockingIndexCatalogStore{
		ObjectStore: base,
		release:     make(chan struct{}),
		started:     make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(objects.release) }) }
	t.Cleanup(release)
	store := NewTenantStore(objects, "test")
	putIndexCatalogCacheFixture(t, ctx, store, base, IndexCatalog{
		TenantID: "tenant-a",
		Version:  1,
	})

	leaderCtx, cancelLeader := context.WithCancel(ctx)
	leaderDone := make(chan error, 1)
	go func() {
		_, err := store.GetIndexCatalogAtVersion(
			leaderCtx, "tenant-a", 1,
		)
		leaderDone <- err
	}()
	<-objects.started

	waiterDone := make(chan error, 1)
	go func() {
		catalog, err := store.GetIndexCatalogAtVersion(
			context.Background(), "tenant-a", 1,
		)
		if err == nil && catalog.Version != 1 {
			err = errors.New("waiter returned wrong catalog version")
		}
		waiterDone <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancelLeader()
	if err := <-leaderDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("leader error = %v, want context canceled", err)
	}

	waitForAtomicCalls(t, &objects.calls, 2)
	release()
	if err := <-waiterDone; err != nil {
		t.Fatalf("waiter: %v", err)
	}
}

func waitForAtomicCalls(
	t *testing.T,
	calls *atomic.Int64,
	want int64,
) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if calls.Load() >= want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("object reads = %d, want at least %d", calls.Load(), want)
}

func putIndexCatalogCacheFixture(
	t *testing.T,
	ctx context.Context,
	store *TenantStore,
	objects ObjectStore,
	catalog IndexCatalog,
) {
	t.Helper()
	data, err := marshalParquetIndexCatalog(ctx, catalog)
	if err != nil {
		t.Fatalf("marshal catalog: %v", err)
	}
	if err := objects.Put(ctx, store.indexCatalogKey(catalog.TenantID), data); err != nil {
		t.Fatalf("put catalog: %v", err)
	}
}
