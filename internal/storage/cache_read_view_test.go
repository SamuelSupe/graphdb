package storage

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
)

func TestColdWriteLoadProgressesWhileBulkDecodeSaturated(t *testing.T) {
	ctx := context.Background()
	files := NewMemoryStore()
	store := NewTenantStore(files, "test")
	defer store.ShutdownTasks(ctx)
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host", Fields: graph.Fields{"name": "original"}}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	objects := newCountingReadStore(files)
	cold := NewTenantStoreWithOptions(objects, store.Prefix, TenantStoreOptions{InstanceID: store.InstanceID})
	cache := NewReaderCache(cold, time.Minute)
	defer cache.Close()
	defer cold.ShutdownTasks(ctx)
	ConfigureParquetDecodeMaxConcurrent(2)
	t.Cleanup(func() { ConfigureParquetDecodeMaxConcurrent(0) })
	release, err := parquetio.AcquireDecode(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	loadCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	loaded, err := cold.loadForWriteLocked(loadCtx, "tenant-a")
	if err != nil {
		t.Fatalf("cold publication load behind bulk decoder: %v", err)
	}
	if reads := exactObjectReads(objects, cold.manifestKey("tenant-a")); reads != 1 {
		t.Fatalf("cold writer with empty reader cache fetched the manifest %d times", reads)
	}
	entity, ok := loaded.Graph.GetEntity("host:a")
	if !ok || entity.Fields["name"] != "original" || loaded.Manifest.Version != 1 {
		t.Fatalf("cold publication loaded incorrect graph: %+v", loaded.Manifest)
	}
}

func TestReaderCacheReadOnlyViewReusesSnapshotAndKeepsLoadIsolated(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "tenant-a", sampleMutations(), CommitOptions{}); err != nil {
		t.Fatalf("commit: %v", err)
	}
	cache := NewReaderCache(store, time.Minute)
	var first *graph.Graph
	if err := cache.WithReadOnlyGraphAtLeast(ctx, "tenant-a", 1, func(g *graph.Graph, _ Manifest) error {
		first = g
		return nil
	}); err != nil {
		t.Fatalf("first view: %v", err)
	}
	if err := cache.WithReadOnlyGraphAtLeast(ctx, "tenant-a", 1, func(g *graph.Graph, _ Manifest) error {
		if g != first {
			t.Fatal("hot read-only view cloned the cached graph")
		}
		return nil
	}); err != nil {
		t.Fatalf("second view: %v", err)
	}
	owned, _, err := cache.LoadAtLeast(ctx, "tenant-a", 1)
	if err != nil {
		t.Fatalf("owned load: %v", err)
	}
	if owned == first {
		t.Fatal("public Load returned the shared cache snapshot")
	}
	owned.Entities.Delete("person:alice")
	if err := cache.WithReadOnlyGraphAtLeast(ctx, "tenant-a", 1, func(g *graph.Graph, _ Manifest) error {
		if _, ok := g.GetEntity("person:alice"); !ok {
			t.Fatal("mutation of public Load result reached cache snapshot")
		}
		return nil
	}); err != nil {
		t.Fatalf("view after owned mutation: %v", err)
	}
}

func TestReaderCacheCachedReadOnlyGraphMissDoesNotLoad(t *testing.T) {
	ctx := context.Background()
	objects := newCountingReadStore(NewMemoryStore())
	store := NewTenantStore(objects, "test")
	cache := NewReaderCache(store, time.Minute)

	called := false
	used, err := cache.WithCachedReadOnlyGraph(ctx, "tenant-a", 1, func(*graph.Graph, Manifest) error {
		called = true
		return nil
	})
	if err != nil {
		t.Fatalf("cold cached view: %v", err)
	}
	if used || called {
		t.Fatalf("cold cached view used=%v callback=%v, want miss without callback", used, called)
	}
	if reads := objects.CountContains(""); reads != 0 {
		t.Fatalf("cold cached view performed %d object reads, want none", reads)
	}

	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if _, _, err := cache.Load(ctx, "tenant-a"); err != nil {
		t.Fatalf("warm cache: %v", err)
	}
	store.readViews = nil // Exercise the gap before reader publication.
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("advance manifest: %v", err)
	}
	objects.Reset()
	used, err = cache.WithCachedReadOnlyGraph(ctx, "tenant-a", 2, func(*graph.Graph, Manifest) error {
		t.Fatal("stale cached view invoked callback")
		return nil
	})
	if err != nil {
		t.Fatalf("stale cached view: %v", err)
	}
	if used {
		t.Fatal("stale cached view reported a hit")
	}
	if reads := objects.CountContains(""); reads != 0 {
		t.Fatalf("stale cached view performed %d object reads, want none", reads)
	}
}

func TestReaderCacheReusesExactWriteCacheForCatchupAndKeepsPublicResultsIsolated(t *testing.T) {
	ctx := context.Background()
	objects, store, cache, _ := newReaderCacheWriteReuseFixture(t)
	observer := &testCacheObserver{}
	cache.Observer = observer
	objects.Reset()

	loaded, manifest, err := cache.LoadAtLeast(ctx, "tenant-a", 2)
	if err != nil {
		t.Fatalf("load v2: %v", err)
	}
	if manifest.Version != 2 || loaded.Version != 2 {
		t.Fatalf("loaded graph/manifest = %d/%d, want 2/2", loaded.Version, manifest.Version)
	}
	if _, ok := loaded.GetEntity("host:b"); !ok {
		t.Fatal("loaded v2 graph is missing host:b")
	}
	if got := objects.CountContains("/commits/") + objects.CountContains("/snapshots/"); got != 0 {
		t.Fatalf("exact write-cache catch-up read %d commit/snapshot objects, want none", got)
	}
	if got := objects.CountContains("manifest.parquet"); got == 0 {
		t.Fatal("exact write-cache catch-up skipped the authoritative manifest read")
	}
	loaded.Entities.Delete("host:b")
	assertReaderCacheEntityPresent(t, ctx, cache, store, "host:b", 2)

	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:c", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("commit v3: %v", err)
	}
	objects.Reset()
	refreshed, manifest, err := cache.Refresh(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("refresh v3: %v", err)
	}
	if manifest.Version != 3 || refreshed.Version != 3 {
		t.Fatalf("refreshed graph/manifest = %d/%d, want 3/3", refreshed.Version, manifest.Version)
	}
	if _, ok := refreshed.GetEntity("host:c"); !ok {
		t.Fatal("refreshed v3 graph is missing host:c")
	}
	if got := objects.CountContains("/commits/") + objects.CountContains("/snapshots/"); got != 0 {
		t.Fatalf("exact write-cache refresh read %d commit/snapshot objects, want none", got)
	}
	if got := objects.CountContains("manifest.parquet"); got == 0 {
		t.Fatal("exact write-cache refresh skipped the authoritative manifest read")
	}
	refreshed.Entities.Delete("host:c")
	assertReaderCacheEntityPresent(t, ctx, cache, store, "host:c", 3)
}

func TestReaderCacheColdAndRefreshUseOneManifest(t *testing.T) {
	ctx := context.Background()
	objects := newCountingReadStore(NewMemoryStore())
	writer := NewTenantStore(objects, "test")
	defer writer.ShutdownTasks(ctx)
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	reader := NewTenantStoreWithOptions(objects, "test", TenantStoreOptions{ReadOnly: true})
	reader.s3IndexOptimizations = true
	cache := NewReaderCache(reader, time.Minute)
	defer cache.Close()
	for _, op := range []string{"miss", "refresh"} {
		cache.Invalidate("tenant-a")
		objects.Reset()
		load := cache.Load
		if op == "refresh" {
			load = cache.Refresh
		}
		g, m, err := load(ctx, "tenant-a")
		if err != nil || m.Version != 1 || g == nil || !g.Entities.Has("host:a") {
			t.Fatalf("%s: version %d, %v", op, m.Version, err)
		}
		if n := objects.CountContains(reader.manifestKey("tenant-a")); n != 1 {
			t.Errorf("%s fetched the manifest %d times", op, n)
		}
	}
}

func TestWriteReusesExactReaderGraphAndPreservesOldView(t *testing.T) {
	for _, expected := range []bool{false, true} {
		t.Run("expected-version-"+strconv.FormatBool(expected), func(t *testing.T) {
			ctx := context.Background()
			objects := newCountingReadStore(NewMemoryStore())
			store := NewTenantStore(objects, "test")
			cache := NewReaderCache(store, time.Minute)
			if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host", Fields: graph.Fields{"revision": 1}}}}, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			cache.mu.RLock()
			old := cache.entries["tenant-a"].graph
			cache.mu.RUnlock()
			cache.expirePublishedView("tenant-a")
			store.deleteWriteCache("tenant-a")
			objects.Reset()
			opts := CommitOptions{}
			version := int64(1)
			if expected {
				opts.ExpectedVersion = &version
			}
			result, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host", Fields: graph.Fields{"revision": 2}}, {ID: "host:b", Kind: "host"}}}, opts)
			if err != nil || result.Version != 2 {
				t.Fatalf("commit result: %#v, %v", result, err)
			}
			if reads := objects.CountContains("/commits/") + objects.CountContains("/snapshots/"); reads != 0 {
				t.Fatalf("resident reader graph required %d commit/snapshot reads", reads)
			}
			if reads := objects.CountContains("manifest.parquet"); reads == 0 {
				t.Fatal("reader graph was reused without checking the authoritative manifest")
			}
			if entity, ok := old.GetEntity("host:a"); !ok || entity.Fields["revision"] != float64(1) || old.Version != 1 {
				t.Fatalf("write modified the old reader view: %#v, version=%d", entity, old.Version)
			}
			if _, ok := old.GetEntity("host:b"); ok {
				t.Fatal("new entity leaked into the old reader view")
			}
			assertReaderCacheEntityPresent(t, ctx, cache, store, "host:b", 2)
		})
	}
}

func TestWriteRejectsReaderGraphFromPreviousManifest(t *testing.T) {
	ctx := context.Background()
	objects, store, cache, _ := newReaderCacheWriteReuseFixture(t)
	store.readViews = []*ReaderCache{cache}
	store.deleteWriteCache("tenant-a")
	objects.Reset()
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:c", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if reads := objects.CountContains("/commits/") + objects.CountContains("/snapshots/"); reads == 0 {
		t.Fatal("writer reused a reader graph from an older manifest")
	}
	assertReaderCacheEntityPresent(t, ctx, cache, store, "host:b", 3)
	assertReaderCacheEntityPresent(t, ctx, cache, store, "host:c", 3)
}

func TestReaderCacheWriteCacheReuseRequiresExactManifest(t *testing.T) {
	for _, tc := range []struct {
		name string
		prep func(context.Context, *TenantStore, loadedGraph) error
	}{
		{
			name: "old-version",
			prep: func(_ context.Context, store *TenantStore, old loadedGraph) error {
				store.deleteWriteCache("tenant-a")
				store.setWriteCache("tenant-a", old)
				return nil
			},
		},
		{
			name: "etag-mismatch",
			prep: func(ctx context.Context, store *TenantStore, _ loadedGraph) error {
				manifest, meta, err := store.getManifest(ctx, "tenant-a")
				if err != nil {
					return err
				}
				manifest.UpdatedAt = manifest.UpdatedAt.Add(time.Second)
				_, err = store.putManifestMeta(ctx, "tenant-a", manifest, meta)
				return err
			},
		},
		{
			name: "missing-write-cache",
			prep: func(_ context.Context, store *TenantStore, _ loadedGraph) error {
				store.deleteWriteCache("tenant-a")
				return nil
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			objects, store, cache, old := newReaderCacheWriteReuseFixture(t)
			if err := tc.prep(ctx, store, old); err != nil {
				t.Fatalf("prepare %s: %v", tc.name, err)
			}
			observer := &testCacheObserver{}
			cache.Observer = observer
			objects.Reset()
			loaded, manifest, err := cache.LoadAtLeast(ctx, "tenant-a", 2)
			if err != nil {
				t.Fatalf("load after %s: %v", tc.name, err)
			}
			if manifest.Version != 2 || loaded.Version != 2 {
				t.Fatalf("loaded graph/manifest = %d/%d, want 2/2", loaded.Version, manifest.Version)
			}
			if _, ok := loaded.GetEntity("host:b"); !ok {
				t.Fatalf("fallback after %s lost host:b", tc.name)
			}
			if got := objects.CountContains("/commits/") + objects.CountContains("/snapshots/"); got == 0 {
				t.Fatalf("%s bypassed persistent validation reads", tc.name)
			}
			if got := objects.CountContains("manifest.parquet"); got == 0 {
				t.Fatalf("%s skipped the authoritative manifest read", tc.name)
			}
			if observer.cache["tenant-a\x00incremental"] != 1 || observer.cache["tenant-a\x00committed_graph_reuse"] != 0 {
				t.Fatalf("cache events after %s = %#v, want incremental replay when write cache cannot be reused", tc.name, observer.cache)
			}
			if reads := objects.CountContains("/snapshots/"); reads != 0 {
				t.Fatalf("fallback after %s read %d snapshot objects, want incremental replay only", tc.name, reads)
			}
		})
	}
}

func newReaderCacheWriteReuseFixture(t *testing.T) (*countingReadStore, *TenantStore, *ReaderCache, loadedGraph) {
	t.Helper()
	ctx := context.Background()
	objects := newCountingReadStore(NewMemoryStore())
	store := NewTenantStore(objects, "test")
	cache := NewReaderCache(store, time.Minute)
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("commit v1: %v", err)
	}
	if _, _, err := cache.LoadAtLeast(ctx, "tenant-a", 1); err != nil {
		t.Fatalf("warm v1 cache: %v", err)
	}
	old, ok := store.getWriteCache("tenant-a")
	if !ok || old.Manifest.Version != 1 {
		t.Fatalf("v1 write cache = %#v, want version 1", old)
	}
	// Hold reader publication to exercise catch-up from the durable manifest.
	store.readViews = nil
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("commit v2: %v", err)
	}
	return objects, store, cache, old
}

func assertReaderCacheEntityPresent(t *testing.T, ctx context.Context, cache *ReaderCache, store *TenantStore, entityID string, minVersion int64) {
	t.Helper()
	if err := cache.WithReadOnlyGraphAtLeast(ctx, "tenant-a", minVersion, func(g *graph.Graph, _ Manifest) error {
		if _, ok := g.GetEntity(entityID); !ok {
			t.Fatalf("shared reader cache lost %s", entityID)
		}
		return nil
	}); err != nil {
		t.Fatalf("shared reader cache read: %v", err)
	}
	loaded, manifest, err := store.LoadAtLeast(ctx, "tenant-a", minVersion)
	if err != nil {
		t.Fatalf("write cache read: %v", err)
	}
	if manifest.Version < minVersion {
		t.Fatalf("write cache manifest version = %d, want >= %d", manifest.Version, minVersion)
	}
	if _, ok := loaded.GetEntity(entityID); !ok {
		t.Fatalf("write cache graph lost %s", entityID)
	}
}

func BenchmarkReaderCacheHotRead(b *testing.B) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	entities := make([]graph.Entity, 2000)
	for i := range entities {
		entities[i] = graph.Entity{ID: "host:" + strconv.Itoa(i), Kind: "host", Fields: graph.Fields{"region": "ap-southeast-1"}}
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: entities}, CommitOptions{}); err != nil {
		b.Fatalf("commit: %v", err)
	}
	cache := NewReaderCache(store, time.Hour)
	if _, _, err := cache.Load(ctx, "tenant-a"); err != nil {
		b.Fatalf("warm cache: %v", err)
	}
	b.Run("isolated-load", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, err := cache.Load(ctx, "tenant-a"); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("read-only-view", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if err := cache.WithReadOnlyGraphAtLeast(ctx, "tenant-a", 0, func(*graph.Graph, Manifest) error { return nil }); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestLocalDirectAndWALPublishReadViewWithoutHTTPCallbacks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	files := NewMemoryStore()
	store := NewTenantStore(files, "test")
	cache := NewReaderCache(store, time.Hour)
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "direct", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	var before *graph.Graph
	used, err := cache.WithCachedReadOnlyGraph(ctx, "tenant-a", 1, func(g *graph.Graph, _ Manifest) error { before = g; return nil })
	if err != nil || !used {
		t.Fatalf("direct view: %v, %v", used, err)
	}
	service, err := OpenIngestService(store, testIngestServiceConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, service)
	accepted, err := service.Accept(ctx, "tenant-a", ingestEntityRequest("wal-view", "wal"))
	if err != nil {
		t.Fatal(err)
	}
	result, err := service.Wait(ctx, accepted)
	if err != nil {
		t.Fatal(err)
	}
	used, err = cache.WithCachedReadOnlyGraph(ctx, "tenant-a", result.Version, func(g *graph.Graph, manifest Manifest) error {
		if _, ok := g.GetEntity("wal"); !ok {
			t.Fatal("published WAL entity missing")
		}
		if manifest.Version != result.Version {
			t.Fatalf("view version=%d, commit=%d", manifest.Version, result.Version)
		}
		return nil
	})
	if err != nil || !used {
		t.Fatalf("WAL view: %v, %v", used, err)
	}
	if _, ok := before.GetEntity("wal"); ok {
		t.Fatal("publication mutated the prior read view")
	}
}

func TestLocalWriterLeaseUpdateRevalidatesReadView(t *testing.T) {
	ctx := context.Background()
	files := NewMemoryStore()
	store := NewTenantStore(files, "test")
	cache := NewReaderCache(store, time.Hour)
	if _, err := store.Commit(ctx, "tenant-a", sampleMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	var before *graph.Graph
	if err := cache.WithReadOnlyGraphAtLeast(ctx, "tenant-a", 1, func(g *graph.Graph, _ Manifest) error {
		before = g
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	lease, meta, err := store.getWriterLease(ctx, "tenant-a", store.writerLeaseKey("tenant-a"))
	if err != nil {
		t.Fatal(err)
	}
	lease.UpdatedAt = lease.UpdatedAt.Add(time.Second)
	if _, err := store.putLease(ctx, store.writerLeaseKey("tenant-a"), lease, meta); err != nil {
		t.Fatal(err)
	}
	if err := cache.WithReadOnlyGraphAtLeast(ctx, "tenant-a", 1, func(g *graph.Graph, _ Manifest) error {
		if g != before {
			t.Fatal("lease update reloaded the unchanged graph")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "new", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := cache.WithReadOnlyGraphAtLeast(ctx, "tenant-a", 2, func(g *graph.Graph, manifest Manifest) error {
		if g == before || manifest.Version != 2 {
			t.Fatal("lease retention masked a subsequent publication")
		}
		if _, ok := g.GetEntity("new"); !ok {
			t.Fatal("new publication missing")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestReadViewSurvivesColdTenantPublications(t *testing.T) {
	ctx := t.Context()
	objects := newCountingReadStore(NewMemoryStore())
	store := NewTenantStore(objects, "test")
	defer store.StopBackground()
	store.s3IndexOptimizations = true
	cache := NewReaderCache(store, time.Minute)
	defer cache.Close()
	cache.ConfigureCapacity(1, 1<<20)
	commit := func(tenant, id string) {
		t.Helper()
		if _, err := store.Commit(ctx, tenant, graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: id, Kind: "host"}},
		}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	commit("tenant-a", "host:a")
	assertReaderCacheEntityPresent(t, ctx, cache, store, "host:a", 1)
	commit("tenant-b", "host:b")
	commit("tenant-c", "host:c")
	objects.Reset()
	if _, manifest, err := cache.LoadAtLeast(ctx, "tenant-a", 1); err != nil || manifest.Version != 1 {
		t.Fatalf("read active tenant: v%d, %v", manifest.Version, err)
	}
	if reads := objects.CountContains(store.manifestKey("tenant-a")); reads != 0 {
		t.Fatalf("unrelated writes forced %d manifest reads for the active tenant", reads)
	}

	commit("tenant-a", "host:new")
	assertReaderCacheEntityPresent(t, ctx, cache, store, "host:new", 2)
	g, m, err := cache.LoadAtLeast(ctx, "tenant-b", 1)
	if err != nil || m.Version != 1 {
		t.Fatalf("admit tenant-b on demand: v%d, %v", m.Version, err)
	}
	if _, ok := g.GetEntity("host:b"); !ok {
		t.Fatal("lost another tenant's committed data")
	}
	if _, ok := cache.CachedVersion("tenant-a"); ok {
		t.Fatal("foreground read did not evict the old entry at capacity")
	}
	if !cache.PublishFromWriteCache("tenant-a") {
		t.Fatal("explicit publication must still be admitted")
	}
	assertReaderCacheEntityPresent(t, ctx, cache, store, "host:new", 2)
}
