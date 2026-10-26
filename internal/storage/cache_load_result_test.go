package storage

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

type loadResultObserver struct {
	mu       sync.Mutex
	statuses map[string]int
	once     sync.Once
	onFirst  func()
}

func (o *loadResultObserver) RecordReaderCache(_ string, status string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.statuses == nil {
		o.statuses = map[string]int{}
	}
	o.statuses[status]++
}

func (o *loadResultObserver) RecordReaderVisibleVersion(_ string, _ int64) {
	if o.onFirst != nil {
		o.once.Do(o.onFirst)
	}
}

func (o *loadResultObserver) count(status string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.statuses[status]
}

func TestReaderCacheCompletedLoadSurvivesEviction(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "a", sampleMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	cache := NewReaderCache(store, time.Minute)
	observer := &loadResultObserver{onFirst: func() {
		// Deterministically evict between publication and waking the requester.
		cache.mu.Lock()
		cache.deleteEntryLocked("a")
		cache.mu.Unlock()
	}}
	cache.Observer = observer
	recorder := installStorageSpanRecorder(t)
	g, manifest, err := cache.LoadAtLeast(ctx, "a", 1)
	if err != nil || g == nil || manifest.Version != 1 {
		t.Fatalf("load: graph=%v version=%d err=%v", g != nil, manifest.Version, err)
	}
	if got := observer.count("miss"); got != 1 {
		t.Fatalf("cold loads=%d, want exactly one despite eviction", got)
	}
	if cacheHasTenant(cache, "a") {
		t.Fatal("completed result was reinserted as another cache")
	}
	span := requireStorageSpan(t, recorder.Ended(), "graphdb.storage.reader_cache.load_result")
	assertStorageSpanAttribute(t, span, "graphdb.reader_cache.result_reason", "evicted")
	assertStorageSpanAttribute(t, span, "graphdb.reader_cache.result_reused", true)
	prepare := requireStorageSpan(t, recorder.Ended(), "graphdb.storage.reader_cache.prepare_entry")
	if storageSpanInt64(t, prepare, "graphdb.reader_cache.entry_bytes") <= 0 {
		t.Fatal("missing prepared weight")
	}
	// New requests still read a new version; the completed flight is not retained.
	if _, err := store.Commit(ctx, "a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:new", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	_, manifest, err = cache.LoadAtLeast(ctx, "a", 2)
	if err != nil || manifest.Version != 2 {
		t.Fatalf("subsequent load: version=%d err=%v", manifest.Version, err)
	}
}

func TestReaderCacheCompletedLoadSurvivesTTLExpiry(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "a", sampleMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	cache := NewReaderCache(store, time.Nanosecond)
	observer := &loadResultObserver{}
	cache.Observer = observer
	if _, _, err := cache.Load(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if observer.count("miss") != 1 || observer.count("revalidated") != 0 {
		t.Fatal("an expired completion was reloaded or revalidated before delivery")
	}
	if _, _, err := cache.Load(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if observer.count("revalidated") != 1 {
		t.Fatal("a future request bypassed TTL revalidation")
	}
}

func readerResultEntry(version int64) cacheEntry {
	g := graph.New()
	g.Version = version
	g.Entities.Set("host:a", graph.Entity{ID: "host:a", Kind: "host", Fields: graph.Fields{"value": "original"}})
	return cacheEntry{graph: g, manifest: Manifest{TenantID: "a", Version: version}, bytes: minimumWriteCacheBytes, expiresAt: time.Now().Add(time.Minute)}
}

func TestReaderCacheCompletedLoadValidation(t *testing.T) {
	for _, name := range []string{"evicted", "expired", "oversized", "generation_changed", "oversized_invalidated", "version_behind", "zero_version", "no_result", "newer_version", "newer_expired", "canceled"} {
		t.Run(name, func(t *testing.T) {
			cache := NewReaderCache(NewTenantStore(NewMemoryStore(), "test"), time.Minute)
			entry := readerResultEntry(7)
			load := &cacheLoad{done: make(chan struct{})}
			finishTestLoadResult(cache, "a", load, entry, 0, name == "oversized" || name == "oversized_invalidated")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			minVersion, wantVersion, wantOK := int64(7), int64(7), true
			switch name {
			case "expired":
				entry.expiresAt = time.Now().Add(-time.Minute)
				cache.entries["a"] = entry
			case "generation_changed", "oversized_invalidated":
				cache.Invalidate("a")
				wantOK = false
			case "version_behind":
				minVersion, wantOK = 8, false
			case "zero_version":
				load.result = readerResultEntry(0)
				minVersion, wantOK = 1, false
			case "no_result":
				load.hasResult, wantOK = false, false
			case "newer_version":
				cache.entries["a"] = readerResultEntry(8)
				wantVersion = 8
			case "newer_expired":
				entry.manifest.Version = 8
				if name == "newer_expired" {
					entry.expiresAt, wantOK = time.Now().Add(-time.Minute), false
				}
				cache.entries["a"] = entry
			case "canceled":
				cancel()
				wantOK = false
			}
			got, ok, err := cache.completedLoadEntry(ctx, "a", minVersion, load)
			if ok != wantOK || (ok && got.manifest.Version != wantVersion) {
				t.Fatalf("got version=%d usable=%v, want %d/%v", got.manifest.Version, ok, wantVersion, wantOK)
			}
			if (name == "canceled" && !errors.Is(err, context.Canceled)) || (name != "canceled" && err != nil) {
				t.Fatal(err)
			}
		})
	}
}

// Done is evaluated when waitCacheLoad joins the flight, allowing these tests to
// synchronize actual waiters without timing sleeps or production test hooks.
type joinedLoadContext struct {
	context.Context
	joined chan struct{}
	once   sync.Once
}

func (c *joinedLoadContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.joined) })
	return c.Context.Done()
}

func TestReaderCacheCompletedLoadSharedByWaiters(t *testing.T) {
	for _, bypass := range []bool{false, true} {
		name := "evicted"
		if bypass {
			name = "oversized"
		}
		t.Run(name, func(t *testing.T) {
			cache := NewReaderCache(NewTenantStore(NewMemoryStore(), "test"), time.Minute)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			load, acquired, err := cache.beginLoad(ctx, "a", 1)
			if err != nil || !acquired {
				t.Fatal("failed to start shared load")
			}
			entry := readerResultEntry(1)
			type result struct {
				g   *graph.Graph
				err error
			}
			const readers = 8
			results := make(chan result, readers)
			for range readers {
				waitCtx := &joinedLoadContext{Context: ctx, joined: make(chan struct{})}
				go func() {
					g, _, err := cache.LoadAtLeast(waitCtx, "a", 1)
					results <- result{g, err}
				}()
				select {
				case <-waitCtx.joined:
				case <-ctx.Done():
					t.Fatal("waiter did not join")
				}
			}
			finishTestLoadResult(cache, "a", load, entry, 0, bypass)
			for range readers {
				r := <-results
				if r.err != nil || r.g == nil || r.g == entry.graph {
					t.Fatalf("waiter result: %v", r.err)
				}
				entity := r.g.Entities.At("host:a")
				if entity.Fields["value"] != "original" {
					t.Fatal("waiter shares mutable entity")
				}
				entity.Fields["value"] = "changed"
			}
			if len(cache.loading) != 0 || cacheHasTenant(cache, "a") {
				t.Fatal("completed flight retained a second cache")
			}
		})
	}
}

type blockingCacheSizeValue struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (v *blockingCacheSizeValue) MarshalJSON() ([]byte, error) {
	v.once.Do(func() { close(v.started) })
	<-v.release
	return []byte(`"value"`), nil
}

func TestReaderCacheSizingDoesNotBlockOtherTenants(t *testing.T) {
	for _, mode := range []string{"load", "refresh", "publish"} {
		for _, invalidate := range []bool{false, true} {
			name := mode
			if invalidate {
				name += "_invalidated"
			}
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				base := NewMemoryStore()
				writer := NewTenantStore(base, "test")
				if _, err := writer.Commit(ctx, "a", sampleMutations(), CommitOptions{}); err != nil {
					t.Fatal(err)
				}
				manifest, meta, err := writer.getManifest(ctx, "a")
				if err != nil {
					t.Fatal(err)
				}
				reader := NewTenantStore(base, "test")
				value := &blockingCacheSizeValue{started: make(chan struct{}), release: make(chan struct{})}
				release := sync.OnceFunc(func() { close(value.release) })
				defer release()
				g := graph.New()
				g.Version = 1
				g.Entities.Set("host:a", graph.Entity{ID: "host:a", Kind: "host", Fields: graph.Fields{"payload": value}})
				// Deliberately inject an unweighed graph to exercise first-time
				// sizing rather than the writer's already prepared weight.
				reader.writeCache["a"] = loadedGraph{Graph: g, Manifest: manifest, Meta: meta}
				cache := NewReaderCache(reader, time.Minute)
				hot := readerResultEntry(1)
				hot.manifest.TenantID = "hot"
				if err := cache.storeEntryLocked("hot", hot); err != nil {
					t.Fatal(err)
				}
				type outcome struct {
					version   int64
					published bool
					err       error
				}
				done := make(chan outcome, 1)
				go func() {
					if mode == "publish" {
						done <- outcome{published: cache.PublishFromWriteCache("a")}
						return
					}
					var m Manifest
					var err error
					if mode == "refresh" {
						_, m, err = cache.Refresh(ctx, "a")
					} else {
						_, m, err = cache.Load(ctx, "a")
					}
					done <- outcome{version: m.Version, err: err}
				}()
				select {
				case <-value.started:
				case <-ctx.Done():
					t.Fatal("size computation did not start")
				}
				if !cache.mu.TryRLock() {
					t.Fatal("size computation holds the global cache lock")
				}
				cache.mu.RUnlock()
				if mode != "publish" && len(cache.loadSlots) != 1 {
					t.Fatal("size computation escaped load admission")
				}
				if ok, err := cache.WithCachedReadOnlyGraph(ctx, "hot", 1, func(*graph.Graph, Manifest) error { return nil }); err != nil || !ok {
					t.Fatalf("unrelated hot read: ok=%v err=%v", ok, err)
				}
				if invalidate {
					if _, err := writer.Commit(ctx, "a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:new", Kind: "host"}}}, CommitOptions{}); err != nil {
						t.Fatal(err)
					}
					reader.deleteWriteCache("a")
					cache.Invalidate("a")
				}
				release()
				var got outcome
				select {
				case got = <-done:
				case <-ctx.Done():
					t.Fatal("load did not finish")
				}
				if got.err != nil {
					t.Fatal(got.err)
				}
				if mode == "publish" {
					if got.published == invalidate {
						t.Fatalf("published=%v invalidated=%v", got.published, invalidate)
					}
					if invalidate && cacheHasTenant(cache, "a") {
						t.Fatal("invalidated graph was republished")
					}
				} else {
					want := int64(1)
					if invalidate {
						want = 2
					}
					if got.version != want {
						t.Fatalf("version=%d want %d", got.version, want)
					}
				}
			})
		}
	}
}

// Publish a synthetic completed flight without retaining it in the cache.
func finishTestLoadResult(c *ReaderCache, tenant string, load *cacheLoad, entry cacheEntry, generation uint64, bypass bool) {
	c.mu.Lock()
	load.result, load.hasResult, load.generation, load.bypass = entry, true, generation, bypass
	delete(c.loading, tenant)
	close(load.done)
	c.mu.Unlock()
}
