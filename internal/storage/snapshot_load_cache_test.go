package storage

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
)

func snapshotCacheFixture(t testing.TB) (*TenantStore, *trackedSnapshotReadStore, ShardedSnapshotCatalog) {
	t.Helper()
	ctx := context.Background()
	base := NewMemoryStore()
	writer := NewTenantStore(base, "test")
	if _, err := writer.Commit(ctx, "tenant-a", indexMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Compact(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	catalog, _, err := writer.CurrentShardedSnapshotCatalog(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if len(catalog.EntityPages) == 0 || len(catalog.EdgeShards) == 0 {
		t.Fatal("fixture needs both page types")
	}
	reads := &trackedSnapshotReadStore{ObjectStore: base}
	return NewTenantStore(reads, "test"), reads, catalog
}

func TestSnapshotDecodedLoadsCoalesceAndDoNotShareMutableResults(t *testing.T) {
	store, reads, catalog := snapshotCacheFixture(t)
	reads.delay = 10 * time.Millisecond
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			pages, shards, _, err := store.loadSnapshotParts(context.Background(), "tenant-a", catalog)
			if err != nil {
				t.Error(err)
				return
			}
			// Each result must be private, including nested maps. The race test
			// also checks independence from other waiters and cache residents.
			for p := range pages {
				for e := range pages[p].Entities {
					pages[p].Entities[e].Fields = graph.Fields{"caller": i}
				}
			}
			for s := range shards {
				for e := range shards[s].Edges {
					if shards[s].Edges[e].Fields == nil {
						shards[s].Edges[e].Fields = graph.Fields{}
					}
					shards[s].Edges[e].Fields["caller"] = i
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	want := len(catalog.EntityPages) + len(catalog.EdgeShards)
	if reads.SnapshotReads() != want {
		t.Fatalf("snapshot reads=%d want=%d", reads.SnapshotReads(), want)
	}
	reads.Reset()
	pages, shards, stats, err := store.loadSnapshotParts(context.Background(), "tenant-a", catalog)
	if err != nil || stats.cacheHits != want || reads.SnapshotReads() != 0 {
		t.Fatalf("warm stats=%#v err=%v reads=%d", stats, err, reads.SnapshotReads())
	}
	for _, page := range pages {
		for _, entity := range page.Entities {
			if _, ok := entity.Fields["caller"]; ok {
				t.Fatal("entity cache mutated")
			}
		}
	}
	for _, shard := range shards {
		for _, edge := range shard.Edges {
			if _, ok := edge.Fields["caller"]; ok {
				t.Fatal("edge cache mutated")
			}
		}
	}
}

func TestSnapshotEdgeCacheSharesBudgetAndIntegrityChecksBypassIt(t *testing.T) {
	store, _, catalog := snapshotCacheFixture(t)
	ctx := context.Background()
	spec := catalog.EdgeShards[0]
	if _, _, err := store.loadSnapshotEdgeShardMeasured(ctx, "tenant-a", catalog.Version, spec, snapshotReadSource{allowCache: true}); err != nil {
		t.Fatal(err)
	}
	key := snapshotEdgeCacheKey("tenant-a", catalog.Version, spec)
	if _, ok := store.borrowedSnapshotEdgeShard(key); !ok {
		t.Fatal("edge not cached")
	}
	for _, changed := range []string{
		snapshotEdgeCacheKey("other", catalog.Version, spec),
		snapshotEdgeCacheKey("tenant-a", catalog.Version+1, spec),
		snapshotEdgeCacheKey("tenant-a", catalog.Version, SnapshotEdgeShardSpec{Key: spec.Key, ContentHash: "changed"}),
	} {
		if _, ok := store.borrowedSnapshotEdgeShard(changed); ok {
			t.Fatal("edge cache identity collision")
		}
	}
	if err := store.Objects.Delete(ctx, spec.Key); err != nil {
		t.Fatal(err)
	}
	if _, err := store.loadSnapshotEdgeShard(ctx, "tenant-a", catalog.Version, spec); !errors.Is(err, ErrNotFound) {
		t.Fatalf("integrity read masked missing shard: %v", err)
	}
	cache := newEntityPageCache(1)
	store.entityPageCache = cache
	cache.put("entity", cachedEntityPage{page: EntityPageData{Entities: []graph.Entity{{ID: "a"}}}})
	store.putSnapshotEdgeShard(key, EdgeShardData{Edges: []graph.Edge{{ID: "e"}}})
	if len(cache.data) != 1 || cache.data[key].edgeShard == nil {
		t.Fatal("edge and entity entries did not share the LRU")
	}
	cache.maxBytes = 1
	store.putSnapshotEdgeShard("oversized", EdgeShardData{Edges: []graph.Edge{{ID: "e"}}})
	if cache.bytes > cache.maxBytes {
		t.Fatal("edge cache exceeded decoded byte limit")
	}
	store.ConfigureIndexObjectCache(IndexObjectCacheConfig{MaxEntries: 0})
	store.putSnapshotEdgeShard(key, EdgeShardData{Edges: []graph.Edge{{ID: "e"}}})
	if _, ok := store.borrowedSnapshotEdgeShard(key); ok {
		t.Fatal("disabled cache retained edges")
	}
}

func TestSnapshotLoadGroupCancellationAndPanicCleanup(t *testing.T) {
	var group snapshotLoadGroup
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		_, err := group.do(context.Background(), "k", func() (snapshotLoadResult, error) {
			close(entered)
			<-release
			return snapshotLoadResult{}, nil
		})
		done <- err
	}()
	<-entered
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if _, err := group.do(ctx, "k", func() (snapshotLoadResult, error) { t.Error("duplicate leader"); return snapshotLoadResult{}, nil }); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiter err=%v", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("waiter canceled the leader: %v", err)
	}
	if _, err := group.do(context.Background(), "panic", func() (snapshotLoadResult, error) { panic("test") }); err == nil {
		t.Fatal("panic not reported")
	}
	if len(group.calls) != 0 {
		t.Fatal("in-flight entries leaked")
	}
}

func TestSnapshotDecodeWaitIsMeasuredSeparately(t *testing.T) {
	store, _, catalog := snapshotCacheFixture(t)
	ConfigureParquetDecodeMaxConcurrent(1)
	t.Cleanup(func() { ConfigureParquetDecodeMaxConcurrent(0) })
	release, err := parquetio.AcquireDecode(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, stats, err := store.loadSnapshotEdgeShardMeasured(ctx, "tenant-a", catalog.Version, catalog.EdgeShards[0], snapshotReadSource{})
	if !errors.Is(err, context.DeadlineExceeded) || stats.decodeWait < 20*time.Millisecond || stats.decodeDuration < stats.decodeWait {
		t.Fatalf("decode stats=%#v err=%v", stats, err)
	}
}

func BenchmarkSnapshotDecodedReuse(b *testing.B) {
	store, _, catalog := snapshotCacheFixture(b)
	for _, warm := range []bool{false, true} {
		name := "cold"
		if warm {
			name = "warm"
		}
		b.Run(name, func(b *testing.B) {
			if _, _, _, err := store.loadSnapshotParts(context.Background(), "tenant-a", catalog); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if !warm {
					store.entityPageCache = newEntityPageCache(2048)
				}
				if _, _, _, err := store.loadSnapshotParts(context.Background(), "tenant-a", catalog); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
