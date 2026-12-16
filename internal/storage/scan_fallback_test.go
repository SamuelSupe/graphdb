package storage

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

var benchmarkFallbackEntities []graph.Entity

func TestReadViewEntityPagesPreserveOrderingAndOwnership(t *testing.T) {
	ctx := context.Background()
	g := graph.New()
	g.Version = 7
	for i := range 700 {
		id := fmt.Sprintf("host:%04d", i)
		g.Entities.Set(id, graph.Entity{ID: id, Kind: []string{"host", "service"}[i%2],
			Fields: graph.Fields{"name": id}, Source: "agent",
			Sources: []graph.EntitySource{{Source: "manual"}}})
	}
	manifest := Manifest{TenantID: "tenant-a", Version: 7}
	cache := NewReaderCache(NewTenantStore(NewMemoryStore(), "test"), time.Minute)
	if err := cache.storeEntryLocked("tenant-a", cacheEntry{graph: g, manifest: manifest, bytes: readerCacheEntryBytes(loadedGraph{Graph: g})}); err != nil {
		t.Fatal(err)
	}
	cache.Store.s3IndexOptimizations = true
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, filter := range []EntityScanOptions{{Limit: 17}, {Kind: "service", Source: "manual", Limit: 13}, {Shard: entityShardID("host:0001"), Limit: 3}, {Limit: -1}} {
				for {
					filter.BorrowReadOnly = i%2 == 0
					got, err := cache.ListEntitiesFromReadView(ctx, "tenant-a", g, manifest, filter)
					if err != nil {
						t.Error(err)
						return
					}
					want, err := ListEntitiesFromGraph(ctx, "tenant-a", g, manifest, filter)
					if err != nil {
						t.Error(err)
						return
					}
					assertEntityPageEqual(t, got.Entities, got.NextCursor, want.Entities, want.NextCursor)
					if !filter.BorrowReadOnly && len(got.Entities) > 0 {
						got.Entities[0].Fields["name"] = "changed by caller"
						if g.Entities.At(got.Entities[0].ID).Fields["name"] == "changed by caller" {
							t.Error("result mutated read view")
						}
					}
					if got.NextCursor == "" {
						break
					}
					filter.Cursor = got.NextCursor
				}
			}
		}()
	}
	wg.Wait()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := cache.ListEntitiesFromReadView(canceled, "tenant-a", g, manifest, EntityScanOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled scan: %v", err)
	}
	if _, err := cache.ListEntitiesFromReadView(ctx, "tenant-a", g, manifest, EntityScanOptions{Limit: 17, BorrowReadOnly: true, MinVersion: 8}); err == nil {
		t.Fatal("served a borrowed page below the minimum version")
	}
	// A restored view can have the same version and different entity IDs.
	restored := graph.New()
	restored.Version = 7
	restored.Entities.Set("host:restored", graph.Entity{ID: "host:restored", Kind: "host"})
	cache.Invalidate("tenant-a")
	if err := cache.storeEntryLocked("tenant-a", cacheEntry{graph: restored, manifest: manifest, bytes: readerCacheEntryBytes(loadedGraph{Graph: restored})}); err != nil {
		t.Fatal(err)
	}
	got, err := cache.ListEntitiesFromReadView(ctx, "tenant-a", restored, manifest, EntityScanOptions{BorrowReadOnly: true, Limit: 17})
	if err != nil || len(got.Entities) != 1 || got.Entities[0].ID != "host:restored" {
		t.Fatalf("restored page: %+v, %v", got, err)
	}
	cache.Invalidate("tenant-a")
	if cache.bytes != 0 {
		t.Fatalf("eviction retained %d bytes", cache.bytes)
	}
	// With no space for ordering, pagination still uses the bounded fallback.
	cache.ConfigureCapacity(1, 1)
	if err := cache.storeEntryLocked("tenant-a", cacheEntry{graph: g, manifest: manifest, bytes: 1}); err != nil {
		t.Fatal(err)
	}
	got, err = cache.ListEntitiesFromReadView(ctx, "tenant-a", g, manifest, EntityScanOptions{Limit: 17, BorrowReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	want, err := ListEntitiesFromGraph(ctx, "tenant-a", g, manifest, EntityScanOptions{Limit: 17})
	if err != nil {
		t.Fatal(err)
	}
	assertEntityPageEqual(t, got.Entities, got.NextCursor, want.Entities, want.NextCursor)
	if cache.bytes > cache.MaxBytes {
		t.Fatal("scan exceeded cache budget")
	}
}

func TestFallbackEntityPageMatchesFullSort(t *testing.T) {
	entities := graph.NewShardedMap[graph.Entity]()

	for i := 0; i < 500; i++ {
		id := fmt.Sprintf("host:%04d", i)
		entities.Set(id, graph.Entity{ID: id, Kind: []string{"host", "service"}[i%2], Source: []string{"agent", "manual"}[i%2]})
	}
	options := EntityScanOptions{Kind: "host", Source: "agent", Limit: 17}
	first, firstCursor := referenceEntityPage(entities, 7, options, scanCursor{})
	actual, actualCursor, err := pageEntityMap(context.Background(), entities, 7, options, scanCursor{})
	if err != nil {
		t.Fatalf("pageEntityMap: %v", err)
	}
	assertEntityPageEqual(t, actual, actualCursor, first, firstCursor)

	after, err := parseScanCursor(firstCursor, 7, entityScanQueryHash(options))
	if err != nil {
		t.Fatalf("parse cursor: %v", err)
	}
	want, wantCursor := referenceEntityPage(entities, 7, options, after)
	actual, actualCursor, err = pageEntityMap(context.Background(), entities, 7, options, after)
	if err != nil {
		t.Fatalf("pageEntityMap after: %v", err)
	}
	assertEntityPageEqual(t, actual, actualCursor, want, wantCursor)
}

func TestFallbackEdgePageMatchesFullSort(t *testing.T) {
	edges := graph.NewShardedMap[graph.Edge]()

	for i := 0; i < 500; i++ {
		id := fmt.Sprintf("edge:%04d", i)
		edges.Set(id, graph.Edge{
			ID: id, Type: []string{"depends_on", "runs_on"}[i%2],
			From: fmt.Sprintf("service:%03d", i%73), To: fmt.Sprintf("host:%03d", i),
			Source: []string{"agent", "manual"}[i%2],
		})
	}
	options := EdgeScanOptions{Type: "depends_on", Source: "agent", Limit: 19}
	want, wantCursor := referenceEdgePage(edges, 11, options, scanCursor{})
	actual, actualCursor, err := pageEdgeMap(context.Background(), edges, 11, options, scanCursor{})
	if err != nil {
		t.Fatalf("pageEdgeMap: %v", err)
	}
	if actualCursor != wantCursor || len(actual) != len(want) {
		t.Fatalf("edge page len/cursor = %d/%q, want %d/%q", len(actual), actualCursor, len(want), wantCursor)
	}
	for i := range want {
		if actual[i].ID != want[i].ID {
			t.Fatalf("edge[%d] = %q, want %q", i, actual[i].ID, want[i].ID)
		}
	}
}

func TestFallbackScanStopsAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := pageEntityMap(ctx, graph.ShardedMapFrom[graph.Entity](map[string]graph.Entity{
		"host:a": {ID: "host:a", Kind: "host"},
	}), 1, EntityScanOptions{}, scanCursor{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("pageEntityMap err = %v, want context.Canceled", err)
	}
}

func BenchmarkFallbackEntityPage10K(b *testing.B) {
	entities := graph.NewShardedMap[graph.Entity]()

	for i := 0; i < 10_000; i++ {
		id := fmt.Sprintf("host:%05d", i)
		entities.Set(id, graph.Entity{ID: id, Kind: "host", Source: "agent"})
	}
	options := EntityScanOptions{Kind: "host", Limit: 100}

	b.Run("cached-read-view", func(b *testing.B) {
		g := graph.New()
		g.Version = 1
		g.Entities = entities
		manifest := Manifest{TenantID: "tenant-a", Version: 1}
		cache := NewReaderCache(NewTenantStore(NewMemoryStore(), "test"), time.Minute)
		if err := cache.storeEntryLocked("tenant-a", cacheEntry{graph: g, manifest: manifest}); err != nil {
			b.Fatal(err)
		}
		if _, err := cache.ListEntitiesFromReadView(context.Background(), "tenant-a", g, manifest, options); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			page, err := cache.ListEntitiesFromReadView(context.Background(), "tenant-a", g, manifest, options)
			if err != nil || len(page.Entities) != 100 {
				b.Fatalf("page: %d entities, %v", len(page.Entities), err)
			}
			benchmarkFallbackEntities = page.Entities
		}
	})

	b.Run("full-sort", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			benchmarkFallbackEntities, _ = referenceEntityPage(entities, 1, options, scanCursor{})
		}
	})
	b.Run("bounded-heap", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			benchmarkFallbackEntities, _, _ = pageEntityMap(context.Background(), entities, 1, options, scanCursor{})
		}
	})
}

func referenceEntityPage(entities *graph.ShardedMap[graph.Entity],
	version int64, options EntityScanOptions, cursor scanCursor) ([]graph.Entity, string) {
	items := make([]graph.Entity, 0, entities.Len())
	for _, entity := range entities.All() {
		items = append(items, entity)
	}
	sort.Slice(items, func(i, j int) bool {
		return scanKey(entityShardID(items[i].ID), items[i].ID) < scanKey(entityShardID(items[j].ID), items[j].ID)
	})
	return pageEntities(items, version, options, cursor)
}

func referenceEdgePage(edges *graph.ShardedMap[graph.Edge],
	version int64, options EdgeScanOptions, cursor scanCursor) ([]graph.Edge, string) {
	items := make([]graph.Edge, 0, edges.Len())
	for _, edge := range edges.All() {
		items = append(items, edge)
	}
	sort.Slice(items, func(i, j int) bool {
		left := scanKey(items[i].Type+"\x00"+edgeShardID(items[i].From), items[i].ID)
		right := scanKey(items[j].Type+"\x00"+edgeShardID(items[j].From), items[j].ID)
		return left < right
	})
	return pageEdges(items, version, options, cursor)
}

func assertEntityPageEqual(t *testing.T, actual []graph.Entity, actualCursor string, want []graph.Entity, wantCursor string) {
	t.Helper()
	if actualCursor != wantCursor || len(actual) != len(want) {
		t.Fatalf("entity page len/cursor = %d/%q, want %d/%q", len(actual), actualCursor, len(want), wantCursor)
	}
	for i := range want {
		if actual[i].ID != want[i].ID {
			t.Fatalf("entity[%d] = %q, want %q", i, actual[i].ID, want[i].ID)
		}
	}
}

func TestEntityScanResumesInsideIDContainingSeparator(t *testing.T) {
	ctx := context.Background()
	g := graph.New()
	g.Version = 3
	shard := entityShardID("a\x00first")
	var ids []string
	for i := 0; i < 10000 && len(ids) < 3; i++ {
		id := fmt.Sprintf("a\x00%05d", i)
		if entityShardID(id) == shard {
			ids = append(ids, id)
			g.Entities.Set(id, graph.Entity{ID: id, Kind: "item"})
		}
	}
	if len(ids) != 3 {
		t.Fatal("fixture needs three IDs in the same shard")
	}
	cache := NewReaderCache(NewTenantStore(NewMemoryStore(), "test"), time.Minute)
	manifest := Manifest{TenantID: "tenant-a", Version: g.Version}
	if err := cache.storeEntryLocked("tenant-a", cacheEntry{graph: g, manifest: manifest, bytes: readerCacheEntryBytes(loadedGraph{Graph: g})}); err != nil {
		t.Fatal(err)
	}
	for _, list := range []func(context.Context, string, *graph.Graph, Manifest, EntityScanOptions) (EntityScanResult, error){ListEntitiesFromGraph, cache.ListEntitiesFromReadView} {
		options := EntityScanOptions{Limit: 1}
		for i, want := range ids {
			page, err := list(ctx, "tenant-a", g, manifest, options)
			if err != nil || len(page.Entities) != 1 || page.Entities[0].ID != want || (page.NextCursor == "") != (i == len(ids)-1) {
				t.Errorf("page %d got %+v err=%v want %q", i, page, err, want)
				break
			}
			options.Cursor = page.NextCursor
		}
	}
}

func TestGraphScansRequireMatchingManifestVersion(t *testing.T) {
	g := graph.New()
	g.Version = 2
	m := Manifest{Version: 3, TenantID: "tenant-a"}
	if _, err := ListEntitiesFromGraph(context.Background(), "tenant-a", g, m, EntityScanOptions{MinVersion: 3}); err == nil {
		t.Error("entity scan advertised a newer version than the data")
	}
	if _, err := ListEdgesFromGraph(context.Background(), "tenant-a", g, m, EdgeScanOptions{MinVersion: 3}); err == nil {
		t.Error("edge scan advertised a newer version than the data")
	}
}

func TestEdgePagesUseTheSameGroupOrderAsTheirCursor(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	defer store.StopBackground()
	// The second relation begins with the complete first group, followed
	// by a byte smaller than the leading "e" of a canonical edge ID.
	first := "uses"
	second := first + "\x00" + edgeShardID("a") + "\x00!"
	m := graph.Mutations{UpsertEntities: []graph.Entity{{ID: "a", Kind: "node"}, {ID: "b", Kind: "node"}},
		UpsertRelationTypes: []graph.RelationType{{Name: first, FromKind: "node", ToKind: "node"}, {Name: second, FromKind: "node", ToKind: "node"}},
		UpsertEdges:         []graph.Edge{{Type: first, From: "a", To: "b"}, {Type: second, From: "a", To: "b"}}}
	if _, err := store.Commit(ctx, "tenant-a", m, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	g, manifest, err := store.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := store.RebuildIndexes(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	for name, list := range map[string]func(EdgeScanOptions) (EdgeScanResult, error){
		"graph": func(o EdgeScanOptions) (EdgeScanResult, error) {
			return ListEdgesFromGraph(ctx, "tenant-a", g, manifest, o)
		},
		"catalog": func(o EdgeScanOptions) (EdgeScanResult, error) {
			return store.ListEdgesFromCatalog(ctx, "tenant-a", catalog, o)
		},
		"store": func(o EdgeScanOptions) (EdgeScanResult, error) { return store.ListEdges(ctx, "tenant-a", o) },
	} {
		t.Run(name, func(t *testing.T) {
			options := EdgeScanOptions{Limit: 1}
			for i, want := range []string{first, second} {
				page, err := list(options)
				if err != nil || len(page.Edges) != 1 || page.Edges[0].Type != want || (page.NextCursor != "") != (i == 0) {
					t.Fatalf("page %d got %+v, %v want %q", i, page, err, want)
				}
				options.Cursor = page.NextCursor
			}
		})
	}
}

func TestScansRejectRepeatedCatalogShards(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	defer store.StopBackground()
	if _, err := store.Commit(ctx, "tenant-a", indexMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	catalog, err := store.RebuildIndexes(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	dup := catalog
	dup.contentHash = ""
	dup.EntityPages = append([]EntityPageSpec{catalog.EntityPages[0]}, catalog.EntityPages...)
	if page, err := store.ListEntitiesFromCatalog(ctx, "tenant-a", dup, EntityScanOptions{Limit: 100}); err == nil {
		t.Errorf("repeated entity shard returned %d rows", len(page.Entities))
	}
	dup = catalog
	dup.contentHash = ""
	dup.EdgeShards = append([]EdgeShard{catalog.EdgeShards[0]}, catalog.EdgeShards...)
	if page, err := store.ListEdgesFromCatalog(ctx, "tenant-a", dup, EdgeScanOptions{Limit: 100}); err == nil {
		t.Errorf("repeated edge shard returned %d rows", len(page.Edges))
	}
}
