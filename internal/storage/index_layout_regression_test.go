package storage

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/query"
)

func TestPersistedSortPageUsesOnlyCompleteIndexKeys(t *testing.T) {
	ctx := t.Context()
	files := NewMemoryStore()
	writer := NewTenantStoreWithOptions(files, "test", TenantStoreOptions{EntityPagePackMaxBytes: 16 << 10})
	defer writer.ShutdownTasks(ctx)
	fields := map[string]graph.FieldSpec{}
	for _, name := range []string{"region", "rank", "partial"} {
		fields[name] = graph.FieldSpec{Type: "string", Indexed: true}
	}
	entities := make([]graph.Entity, 384)
	for i := range entities {
		rank := fmt.Sprintf("n%03d", (len(entities)-1-i)/3)
		values := graph.Fields{"region": "east", "rank": rank}
		if i != len(entities)-1 {
			values["partial"] = rank
		}
		entities[i] = graph.Entity{ID: fmt.Sprintf("host:%04d", i), Kind: "host", Fields: values}
	}
	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "host", Fields: fields}}, UpsertEntities: entities,
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}

	read := func(order string, optimized bool) (query.Response, int) {
		t.Helper()
		reads := newCountingReadStore(files)
		reader := NewTenantStoreWithOptions(reads, "test", TenantStoreOptions{ReadOnly: true})
		defer reader.ShutdownTasks(ctx)
		reader.s3IndexOptimizations = optimized
		reader.ConfigureIndexObjectCache(IndexObjectCacheConfig{MaxEntries: 256, MaxBytes: 16 << 20})
		catalog, err := reader.GetIndexCatalog(ctx, "tenant-a")
		if err != nil {
			t.Fatal(err)
		}
		lookup := &PersistedIndexLookup{Store: reader, TenantID: "tenant-a", Version: catalog.Version, Catalog: catalog}
		g := graph.New()
		g.Version = catalog.Version
		response, err := query.ExecuteContextWithOptions(ctx, g, query.Request{
			Op: "match", Kind: "host", Where: []query.Filter{{Field: "region", Op: "eq", Value: "east"}},
			Sort: []query.SortSpec{{Field: order}}, Limit: 3,
		}, query.ExecuteOptions{PlannerStats: catalog.PlannerStats(), IndexLookup: lookup, EntityLookup: lookup, BorrowReadOnlyResults: true})
		if err != nil {
			t.Fatal(err)
		}
		return response, reads.CountContains("/entities/pages/")
	}
	for _, field := range []string{"rank", "partial"} {
		want, all := read(field, false)
		got, n := read(field, true)
		if len(got.Results) != 3 || len(want.Results) != 3 || got.NextCursor == "" || got.NextCursor != want.NextCursor || got.Stats.Cost != want.Stats.Cost || got.Stats.Scanned != want.Stats.Scanned {
			t.Fatalf("%s: got %+v, want %+v", field, got, want)
		}
		for i, r := range got.Results {
			if r.Entity.ID != want.Results[i].Entity.ID {
				t.Fatalf("%s: row %d got %s, want %s", field, i, r.Entity.ID, want.Results[i].Entity.ID)
			}
		}
		if n == 0 || (field == "rank" && (n > 4 || n >= all)) || (field == "partial" && n != all) {
			t.Fatalf("%s: loaded %d entity pages, reference %d", field, n, all)
		}
	}
}

func TestPackedFieldMultiValueReadsEachFileOnce(t *testing.T) {
	ctx := context.Background()
	files := NewMemoryStore()
	var err error
	writer := NewTenantStoreWithOptions(files, "test", TenantStoreOptions{WriteIndexFlatLayout: true, WriteIndexIncrementalPacking: true})
	defer writer.ShutdownTasks(ctx)
	_, err = writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes:  []graph.CIType{{Name: "host", Fields: map[string]graph.FieldSpec{"hostname": {Type: "string", Indexed: true}}}},
		UpsertEntities: []graph.Entity{{ID: "host:seed", Kind: "host", Fields: graph.Fields{"hostname": "seed-host"}}},
	}, CommitOptions{})
	if err != nil {
		t.Fatal(err)
	}
	initial, err := writer.RebuildIndexes(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	seedKey := requireFieldIndexSpec(t, initial, "host", "hostname").Objects[0].Key
	var entities []graph.Entity
	var values []any
	var want []string
	for i := 0; i < 10; i++ {
		value, id := fmt.Sprintf("%02d-host", i), fmt.Sprintf("host:%02d", i)
		values = append(values, value)
		want = append(want, id)
		entities = append(entities, graph.Entity{ID: id, Kind: "host", Fields: graph.Fields{"hostname": value}})
	}
	catalog := commitIndexLayoutTest(t, writer, graph.Mutations{UpsertEntities: entities})
	keys := uniqueObjectKeys(requireFieldIndexSpec(t, catalog, "host", "hostname").Objects)
	if len(keys) != 2 || !slices.Contains(keys, seedKey) {
		t.Fatalf("expected one seed file and one incremental pack, got %v", keys)
	}
	pack := keys[0]
	if pack == seedKey {
		pack = keys[1]
	}
	probe := &gcReceiptReadProbe{ObjectStore: files, key: pack}
	seedProbe := &gcReceiptReadProbe{ObjectStore: probe, key: seedKey}
	reader := NewTenantStoreWithOptions(seedProbe, "test", TenantStoreOptions{})
	defer reader.ShutdownTasks(ctx)
	lookup := &PersistedIndexLookup{Store: reader, TenantID: "tenant-a", Version: catalog.Version, Catalog: catalog}
	values = append(values, values[0], "seed-host")
	want = append(want, "host:seed")
	ids, ok, err := lookup.MatchFieldIndex(ctx, "host", "hostname", values)
	if err != nil || !ok || !slices.Equal(ids, want) || probe.opens.Load() != 1 || seedProbe.opens.Load() != 1 {
		t.Fatalf("match ids=%v ok=%v opens=(%d,%d) err=%v", ids, ok, probe.opens.Load(), seedProbe.opens.Load(), err)
	}
	probe.opens.Store(0)
	var visited []string
	ok, err = lookup.VisitFieldIndex(ctx, "host", "hostname", values, "host:05", func(id string) (bool, error) {
		visited = append(visited, id)
		return len(visited) < 2, nil
	})
	if err != nil || !ok || !slices.Equal(visited, want[5:7]) || probe.opens.Load() != 1 {
		t.Fatalf("visit ids=%v ok=%v opens=%d err=%v", visited, ok, probe.opens.Load(), err)
	}
	probe.opens.Store(0)
	_, ok, err = lookup.MatchFieldIndex(ctx, "host", "hostname", append(values, map[string]string{}))
	if err != nil || ok || probe.opens.Load() != 0 {
		t.Fatalf("unsupported value ok=%v opens=%d err=%v", ok, probe.opens.Load(), err)
	}
	for _, n := range []int{1, len(values)} {
		got, ok, err := lookup.BorrowFieldIndex(ctx, "host", "hostname", values[:n])
		if err != nil || !ok || !slices.Equal(got, want[:min(n, len(want))]) {
			t.Fatalf("borrowed %d matches %v ok=%v err=%v", n, got, ok, err)
		}
		owned, ok, err := lookup.MatchFieldIndex(ctx, "host", "hostname", values[:n])
		if err != nil || !ok || !slices.Equal(got, owned) {
			t.Fatalf("owned matches %v ok=%v err=%v", owned, ok, err)
		}
		owned[0] = "edited"
		if got[0] != want[0] {
			t.Fatalf("editing owned matches changed borrowed postings: %v", got)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := lookup.BorrowFieldIndex(canceled, "host", "hostname", values[:1]); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled borrowed lookup: %v", err)
	}
	if _, _, err := lookup.MatchFieldIndex(canceled, "host", "hostname", values); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled lookup: %v", err)
	}
}

func TestRebaseParquetObjectRequiresTenantAndPrefix(t *testing.T) {
	const tenant = "tenant-a"
	store := NewTenantStoreWithOptions(NewMemoryStore(), "newroot", TenantStoreOptions{})
	defer store.ShutdownTasks(context.Background())
	for _, sourceFlat := range []bool{false, true} {
		source := parquetIndexLayout{Prefix: "newroot", IndexWriteLayout: IndexWriteLayout{WriteIndexFlatLayout: sourceFlat}}
		other := source
		other.Prefix = "oldroot"
		key := source.parquetSecondaryIndexShardVersionKey(tenant, 1, "host", "hostname", "s_09")
		for _, destFlat := range []bool{false, true} {
			store.WriteIndexFlatLayout = destFlat
			want := store.parquetSecondaryIndexShardVersionKey(tenant, 2, "host", "hostname", "s_09")
			if got, ok := store.rebaseParquetIndexObject(tenant, key, 2); !ok || got != want {
				t.Fatalf("rebase %q: got %q, want %q", key, got, want)
			}
			for _, foreign := range []string{
				source.parquetSecondaryIndexShardVersionKey("tenant-ab", 1, "host", "hostname", "s_09"),
				other.parquetSecondaryIndexShardVersionKey(tenant, 1, "host", "hostname", "s_09"),
				store.parquetVersionPrefix(tenant, 1) + "/flat1_invalid.parquet",
				store.parquetVersionPrefix(tenant, 1) + "/../v2/fields/host.parquet",
				store.parquetVersionPrefix(tenant, 1) + "/" + other.parquetEntityPageVersionKey(tenant, 3, "page"),
			} {
				if got, ok := store.rebaseParquetIndexObject(tenant, foreign, 2); ok || got != "" {
					t.Fatalf("accepted source %q as %q", foreign, got)
				}
				previous := []IndexObject{{Key: foreign, Role: "postings", ContentHash: "same"}}
				next := []IndexObject{{Key: want, Role: "postings", ContentHash: "same"}}
				store.reuseIndexObjects(tenant, next, previous)
				if next[0].Key != want || indexObjectsReusable(store, tenant, next, previous) {
					t.Fatalf("reused source %q", foreign)
				}
				if indexObjectsReusable(store, tenant, next, append(slices.Clone(next), IndexObject{Role: "extra", Key: foreign})) {
					t.Fatalf("adopted an extra reference to %q", foreign)
				}
			}
		}
	}
}

func TestIncrementalUpdateRejectsForeignKeyBeforeReading(t *testing.T) {
	ctx := context.Background()
	files := NewMemoryStore()
	other := parquetIndexLayout{Prefix: "previous-root", IndexWriteLayout: IndexWriteLayout{WriteIndexFlatLayout: true}}
	key := other.parquetSecondaryIndexVersionKey("tenant-a", 1, "host", "hostname")
	probe := &gcReceiptReadProbe{ObjectStore: files, key: key}
	store := NewTenantStoreWithOptions(probe, "current-root", TenantStoreOptions{})
	defer store.ShutdownTasks(ctx)
	before := graph.New()
	before.Entities.Set("host:1", graph.Entity{ID: "host:1", Kind: "host", Fields: graph.Fields{"hostname": "old"}})
	previous := []IndexSpec{{Kind: "host", Field: "hostname", Objects: []IndexObject{{Key: key, Role: "postings"}}}}
	writes, _, err := store.buildIncrementalSecondaryIndexes(ctx, "tenant-a", 1, previous, before, graph.New(), []string{"host:1"}, 2, time.Now())
	if err == nil || len(writes) != 0 || probe.opens.Load() != 0 || probe.gets.Load() != 0 {
		t.Fatalf("writes=%d opens=%d gets=%d err=%v", len(writes), probe.opens.Load(), probe.gets.Load(), err)
	}
}
