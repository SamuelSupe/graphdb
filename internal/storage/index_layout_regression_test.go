package storage

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

func TestPackedFieldMultiValueReadsEachFileOnce(t *testing.T) {
	ctx := context.Background()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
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
	probe := &indexLayoutReadProbe{ObjectStore: files, key: pack}
	seedProbe := &indexLayoutReadProbe{ObjectStore: probe, key: seedKey}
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
	canceled, cancel := context.WithCancel(ctx)
	cancel()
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
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	other := parquetIndexLayout{Prefix: "previous-root", IndexWriteLayout: IndexWriteLayout{WriteIndexFlatLayout: true}}
	key := other.parquetSecondaryIndexVersionKey("tenant-a", 1, "host", "hostname")
	probe := &indexLayoutReadProbe{ObjectStore: files, key: key}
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

type indexLayoutReadProbe struct {
	ObjectStore
	key         string
	opens, gets atomic.Int64
}

func (s *indexLayoutReadProbe) UnwrapObjectStore() ObjectStore { return s.ObjectStore }
func (s *indexLayoutReadProbe) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	if key == s.key {
		s.gets.Add(1)
	}
	return s.ObjectStore.GetWithMeta(ctx, key)
}
func (s *indexLayoutReadProbe) OpenReader(ctx context.Context, key string) (fileReader, error) {
	if key == s.key {
		s.opens.Add(1)
	}
	return openFileReader(ctx, s.ObjectStore, key)
}
