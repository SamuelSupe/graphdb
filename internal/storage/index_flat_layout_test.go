package storage

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestFlatIndexObjectIdentityAndFallback(t *testing.T) {
	store := NewTenantStoreWithOptions(NewMemoryStore(), "test", TenantStoreOptions{WriteIndexFlatLayout: true})
	defer store.ShutdownTasks(context.Background())
	for _, relative := range []string{
		"catalogs/abc.parquet", "fields/host/name.parquet", "fields/host/name/shards/pack_a.parquet",
		"fields/%E4%B8%BB%E6%9C%BA/name%2Falias/shards/s_a.parquet",
		"entities/pages/01.parquet", "entities/pages/packs/pack_a.parquet",
		"edges/runs_on/01.parquet", "edges/runs_on/packs/pack_a.parquet",
	} {
		flat := store.parquetVersionObjectKey("tenant-a", 7, relative)
		legacy := path.Join(store.parquetVersionPrefix("tenant-a", 7), relative)
		if path.Dir(flat) != store.parquetVersionPrefix("tenant-a", 7) || logicalParquetObjectKey(flat) != legacy || path.Base(flat) != strings.ToLower(path.Base(flat)) {
			t.Fatalf("identity lost: %q -> %q", relative, flat)
		}
		if suffix, ok := store.parquetObjectSuffix("tenant-a", flat); !ok || suffix != relative || inodeObjectKind(flat) != inodeObjectKind(legacy) || objectKeyKind(flat) != objectKeyKind(legacy) {
			t.Fatalf("classification differs for %s", relative)
		}
		if strings.HasPrefix(relative, "fields/") {
			kind, field, ok := store.parquetSecondaryIndexIdentityFromKey("tenant-a", flat)
			legacyKind, legacyField, _ := store.parquetSecondaryIndexIdentityFromKey("tenant-a", legacy)
			if !ok || kind != legacyKind || field != legacyField {
				t.Fatalf("secondary identity=%q.%q ok=%v", kind, field, ok)
			}
		}
		if _, _, ok := store.parquetSecondaryIndexIdentityFromKey("other-tenant", flat); ok {
			t.Fatal("foreign tenant path accepted")
		}
		if got, ok := store.rebaseParquetIndexObject("tenant-a", flat, 8); !ok || logicalParquetObjectKey(got) != path.Join(store.parquetVersionPrefix("tenant-a", 8), relative) {
			t.Fatalf("flat rebase failed: %s %v", got, ok)
		}
	}
	long := "fields/" + strings.Repeat("k", 120) + "/" + strings.Repeat("f", 120) + "/shards/s_a.parquet"
	if key := store.parquetVersionObjectKey("tenant-a", 1, long); key != path.Join(store.parquetVersionPrefix("tenant-a", 1), long) {
		t.Fatal("long basename did not retain the valid nested layout")
	}
	for _, relative := range []string{"", "catalog.parquet", "../fields/host/x.parquet", "fields/host/../x.parquet", "fields//x.parquet", "fields/host/.hidden.parquet", "fields/host/x\x00.parquet", "fields/host/x\\y.parquet", "unknown/a.parquet", "entities/pages/extra/a.parquet"} {
		name := flatIndexObjectPrefix + strings.ToLower(flatIndexObjectEncoding.EncodeToString([]byte(relative))) + ".parquet"
		if _, ok := decodeFlatIndexObjectName(name); ok {
			t.Fatalf("unsafe or unknown flat name accepted: %q", relative)
		}
	}
	canonical, _ := flatIndexObjectName("fields/host/name.parquet")
	for _, name := range []string{"flat1_??.parquet", strings.Replace(canonical, "flat1_", "flat2_", 1), strings.ToUpper(canonical), strings.TrimSuffix(canonical, ".parquet") + "=.parquet"} {
		if _, ok := decodeFlatIndexObjectName(name); ok {
			t.Fatalf("noncanonical encoding accepted: %q", name)
		}
	}
}

func TestFlatIndexLayoutReducesDirectoriesAndSurvivesRestart(t *testing.T) {
	for _, ranges := range []bool{false, true} {
		t.Run(fmt.Sprintf("ranges=%v", ranges), func(t *testing.T) {
			counts := map[bool]int{}
			for _, flat := range []bool{false, true} {
				ctx := context.Background()
				root := t.TempDir()
				files, err := OpenFileStore(root)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { files.Close() })
				store := NewTenantStoreWithOptions(files, "test", TenantStoreOptions{WriteIndexFlatLayout: flat, WriteIndexRangePages: ranges})
				t.Cleanup(func() { store.ShutdownTasks(ctx) })
				mutations := indexMutations()
				fields := map[string]graph.FieldSpec{}
				values := graph.Fields{}
				for i := 0; i < 10; i++ {
					name := fmt.Sprintf("field%d", i)
					fields[name] = graph.FieldSpec{Type: "string", Indexed: true}
					values[name] = fmt.Sprintf("value-%d", i)
				}
				mutations.UpsertCITypes = append(mutations.UpsertCITypes, graph.CIType{Name: "extra", Fields: fields})
				mutations.UpsertEntities = append(mutations.UpsertEntities, graph.Entity{ID: "extra:a", Kind: "extra", Fields: values})
				if _, err := store.Commit(ctx, "tenant-a", mutations, CommitOptions{}); err != nil {
					t.Fatal(err)
				}
				catalog, err := store.RebuildIndexes(ctx, "tenant-a")
				if err != nil {
					t.Fatal(err)
				}
				versionRoot := filepath.Join(root, filepath.FromSlash(store.parquetVersionPrefix("tenant-a", catalog.Version)))
				err = filepath.WalkDir(versionRoot, func(_ string, entry fs.DirEntry, err error) error {
					if err == nil && entry.IsDir() {
						counts[flat]++
					}
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
				store.ShutdownTasks(ctx)
				files.Close()
				files, err = OpenFileStore(root)
				if err != nil {
					t.Fatal(err)
				}
				// Both range and layout write flags are disabled on the new reader.
				store = NewTenantStoreWithOptions(files, "test", TenantStoreOptions{})
				catalog, err = store.GetIndexCatalog(ctx, "tenant-a")
				if err != nil {
					t.Fatal(err)
				}
				lookup := &PersistedIndexLookup{Store: store, TenantID: "tenant-a", Version: catalog.Version, Catalog: catalog}
				for field, value := range values {
					ids, ok, err := lookup.MatchFieldIndex(ctx, "extra", field, []any{value})
					if err != nil || !ok || len(ids) != 1 || ids[0] != "extra:a" {
						t.Fatalf("%s: ids=%v ok=%v err=%v", field, ids, ok, err)
					}
				}
				entity, ok, err := lookup.GetEntity(ctx, "extra:a", nil)
				if err != nil || !ok || len(entity.Fields) != 10 {
					t.Fatalf("entity=%+v ok=%v err=%v", entity, ok, err)
				}
				edges, ok, err := lookup.OutEdges(ctx, "service:api", map[string]struct{}{"runs_on": {}})
				if err != nil || !ok || len(edges) != 1 || edges[0].To != "host:app-01" {
					t.Fatalf("edges=%+v ok=%v err=%v", edges, ok, err)
				}
				health, err := store.IndexHealth(ctx, "tenant-a")
				if err != nil || health.Status != "ready" {
					t.Fatalf("index health=%+v err=%v", health, err)
				}
			}
			if counts[true] != 1 || counts[false] < 24 {
				t.Fatalf("directories: legacy=%d flat=%d", counts[false], counts[true])
			}
			t.Logf("version directories for the same data: legacy=%d flat=%d", counts[false], counts[true])
		})
	}
}

func TestFlatIndexOrphanGCValidatesIdentity(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	store := NewTenantStoreWithOptions(objects, "test", TenantStoreOptions{WriteIndexFlatLayout: true})
	defer store.ShutdownTasks(ctx)
	if _, err := store.Commit(ctx, "tenant-a", indexMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	commitIndexLayoutTest(t, store, graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:new", Kind: "host"}}})
	valid := store.parquetSecondaryIndexShardVersionKey("tenant-a", 1, "host", "orphan", "s_a")
	foreign := store.parquetSecondaryIndexShardVersionKey("tenant-a", 1, "host", "foreign", "s_a")
	wrongVersion := store.parquetSecondaryIndexShardVersionKey("tenant-a", 1, "host", "future", "s_a")
	for _, tt := range []struct {
		key, tenant, field string
		version            int64
	}{
		{valid, "tenant-a", "orphan", 1}, {foreign, "tenant-b", "foreign", 1}, {wrongVersion, "tenant-a", "future", 99},
	} {
		index := SecondaryIndex{LayoutVersion: CurrentObjectLayoutVersion, TenantID: tt.tenant, Kind: "host", Field: tt.field, Version: tt.version, Values: map[string][]string{"s:a": {"host:a"}}}
		data, err := marshalParquetSecondaryIndex(ctx, index)
		if err != nil {
			t.Fatal(err)
		}
		if err := objects.Put(ctx, tt.key, data); err != nil {
			t.Fatal(err)
		}
	}
	unknown := path.Join(store.parquetVersionPrefix("tenant-a", 1), "flat1_invalid.parquet")
	if err := objects.Put(ctx, unknown, []byte("unrecognized object")); err != nil {
		t.Fatal(err)
	}
	store.WriteIndexFlatLayout = false
	if _, err := store.RunGC(ctx, "tenant-a", GCOptions{CleanupIndexOrphans: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := objects.Get(ctx, valid); !errors.Is(err, ErrNotFound) {
		t.Fatalf("valid old orphan retained: %v", err)
	}
	for _, key := range []string{foreign, wrongVersion, unknown} {
		if _, err := objects.Get(ctx, key); err != nil {
			t.Fatalf("GC removed unvalidated object %s: %v", key, err)
		}
	}
}

func TestFlatIndexLegacyImplicitKeys(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	store := NewTenantStoreWithOptions(objects, "test", TenantStoreOptions{})
	defer store.ShutdownTasks(ctx)
	index := SecondaryIndex{LayoutVersion: CurrentObjectLayoutVersion, TenantID: "tenant-a", Kind: "host", Field: "name", Version: 1, Values: map[string][]string{"s:hello": {"host:a"}}}
	if err := store.putParquetSecondaryIndex(ctx, "tenant-a", index, false); err != nil {
		t.Fatal(err)
	}
	store.WriteIndexFlatLayout = true
	spec := IndexSpec{Kind: "host", Field: "name", Format: IndexFormatParquet, ContentHash: secondaryIndexContentHash(index), SchemaHash: parquetSecondaryIndexSchemaHash()}
	got, ok, err := store.loadParquetSecondaryIndexObject(ctx, "tenant-a", 1, spec)
	if err != nil || !ok || len(got.Values["s:hello"]) != 1 {
		t.Fatalf("implicit legacy index lost: %+v %v %v", got, ok, err)
	}
	for _, flat := range []string{
		store.parquetEntityPageVersionKey("tenant-a", 1, "00"),
		store.parquetEdgeShardVersionKey("tenant-a", 1, "links", "00"),
	} {
		if firstIndexObjectKey(nil, "page", flat) != logicalParquetObjectKey(flat) {
			t.Fatal("implicit legacy fallback changed with write policy")
		}
		if firstIndexObjectKey([]IndexObject{{Key: flat}}, "page", flat) != flat {
			t.Fatal("explicit flat path was normalized before IO")
		}
	}
}

func TestFlatIndexFailedPublicationKeepsOldCatalogAndReclaimsOrphans(t *testing.T) {
	ctx := context.Background()
	objects := &flatCatalogFailStore{ObjectStore: NewMemoryStore()}
	store := NewTenantStoreWithOptions(objects, "test", TenantStoreOptions{})
	defer store.ShutdownTasks(ctx)
	if _, err := store.Commit(ctx, "tenant-a", indexMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	previous, err := store.RebuildIndexes(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	objects.key = store.indexCatalogKey("tenant-a")
	objects.fail.Store(true)
	store.WriteIndexFlatLayout = true
	result, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:app-01", Kind: "host", Fields: graph.Fields{"hostname": "changed"}}}}, CommitOptions{})
	if err != nil || len(result.IndexWarnings) == 0 {
		t.Fatalf("did not exercise failed index publication: %+v %v", result, err)
	}
	current, err := store.GetIndexCatalog(ctx, "tenant-a")
	if err != nil || current.Version != previous.Version {
		t.Fatalf("failed publication changed the catalog: %+v %v", current, err)
	}
	lookup := &PersistedIndexLookup{Store: store, TenantID: "tenant-a", Version: previous.Version, Catalog: previous}
	ids, ok, err := lookup.MatchFieldIndex(ctx, "host", "hostname", []any{"app-01"})
	if err != nil || !ok || len(ids) != 1 {
		t.Fatalf("old catalog no longer readable: %v %v %v", ids, ok, err)
	}
	orphans, err := objects.List(ctx, store.parquetVersionPrefix("tenant-a", result.Version)+"/")
	if err != nil || len(orphans) == 0 {
		t.Fatalf("failed publication did not leave test candidates: %v", err)
	}
	objects.fail.Store(false)
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:new", Kind: "host", Fields: graph.Fields{"hostname": "new"}}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	current, err = store.RebuildIndexes(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("rebuild after publication failure: %v", err)
	}
	if _, err := store.RunGC(ctx, "tenant-a", GCOptions{CleanupIndexOrphans: true}); err != nil {
		t.Fatal(err)
	}
	for _, orphan := range orphans {
		if _, err := objects.Get(ctx, orphan.Key); !errors.Is(err, ErrNotFound) {
			t.Fatalf("failed-publication orphan retained: %s %v", orphan.Key, err)
		}
	}
	lookup = &PersistedIndexLookup{Store: store, TenantID: "tenant-a", Version: current.Version, Catalog: current}
	ids, ok, err = lookup.MatchFieldIndex(ctx, "host", "hostname", []any{"changed", "new"})
	if err != nil || !ok || len(ids) != 2 {
		t.Fatalf("gap repair or GC damaged data: %v %v %v", ids, ok, err)
	}
}

type flatCatalogFailStore struct {
	ObjectStore
	key  string
	fail atomic.Bool
}

func (s *flatCatalogFailStore) PutConditional(ctx context.Context, key string, data []byte, cond PutCondition) (ObjectMeta, error) {
	if s.fail.Load() && key == s.key {
		return ObjectMeta{}, errors.New("injected flat catalog publication failure")
	}
	return s.ObjectStore.PutConditional(ctx, key, data, cond)
}
