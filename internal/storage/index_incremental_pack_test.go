package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestIncrementalSecondaryPacksBoundedAndDeterministic(t *testing.T) {
	for _, tt := range []struct {
		name         string
		shards, rows int
		valueBytes   int
		wantPacks    int
	}{
		{"small", 10, 1, 10, 1},
		{"shard_limit", 65, 1, 10, 2},
		{"row_limit", 3, 800, 10, 2},
		{"exact_row_limit", 2, 1024, 10, 1},
		{"byte_limit", 2, 1, 5 << 20, 2},
		{"oversized_single_shards", 2, 1, 9 << 20, 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			groups := map[string]*incrementalSecondaryGroup{}
			for i := 0; i < tt.shards; i++ {
				id := fmt.Sprintf("s_%07d", i)
				ids := make([]string, tt.rows)
				for n := range ids {
					ids[n] = fmt.Sprintf("host:%04d-%04d", i, n)
				}
				groups[id] = &incrementalSecondaryGroup{
					shardID: id, roles: []string{secondaryIndexShardRole(id)}, changed: true,
					index: SecondaryIndex{TenantID: "tenant-a", Kind: "host", Field: "hostname", Values: map[string][]string{
						"s:" + id + strings.Repeat("x", tt.valueBytes): ids,
					}},
				}
			}
			got := packNewIncrementalSecondaryGroups(groups, true)
			if len(got) != tt.wantPacks {
				t.Fatalf("packs=%d want=%d", len(got), tt.wantPacks)
			}
			roles, rows := 0, 0
			for _, pack := range got {
				roles += len(pack.roles)
				rows += secondaryIndexEntryCount(pack.index)
				if len(pack.roles) > 1 && (len(pack.roles) > 64 || secondaryIndexEntryCount(pack.index) > 2048 || secondaryIndexEstimatedPayloadBytes(pack.index) > incrementalSecondaryPackMaxEstimatedBytes) {
					t.Fatal("merged pack exceeded its budget")
				}
			}
			if roles != tt.shards || rows != tt.shards*tt.rows {
				t.Fatalf("pack lost postings: roles=%d rows=%d", roles, rows)
			}
			// Repeated map traversal must not change pack IDs, roles or payloads.
			if next := packNewIncrementalSecondaryGroups(groups, true); !reflect.DeepEqual(got, next) {
				t.Fatal("pack layout depends on map iteration order")
			}
		})
	}
}

func TestIncrementalSecondaryPacksPreserveExistingGroups(t *testing.T) {
	existing := &incrementalSecondaryGroup{original: &IndexObject{Key: "old"}, changed: true,
		roles: []string{"postings_shard:s_a", "postings_shard:s_b"}, index: SecondaryIndex{Values: map[string][]string{"s:a": {"host:a"}}}}
	unchanged := &incrementalSecondaryGroup{roles: []string{"postings_shard:s_c"}, shardID: "s_c"}
	empty := &incrementalSecondaryGroup{roles: []string{"postings_shard:s_d"}, shardID: "s_d", changed: true}
	got := packNewIncrementalSecondaryGroups(map[string]*incrementalSecondaryGroup{"a": existing, "b": unchanged, "c": empty}, true)
	if len(got) != 3 || got[0] != existing || got[1] != unchanged || got[2] != empty {
		t.Fatal("packing changed an existing, unchanged or empty group")
	}
}

func TestIncrementalSecondaryPackingIndependentOfFlatLayout(t *testing.T) {
	for _, flat := range []bool{false, true} {
		for _, packing := range []bool{false, true} {
			t.Run(fmt.Sprintf("flat=%v/packing=%v", flat, packing), func(t *testing.T) {
				ctx := context.Background()
				files, err := OpenFileStore(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				defer files.Close()
				store := NewTenantStoreWithOptions(files, "test", TenantStoreOptions{})
				defer func() { store.ShutdownTasks(ctx) }()
				if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
					UpsertCITypes: []graph.CIType{{Name: "host", Fields: map[string]graph.FieldSpec{
						"hostname": {Type: "string", Indexed: true},
					}}},
					UpsertEntities: []graph.Entity{{ID: "host:seed", Kind: "host", Fields: graph.Fields{"hostname": "seed-host"}}},
				}, CommitOptions{}); err != nil {
					t.Fatal(err)
				}
				initial, err := store.RebuildIndexes(ctx, "tenant-a")
				if err != nil {
					t.Fatal(err)
				}
				seed := requireFieldIndexSpec(t, initial, "host", "hostname").Objects[0]
				seedData, err := files.Get(ctx, seed.Key)
				if err != nil {
					t.Fatal(err)
				}
				store.ShutdownTasks(ctx)
				store = NewTenantStoreWithOptions(files, "test", TenantStoreOptions{
					WriteIndexFlatLayout: flat, WriteIndexIncrementalPacking: packing,
				})
				unchanged, err := store.GetIndexCatalog(ctx, "tenant-a")
				if err != nil || !reflect.DeepEqual(initial, unchanged) {
					t.Fatalf("opening with new write policies changed the catalog: %v", err)
				}
				var entities []graph.Entity
				for i := 0; i < 10; i++ {
					entities = append(entities, graph.Entity{ID: fmt.Sprintf("host:%02d", i), Kind: "host", Fields: graph.Fields{
						"hostname": fmt.Sprintf("%02d-host", i),
					}})
				}
				current := commitIndexLayoutTest(t, store, graph.Mutations{UpsertEntities: entities})
				spec := requireFieldIndexSpec(t, current, "host", "hostname")
				wantFiles := 11 // One original object and ten new unmerged shards.
				if packing {
					wantFiles = 2
				}
				if len(spec.Objects) != 11 || len(uniqueObjectKeys(spec.Objects)) != wantFiles {
					t.Fatalf("logical shards=%d physical files=%d, want 11/%d", len(spec.Objects), len(uniqueObjectKeys(spec.Objects)), wantFiles)
				}
				foundSeed := false
				for _, object := range spec.Objects {
					if object.Key == seed.Key {
						foundSeed = true
						if !reflect.DeepEqual(object, seed) {
							t.Fatal("unchanged historical object reference was modified")
						}
						continue
					}
					if isFlat := logicalParquetObjectKey(object.Key) != object.Key; isFlat != flat {
						t.Fatalf("unexpected new object path: %s", object.Key)
					}
					if _, err := files.Get(ctx, object.Key); err != nil {
						t.Fatalf("new physical object missing: %v", err)
					}
				}
				if data, err := files.Get(ctx, seed.Key); !foundSeed || err != nil || !bytes.Equal(data, seedData) {
					t.Fatalf("historical file was moved, rewritten or lost its reference: %v", err)
				}
				// Read through a fresh store with both write options disabled.
				reader := NewTenantStoreWithOptions(files, "test", TenantStoreOptions{})
				defer reader.ShutdownTasks(ctx)
				lookup := &PersistedIndexLookup{Store: reader, TenantID: "tenant-a", Version: current.Version, Catalog: current}
				entities = append(entities, graph.Entity{ID: "host:seed", Fields: graph.Fields{"hostname": "seed-host"}})
				for _, entity := range entities {
					ids, ok, err := lookup.MatchFieldIndex(ctx, "host", "hostname", []any{entity.Fields["hostname"]})
					if err != nil || !ok || len(ids) != 1 || ids[0] != entity.ID {
						t.Fatalf("cold read %s: ids=%v ok=%v err=%v", entity.ID, ids, ok, err)
					}
				}
			})
		}
	}
}

func TestIncrementalSecondaryPacksMixedLayoutAndPinnedGC(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	files, err := OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { files.Close() }()
	store := NewTenantStoreWithOptions(files, "test", TenantStoreOptions{})
	defer func() { store.ShutdownTasks(ctx) }()
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "host", Fields: map[string]graph.FieldSpec{
			"hostname": {Type: "string", Indexed: true}, "region": {Type: "string", Indexed: true},
		}}},
		UpsertEntities: []graph.Entity{{ID: "host:seed", Kind: "host", Fields: graph.Fields{"hostname": "seed-host", "region": "seed-region"}}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	initial, err := store.RebuildIndexes(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	seedKey := requireFieldIndexSpec(t, initial, "host", "hostname").Objects[0].Key
	store.WriteIndexFlatLayout = true
	store.WriteIndexIncrementalPacking = true
	var entities []graph.Entity
	for i := 0; i < 10; i++ {
		entities = append(entities, graph.Entity{ID: fmt.Sprintf("host:%02d", i), Kind: "host", Fields: graph.Fields{
			"hostname": fmt.Sprintf("%02d-host", i), "region": fmt.Sprintf("%02d-region", i),
		}})
	}
	packed := commitIndexLayoutTest(t, store, graph.Mutations{UpsertEntities: entities})
	var packKey string
	for _, field := range []string{"hostname", "region"} {
		spec := requireFieldIndexSpec(t, packed, "host", field)
		if len(spec.Objects) != 11 || len(uniqueObjectKeys(spec.Objects)) != 2 {
			t.Fatalf("%s: new shards were not packed separately from the old object: %+v", field, spec.Objects)
		}
		shards, _ := secondaryIndexShardObjectMap(spec.Objects)
		value, _ := graph.ScalarIndexKey(entities[0].Fields[field])
		object, ok := secondaryIndexShardObjectForValue(shards, value)
		if field == "hostname" {
			if !ok || logicalParquetObjectKey(object.Key) == object.Key {
				t.Fatalf("new pack did not use flat layout: %+v", object)
			}
			packKey = object.Key
		}
	}
	// A fresh reader does not need the writer's layout flag or caches.
	reader := NewTenantStoreWithOptions(files, "test", TenantStoreOptions{})
	defer reader.ShutdownTasks(ctx)
	assertPackValues := func(catalog IndexCatalog, changed bool) {
		t.Helper()
		lookup := &PersistedIndexLookup{Store: reader, TenantID: "tenant-a", Version: catalog.Version, Catalog: catalog}
		for i := 0; i < 10; i++ {
			for _, field := range []string{"hostname", "region"} {
				value := entities[i].Fields[field]
				want := 1
				if changed && (i == 1 || (i == 0 && field == "hostname")) {
					want = 0
				}
				ids, ok, err := lookup.MatchFieldIndex(ctx, "host", field, []any{value})
				if err != nil || !ok || len(ids) != want || (want == 1 && ids[0] != entities[i].ID) {
					t.Fatalf("%s=%v: ids=%v ok=%v err=%v", field, value, ids, ok, err)
				}
			}
		}
	}
	assertPackValues(packed, false)
	hash, _ := indexCatalogContentHash(packed)
	if _, err := reader.GetIndexCatalogSnapshot(ctx, "tenant-a", packed.Version, hash); err != nil {
		t.Fatalf("flat historical hash not readable with flag disabled: %v", err)
	}
	release, err := reader.PinReadView(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	// Both flags affect only future writes. An existing flat pack must remain
	// readable and keep its grouping when updated with both flags disabled.
	store.WriteIndexFlatLayout = false
	store.WriteIndexIncrementalPacking = false
	current := commitIndexLayoutTest(t, store, graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:00", Kind: "host", Fields: graph.Fields{"hostname": "00-host-updated"}}},
		DeleteEntities: []string{"host:01"},
	})
	for _, object := range requireFieldIndexSpec(t, current, "host", "hostname").Objects {
		if object.Key == packKey {
			t.Fatal("changed pack was overwritten/reused")
		}
	}
	currentSpec := requireFieldIndexSpec(t, current, "host", "hostname")
	shards, _ := secondaryIndexShardObjectMap(currentSpec.Objects)
	value, _ := graph.ScalarIndexKey(entities[2].Fields["hostname"])
	updatedPack, ok := secondaryIndexShardObjectForValue(shards, value)
	if !ok || updatedPack.Key == packKey || logicalParquetObjectKey(updatedPack.Key) != updatedPack.Key {
		t.Fatalf("existing pack was not rewritten with the nested path policy: %+v", updatedPack)
	}
	roles := 0
	for _, object := range currentSpec.Objects {
		if object.Key == updatedPack.Key {
			roles++
		}
	}
	if roles < 2 {
		t.Fatal("disabling packing split the existing physical group")
	}
	// GC and old-view queries overlap. A pin protects the original physical pack.
	gcDone := make(chan error, 1)
	go func() { _, err := store.RunGC(ctx, "tenant-a", GCOptions{CleanupIndexOrphans: true}); gcDone <- err }()
	assertPackValues(packed, false)
	if err := <-gcDone; err != nil {
		t.Fatal(err)
	}
	if _, err := files.Get(ctx, packKey); err != nil {
		t.Fatalf("pinned pack removed: %v", err)
	}
	assertPackValues(current, true)
	release()
	if _, err := store.RunGC(ctx, "tenant-a", GCOptions{CleanupIndexOrphans: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := files.Get(ctx, packKey); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unreferenced flat pack not reclaimed: %v", err)
	}
	if _, err := files.Get(ctx, seedKey); err != nil {
		t.Fatalf("still-referenced legacy object was deleted: %v", err)
	}
	reader.ShutdownTasks(ctx)
	store.ShutdownTasks(ctx)
	files.Close()
	files, err = OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	store = NewTenantStoreWithOptions(files, "test", TenantStoreOptions{})
	reader = store
	current, err = store.GetIndexCatalog(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	assertPackValues(current, true)
	if _, _, err := store.Load(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	// Removing every posting from a physical pack must not leave stale routes.
	ids := []string{"host:seed"}
	for _, entity := range entities {
		if entity.ID != "host:01" {
			ids = append(ids, entity.ID)
		}
	}
	empty := commitIndexLayoutTest(t, store, graph.Mutations{DeleteEntities: ids})
	lookup := &PersistedIndexLookup{Store: store, TenantID: "tenant-a", Version: empty.Version, Catalog: empty}
	for _, field := range []string{"hostname", "region"} {
		entries, ok, err := lookup.ScanFieldIndex(ctx, "host", field)
		if err != nil || !ok || len(entries) != 0 {
			t.Fatalf("empty %s retained postings: %v %v %v", field, entries, ok, err)
		}
	}
}

func commitIndexLayoutTest(t *testing.T, store *TenantStore, mutations graph.Mutations) IndexCatalog {
	t.Helper()
	result, err := store.CommitWithReport(context.Background(), "tenant-a", mutations, CommitOptions{})
	if err != nil || len(result.IndexWarnings) != 0 {
		t.Fatalf("commit err=%v warnings=%v", err, result.IndexWarnings)
	}
	catalog, err := store.GetIndexCatalog(context.Background(), "tenant-a")
	if err != nil || catalog.Version != result.Version {
		t.Fatalf("catalog version=%d want=%d err=%v", catalog.Version, result.Version, err)
	}
	return catalog
}
