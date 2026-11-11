package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestLocalIndexCatalogVersionsShareInodesAndPreserveHistoricalReads(t *testing.T) {
	for _, flat := range []bool{false, true} {
		t.Run(fmt.Sprintf("flat=%v", flat), func(t *testing.T) {
			testLocalIndexCatalogVersionsShareInodes(t, flat)
		})
	}
}

func testLocalIndexCatalogVersionsShareInodes(t *testing.T, flat bool) {
	ctx := context.Background()
	root := t.TempDir()
	files, err := OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	store := NewTenantStore(files, "test")
	store.WriteIndexFlatLayout = flat
	catalog := IndexCatalog{TenantID: "tenant-a", Version: 1}
	meta := ObjectMeta{}
	var hashes []string
	for _, next := range []IndexCatalog{
		catalog,
		{TenantID: "tenant-a", Version: 1, Indexes: []IndexSpec{{Name: "additional", Type: "secondary", Status: "ready"}}},
		{TenantID: "tenant-a", Version: 2},
	} {
		meta, err = store.putIndexCatalogWithMetaMode(ctx, "tenant-a", next, meta, true)
		if err != nil {
			t.Fatal(err)
		}
		hash, err := indexCatalogContentHash(next)
		if err != nil {
			t.Fatal(err)
		}
		hashes = append(hashes, hash)
	}
	assertLinked := func(version int64, hash string) {
		t.Helper()
		legacy, _ := files.path(store.indexCatalogVersionKey("tenant-a", version))
		hashed, _ := files.path(store.indexCatalogVersionHashKey("tenant-a", version, hash))
		left, e1 := os.Stat(legacy)
		right, e2 := os.Stat(hashed)
		if e1 != nil || e2 != nil || !os.SameFile(left, right) {
			t.Fatalf("version %d allocated duplicate catalog inodes: %v, %v", version, e1, e2)
		}
	}
	assertLinked(1, hashes[0])
	assertLinked(2, hashes[2])
	if hashes[0] == hashes[1] {
		t.Fatal("test did not publish distinct same-version catalogs")
	}
	metrics := inodeMetricsText(store)
	requireInodeMetric(t, metrics, `graphdb_local_entries_total{entry="file",kind="index_catalog",operation="linked"} 2`)
	if err := store.ShutdownTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopen with the opposite write policy and cold caches, including two
	// distinct historical catalogs at the same version.
	files, err = OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store = NewTenantStore(files, "test")
	store.WriteIndexFlatLayout = !flat
	defer store.ShutdownTasks(ctx)
	for i, hash := range hashes[:2] {
		got, err := store.GetIndexCatalogSnapshot(ctx, "tenant-a", 1, hash)
		if err != nil || len(got.Indexes) != i {
			t.Fatalf("historical hash %d changed: %+v, %v", i, got, err)
		}
	}
	got, err := store.GetIndexCatalogSnapshot(ctx, "tenant-a", 1, "")
	if err != nil || len(got.Indexes) != 0 {
		t.Fatalf("first-publication compatibility path overwritten: %+v, %v", got, err)
	}
}

func TestLinkedCatalogGCStillHonorsReadViews(t *testing.T) {
	for _, flat := range []bool{false, true} {
		t.Run(fmt.Sprintf("flat=%v", flat), func(t *testing.T) {
			testLinkedCatalogGCStillHonorsReadViews(t, flat)
		})
	}
}

func testLinkedCatalogGCStillHonorsReadViews(t *testing.T, flat bool) {
	ctx := context.Background()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	store.WriteIndexFlatLayout = flat
	defer store.ShutdownTasks(ctx)
	if _, err := store.Commit(ctx, "tenant-a", indexMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	catalog, err := store.RebuildIndexes(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	hash, _ := indexCatalogContentHash(catalog)
	keys := []string{store.indexCatalogVersionKey("tenant-a", 1), store.indexCatalogVersionHashKey("tenant-a", 1, hash)}
	release, err := store.PinReadView(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:new", Kind: "host", Fields: graph.Fields{"hostname": "new"}}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	gc, err := store.RunGC(ctx, "tenant-a", GCOptions{CleanupIndexOrphans: true})
	if err != nil || gc.Checkpoint.DeferredFiles == 0 {
		t.Fatalf("GC did not protect the active reader: %+v %v", gc, err)
	}
	for _, key := range keys {
		if _, err := files.Get(ctx, key); err != nil {
			t.Fatalf("GC removed pinned catalog %s: %v", key, err)
		}
	}
	release()
	if _, err := store.RunGC(ctx, "tenant-a", GCOptions{CleanupIndexOrphans: true}); err != nil {
		t.Fatal(err)
	}
	for _, key := range keys {
		if _, err := files.Get(ctx, key); !errors.Is(err, ErrNotFound) {
			t.Fatalf("unreferenced catalog %s remains: %v", key, err)
		}
	}
	current, err := store.GetIndexCatalog(ctx, "tenant-a")
	if err != nil || current.Version != 2 {
		t.Fatalf("current catalog damaged: %+v %v", current, err)
	}
	lookup := &PersistedIndexLookup{Store: store, TenantID: "tenant-a", Version: current.Version, Catalog: current}
	if entity, ok, err := lookup.GetEntity(ctx, "host:new", nil); err != nil || !ok || entity.Fields["hostname"] != "new" {
		t.Fatalf("GC damaged current index data: %+v %t %v", entity, ok, err)
	}
}

func TestReplicatedCatalogPublicationDoesNotUseLinks(t *testing.T) {
	for _, flat := range []bool{false, true} {
		t.Run(fmt.Sprintf("flat=%v", flat), func(t *testing.T) {
			testReplicatedCatalogPublicationDoesNotUseLinks(t, flat)
		})
	}
}

func testReplicatedCatalogPublicationDoesNotUseLinks(t *testing.T, flat bool) {
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	if err := files.RequireReplicatedWrites(); err != nil {
		t.Fatal(err)
	}
	store := NewTenantStore(files, "test")
	store.WriteIndexFlatLayout = flat
	defer store.ShutdownTasks(context.Background())
	store.ReplicationMode = true
	catalog := IndexCatalog{TenantID: "tenant-a", Version: 1}
	_, err = files.ApplyReplicated(context.Background(), 1, "catalog", time.Unix(1, 0), func(ctx context.Context) ([]byte, error) {
		_, err := store.putIndexCatalogWithMetaMode(ctx, "tenant-a", catalog, ObjectMeta{}, true)
		return nil, err
	})
	if err != nil {
		t.Fatal(err)
	}
	hash, _ := indexCatalogContentHash(catalog)
	legacy, _ := files.path(store.indexCatalogVersionKey("tenant-a", 1))
	hashed, _ := files.path(store.indexCatalogVersionHashKey("tenant-a", 1, hash))
	left, e1 := os.Stat(legacy)
	right, e2 := os.Stat(hashed)
	if e1 != nil || e2 != nil || os.SameFile(left, right) {
		t.Fatalf("replication layout changed: %v %v", e1, e2)
	}
}
