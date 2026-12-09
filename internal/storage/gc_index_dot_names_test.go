package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func gcDotNameFixture(t *testing.T) (*MemoryStore, *TenantStore) {
	t.Helper()
	ctx := context.Background()
	mem := NewMemoryStore()
	store := NewTenantStore(mem, "test")
	store.WriteEntityRecords = false
	t.Cleanup(func() { _ = store.ShutdownTasks(context.Background()) })
	for i := range 10 {
		if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: fmt.Sprintf("host:%d", i), Kind: "host"}}}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	return mem, store
}

func gcDotSecondaryFile(t *testing.T, store *TenantStore, kind, field string, sharded bool) string {
	t.Helper()
	key := store.parquetSecondaryIndexVersionKey("tenant-a", 1, kind, field)
	if sharded {
		key = store.parquetSecondaryIndexShardVersionKey("tenant-a", 1, kind, field, "s_value")
	}
	writeParquetFieldIndexForTest(t, context.Background(), store, key, SecondaryIndex{
		TenantID: "tenant-a", Version: 1, Kind: kind, Field: field,
		Values: map[string][]string{"value": {"host:a"}},
	})
	return key
}

func TestGCIndexDotNamesReclaimsBusinessObjectsAcrossBudgetPauses(t *testing.T) {
	files, store := gcDotNameFixture(t)
	ctx := context.Background()
	var keys []string
	for _, test := range []struct {
		kind, field string
		sharded     bool
	}{
		{"host", "visible", false},
		{"host", ".hidden", false},
		{".host", "visible", false},
		{"host", ".sharded", true},
		{".host", ".sharded", true},
		{"host", ".tmp-business", false},
		{".tmp-host", "visible", false},
		{".tmp-host", "sharded", true},
		{"host", ".tmp-heartbeat", true},
		{".tmp-host", ".tmp-heartbeat", true},
	} {
		keys = append(keys, gcDotSecondaryFile(t, store, test.kind, test.field, test.sharded))
	}
	listed, _, err := files.ListPage(ctx, store.parquetVersionRootPrefix("tenant-a"), "", 512)
	if err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]bool)
	for i, object := range listed {
		if i > 0 && listed[i-1].Key >= object.Key {
			t.Fatal("ordinary listing lost lexical ordering")
		}
		seen[object.Key] = true
	}
	for _, key := range keys {
		if !seen[key] {
			t.Fatalf("ordinary listing omitted business object %q", key)
		}
		if _, err := files.Get(ctx, key); err != nil {
			t.Fatalf("ordinary listing changed business object %q: %v", key, err)
		}
	}
	options := GCOptions{CleanupIndexOrphans: true, MaxDeletes: 1}
	completed := false
	for range 40 {
		report, err := store.RunGC(ctx, "tenant-a", options)
		if err != nil {
			t.Fatal(err)
		}
		if report.Checkpoint.Completed {
			completed = true
			break
		}
		if !store.gcCursorAdvanced("tenant-a", options.CheckpointCursor, report.Checkpoint.NextCursor) {
			t.Fatalf("dot business path stalled continuation: %+v", report.Checkpoint)
		}
		options.CheckpointCursor = report.Checkpoint.NextCursor
	}
	if !completed {
		t.Fatal("dot business object sweep did not complete")
	}
	for _, key := range keys {
		if _, err := files.Get(ctx, key); !errors.Is(err, ErrNotFound) {
			t.Errorf("completed GC leaked obsolete business object %q: %v", key, err)
		}
	}
}

func TestGCIndexDotNamesPreservesReferencesAndPinnedReaders(t *testing.T) {
	for _, prefix := range []string{".", ".tmp-"} {
		t.Run(prefix, func(t *testing.T) {
			testGCIndexDotNamesPreservesReferencesAndPinnedReaders(t, prefix)
		})
	}
}

func testGCIndexDotNamesPreservesReferencesAndPinnedReaders(t *testing.T, prefix string) {
	t.Helper()
	files, store := gcDotNameFixture(t)
	ctx := context.Background()
	kind, retired, referenced := prefix+"host", prefix+"retired", prefix+"referenced"
	orphan := gcDotSecondaryFile(t, store, kind, retired, true)
	live := gcDotSecondaryFile(t, store, kind, referenced, true)
	catalog, meta, err := store.getIndexCatalogWithMeta(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	catalog.Indexes = append(catalog.Indexes, IndexSpec{Kind: kind, Field: referenced, Format: IndexFormatParquet,
		Objects: []IndexObject{{Key: live}}})
	if _, err := store.putIndexCatalogWithMeta(ctx, "tenant-a", catalog, meta); err != nil {
		t.Fatal(err)
	}
	release, err := store.PinReadView(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	options := GCOptions{CleanupIndexOrphans: true}
	report, err := store.RunGC(ctx, "tenant-a", options)
	if err != nil || report.Checkpoint.DeferredReadViews == 0 {
		t.Fatalf("dot business objects bypassed reader protection or enumeration: %+v %v", report.Checkpoint, err)
	}
	for _, key := range []string{orphan, live} {
		if _, err := files.Get(ctx, key); err != nil {
			t.Fatalf("protected business object %q was removed: %v", key, err)
		}
	}
	release()
	if _, err := store.RunGC(ctx, "tenant-a", options); err != nil {
		t.Fatal(err)
	}
	if _, err := files.Get(ctx, orphan); !errors.Is(err, ErrNotFound) {
		t.Fatalf("released orphan was not reclaimed: %v", err)
	}
	data, err := files.Get(ctx, live)
	if err != nil {
		t.Fatalf("current catalog reference was removed: %v", err)
	}
	if _, err := decodeParquetSecondaryIndex(ctx, data, "tenant-a", kind, referenced, 1, false); err != nil {
		t.Fatalf("referenced business index is no longer readable: %v", err)
	}
}
