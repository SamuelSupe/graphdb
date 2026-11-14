package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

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
	files, store, _ := gcIndexScanFixture(t, 10)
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
	// Ordinary listings must keep seeing dot-prefixed business names and must
	// remain read-only, independently of the private GC traversal contract.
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
		files.gcEnumeration.invalidate(store.tenantObjectPrefix("tenant-a"))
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
	files, store, _ := gcIndexScanFixture(t, 10)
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

func TestGCIndexDotNamesKeepsRuntimeAndTemporaryObjects(t *testing.T) {
	files, store, _ := gcIndexScanFixture(t, 10)
	ctx := context.Background()
	orphan := gcDotSecondaryFile(t, store, ".tmp-host", ".tmp-retired", true)
	version := store.parquetVersionPrefix("tenant-a", 1)
	protected := []string{
		version + "/fields/host/.tmp-publishing",
		version + "/fields/host/.graphdb.lock",
		version + "/fields/.tmp-host/.tmp-retired/shards/.tmp-publishing",
		version + "/fields/.tmp-host/.tmp-retired/shards/.graphdb.lock",
		".graphdb-raft/runtime",
	}
	for _, key := range protected {
		filename := filepath.Join(files.root, filepath.FromSlash(key))
		if err := os.MkdirAll(filepath.Dir(filename), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filename, []byte("protected"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	empty := historicalDirectory(t, files, version+"/fields/.tmp-protected-empty")
	listing := &gcIndexListing{prefix: store.parquetVersionRootPrefix("tenant-a"), scope: "test/tenants", beforeVersion: 10, duration: time.Hour}
	items, next, err := files.ListPage(context.WithValue(ctx, gcIndexListingKey{}, listing), listing.prefix, "", 512)
	if err != nil || next != "" {
		t.Fatalf("candidate page: %q %v", next, err)
	}
	seen := make(map[string]bool)
	for _, item := range items {
		seen[item.Key] = true
	}
	if !seen[orphan] {
		t.Fatalf("GC skipped business object in a temporary-prefixed directory: %q", orphan)
	}
	for _, key := range protected {
		if seen[key] {
			t.Fatalf("GC enumerated protected object: %q", key)
		}
	}
	if _, err := store.RunGC(ctx, "tenant-a", GCOptions{CleanupIndexOrphans: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := files.Get(ctx, orphan); !errors.Is(err, ErrNotFound) {
		t.Fatalf("dot business orphan was not reclaimed: %v", err)
	}
	for _, key := range protected {
		data, err := os.ReadFile(filepath.Join(files.root, filepath.FromSlash(key)))
		if err != nil || string(data) != "protected" {
			t.Fatalf("runtime/temp content changed: %q %q %v", key, data, err)
		}
	}
	if _, err := os.Stat(empty); err != nil {
		t.Fatalf("dot-directory rmdir protection was relaxed: %v", err)
	}
}
