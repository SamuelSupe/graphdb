package storage

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"
)

func TestGCIndexCompatLegacyCursorRestartsOnlyIndexPhase(t *testing.T) {
	files, store, observed := gcIndexScanFixture(t, 100)
	ctx := context.Background()
	protected := gcIndexScanPage(t, files, store, 1, "referenced")
	catalog, meta, err := store.getIndexCatalogWithMeta(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	catalog.EntityPages = append(catalog.EntityPages, EntityPageSpec{Shard: "referenced", Format: IndexFormatParquet,
		Objects: []IndexObject{{Key: protected}}})
	if _, err := store.putIndexCatalogWithMeta(ctx, "tenant-a", catalog, meta); err != nil {
		t.Fatal(err)
	}
	var orphans []string
	for _, version := range []int64{2, 9, 10} {
		orphans = append(orphans, gcIndexScanPage(t, files, store, version, fmt.Sprintf("orphan-%d", version)))
	}
	// In the old lexical order v10 precedes v2. Treating this raw cursor as
	// numeric would permanently skip v2 and v9 after an upgrade.
	options := GCOptions{CleanupIndexOrphans: true, MaxDeletes: 1, CheckpointCursor: orphans[2]}
	finished := false
	for range 20 {
		report, err := store.RunGC(ctx, "tenant-a", options)
		if err != nil {
			t.Fatal(err)
		}
		if report.Checkpoint.Completed {
			finished = true
			break
		}
		if report.Checkpoint.NextCursor == "" {
			t.Fatalf("paused without continuation: %+v", report.Checkpoint)
		}
		options.CheckpointCursor = report.Checkpoint.NextCursor
	}
	if !finished {
		t.Fatal("legacy continuation did not finish")
	}
	var deleted []string
	for _, key := range observed.deleted {
		for _, orphan := range orphans {
			if key == orphan {
				deleted = append(deleted, key)
			}
		}
	}
	if !reflect.DeepEqual(deleted, orphans) {
		t.Fatalf("legacy cursor skipped or reordered earlier numeric versions: %v", deleted)
	}
	if _, err := files.Get(ctx, protected); err != nil {
		t.Fatalf("legacy restart removed a referenced old version: %v", err)
	}
}

func TestGCIndexCompatRejectsMalformedAndForeignCursor(t *testing.T) {
	files, store, _ := gcIndexScanFixture(t, 10)
	orphan := gcIndexScanPage(t, files, store, 2, "orphan")
	prefix := store.parquetVersionRootPrefix("tenant-a")
	foreign := store.parquetVersionRootPrefix("tenant-b")
	for name, cursor := range map[string]string{
		"malformed": prefix + gcIndexCursorMarker + "not-a-cursor",
		"foreign":   encodeGCIndexCursor(foreign, foreign+"v2/", false),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := store.RunGC(context.Background(), "tenant-a", GCOptions{CleanupIndexOrphans: true, CheckpointCursor: cursor})
			if !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("invalid cursor accepted: %v", err)
			}
			if _, err := files.Get(context.Background(), orphan); err != nil {
				t.Fatalf("invalid cursor changed files: %v", err)
			}
		})
	}
}

func TestGCIndexCompatReplicatedTraversalRetainsLegacyCursor(t *testing.T) {
	for _, mode := range []string{"raft_store", "replicated_context", "replicated_file_store"} {
		t.Run(mode, func(t *testing.T) {
			files, store, _ := gcIndexScanFixture(t, 100)
			ctx := context.Background()
			keys := []string{
				gcIndexScanPage(t, files, store, 2, "orphan"),
				gcIndexScanPage(t, files, store, 10, "orphan"),
			}
			if mode == "raft_store" {
				store.ReplicationMode = true
			} else if mode == "replicated_file_store" {
				files.replicatedWrites.Store(true)
			} else {
				ctx = ReplicatedContext(ctx, "gc-index-compat", time.Now())
			}
			prefix := store.parquetVersionRootPrefix("tenant-a")
			encoded := encodeGCIndexCursor(prefix, prefix, false)
			if _, err := store.RunGC(ctx, "tenant-a", GCOptions{CleanupIndexOrphans: true, CheckpointCursor: encoded}); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("replicated traversal accepted local cursor: %v", err)
			}
			for _, key := range keys {
				if _, err := files.Get(context.Background(), key); err != nil {
					t.Fatalf("rejected cursor changed files: %v", err)
				}
			}
			if mode == "replicated_file_store" {
				// The file-store gate alone must disable numeric candidate
				// traversal. HA mutations need a committed Raft application, so
				// verify its read-only legacy listing without simulating a commit.
				scan := &gcIndexListing{prefix: prefix, beforeVersion: 100, dryRun: true}
				page, next, err := files.ListPage(context.WithValue(ctx, gcIndexListingKey{}, scan), prefix, "", 1)
				if err != nil || len(page) != 1 || page[0].Key != keys[1] || next != keys[1] {
					t.Fatalf("replicated file store did not keep lexical pagination: %v %q %v", page, next, err)
				}
				return
			}
			report, err := store.RunGC(ctx, "tenant-a", GCOptions{CleanupIndexOrphans: true, MaxDeletes: 1})
			if err != nil {
				t.Fatal(err)
			}
			if !report.Checkpoint.Paused || report.Checkpoint.NextCursor == "" {
				t.Fatalf("legacy path did not return a continuation: %+v", report.Checkpoint)
			}
			if _, _, encoded := decodeGCIndexCursor(report.Checkpoint.NextCursor); encoded {
				t.Fatalf("replicated traversal emitted local cursor: %+v", report.Checkpoint)
			}
			if _, err := files.Get(context.Background(), keys[1]); !errors.Is(err, ErrNotFound) {
				t.Fatalf("legacy lexical first version v10 was not removed: %v", err)
			}
			if _, err := files.Get(context.Background(), keys[0]); err != nil {
				t.Fatalf("legacy page also consumed v2: %v", err)
			}
		})
	}
}

func TestGCIndexCompatNumericAndLexicalCacheIsolation(t *testing.T) {
	files, store, _ := gcIndexScanFixture(t, 101)
	ctx := context.Background()
	prefix := store.parquetVersionRootPrefix("tenant-a")
	var keys []string
	for _, version := range []int64{2, 9, 10} {
		key := store.parquetVersionPrefix("tenant-a", version) + "/file"
		if err := files.Put(ctx, key, []byte("keep")); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
	}
	wantLexical, err := files.List(ctx, prefix)
	if err != nil {
		t.Fatal(err)
	}
	lease := files.gcEnumeration.acquire(store.tenantObjectPrefix("tenant-a"), GCOptions{CleanupIndexOrphans: true}, time.Now())
	if lease == nil {
		t.Fatal("cannot acquire enumeration cache")
	}
	defer lease.finish("", false, time.Now())
	ctx = context.WithValue(ctx, gcEnumerationKey{}, lease)
	ordered := func(after string) ([]ObjectInfo, string, error) {
		scan := &gcIndexListing{prefix: prefix, scope: "test/tenants", beforeVersion: 101, dryRun: true,
			maxSteps: 10000, duration: time.Hour}
		return files.ListPage(context.WithValue(ctx, gcIndexListingKey{}, scan), prefix, after, 1)
	}
	first, cursor, err := ordered("")
	if err != nil || len(first) != 1 || first[0].Key != keys[0] {
		t.Fatalf("numeric first page: %v %q %v", first, cursor, err)
	}
	lexical, lexCursor, err := files.ListPage(ctx, prefix, "", 1)
	if err != nil || len(lexical) != 1 || lexical[0].Key != keys[2] {
		t.Fatalf("numeric cache contaminated ordinary listing: %v %v", lexical, err)
	}
	next, _, err := ordered(cursor)
	if err != nil || len(next) != 1 || next[0].Key != keys[1] {
		t.Fatalf("ordinary cache contaminated numeric continuation: %v %v", next, err)
	}
	actualLexical := append([]ObjectInfo(nil), lexical...)
	for lexCursor != "" {
		lexical, lexCursor, err = files.ListPage(ctx, prefix, lexCursor, 1)
		if err != nil {
			t.Fatal(err)
		}
		actualLexical = append(actualLexical, lexical...)
	}
	if !reflect.DeepEqual(actualLexical, wantLexical) {
		t.Fatalf("ordinary lexical continuation changed: %v, want %v", actualLexical, wantLexical)
	}
}
