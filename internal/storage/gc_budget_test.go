package storage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLocalGCTimeBudgetResumesRetainedPages(t *testing.T) {
	for _, replicated := range []bool{false, true} {
		t.Run(fmt.Sprintf("replicated_%t", replicated), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			files, err := OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			store := NewTenantStore(files, "test")
			if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
				t.Fatal(err)
			}
			prefix := store.tenantObjectPrefix("tenant-a") + "ingest/source/batches/collector/"
			for i := range 1300 {
				name, err := files.path(fmt.Sprintf("%s%04d.parquet", prefix, i))
				if err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(filepath.Dir(name), 0755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(name, []byte("retained result"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if replicated {
				ctx = ReplicatedContext(ctx, "gc-budget", time.Now())
			}
			options := GCOptions{MaxDeletes: 1024, MaxDuration: time.Nanosecond, DeadLetterMaxAge: time.Hour}
			visited, calls := 0, 0
			for {
				calls++
				if calls > 20 {
					t.Fatal("budgeted GC made no progress")
				}
				report, err := store.RunGC(ctx, "tenant-a", options)
				if err != nil {
					t.Fatal(err)
				}
				visited += report.Checkpoint.VisitedObjects
				if report.Checkpoint.Deleted != 0 {
					t.Fatal("deleted retained ingest results")
				}
				if report.Checkpoint.Completed {
					break
				}
				if !report.Checkpoint.Paused || report.Checkpoint.NextCursor == "" || report.Checkpoint.NextCursor == options.CheckpointCursor {
					t.Fatalf("no resumable progress: %+v", report.Checkpoint)
				}
				options.CheckpointCursor = report.Checkpoint.NextCursor
			}
			// A final retained page can be revalidated during a later phase's
			// listing handoff. Earlier pages must not be rescanned on each turn.
			if visited < 1300 || visited > 2600 {
				t.Fatalf("visited=%d, want a bounded scan of 1300 retained objects", visited)
			}
			if replicated && calls != 1 {
				t.Fatal("wall clock budget changed replicated cleanup")
			}
			if !replicated && calls <= 1 {
				t.Fatal("retained pages exhausted the entire scan in one turn")
			}
			remaining, err := files.List(ctx, prefix)
			if err != nil || len(remaining) != 1300 {
				t.Fatalf("retained files=%d err=%v", len(remaining), err)
			}
		})
	}
}

func TestGCSnapshotCursorOrderStillRejectsStalls(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	flat := store.snapshotKey("tenant-a", 9)
	child := store.snapshotVersionPrefix("tenant-a", 9) + "/entities/pages/ff.parquet"
	nextChild := store.snapshotVersionPrefix("tenant-a", 10) + "/catalog.parquet"
	for _, tt := range []struct {
		previous, next string
		advanced       bool
	}{
		{child, flat, true}, {flat, nextChild, true}, {child, nextChild, true},
		{flat, flat, false}, {child, child, false}, {flat, child, false},
		{store.snapshotKey("tenant-a", 10), flat, false},
	} {
		if got := store.gcCursorAdvanced("tenant-a", tt.previous, tt.next); got != tt.advanced {
			t.Fatalf("%s -> %s: advanced=%t want=%t", tt.previous, tt.next, got, tt.advanced)
		}
	}
}
