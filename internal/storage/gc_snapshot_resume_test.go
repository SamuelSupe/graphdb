package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Flat snapshots sort by padded version, whereas sharded directories sort by
// unpadded version. A group finishes at its flat anchor, after its children.
func TestLocalGCResumesSnapshotGroupsAcrossPages(t *testing.T) {
	for _, tt := range []struct {
		name           string
		children       int
		dryRun, pinned bool
	}{
		{name: "group_resume", children: 513},
		{name: "group_resume_dry", children: 513, dryRun: true},
		{name: "group_resume_pinned", children: 513, pinned: true},
		{name: "retention_page_refill"},
		{name: "retention_page_refill_dry", dryRun: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dryRun := tt.dryRun
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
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
			const firstVersion = 9999
			const versions = firstVersion + 520
			manifest := Manifest{TenantID: "tenant-a", Version: versions, SnapshotVersion: versions,
				SnapshotKey:        store.snapshotKey("tenant-a", versions),
				SnapshotCatalogKey: store.snapshotCatalogKey("tenant-a", versions)}
			if err := putManifestFixture(ctx, store, "tenant-a", manifest); err != nil {
				t.Fatal(err)
			}
			// v9999 has enough children to yield inside RunGC. The cached flat
			// page must then resume at v10000, despite the reverse key order.
			want := make(map[string]bool)
			put := func(key string) {
				t.Helper()
				name, err := files.path(key)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(filepath.Dir(name), 0755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(name, []byte("snapshot fixture"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			for version := int64(firstVersion); version <= versions; version++ {
				keys := []string{store.snapshotKey("tenant-a", version)}
				if version >= versions-1 {
					keys = append(keys, store.snapshotCatalogKey("tenant-a", version))
				}
				for _, key := range keys {
					put(key)
					if version < versions-1 {
						want[key] = true
					}
				}
			}
			for i := range tt.children {
				key := fmt.Sprintf("%s/entities/pages/%04d.parquet", store.snapshotVersionPrefix("tenant-a", firstVersion), i)
				put(key)
				want[key] = true
			}
			if tt.pinned {
				release, err := store.PinReadView(ctx, "tenant-a")
				if err != nil {
					t.Fatal(err)
				}
				defer release()
			}
			cursor := ""
			seen := make(map[string]bool)
			deferred := 0
			for attempt := 0; ; attempt++ {
				if attempt > len(want)+5 {
					t.Fatal("GC did not complete")
				}
				report, err := store.RunGC(ctx, "tenant-a", GCOptions{KeepSnapshots: 2, MaxDeletes: 2048, DryRun: dryRun, CheckpointCursor: cursor})
				if err != nil {
					t.Fatalf("resume %q: %v", cursor, err)
				}
				deferred += report.Checkpoint.DeferredFiles
				keys := report.Checkpoint.DeletedKeys
				if dryRun {
					keys = report.Checkpoint.PlannedKeys
				}
				for _, key := range keys {
					if seen[key] || !want[key] || tt.pinned {
						t.Fatalf("duplicate or retained object processed: %s", key)
					}
					seen[key] = true
				}
				if report.Checkpoint.Completed {
					break
				}
				cursor = report.Checkpoint.NextCursor
			}
			if tt.pinned && deferred == 0 {
				t.Fatal("pinned files were not deferred")
			}
			for key := range want {
				if !seen[key] && !tt.pinned {
					t.Fatalf("old snapshot object skipped: %s", key)
				}
				_, err := files.Get(ctx, key)
				preserved := dryRun || tt.pinned
				if (preserved && err != nil) || (!preserved && !errors.Is(err, ErrNotFound)) {
					t.Fatalf("snapshot %s dry=%t: %v", key, dryRun, err)
				}
			}
			for version := int64(versions - 1); version <= versions; version++ {
				for _, key := range []string{store.snapshotKey("tenant-a", version), store.snapshotCatalogKey("tenant-a", version)} {
					if _, err := files.Get(ctx, key); err != nil {
						t.Fatalf("retained snapshot lost: %s: %v", key, err)
					}
				}
			}
		})
	}
}
