package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

// Flat snapshots sort by padded version, whereas sharded directories sort by
// unpadded version. A group finishes at its flat anchor, after its children.
func TestLocalGCResumesSnapshotGroupsAcrossPages(t *testing.T) {
	for _, tt := range []struct {
		name           string
		children       int
		dryRun, pinned bool
		remote         bool
	}{
		{name: "group_resume", children: 513},
		{name: "group_resume_dry", children: 513, dryRun: true},
		{name: "group_resume_pinned", children: 513, pinned: true},
		{name: "retention_page_refill"},
		{name: "retention_page_refill_dry", dryRun: true},
		{name: "remote_short_first_page", children: 513, remote: true},
		{name: "remote_retention_refill", dryRun: true, remote: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dryRun := tt.dryRun
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			files := NewMemoryStore()
			store := NewTenantStore(files, "test")
			store.s3IndexOptimizations = tt.remote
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
				if err := files.Put(ctx, key, []byte("snapshot fixture")); err != nil {
					t.Fatal(err)
				}
			}
			for version := int64(firstVersion); version <= versions; version++ {
				key := store.snapshotKey("tenant-a", version)
				put(key)
				if version < versions-1 {
					want[key] = true
				} else if _, err := store.putShardedSnapshot(ctx, "tenant-a", graph.Snapshot{Version: version}); err != nil {
					t.Fatal(err)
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

func TestS3GCSnapshotBatchResumesWithFreshRetention(t *testing.T) {
	ctx := context.Background()
	const tenant = "tenant-a"
	files := &indexCandidateTestStore{MemoryStore: NewMemoryStore()}
	s := NewTenantStore(files, "test")
	s.s3IndexOptimizations = true
	if _, err := s.CreateTenant(ctx, tenant, TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	m := Manifest{TenantID: tenant, Version: 4, SnapshotVersion: 4,
		SnapshotKey: s.snapshotKey(tenant, 4), SnapshotCatalogKey: s.snapshotCatalogKey(tenant, 4)}
	if err := putManifestFixture(ctx, s, tenant, m); err != nil {
		t.Fatal(err)
	}
	for v := int64(1); v <= 4; v++ {
		if err := files.Put(ctx, s.snapshotKey(tenant, v), []byte("snapshot fixture")); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.putShardedSnapshot(ctx, tenant, graph.Snapshot{Version: m.SnapshotVersion}); err != nil {
		t.Fatal(err)
	}
	var children []string
	for i := range 70 {
		key := fmt.Sprintf("%s/entities/%03d.parquet", s.snapshotVersionPrefix(tenant, 1), i)
		if err := files.Put(ctx, key, []byte("child")); err != nil {
			t.Fatal(err)
		}
		children = append(children, key)
	}
	anchor := s.snapshotKey(tenant, 1)
	partial := errors.New("indeterminate delete")
	batches := 0
	files.deleteBatch = func(ctx context.Context, keys []string) error {
		batches++
		for _, key := range keys {
			if key == anchor {
				t.Fatal("flat anchor removed with children")
			}
		}
		if _, err := files.Get(ctx, anchor); err != nil {
			t.Fatal("flat anchor removed before children", err)
		}
		if batches == 1 {
			if err := files.MemoryStore.Delete(ctx, keys[0]); err != nil {
				t.Fatal(err)
			}
			return partial
		}
		return files.MemoryStore.DeleteBatch(ctx, keys)
	}
	opts := GCOptions{KeepSnapshots: 2, MaxDeletes: 32}
	r, err := s.RunGC(ctx, tenant, opts)
	if !errors.Is(err, partial) || r.Checkpoint.Deleted != 0 {
		t.Fatalf("ambiguous batch acknowledged: %+v %v", r, err)
	}
	r, err = s.RunGC(ctx, tenant, opts)
	if err != nil || !r.Checkpoint.Paused || r.Checkpoint.Deleted != 32 || batches != 2 {
		t.Fatalf("expected one bounded batch on retry: batches=%d %+v %v", batches, r.Checkpoint, err)
	}
	opts.CheckpointCursor = r.Checkpoint.NextCursor
	// The resumed group is now retained. It must keep the remaining
	// children and the anchor even when the catalog is absent.
	opts.KeepSnapshots = 4
	r, err = s.RunGC(ctx, tenant, opts)
	if err != nil || r.Checkpoint.Deleted != 0 || !r.Checkpoint.Completed {
		t.Fatalf("changed retention ignored: %+v %v", r.Checkpoint, err)
	}
	for _, key := range append(children[33:], anchor) {
		if _, err := files.Get(ctx, key); err != nil {
			t.Fatalf("lost %s: %v", key, err)
		}
	}
	opts = GCOptions{KeepSnapshots: 2}
	r, err = s.RunGC(ctx, tenant, opts)
	if err != nil || !r.Checkpoint.Completed || r.Checkpoint.Deleted != 39 {
		t.Fatalf("final cleanup: %+v %v", r.Checkpoint, err)
	}
	if _, err := files.Get(ctx, anchor); !errors.Is(err, ErrNotFound) {
		t.Fatalf("anchor still present: %v", err)
	}
}
