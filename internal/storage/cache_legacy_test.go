package storage

import (
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestReaderCacheLegacyHeadAfterSnapshotPathReuse(t *testing.T) {
	for _, tc := range []struct {
		name, digest string
		advance      bool
	}{{"missing and newer", "", true}, {"unknown and newer", "obsolete:unchecked", true}, {"unknown same version", "obsolete:unchecked", false}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			objects := NewMemoryStore()
			w := NewTenantStore(objects, "test")
			defer w.StopBackground()
			const tenant = "tenant-a"
			appendNode := func(id string) {
				t.Helper()
				if _, err := w.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: id, Kind: "node"}}}, CommitOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			snapshot := func(id string) {
				t.Helper()
				if _, err := w.CreateTenant(ctx, tenant, TenantCreateOptions{}); err != nil {
					t.Fatal(err)
				}
				appendNode(id)
				if _, err := w.Compact(ctx, tenant); err != nil {
					t.Fatal(err)
				}
			}
			publishLegacy := func() Manifest {
				t.Helper()
				head, meta, err := w.getManifest(ctx, tenant)
				if err != nil {
					t.Fatal(err)
				}
				head.DataHash = tc.digest
				if !tc.advance {
					head.HeadCommitID = ""
				}
				if err := w.putManifest(ctx, tenant, head, meta); err != nil {
					t.Fatal(err)
				}
				return head
			}
			snapshot("old")
			if !tc.advance {
				publishLegacy()
			}
			r := NewTenantStore(newCITypeCatalogReadStore(objects), "test")
			defer r.StopBackground()
			cache := NewReaderCache(r, time.Minute)
			defer cache.Close()
			_, old, err := cache.LoadAtLeast(ctx, tenant, 1)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := w.PurgeTenant(ctx, tenant, true); err != nil {
				t.Fatal(err)
			}
			snapshot("new")
			if tc.advance {
				appendNode("tail")
			}
			head := publishLegacy()
			if head.SnapshotCatalogKey == "" || head.SnapshotCatalogKey != old.SnapshotCatalogKey {
				t.Fatalf("snapshot path not reused: %q %q", old.SnapshotCatalogKey, head.SnapshotCatalogKey)
			}
			cold := NewTenantStore(objects, "test")
			defer cold.StopBackground()
			want, _, err := cold.Load(ctx, tenant)
			if err != nil {
				t.Fatal(err)
			}
			got, m, err := cache.Refresh(ctx, tenant)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := want.Entities.Get("new"); !ok {
				t.Fatal("cold read did not recover recreated version")
			}
			_, ok := got.Entities.Get("new")
			_, stale := got.Entities.Get("old")
			_, latest := got.Entities.Get("tail")
			if !ok || stale || latest != tc.advance || m.Version != head.Version {
				t.Errorf("warm v%d old=%t new=%t tail=%t", m.Version, stale, ok, latest)
			}
		})
	}
}

func TestLegacySnapshotBaseInferredAfterManifestChecksum(t *testing.T) {
	ctx := t.Context()
	objects := NewMemoryStore()
	w := NewTenantStore(objects, "test")
	defer w.StopBackground()
	const tenant = "tenant-a"
	if _, err := w.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: "a", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Compact(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: "b", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	head, meta, err := w.getManifest(ctx, tenant)
	if err != nil || head.SnapshotVersion != 1 || head.SnapshotCatalogKey == "" {
		t.Fatalf("snapshot: %+v %v", head, err)
	}
	head.SnapshotVersion = 0
	if err := w.putManifest(ctx, tenant, head, meta); err != nil {
		t.Fatal(err)
	}
	cold := NewTenantStore(objects, "test")
	defer cold.StopBackground()
	g, _, err := cold.Load(ctx, tenant)
	if err != nil || g.Version != 2 {
		t.Fatalf("legacy base with tail: %v", err)
	}
}
