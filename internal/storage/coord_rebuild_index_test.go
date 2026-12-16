package storage

import (
	"errors"
	"fmt"
	"net/url"
	"path"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestCoordRebuildDoesNotJoinIndexesAcrossGraphResets(t *testing.T) {
	for _, tc := range []struct {
		name                           string
		tombstone, archived, unchanged bool
		baseSnapshot, freshIndex       bool
	}{
		{name: "unversioned index archive after rollback"},
		{name: "control archive after rollback", archived: true},
		{name: "cached catalog before manifest deletion", tombstone: true, archived: true},
		{name: "unversioned index before manifest deletion", tombstone: true},
		{name: "base snapshot before rollback", baseSnapshot: true},
		{name: "index rebuilt after rollback", unchanged: true, archived: true, freshIndex: true},
		{name: "normal legacy recovery", unchanged: true},
		{name: "normal control recovery", unchanged: true, archived: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			files := NewMemoryStore()
			const p = "prod"
			const tenant = "t"
			const root = "prod/tenants/t"
			old := NewTenantStore(files, p)
			defer old.StopBackground()
			commit, err := old.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: "old", Kind: "host"}}}, CommitOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := old.RebuildIndexes(ctx, tenant); err != nil {
				t.Fatal(err)
			}
			put := func(key string, raw []byte) {
				t.Helper()
				if err := files.Put(ctx, key, raw); err != nil {
					t.Fatal(err)
				}
			}
			archive := func(m Manifest, rev int) {
				t.Helper()
				raw, err := marshalParquetManifest(ctx, m)
				if err != nil {
					t.Fatal(err)
				}
				put(fmt.Sprintf("%s/manifests/%020d-r%020d-e1-s%d-a.parquet", root, m.Version, rev, m.SnapshotVersion), raw)
			}
			var base []coord.Entry
			if tc.archived || tc.baseSnapshot {
				for _, key := range []string{"indexes/catalog.parquet", "extensions/v1.1/reverse-index/catalog.json"} {
					raw, err := files.Get(ctx, path.Join(root, key))
					if err != nil {
						t.Fatal(err)
					}
					if tc.baseSnapshot {
						base = append(base, coord.Entry{Key: coordKVKey(path.Join(root, key)), Revision: 7, Value: raw})
					} else {
						put(path.Join(root, controlArchivesDirName, url.PathEscape(key), "r00000000000000000007-put-a.bin"), raw)
					}
				}
			}
			want := "old"
			prior := Manifest{TenantID: tenant, Version: 9, SnapshotVersion: 9, SnapshotKey: old.snapshotKey(tenant, 9)}
			if tc.unchanged {
				if tc.freshIndex {
					// The index PUT at r7 belongs to the new graph at r6.
					archive(prior, 4)
				}
				archive(commit, 6)
			} else {
				if tc.tombstone {
					put(root+"/control-archives/manifest.parquet/r00000000000000000009-del-a.bin", nil)
				} else if tc.baseSnapshot {
					raw, err := marshalParquetManifest(ctx, prior)
					if err != nil {
						t.Fatal(err)
					}
					base = append(base, coord.Entry{Key: coordKVKey(old.manifestKey(tenant)), Revision: 8, Value: raw})
					putCoordRecoverySnapshot(t, files, 8, 8, base...)
				} else {
					archive(prior, 8)
				}
				want = "new"
				g := graph.New()
				restored := graph.Commit{
					ID: "restored", Version: 1, TenantID: tenant, CreatedAt: time.Now().UTC(),
					Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: want, Kind: "host"}}},
				}
				if err := g.ApplyCommitInPlaceForStorageWithOptions(restored, graph.ApplyOptions{}); err != nil {
					t.Fatal(err)
				}
				key := old.snapshotKey(tenant, 1)
				if err := old.putSnapshotRecordIfAbsentOrEquivalent(ctx, key, snapshotRecord{LayoutVersion: CurrentObjectLayoutVersion, TenantID: tenant, Snapshot: g.SnapshotForStorage()}); err != nil {
					t.Fatal(err)
				}
				digest, err := g.ContentHash()
				if err != nil {
					t.Fatal(err)
				}
				archive(Manifest{TenantID: tenant, Version: 1, SnapshotVersion: 1, SnapshotKey: key, DataHash: digest}, 10)
			}
			dst := t.TempDir()
			report, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{Blobs: files, Prefix: p, DataDir: dst})
			if err != nil || len(report.Tenants) != 1 {
				t.Fatalf("recovery: %+v %v", report, err)
			}
			eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageLocal, DataDir: dst, DisableBackgroundLoop: true})
			if err != nil {
				t.Fatal(err)
			}
			defer eng.Close()
			rebuilt, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{Blobs: files, Prefix: p, Coord: eng})
			if err != nil {
				t.Fatal(err)
			}
			defer rebuilt.CloseArchive(ctx)
			r := NewTenantStore(rebuilt, p)
			defer r.StopBackground()
			full, m, err := r.Load(ctx, tenant)
			if err != nil || m.Version != 1 {
				t.Fatalf("cold load %+v %v", m, err)
			}
			if _, ok := full.Entities.Get(want); !ok {
				t.Fatal("wrong restored graph")
			}
			got, err := r.ListEntities(ctx, tenant, EntityScanOptions{MinVersion: 1})
			if err != nil || len(got.Entities) != 1 || got.Entities[0].ID != want || tc.unchanged && !got.IndexedRead {
				t.Errorf("cold graph contains %q but scan returned %+v err=%v", want, got, err)
			}
			if tc.archived || tc.baseSnapshot {
				_, err := r.GetReverseIndexCatalog(ctx, tenant, 1)
				if (tc.unchanged && err != nil) || (!tc.unchanged && !errors.Is(err, ErrNotFound)) {
					t.Errorf("reverse catalog still crosses a reset, err=%v", err)
				}
			}
		})
	}
}
