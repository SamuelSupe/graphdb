package storage

import (
	"fmt"
	"path"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestHistoryDiscoveryDoesNotPromoteOrDeleteStagedObjects(t *testing.T) {
	for _, segment := range []bool{false, true} {
		t.Run(fmt.Sprint("segment=", segment), func(t *testing.T) {
			ctx := t.Context()
			mem := NewMemoryStore()
			s := NewTenantStore(mem, "prod")
			defer s.StopBackground()
			const tenant = "t"
			if _, err := s.InitTenant(ctx, tenant); err != nil {
				t.Fatal(err)
			}
			c := graph.Commit{TenantID: tenant, Version: 1, ID: "staged", Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "unpublished", Kind: "host"}}}}
			key := s.commitKey(tenant, c.Version, c.ID)
			if segment {
				ref, err := s.putCommitSegment(ctx, tenant, []commitSegmentItem{{Key: key, Commit: c}})
				if err != nil {
					t.Fatal(err)
				}
				key = ref.Key
			} else if err := s.putCommitObjectIfAbsent(ctx, key, c); err != nil {
				t.Fatal(err)
			}
			// Leave a byte-exact copy under a staging subdirectory only.
			staged := path.Join(path.Dir(key), "staging", path.Base(key))
			raw, err := mem.Get(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			if err := mem.Put(ctx, staged, raw); err != nil {
				t.Fatal(err)
			}
			if err := mem.Delete(ctx, key); err != nil {
				t.Fatal(err)
			}
			if got, err := s.discoverRetainedCommitsRange(ctx, tenant, Manifest{TenantID: tenant, Version: 2}, 1, 1); err != nil || len(got) != 0 {
				t.Errorf("unpublished commit surfaced in version history: count=%d err=%v", len(got), err)
			}
			if got, err := s.RecoverTenant(ctx, tenant); err != nil || got.Recovered != 0 {
				t.Errorf("staged data was treated as durable: %+v err=%v", got, err)
			}
			if _, err := s.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: "real", Kind: "host"}}}, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Compact(ctx, tenant); err != nil {
				t.Fatal(err)
			}
			if _, err := s.CleanupCommits(ctx, tenant); err != nil {
				t.Fatal(err)
			}
			if _, err := mem.Get(ctx, staged); err != nil {
				t.Errorf("unrelated staged object was retired: %v", err)
			}
		})
	}
}

func TestSnapshotRetentionCountsOnlyRealAnchors(t *testing.T) {
	for _, remote := range []bool{false, true} {
		t.Run(fmt.Sprint("paged=", remote), func(t *testing.T) {
			ctx := t.Context()
			mem := NewMemoryStore()
			s := NewTenantStore(mem, "prod")
			defer s.StopBackground()
			s.s3IndexOptimizations = remote
			const tenant = "t"
			appendNode := func(id string) {
				t.Helper()
				if _, err := s.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: id, Kind: "host"}}}, CommitOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			for _, id := range []string{"a", "b"} {
				appendNode(id)
				if _, err := s.Compact(ctx, tenant); err != nil {
					t.Fatal(err)
				}
			}
			appendNode("c")
			head, err := s.CurrentManifest(ctx, tenant)
			if err != nil {
				t.Fatal(err)
			}
			foreign := []string{
				s.snapshotPrefix(tenant) + "copy/" + path.Base(s.snapshotKey(tenant, 3)),
				s.snapshotVersionPrefix(tenant, 3) + "/copy/catalog.parquet",
			}
			for _, key := range foreign {
				if err := mem.Put(ctx, key, []byte("not a snapshot")); err != nil {
					t.Fatal(err)
				}
			}
			anchor, err := s.computePITRAnchorSnapshotVersionLocked(ctx, tenant, head, time.Now().Add(time.Hour))
			if err != nil || anchor != 2 {
				t.Errorf("wanted real PITR base 2, got %d err=%v", anchor, err)
			}
			report, err := s.RunGC(ctx, tenant, GCOptions{KeepSnapshots: 2})
			if err != nil {
				t.Fatal(err)
			}
			if report.DeletedSnapshots != 0 {
				t.Errorf("foreign key displaced a retained snapshot: %v", report.DeletedKeys)
			}
			if _, err := mem.Get(ctx, s.snapshotKey(tenant, 1)); err != nil {
				t.Error("oldest retained snapshot lost", err)
			}
		})
	}
}
