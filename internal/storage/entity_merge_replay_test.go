package storage

import (
	"errors"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

func TestLegacyEntityMergeReplayPreservesCurrentWrites(t *testing.T) {
	for _, segmented := range []bool{false, true} {
		name := "loose tail then direct commit"
		if segmented {
			name = "segmented tail then WAL batch"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			objects := NewMemoryStore()
			store := NewTenantStore(objects, "test")
			const tenant = "tenant-a"
			mutations := func(fieldRank, existenceRank int) graph.Mutations {
				return graph.Mutations{UpsertEntities: []graph.Entity{
					{ID: "host:field", Kind: "host", Source: "catalog", SourceRank: fieldRank, Fields: graph.Fields{"note": ""}},
					{ID: "host:existence", Kind: "host", Source: "catalog", SourceRank: existenceRank},
				}}
			}
			assertOwners := func(g *graph.Graph, fieldRank, existenceRank int) {
				t.Helper()
				fieldEntity, _ := g.Entities.Get("host:field")
				existenceEntity, _ := g.Entities.Get("host:existence")
				if fieldEntity.FieldSources["note"].Priority != fieldRank || existenceEntity.ExistenceSource == nil ||
					existenceEntity.ExistenceSource.Priority != existenceRank {
					t.Fatalf("ownership = %+v and %+v, want priorities %d and %d",
						fieldEntity.FieldSources["note"], existenceEntity.ExistenceSource, fieldRank, existenceRank)
				}
			}
			if _, err := store.Commit(ctx, tenant, mutations(10000, -1), CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			base, baseManifest, err := store.Load(ctx, tenant)
			if err != nil {
				t.Fatal(err)
			}
			historical := graph.Commit{
				ID: "historical", TenantID: tenant, Version: 2,
				CreatedAt: time.Unix(2, 0).UTC(), Mutations: mutations(9999, 9999),
			}
			expected := base.Clone()
			if err := expected.ReplayCommitInPlaceForStorage(historical, true); err != nil {
				t.Fatal(err)
			}
			assertOwners(expected, 9999, -1)
			history := baseManifest
			history.Version, history.HeadCommitID = historical.Version, historical.ID
			history.DataHash, err = expected.ContentHash()
			if err != nil {
				t.Fatal(err)
			}
			key := store.commitKey(tenant, historical.Version, historical.ID)
			history.CommitKeys = append(history.CommitKeys, key)
			if err := store.putCommitObjectIfAbsent(ctx, key, historical); err != nil {
				t.Fatal(err)
			}
			if segmented {
				ref, err := store.putCommitSegmentFromKeys(ctx, tenant, history.CommitKeys)
				if err != nil {
					t.Fatal(err)
				}
				history.CommitSegments, history.CommitKeys = []CommitSegmentRef{ref}, nil
			}
			currentGraph := base.Clone()
			if err := currentGraph.ApplyCommitInPlaceForStorage(historical); err != nil {
				t.Fatal(err)
			}
			current := history
			current.DataHash, err = currentGraph.ContentHash()
			if err != nil {
				t.Fatal(err)
			}
			if err := putManifestFixture(ctx, store, tenant, current); err != nil {
				t.Fatal(err)
			}
			reader := NewTenantStore(objects, "test")
			loadedCurrent, currentHead, err := reader.Load(ctx, tenant)
			if err != nil || currentHead.LegacyEntityMergeThrough != 0 {
				t.Fatalf("current cold load: manifest=%+v, err=%v", currentHead, err)
			}
			assertOwners(loadedCurrent, 10000, 9999)
			if err := putManifestFixture(ctx, store, tenant, history); err != nil {
				t.Fatal(err)
			}
			cold, loaded, err := reader.Load(ctx, tenant)
			if err != nil || loaded.DataHash != history.DataHash || loaded.LegacyEntityMergeThrough != 2 {
				t.Fatalf("historical cold load: manifest=%+v, err=%v", loaded, err)
			}
			assertOwners(cold, 9999, -1)

			store.deleteWriteCache(tenant)
			if segmented {
				// WAL batches publish a segment that must retain the same boundary.
				_, err = store.IngestDurableBatch(ctx, tenant, []IngestBatchEntry{
					{Request: ingestEntityRequest("next-batch", "host:new")},
				})
			} else {
				// A lower-priority empty field keeps its owner. A higher-priority
				// write takes existence ownership under the current rules.
				_, err = store.Commit(ctx, tenant, mutations(9998, 10001), CommitOptions{})
			}
			if err != nil {
				t.Fatal(err)
			}
			fresh := NewTenantStore(objects, "test")
			published, err := fresh.CurrentManifest(ctx, tenant)
			if err != nil || published.Version != 3 || published.LegacyEntityMergeThrough != 2 {
				t.Fatalf("published manifest=%+v, err=%v", published, err)
			}
			reloaded, _, err := fresh.Load(ctx, tenant)
			if err != nil {
				t.Fatal(err)
			}
			if segmented {
				assertOwners(reloaded, 9999, -1)
			} else {
				assertOwners(reloaded, 9999, 10001)
			}
			advanced, available, err := fresh.advanceGraphToManifest(ctx, tenant, base, baseManifest, published)
			if err != nil || !available {
				t.Fatalf("advance to mixed history: available=%v, err=%v", available, err)
			}
			gotHash, err := advanced.ContentHash()
			if err != nil || gotHash != published.DataHash {
				t.Fatalf("incremental hash=%q, want %q, err=%v", gotHash, published.DataHash, err)
			}

			// A mismatch still fails if neither merge behavior matches the manifest.
			corrupt := history
			corrupt.DataHash = baseManifest.DataHash
			if err := putManifestFixture(ctx, store, tenant, corrupt); err != nil {
				t.Fatal(err)
			}
			if _, _, err := fresh.Load(ctx, tenant); !errors.Is(err, errGraphContentHashMismatch) {
				t.Fatalf("corrupt cold load: %v", err)
			}
		})
	}
}
