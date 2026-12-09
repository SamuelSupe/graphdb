package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestGCResumeMarksHistoricalCatalogPublishedAfterCandidateScan(t *testing.T) {
	for _, layout := range []struct {
		name string
		flat bool
	}{{"nested", false}, {"flat", true}} {
		t.Run(layout.name, func(t *testing.T) {
			ctx := context.Background()
			const tenant = "tenant-a"
			files := NewMemoryStore()
			store := NewTenantStore(files, "test")
			store.WriteEntityRecords = false
			t.Cleanup(func() { _ = store.ShutdownTasks(context.Background()) })
			for i := range 10 {
				if _, err := store.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: fmt.Sprintf("host:%d", i), Kind: "host"}}}, CommitOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := store.RebuildIndexes(ctx, tenant); err != nil {
				t.Fatal(err)
			}
			store.WriteIndexFlatLayout = layout.flat
			firstCandidate := store.parquetEntityPageVersionKey(tenant, 1, "first")
			firstData, err := marshalParquetEntityPage(ctx, EntityPageData{TenantID: tenant, Shard: "first", Version: 1, Entities: []graph.Entity{{ID: "host:old", Kind: "host"}}})
			if err != nil {
				t.Fatal(err)
			}
			if err := files.Put(ctx, firstCandidate, firstData); err != nil {
				t.Fatal(err)
			}
			writeLeaf := func(id string) *AdjacencyRef {
				t.Helper()
				root, err := store.updateAdjacency(ctx, tenant, store.adjacencyPrefix(tenant, 2, "out"), nil,
					[]adjacencyChange{{key: adjacencyKey{Endpoint: "host:hub", ID: id}}})
				if err != nil {
					t.Fatal(err)
				}
				return root
			}
			kept, orphan := writeLeaf("edge:kept"), writeLeaf("edge:orphan")
			options := GCOptions{CleanupIndexOrphans: true, MaxDeletes: 1}
			first, err := store.RunGC(ctx, tenant, options)
			if err != nil || !first.Checkpoint.Paused || first.Checkpoint.NextCursor == "" ||
				len(first.DeletedKeys) != 1 || first.DeletedKeys[0] != firstCandidate {
				t.Fatalf("first GC must pause before the adjacency nodes: %+v, %v", first, err)
			}

			// The immutable catalog is newer than the candidate snapshot. A
			// resumed pass must still mark every node reachable through it.
			history := IndexCatalog{TenantID: tenant, Version: 9, EdgeShards: []EdgeShard{{
				RelationType: "links", Shard: "0", EdgeCount: 1, AdjacencyRoot: kept,
			}}}
			data, err := marshalParquetIndexCatalog(ctx, history)
			if err != nil {
				t.Fatal(err)
			}
			hash, err := indexCatalogContentHash(history)
			if err != nil {
				t.Fatal(err)
			}
			historyKey := store.indexCatalogVersionHashKey(tenant, history.Version, hash)
			release, err := store.lockGCReadViews(ctx, tenant)
			if err != nil {
				t.Fatal(err)
			}
			view := store.gcView(tenant)
			err = files.Put(ctx, historyKey, data)
			block, _ := view.deletionBlock(store.adjacencyObjectKey(*kept))
			release()
			if err != nil {
				t.Fatal(err)
			}
			if block != gcDeletionRootChanged {
				t.Fatalf("publishing %q did not invalidate the old deletion proof", historyKey)
			}

			options.CheckpointCursor = first.Checkpoint.NextCursor
			options.MaxDeletes = 0
			final, err := store.RunGC(ctx, tenant, options)
			if err != nil || !final.Checkpoint.Completed {
				t.Fatalf("resume: %+v, %v", final, err)
			}
			for _, key := range []string{historyKey, store.adjacencyObjectKey(*kept)} {
				if _, err := files.Get(ctx, key); err != nil {
					t.Errorf("retained history lost %q: %v", key, err)
				}
			}
			if _, err := files.Get(ctx, store.adjacencyObjectKey(*orphan)); !errors.Is(err, ErrNotFound) {
				t.Errorf("unreferenced node survived the same GC: %v", err)
			}
		})
	}
}
