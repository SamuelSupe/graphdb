package storage

import (
	"context"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestIngestBatchAdvancesIndexesFromBatchBase(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "a", indexMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	initial, err := store.RebuildIndexes(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	reverseBefore, err := store.GetReverseIndexCatalog(ctx, "a", initial.Version)
	if err != nil {
		t.Fatal(err)
	}
	results, err := store.IngestDurableBatch(ctx, "a", []IngestBatchEntry{
		{Request: ingestEntityRequest("batch-1", "host:new-1")},
		{Request: ingestEntityRequest("batch-2", "host:new-2")},
		{Request: ingestEntityRequest("batch-3", "host:new-3")},
	})
	if err != nil {
		t.Fatal(err)
	}
	wantVersion := initial.Version + 3
	if len(results) != 3 || results[2].Version != wantVersion {
		t.Fatalf("results = %#v", results)
	}
	store.indexUpdateMu.Lock()
	tail := store.indexUpdateTails["a"]
	store.indexUpdateMu.Unlock()
	if tail != nil {
		<-tail
	}
	if err := store.ShutdownTasks(ctx); err != nil {
		t.Fatal(err)
	}
	catalog, _, err := store.getIndexCatalogForWriteWithMeta(ctx, "a")
	if err != nil || catalog.Version != wantVersion {
		t.Fatalf("index version = %d, want %d: %v", catalog.Version, wantVersion, err)
	}
	reverse, err := store.GetReverseIndexCatalog(ctx, "a", wantVersion)
	if err != nil {
		t.Fatal(err)
	}
	// Entity-only batches must advance the reverse catalog without rebuilding
	// immutable edge objects merely because several versions were published.
	for i, shard := range reverseBefore.EdgeShards {
		if reverse.EdgeShards[i].Objects[0].Key != shard.Objects[0].Key {
			t.Fatal("unchanged reverse shard was rebuilt")
		}
	}
	lookup := &PersistedIndexLookup{Store: store, TenantID: "a", Version: wantVersion, Catalog: catalog}
	if entity, ok, err := lookup.GetEntity(ctx, "host:new-3", nil); err != nil || !ok || entity.ID != "host:new-3" {
		t.Fatalf("new entity not indexed: %#v %v %v", entity, ok, err)
	}
	// A subsequent single-version commit must continue the same index chain.
	next, err := store.CommitWithReport(ctx, "a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:next", Kind: "host"}}}, CommitOptions{})
	if err != nil || len(next.IndexWarnings) != 0 {
		t.Fatalf("next commit = %#v, err=%v", next, err)
	}
}
