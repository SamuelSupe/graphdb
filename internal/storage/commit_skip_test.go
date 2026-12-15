package storage

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestUpgradedNoopWritesReuseIdentityIndex(t *testing.T) {
	for _, batch := range []bool{false, true} {
		t.Run(fmt.Sprintf("batch=%t", batch), func(t *testing.T) {
			ctx := context.Background()
			store := NewTenantStore(NewMemoryStore(), "test")
			write := func(ctx context.Context, index int) bool {
				t.Helper()
				if batch {
					results, err := store.IngestDurableBatch(ctx, "tenant", []IngestBatchEntry{{Request: ingestEntityRequest(fmt.Sprintf("batch-%d", index), "host:1")}})
					if err != nil {
						t.Fatal(err)
					}
					return results[0].Skipped
				}
				result, err := store.CommitWithReport(ctx, "tenant", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}}}, CommitOptions{})
				if err != nil {
					t.Fatal(err)
				}
				return result.Skipped
			}
			if write(LegacyIdentityContext(ctx), 0) {
				t.Fatal("seed skipped")
			}
			original, ok := store.getWriteCache("tenant")
			if !ok {
				t.Fatal("seed write cache missing")
			}
			originalEntity, _ := original.Graph.GetEntityByReference("host:1")
			if !write(ctx, 1) {
				t.Fatal("first upgraded write changed graph")
			}
			first, ok := store.getWriteCache("tenant")
			if !ok {
				t.Fatal("write cache missing")
			}
			if !write(ctx, 2) {
				t.Fatal("repeated write changed graph")
			}
			second, ok := store.getWriteCache("tenant")
			if !ok || first.Graph != second.Graph || second.Graph.Version != 1 {
				t.Fatal("no-op rebuilt upgraded graph or changed version")
			}
			currentEntity, _ := second.Graph.GetEntityByReference("host:1")
			if !reflect.DeepEqual(originalEntity, currentEntity) {
				t.Fatal("skipped upgrade changed entity timestamps, versions or ownership")
			}
		})
	}
}

func TestInitTenantConcurrentFirstLoadAndCommit(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.InitTenant(ctx, "tenant-a"); err != nil {
		t.Fatalf("init tenant: %v", err)
	}
	start := make(chan struct{})
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		_, _, err := store.Load(ctx, "tenant-a")
		errs <- err
	}()
	go func() {
		defer wg.Done()
		<-start
		_, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{}, CommitOptions{})
		errs <- err
	}()
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent first operation: %v", err)
		}
	}
}

func TestCommitSkipsWhenContentHashUnchanged(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	mutations := graph.Mutations{UpsertEntities: []graph.Entity{{
		Kind: "host", Source: "agent", ExternalID: "i-1", Fields: graph.Fields{"hostname": "app-01"},
	}}}
	first, err := store.CommitWithReport(ctx, "tenant-a", mutations, CommitOptions{})
	if err != nil {
		t.Fatalf("first commit: %v", err)
	}
	if first.Skipped || first.Version != 1 || first.DataHash == "" {
		t.Fatalf("first result = %#v, want committed version 1 with data hash", first)
	}
	g, _, err := store.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("load committed graph: %v", err)
	}
	expectedHash, err := g.ContentHash()
	if err != nil {
		t.Fatalf("legacy content hash: %v", err)
	}
	if first.DataHash != expectedHash {
		t.Fatalf("data_hash = %q, want legacy logical hash %q", first.DataHash, expectedHash)
	}

	second, err := store.CommitWithReport(ctx, "tenant-a", mutations, CommitOptions{})
	if err != nil {
		t.Fatalf("second commit: %v", err)
	}
	if !second.Skipped {
		t.Fatalf("second result = %#v, want skipped", second)
	}
	if second.Version != 1 || second.ReadableVersion != 1 || second.ReadAfterCommitID != "" {
		t.Fatalf("skipped result = %#v, want current version 1 without commit id", second)
	}
	if second.DataHash != first.DataHash {
		t.Fatalf("skipped hash = %q, want %q", second.DataHash, first.DataHash)
	}
	manifest, err := store.CurrentManifest(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("manifest: %v", err)
	}
	if manifest.Version != 1 || len(manifest.CommitKeys) != 1 {
		t.Fatalf("manifest after skip = %#v, want original single commit", manifest)
	}
	if manifest.DataHash != first.DataHash {
		t.Fatalf("manifest data hash = %q, want %q", manifest.DataHash, first.DataHash)
	}

	changed, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{
		Kind: "host", Source: "agent", ExternalID: "i-1", Fields: graph.Fields{"hostname": "app-02"},
	}}}, CommitOptions{})
	if err != nil {
		t.Fatalf("changed commit: %v", err)
	}
	if changed.Skipped || changed.Version != 2 || changed.DataHash == first.DataHash {
		t.Fatalf("changed result = %#v, want committed version 2 with new hash", changed)
	}
}

func TestCommitPreservesDataHashWhenLoadingLegacyManifest(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	writer := NewTenantStore(objects, "test")
	mutations := graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}
	first, err := writer.CommitWithReport(ctx, "tenant-a", mutations, CommitOptions{})
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	manifest, meta, err := writer.getManifest(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("get manifest: %v", err)
	}
	manifest.DataHash = ""
	if _, err := writer.putManifestMeta(ctx, "tenant-a", manifest, meta); err != nil {
		t.Fatalf("write legacy manifest: %v", err)
	}

	cold := NewTenantStore(objects, "test")
	cold.InstanceID = writer.InstanceID
	replay, err := cold.CommitWithReport(ctx, "tenant-a", mutations, CommitOptions{})
	if err != nil {
		t.Fatalf("cold no-op commit: %v", err)
	}
	if !replay.Skipped || replay.DataHash != first.DataHash {
		t.Fatalf("legacy manifest replay = %#v, want skipped hash %q", replay, first.DataHash)
	}
}

func TestCommitSkipsWhenAppendUniqueAddsNoElements(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "host", Fields: map[string]graph.FieldSpec{
			"tags": {Type: "array", MergeStrategy: graph.FieldMergeAppendUnique},
		}}},
		UpsertEntities: []graph.Entity{{
			ID: "host:a", Kind: "host", Fields: graph.Fields{"tags": []any{"abc"}},
		}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("seed commit: %v", err)
	}
	second, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{
		ID: "host:a", Kind: "host", Fields: graph.Fields{"tags": []any{"abc"}},
	}}}, CommitOptions{})
	if err != nil {
		t.Fatalf("second commit: %v", err)
	}
	if !second.Skipped || second.Version != 1 {
		t.Fatalf("second result = %#v, want skipped at version 1", second)
	}
}

func TestCommitFingerprintStableAfterColdSnapshotLoad(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	writer := NewTenantStore(objects, "test")
	mutations := graph.Mutations{UpsertEntities: []graph.Entity{{
		ID: "host:a", Kind: "host", Fields: graph.Fields{"hostname": "app-01"},
	}}}
	first, err := writer.CommitWithReport(ctx, "tenant-a", mutations, CommitOptions{})
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	if _, err := writer.Compact(ctx, "tenant-a"); err != nil {
		t.Fatalf("compact: %v", err)
	}

	cold := NewTenantStore(objects, "test")
	cold.InstanceID = writer.InstanceID
	second, err := cold.CommitWithReport(ctx, "tenant-a", mutations, CommitOptions{})
	if err != nil {
		t.Fatalf("cold no-op commit: %v", err)
	}
	if !second.Skipped || second.DataHash != first.DataHash {
		t.Fatalf("cold result = %#v, want skipped fingerprint %q", second, first.DataHash)
	}
}

func TestIngestMarksSkippedWhenCommitContentUnchanged(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	request := IngestRequest{
		Source:      "agent",
		CollectorID: "collector-a",
		BatchID:     "batch-1",
		Items: []IngestItem{{
			ExternalID: "i-1",
			Entity:     &graph.Entity{Kind: "host", Fields: graph.Fields{"hostname": "app-01"}},
		}},
	}
	first, err := store.Ingest(ctx, "tenant-a", request)
	if err != nil {
		t.Fatalf("first ingest: %v", err)
	}
	if first.Skipped || first.Version != 1 {
		t.Fatalf("first ingest = %#v, want version 1", first)
	}
	request.BatchID = "batch-2"
	second, err := store.Ingest(ctx, "tenant-a", request)
	if err != nil {
		t.Fatalf("second ingest: %v", err)
	}
	if !second.Skipped || second.SkipReason != IngestSkipReasonLogicalNoop || second.Version != 1 || second.Failed != 0 {
		t.Fatalf("second ingest = %#v, want skipped current version", second)
	}
	replayed, err := store.Ingest(ctx, "tenant-a", request)
	if err != nil {
		t.Fatalf("replay ingest: %v", err)
	}
	if !replayed.Skipped || replayed.SkipReason != IngestSkipReasonIdempotentReplay || replayed.Version != second.Version {
		t.Fatalf("replayed ingest = %#v, want idempotent replay", replayed)
	}
}

func TestCompactEmptyTenantKeepsColdReadsAndFirstWrite(t *testing.T) {
	for _, initialized := range []bool{false, true} {
		for _, async := range []bool{false, true} {
			t.Run(fmt.Sprintf("initialized=%t/task=%t", initialized, async), func(t *testing.T) {
				ctx := t.Context()
				objects := NewMemoryStore()
				store := NewTenantStore(objects, "graphdb")
				if initialized {
					if _, err := store.InitTenant(ctx, "tenant"); err != nil {
						t.Fatal(err)
					}
				} else {
					result, err := store.CommitWithReport(ctx, "tenant", graph.Mutations{DeleteEntities: []string{"absent"}}, CommitOptions{})
					if err != nil || !result.Skipped {
						t.Fatalf("first noop: %+v, err=%v", result, err)
					}
				}
				var compacted Manifest
				if async {
					task, err := store.StartTask(ctx, "tenant", TaskTypeCompact, nil)
					if err != nil {
						t.Fatal(err)
					}
					if done := waitForTask(t, ctx, store, "tenant", task.ID); done.Status != TaskStatusSucceeded {
						t.Fatalf("compact task: %+v", done)
					}
				} else {
					var err error
					compacted, err = store.Compact(ctx, "tenant")
					if err != nil {
						t.Fatal(err)
					}
				}
				cold := NewTenantStore(objects, "graphdb")
				g, head, err := cold.Load(ctx, "tenant")
				if err != nil || head.Version != 0 || head.WriterFence == "" || head.SnapshotCatalogKey != "" || head.SnapshotKey != "" || len(g.RelationTypes) != len(graph.StandardRelationTypes()) {
					t.Fatalf("cold load after compact: %+v, err=%v", head, err)
				}
				if !async && !reflect.DeepEqual(compacted, head) {
					t.Fatalf("compact returned %+v, persisted %+v", compacted, head)
				}
				head, err = store.Commit(ctx, "tenant", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "a", Kind: "host"}}}, CommitOptions{})
				if err != nil || head.Version != 1 {
					t.Fatalf("first change after compact: %+v, err=%v", head, err)
				}
			})
		}
	}
}

func TestColdLoadLegacyVersionZeroCatalog(t *testing.T) {
	ctx := t.Context()
	objects := NewMemoryStore()
	store := NewTenantStore(objects, "graphdb")
	if _, err := store.InitTenant(ctx, "tenant"); err != nil {
		t.Fatal(err)
	}
	head, meta, err := store.getManifest(ctx, "tenant")
	if err != nil {
		t.Fatal(err)
	}
	// Previous versions published a sharded snapshot even before the first commit.
	catalog, err := store.putShardedSnapshot(ctx, "tenant", graph.New().SnapshotForStorage())
	if err != nil {
		t.Fatal(err)
	}
	head.SnapshotCatalogKey = catalog.Key
	if err := store.putManifest(ctx, "tenant", head, meta); err != nil {
		t.Fatal(err)
	}
	cold := NewTenantStore(objects, "graphdb")
	g, _, err := cold.Load(ctx, "tenant")
	if err != nil || len(g.RelationTypes) != len(graph.StandardRelationTypes()) {
		t.Fatalf("cold load of legacy catalog: %v", err)
	}
	original, err := objects.Get(ctx, catalog.Key)
	if err != nil {
		t.Fatal(err)
	}
	// Re-encode a validly checksummed catalog with an inconsistent schema hash.
	catalog.Schema.ContentHash = "mismatch"
	data, err := marshalParquetShardedSnapshotCatalog(ctx, catalog)
	if err != nil {
		t.Fatal(err)
	}
	if err := objects.Put(ctx, catalog.Key, data); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cold.Load(ctx, "tenant"); err == nil {
		t.Fatal("mismatched schema must not silently produce an empty graph")
	}
	if err := objects.Put(ctx, catalog.Key, original); err != nil {
		t.Fatal(err)
	}
	if err := objects.Delete(ctx, catalog.Schema.Key); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cold.Load(ctx, "tenant"); err == nil {
		t.Fatal("missing schema must not silently produce an empty graph")
	}
}
