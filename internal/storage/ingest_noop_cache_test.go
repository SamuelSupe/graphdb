package storage

import (
	"context"
	"testing"
)

func TestIngestNoopRetainsLoadedWriteCache(t *testing.T) {
	ctx := context.Background()
	objects := &trackedSnapshotReadStore{ObjectStore: NewMemoryStore()}
	store := NewTenantStore(objects, "test")
	if _, err := store.IngestDurableBatch(ctx, "tenant-a", []IngestBatchEntry{{Request: ingestEntityRequest("seed", "host:a")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Compact(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	store.deleteWriteCache("tenant-a")
	for _, batchID := range []string{"noop-1", "noop-2"} {
		objects.Reset()
		results, err := store.IngestDurableBatch(ctx, "tenant-a", []IngestBatchEntry{{Request: ingestEntityRequest(batchID, "host:a")}})
		if err != nil || len(results) != 1 || results[0].SkipReason != IngestSkipReasonLogicalNoop || results[0].Version != 1 {
			t.Fatalf("%s: results=%#v err=%v", batchID, results, err)
		}
		if cached, ok := store.getWriteCache("tenant-a"); !ok || cached.Manifest.Version != 1 {
			t.Fatalf("%s: no-op base not retained", batchID)
		}
		if batchID == "noop-2" && objects.SnapshotReads() != 0 {
			t.Fatalf("second no-op reloaded snapshot %d times", objects.SnapshotReads())
		}
	}
	store.MaxWriteCacheBytes = 1
	store.deleteWriteCache("tenant-a")
	if _, err := store.IngestDurableBatch(ctx, "tenant-a", []IngestBatchEntry{{Request: ingestEntityRequest("oversized", "host:a")}}); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.getWriteCache("tenant-a"); ok {
		t.Fatal("no-op bypassed cache byte limit")
	}
}
