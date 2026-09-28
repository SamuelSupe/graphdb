package storage

import (
	"context"
	"errors"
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

type noopCacheCoordinator struct {
	WriteCoordinator
	committed bool
	err       error
}

func (noopCacheCoordinator) Backend() string { return CoordinationPostgres }
func (c noopCacheCoordinator) CompleteIngestBatch(context.Context, IngestBatchPublishRequest) (bool, error) {
	return c.committed, c.err
}

func TestCoordinatedIngestNoopCachesOnlyFencedBase(t *testing.T) {
	for _, name := range []string{"success", "conflict", "error", "newer_cache"} {
		t.Run(name, func(t *testing.T) {
			store := NewTenantStore(NewMemoryStore(), "test")
			coordinator := noopCacheCoordinator{committed: name != "conflict"}
			if name == "error" {
				coordinator.err = errors.New("unavailable")
			}
			store.Coordinator = coordinator
			loaded := cachedGraph(7)
			loaded.Manifest.TenantID = "tenant-a"
			loaded.Meta = coordinatedManifestMeta("manifest-v7", CoordinationHead{Revision: 7, Generation: 1, WriteContextRevision: 1})
			if name == "newer_cache" {
				newer := cachedGraph(8)
				newer.Meta = coordinatedManifestMeta("manifest-v8", CoordinationHead{Revision: 8, Generation: 1, WriteContextRevision: 1})
				store.setWriteCache("tenant-a", newer)
			}
			candidate := &ingestBatchCandidate{
				result:         IngestResult{Version: 7, Skipped: true, SkipReason: IngestSkipReasonLogicalNoop},
				resultManifest: loaded.Manifest,
				reservation:    &directCommitReservation{record: DirectCommitRecord{TenantID: "tenant-a"}},
			}
			err := store.completeCoordinatedIngestBatch(context.Background(), "tenant-a", loaded, []*ingestBatchCandidate{candidate})
			cached, ok := store.getWriteCache("tenant-a")
			if name == "error" || name == "conflict" {
				if err == nil || ok {
					t.Fatalf("failed completion retained cache: err=%v cached=%v", err, ok)
				}
			} else {
				want := int64(7)
				if name == "newer_cache" {
					want = 8
				}
				if err != nil || !ok || cached.Manifest.Version != want {
					t.Fatalf("cached=%#v err=%v", cached.Manifest, err)
				}
			}
		})
	}
}
