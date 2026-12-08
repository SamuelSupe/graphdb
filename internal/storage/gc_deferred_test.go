package storage

import (
	"context"
	"sync/atomic"
	"testing"
)

type gcDeleteCountingStore struct {
	ObjectStore
	deletes atomic.Int64
}

func (s *gcDeleteCountingStore) UnwrapObjectStore() ObjectStore { return s.ObjectStore }

func (s *gcDeleteCountingStore) Delete(ctx context.Context, key string) error {
	s.deletes.Add(1)
	return s.ObjectStore.Delete(ctx, key)
}

func TestGCDeferralRootChangeStillRequiresFreshProof(t *testing.T) {
	ctx := context.Background()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	objects := &gcDeleteCountingStore{ObjectStore: files}
	store := NewTenantStore(objects, "test")
	key := "test/tenants/tenant-a/commits/orphan.parquet"
	if err := objects.Put(ctx, key, []byte("orphan")); err != nil {
		t.Fatal(err)
	}
	release, err := store.lockGCReadViews(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	view := store.gcView("tenant-a")
	// Publishing a root invalidates the unreachable-file proof even without
	// active readers. A retry barrier must never turn that into permission.
	if err := objects.Put(ctx, store.manifestKey("tenant-a"), []byte("changed root")); err != nil {
		t.Fatal(err)
	}
	runner := newGCCheckpointRunner(GCOptions{view: view})
	deleted, err := runner.deleteKey(context.WithValue(ctx, gcViewKey{}, view), objects, key)
	if err != nil || deleted || objects.deletes.Load() != 0 {
		t.Fatalf("invalid proof reached deletion: deleted=%v calls=%d err=%v", deleted, objects.deletes.Load(), err)
	}
	cp := runner.checkpoint
	if cp.DeferredFiles != 1 || cp.DeferredRootChanges != 1 || cp.DeferredReadViews != 0 || cp.ReadViewBarrier != nil {
		t.Fatalf("root change misclassified as an old reader: %+v", cp)
	}
	if _, err := objects.Get(ctx, key); err != nil {
		t.Fatalf("invalidated proof deleted an object: %v", err)
	}
}

func TestGCReadViewBarrierMergeAllowsProgressAfterEarliestReader(t *testing.T) {
	ctx := context.Background()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	oldRelease, err := store.PinReadView(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	defer oldRelease()
	first := newGCCheckpointRunner(GCOptions{view: store.gcView("tenant-a")})
	if !first.deferPinnedKey("old") {
		t.Fatal("old reader not detected")
	}
	newRelease, err := store.PinReadView(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	defer newRelease()
	second := newGCCheckpointRunner(GCOptions{view: store.gcView("tenant-a")})
	if !second.deferPinnedKey("new") {
		t.Fatal("new reader not detected")
	}
	var total GCReport
	// Merge in either order; newer readers must not indefinitely delay files
	// whose earliest protecting reader has already finished.
	mergeGCReport(&total, GCReport{TenantID: "tenant-a", Checkpoint: second.checkpoint})
	mergeGCReport(&total, GCReport{TenantID: "tenant-a", Checkpoint: first.checkpoint})
	if total.Checkpoint.DeferredReadViews != 2 || !total.Checkpoint.ReadViewBarrier.Pending() {
		t.Fatalf("lost per-batch protection: %+v", total.Checkpoint)
	}
	oldRelease()
	if total.Checkpoint.ReadViewBarrier.Pending() || !second.checkpoint.ReadViewBarrier.Pending() {
		t.Fatal("barrier waited for newer readers or lost their independent protection")
	}
	newRelease()
	if second.checkpoint.ReadViewBarrier.Pending() {
		t.Fatal("finished view still blocks retries")
	}
	files.runtime.mu.Lock()
	defer files.runtime.mu.Unlock()
	if len(second.checkpoint.ReadViewBarrier.gate.retired) != 0 {
		t.Fatal("scheduler hint retained retired file keys after all views finished")
	}
}
