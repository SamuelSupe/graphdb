package storage

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestObjectStoresHonorCanceledContext(t *testing.T) {
	store := NewMemoryStore()
	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	if err := store.Put(canceled, "objects/canceled-put", []byte("x")); !errors.Is(err, context.Canceled) {
		t.Fatalf("put err = %v, want context.Canceled", err)
	}
	if _, err := store.Get(context.Background(), "objects/canceled-put"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("canceled put persisted object, get err = %v", err)
	}
	if _, err := store.PutConditional(canceled, "objects/canceled-conditional", []byte("x"), PutCondition{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("put conditional err = %v, want context.Canceled", err)
	}
	if _, err := store.Get(context.Background(), "objects/canceled-conditional"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("canceled conditional put persisted object, get err = %v", err)
	}
	if err := store.Put(context.Background(), "objects/seed", []byte("seed")); err != nil {
		t.Fatalf("seed put: %v", err)
	}
	if _, err := store.Get(canceled, "objects/seed"); !errors.Is(err, context.Canceled) {
		t.Fatalf("get err = %v, want context.Canceled", err)
	}
	if _, _, err := store.GetWithMeta(canceled, "objects/seed"); !errors.Is(err, context.Canceled) {
		t.Fatalf("get meta err = %v, want context.Canceled", err)
	}
	if _, err := store.List(canceled, "objects/"); !errors.Is(err, context.Canceled) {
		t.Fatalf("list err = %v, want context.Canceled", err)
	}
	if err := store.Delete(canceled, "objects/seed"); !errors.Is(err, context.Canceled) {
		t.Fatalf("delete err = %v, want context.Canceled", err)
	}
	if data, err := store.Get(context.Background(), "objects/seed"); err != nil || string(data) != "seed" {
		t.Fatalf("canceled delete changed object, data=%q err=%v", data, err)
	}
}

func TestTenantStoreCommitHonorsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	store := NewTenantStore(NewMemoryStore(), "test")
	_, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("commit err = %v, want context.Canceled", err)
	}

	g, manifest, err := store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("load after canceled commit: %v", err)
	}
	if manifest.Version != 0 {
		t.Fatalf("manifest version = %d, want 0", manifest.Version)
	}
	if _, ok := g.GetEntity("host:a"); ok {
		t.Fatal("canceled commit persisted entity")
	}
}

func TestObjectStoresTreatEmptyObjectAsExistingForConditions(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()
	meta, err := store.PutConditional(ctx, "objects/empty", nil, PutCondition{IfNoneMatch: true})
	if err != nil {
		t.Fatalf("put empty: %v", err)
	}
	if !meta.Exists {
		t.Fatalf("put empty meta.Exists = false")
	}
	data, loaded, err := store.GetWithMeta(ctx, "objects/empty")
	if err != nil {
		t.Fatalf("get empty: %v", err)
	}
	if len(data) != 0 || !loaded.Exists || loaded.ETag == "" {
		t.Fatalf("loaded empty data=%q meta=%#v", data, loaded)
	}
	conflictMeta, err := store.PutConditional(ctx, "objects/empty", []byte("second"), PutCondition{IfNoneMatch: true})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("if-none-match err = %v, want ErrConflict", err)
	}
	if !conflictMeta.Exists || conflictMeta.ETag != loaded.ETag {
		t.Fatalf("conflict meta = %#v, want existing etag %q", conflictMeta, loaded.ETag)
	}
	updated, err := store.PutConditional(ctx, "objects/empty", []byte("second"), PutCondition{IfMatch: loaded.ETag})
	if err != nil {
		t.Fatalf("if-match update: %v", err)
	}
	if !updated.Exists || updated.ETag == loaded.ETag {
		t.Fatalf("updated meta = %#v, want new existing etag", updated)
	}
}

func TestObjectStoresConditionalDeleteRequiresMatchingETag(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()
	if err := store.Put(ctx, "objects/current.json", []byte("old")); err != nil {
		t.Fatalf("put old: %v", err)
	}
	_, oldMeta, err := store.GetWithMeta(ctx, "objects/current.json")
	if err != nil {
		t.Fatalf("get old meta: %v", err)
	}
	if err := store.Put(ctx, "objects/current.json", []byte("new")); err != nil {
		t.Fatalf("put new: %v", err)
	}
	if err := store.DeleteConditional(ctx, "objects/current.json", PutCondition{IfMatch: oldMeta.ETag}); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale delete err = %v, want ErrConflict", err)
	}
	data, err := store.Get(ctx, "objects/current.json")
	if err != nil || string(data) != "new" {
		t.Fatalf("stale delete changed object, data=%q err=%v", data, err)
	}
	_, newMeta, err := store.GetWithMeta(ctx, "objects/current.json")
	if err != nil {
		t.Fatalf("get new meta: %v", err)
	}
	if err := store.DeleteConditional(ctx, "objects/current.json", PutCondition{IfMatch: newMeta.ETag}); err != nil {
		t.Fatalf("matching delete: %v", err)
	}
	if _, err := store.Get(ctx, "objects/current.json"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("get deleted err = %v, want ErrNotFound", err)
	}
}

func TestObjectStoresConditionalDeleteHonorsIfNoneMatch(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()
	if err := store.Put(ctx, "objects/current.json", []byte("current")); err != nil {
		t.Fatalf("put current: %v", err)
	}
	if err := store.DeleteConditional(ctx, "objects/current.json", PutCondition{IfNoneMatch: true}); !errors.Is(err, ErrConflict) {
		t.Fatalf("if-none-match delete err = %v, want ErrConflict", err)
	}
	data, err := store.Get(ctx, "objects/current.json")
	if err != nil || string(data) != "current" {
		t.Fatalf("if-none-match delete changed object, data=%q err=%v", data, err)
	}
	if err := store.DeleteConditional(ctx, "objects/missing.json", PutCondition{IfNoneMatch: true}); err != nil {
		t.Fatalf("if-none-match delete missing: %v", err)
	}
}

func TestObjectStoresRejectEmptyObjectKeys(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()
	if err := store.Put(ctx, "", []byte("x")); err == nil {
		t.Fatal("put empty key succeeded")
	}
	if _, err := store.PutConditional(ctx, "", []byte("x"), PutCondition{}); err == nil {
		t.Fatal("conditional put empty key succeeded")
	}
	if _, err := store.Get(ctx, ""); err == nil {
		t.Fatal("get empty key succeeded")
	}
	if _, _, err := store.GetWithMeta(ctx, ""); err == nil {
		t.Fatal("get meta empty key succeeded")
	}
	if err := store.Delete(ctx, ""); err == nil {
		t.Fatal("delete empty key succeeded")
	}
	if _, err := store.List(ctx, ""); err != nil {
		t.Fatalf("list empty prefix should remain valid: %v", err)
	}
}

func TestLocalReadViewGateAdmitsReadersBetweenMaintenanceWriters(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store := NewTenantStore(NewMemoryStore(), "test")
	runtime := store.ensureViewRuntime()
	first, err := store.lockReadViews(ctx, "tenant-a", true)
	if err != nil {
		t.Fatal(err)
	}
	first = sync.OnceFunc(first)
	defer first()
	entered := make(chan bool, 2)
	for _, write := range []bool{true, false} {
		go func() {
			release, err := store.lockReadViews(ctx, "tenant-a", write)
			if err != nil {
				return
			}
			defer release()
			entered <- write
			<-ctx.Done()
		}()
	}
	for {
		runtime.mu.Lock()
		gate := runtime.views[store.tenantObjectPrefix("tenant-a")]
		queued := gate != nil && gate.refs == 3
		runtime.mu.Unlock()
		if queued {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(time.Millisecond)
	}
	first()
	select {
	case write := <-entered:
		if write {
			t.Fatal("another maintenance writer overtook the queued reader")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
}

func TestLocalReadViewGateCanceledWriterYieldsToReaders(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store := NewTenantStore(NewMemoryStore(), "test")
	runtime := store.ensureViewRuntime()
	pinned, err := store.PinReadView(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	defer pinned()
	attempt, cancelAttempt := context.WithCancel(ctx)
	defer cancelAttempt()
	var workers sync.WaitGroup
	defer workers.Wait()
	defer cancel()
	entered := make(chan bool, 3)
	for i := 0; i < 3; i++ {
		workerCtx, write := ctx, i < 2
		if i == 0 {
			workerCtx = attempt
		}
		workers.Add(1)
		go func() {
			defer workers.Done()
			release, err := store.lockReadViews(workerCtx, "tenant-a", write)
			if err != nil {
				return
			}
			defer release()
			entered <- write
		}()
		for {
			runtime.mu.Lock()
			gate := runtime.views[store.tenantObjectPrefix("tenant-a")]
			queued := gate != nil && gate.waiting == i+1
			if !write {
				queued = gate != nil && gate.waitingReaders == 1
			}
			runtime.mu.Unlock()
			if queued {
				break
			}
			if ctx.Err() != nil {
				t.Fatal(ctx.Err())
			}
			time.Sleep(time.Millisecond)
		}
	}
	cancelAttempt()
	select {
	case write := <-entered:
		if write {
			t.Fatal("maintenance passed a pinned read view")
		}
	case <-ctx.Done():
		t.Fatal("remaining maintenance waiter blocked the queued reader after cancellation")
	}
}
