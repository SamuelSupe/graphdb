package storage

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type blockingReverseCatalogStore struct {
	ObjectStore
	release   chan struct{}
	started   chan struct{}
	once      sync.Once
	calls     atomic.Int64
	firstOnly bool
}

func (s *blockingReverseCatalogStore) GetWithMeta(
	ctx context.Context,
	key string,
) ([]byte, ObjectMeta, error) {
	data, meta, err := s.ObjectStore.GetWithMeta(ctx, key)
	if strings.Contains(key, "/reverse-index/catalog.json") && (s.calls.Add(1) == 1 || !s.firstOnly) {
		s.once.Do(func() { close(s.started) })
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ObjectMeta{}, ctx.Err()
		}
	}
	return data, meta, err
}

func TestReverseIndexCatalogReadAcrossTenantReplacement(t *testing.T) {
	const tenant = "tenant-a"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	base := NewMemoryStore()
	objects := &blockingReverseCatalogStore{
		ObjectStore: base, firstOnly: true, release: make(chan struct{}), started: make(chan struct{}),
	}
	release := sync.OnceFunc(func() { close(objects.release) })
	defer release()
	store := NewTenantStore(objects, "test")
	writeCatalog := func(updated time.Time) {
		t.Helper()
		data, err := json.Marshal(ReverseIndexCatalog{
			LayoutVersion: reverseIndexLayoutVersion, TenantID: tenant, Version: 4, UpdatedAt: updated,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := base.Put(ctx, store.reverseIndexCatalogKey(tenant), data); err != nil {
			t.Fatal(err)
		}
	}
	original := time.Unix(100, 0).UTC()
	restored := original.Add(time.Hour)
	writeCatalog(original)
	type readResult struct {
		catalog ReverseIndexCatalog
		err     error
	}
	first := make(chan readResult, 1)
	go func() {
		catalog, err := store.GetReverseIndexCatalog(ctx, tenant, 4)
		first <- readResult{catalog, err}
	}()
	select {
	case <-objects.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// Overwrite restore invalidates both catalogs. The graph version can
	// match the old one even when the restored data is different.
	writeCatalog(restored)
	store.deleteCachedIndexCatalog(tenant)
	current, err := store.GetReverseIndexCatalog(ctx, tenant, 4)
	if err != nil || !current.UpdatedAt.Equal(restored) {
		t.Fatalf("new read joined obsolete catalog load: updated=%s err=%v", current.UpdatedAt, err)
	}
	release()
	got := <-first
	if got.err != nil || !got.catalog.UpdatedAt.Equal(restored) {
		t.Fatalf("in-flight read used obsolete catalog: updated=%s err=%v", got.catalog.UpdatedAt, got.err)
	}
}

func TestReverseIndexCatalogConcurrentMissSharesObjectRead(t *testing.T) {
	const readers = 16
	ctx := context.Background()
	base := NewMemoryStore()
	objects := &blockingReverseCatalogStore{
		ObjectStore: base,
		release:     make(chan struct{}),
		started:     make(chan struct{}),
	}
	store := NewTenantStore(objects, "test")
	data, err := json.Marshal(ReverseIndexCatalog{
		LayoutVersion: reverseIndexLayoutVersion,
		TenantID:      "tenant-a",
		Version:       1,
		UpdatedAt:     time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("marshal catalog: %v", err)
	}
	if err := base.Put(
		ctx, store.reverseIndexCatalogKey("tenant-a"), data,
	); err != nil {
		t.Fatalf("put catalog: %v", err)
	}

	start := make(chan struct{})
	errs := make(chan error, readers)
	var ready sync.WaitGroup
	var done sync.WaitGroup
	ready.Add(readers)
	done.Add(readers)
	for range readers {
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			_, err := store.GetReverseIndexCatalog(
				context.Background(), "tenant-a", 1,
			)
			errs <- err
		}()
	}
	ready.Wait()
	close(start)
	<-objects.started
	time.Sleep(50 * time.Millisecond)
	close(objects.release)
	done.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("load catalog: %v", err)
		}
	}
	if calls := objects.calls.Load(); calls != 1 {
		t.Fatalf("catalog object reads = %d, want one shared read", calls)
	}
}

func TestReverseIndexCatalogWaiterRetriesCanceledLeader(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	objects := &blockingReverseCatalogStore{
		ObjectStore: base,
		release:     make(chan struct{}),
		started:     make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(objects.release) }) }
	t.Cleanup(release)
	store := NewTenantStore(objects, "test")
	data, err := json.Marshal(ReverseIndexCatalog{
		LayoutVersion: reverseIndexLayoutVersion,
		TenantID:      "tenant-a",
		Version:       1,
		UpdatedAt:     time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("marshal catalog: %v", err)
	}
	if err := base.Put(
		ctx, store.reverseIndexCatalogKey("tenant-a"), data,
	); err != nil {
		t.Fatalf("put catalog: %v", err)
	}

	leaderCtx, cancelLeader := context.WithCancel(ctx)
	leaderDone := make(chan error, 1)
	go func() {
		_, err := store.GetReverseIndexCatalog(
			leaderCtx, "tenant-a", 1,
		)
		leaderDone <- err
	}()
	<-objects.started

	waiterDone := make(chan error, 1)
	go func() {
		catalog, err := store.GetReverseIndexCatalog(
			context.Background(), "tenant-a", 1,
		)
		if err == nil && catalog.Version != 1 {
			err = errors.New("waiter returned wrong catalog version")
		}
		waiterDone <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancelLeader()
	if err := <-leaderDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("leader error = %v, want context canceled", err)
	}

	waitForAtomicCalls(t, &objects.calls, 2)
	release()
	if err := <-waiterDone; err != nil {
		t.Fatalf("waiter: %v", err)
	}
}
