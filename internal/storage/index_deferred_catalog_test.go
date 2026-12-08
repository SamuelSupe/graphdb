package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type deferredCatalogReadStore struct {
	*countingReadStore
	catalog  string
	failNext atomic.Bool
}

func (s *deferredCatalogReadStore) UnwrapObjectStore() ObjectStore { return s.ObjectStore }

func (s *deferredCatalogReadStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	if key == s.catalog && s.failNext.CompareAndSwap(true, false) {
		return nil, ObjectMeta{}, ErrObjectStoreUnavailable
	}
	return s.countingReadStore.GetWithMeta(ctx, key)
}

func TestIndexCatalogVersionForWriteRevalidatesMissAndReusesVersion(t *testing.T) {
	const tenant = "tenant-a"
	ctx := t.Context()
	objects := NewMemoryStore()
	store := NewTenantStore(objects, "test")
	store.LifecycleCacheTTL = time.Hour
	if _, err := store.GetIndexCatalogAtVersion(ctx, tenant, 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("initial catalog read = %v", err)
	}
	putIndexCatalogCacheFixture(t, ctx, store, objects, IndexCatalog{
		TenantID: tenant, Version: 1,
		Indexes: []IndexSpec{{Name: "host.name", Kind: "host", Field: "name", Type: "string", Status: "ready"}},
	})
	if version, err := store.getIndexCatalogVersionForWrite(ctx, tenant); err != nil || version != 1 {
		t.Fatalf("published version behind a cached miss = %d, err = %v", version, err)
	}
	if allocations := testing.AllocsPerRun(10, func() {
		if version, err := store.getIndexCatalogVersionForWrite(ctx, tenant); err != nil || version != 1 {
			t.Fatal(version, err)
		}
	}); allocations != 0 {
		t.Fatalf("cached version lookup allocated %v times", allocations)
	}
}

func TestDeferredWALSkipsGraphLoadWithoutCatalog(t *testing.T) {
	for _, transient := range []bool{false, true} {
		t.Run(fmt.Sprintf("transient_%t", transient), func(t *testing.T) {
			const tenant = "tenant-a"
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			files, err := OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			reads := &deferredCatalogReadStore{countingReadStore: newCountingReadStore(files)}
			store := NewTenantStore(reads, "test")
			defer store.ShutdownTasks(context.Background())
			reads.catalog = store.indexCatalogKey(tenant)
			store.MaxWriteCacheBytes = 0
			store.MaxMaintenanceBytes = 256 << 10
			seed := indexMutations()
			seed.UpsertEntities[0].Fields["padding"] = strings.Repeat("x", 256<<10)
			if _, err := store.Commit(ctx, tenant, seed, CommitOptions{}); err != nil {
				t.Fatal(err)
			}

			observer := &maintenancePhaseRecorder{}
			store.SetObservers(observer, nil)
			store.WriteIndexAdjacencyPages = true
			config := testIngestServiceConfig(t)
			config.FlushMaxRequests = 1
			service, err := OpenIngestService(store, config)
			if err != nil {
				t.Fatal(err)
			}
			defer closeIngestService(t, service)

			// Pause the worker until WAL publication has finished so the read
			// counters below cover only catch-up, including transient retries.
			resume := sync.OnceFunc(store.beginLocalIndexMaintenance(ctx, tenant))
			defer resume()
			accepted, err := service.Accept(ctx, tenant, ingestEntityRequest("wal", "host:new"))
			if err != nil {
				t.Fatal(err)
			}
			result, err := service.Wait(ctx, accepted)
			if err != nil || result.Version != 2 {
				t.Fatalf("WAL result = %+v, err = %v", result, err)
			}
			store.indexUpdateMu.Lock()
			pending := store.pendingIngestIndexes[tenant]
			deferred := pending != nil && pending.deferred
			store.indexUpdateMu.Unlock()
			if !deferred {
				t.Fatal("WAL publication did not enqueue a deferred index update")
			}
			reads.Reset()
			reads.failNext.Store(transient)
			observer.mu.Lock()
			clear(observer.phases)
			observer.mu.Unlock()
			resume()
			for {
				store.indexUpdateMu.Lock()
				active := store.activeIngestIndexUpdates
				store.indexUpdateMu.Unlock()
				if active == 0 {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(time.Millisecond):
				}
			}
			if err := store.ShutdownTasks(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := files.Get(ctx, reads.catalog); !errors.Is(err, ErrNotFound) {
				t.Fatalf("background work created a catalog: %v", err)
			}
			if n := reads.CountContains(store.commitSegmentPrefix(tenant)); n != 0 {
				t.Errorf("catch-up read %d commit segments", n)
			}
			observer.mu.Lock()
			defer observer.mu.Unlock()
			if observer.phases["index_deferred_load"] != 0 || observer.phases["memory_wait"] != 0 || observer.phases["range_compaction_failed"] != 0 {
				t.Errorf("unindexed tenant triggered graph or compaction work: %v", observer.phases)
			}
			if transient && (reads.failNext.Load() || observer.phases["index_retry"] != 1) {
				t.Errorf("catalog read failure was not retried: %v", observer.phases)
			}
		})
	}
}

func TestDeferredWALWaitsForFirstIndexCatalog(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	blocked := &blockOncePutStore{ObjectStore: files, substring: "/indexes/parquet/versions/", paused: make(chan struct{}), resume: make(chan struct{})}
	store := NewTenantStore(blocked, "test")
	defer store.ShutdownTasks(context.Background())
	const tenant = "tenant-a"
	if _, err := store.Commit(ctx, tenant, indexMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	resume := sync.OnceFunc(func() { close(blocked.resume) })
	defer resume()
	rebuilt := make(chan error, 1)
	go func() {
		_, err := store.RebuildIndexes(ctx, tenant)
		rebuilt <- err
	}()
	select {
	case <-blocked.paused:
	case err := <-rebuilt:
		t.Fatalf("rebuild finished before pausing: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := store.GetIndexCatalog(ctx, tenant); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected unpublished catalog, got %v", err)
	}
	results, err := store.IngestDurableBatch(ctx, tenant, []IngestBatchEntry{{Request: ingestEntityRequest("wal", "host:new")}})
	if err != nil || len(results) != 1 || results[0].Version != 2 {
		t.Fatalf("WAL result = %+v, err = %v", results, err)
	}
	store.indexUpdateMu.Lock()
	work := store.pendingIngestIndexes[tenant]
	store.indexUpdateMu.Unlock()
	if work == nil || !work.deferred {
		t.Fatal("missing deferred update behind first rebuild")
	}
	resume()
	if err := <-rebuilt; err != nil {
		t.Fatal(err)
	}
	select {
	case <-work.done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if work.err != nil {
		t.Fatal(work.err)
	}
	catalog, err := store.GetIndexCatalog(ctx, tenant)
	if err != nil || catalog.Version != 2 {
		t.Fatalf("catalog version = %d, err = %v", catalog.Version, err)
	}
	lookup := &PersistedIndexLookup{Store: store, TenantID: tenant, Version: catalog.Version, Catalog: catalog}
	if _, ok, err := lookup.GetEntity(ctx, "host:new", nil); err != nil || !ok {
		t.Fatalf("new entity is missing from index: %v", err)
	}
}
