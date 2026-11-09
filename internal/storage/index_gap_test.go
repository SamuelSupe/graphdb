package storage

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

type indexCatalogFailureStore struct {
	ObjectStore
	fail atomic.Bool
}

func (s *indexCatalogFailureStore) UnwrapObjectStore() ObjectStore { return s.ObjectStore }

func (s *indexCatalogFailureStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	if s.fail.Load() && strings.HasSuffix(key, "/indexes/catalog.parquet") {
		return ObjectMeta{}, errors.New("injected catalog publication failure")
	}
	return s.ObjectStore.PutConditional(ctx, key, data, condition)
}

func TestLocalCommitRepairsIndexGapAfterFailedPublication(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	objects := &indexCatalogFailureStore{ObjectStore: files}
	store := NewTenantStore(objects, "test")
	defer store.ShutdownTasks(context.Background())
	if _, err := store.Commit(ctx, "tenant-a", indexMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	objects.fail.Store(true)
	failed, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{
		ID: "host:app-01", Kind: "host", Fields: graph.Fields{"hostname": "missed"},
	}}}, CommitOptions{})
	if err != nil || failed.Version != 2 || len(failed.IndexWarnings) == 0 {
		t.Fatalf("failed publication should leave a committed graph and warning: %+v %v", failed, err)
	}
	objects.fail.Store(false)
	// The predecessor has finished and left the queue. A direct commit must
	// repair its missing index delta, not only index this new entity.
	repaired, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{
		ID: "host:new", Kind: "host", Fields: graph.Fields{"hostname": "new"},
	}}}, CommitOptions{})
	if err != nil || repaired.Version != 3 || len(repaired.IndexWarnings) != 0 {
		t.Fatalf("direct commit did not heal the catalog gap: %+v %v", repaired, err)
	}
	catalog, err := store.GetIndexCatalog(ctx, "tenant-a")
	if err != nil || catalog.Version != repaired.Version {
		t.Fatalf("catalog version=%d err=%v", catalog.Version, err)
	}
	lookup := &PersistedIndexLookup{Store: store, TenantID: "tenant-a", Version: catalog.Version, Catalog: catalog}
	for value, want := range map[string]string{"missed": "host:app-01", "new": "host:new"} {
		ids, ok, err := lookup.MatchFieldIndex(ctx, "host", "hostname", []any{value})
		if err != nil || !ok || len(ids) != 1 || ids[0] != want {
			t.Fatalf("repaired lookup %q = %v available=%v err=%v", value, ids, ok, err)
		}
	}
	ids, ok, err := lookup.MatchFieldIndex(ctx, "host", "hostname", []any{"app-01"})
	if err != nil || !ok || len(ids) != 0 {
		t.Fatalf("repair retained stale postings: %v available=%v err=%v", ids, ok, err)
	}
	// Verify the repaired catalog is also a valid base for normal incrementals.
	next, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{DeleteEntities: []string{"host:new"}}, CommitOptions{})
	if err != nil || next.Version != 4 || len(next.IndexWarnings) != 0 {
		t.Fatalf("incremental after repair: %+v %v", next, err)
	}
}

func TestIndexUpdateReloadsCatalogAfterAdmission(t *testing.T) {
	for _, name := range []string{"incremental", "rebuild"} {
		t.Run(name, func(t *testing.T) { testIndexUpdateReloadsCatalogAfterAdmission(t, name == "rebuild") })
	}
}

func testIndexUpdateReloadsCatalogAfterAdmission(t *testing.T, rebuild bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	defer store.ShutdownTasks(context.Background())
	if _, err := store.Commit(ctx, "tenant-a", indexMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	before, _, err := store.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	mutations := graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:new", Kind: "host", Fields: graph.Fields{"hostname": "new"}}}}
	after, report, err := before.ApplyCommitCopyWithOptions(graph.Commit{Version: 2, Mutations: mutations}, graph.ApplyOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pause := &indexRetryPause{phase: "memory_wait", paused: make(chan struct{}), resume: make(chan struct{})}
	resume := sync.OnceFunc(func() { close(pause.resume) })
	defer resume()
	store.SetObservers(pause, nil)
	ctx, err = store.acquireAndBindWriterFence(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		if rebuild {
			_, err := store.rebuildIndexesFromGraph(context.WithValue(ctx, orderedIndexUpdateKey{}, true), "tenant-a", before, Manifest{Version: 1})
			done <- err
		} else {
			done <- store.updateIndexesAfterCommit(ctx, "tenant-a", before, after, mutations, report, 1, 2, false, false)
		}
	}()
	select {
	case <-pause.paused:
	case <-ctx.Done():
		t.Fatal("update did not reach maintenance admission")
	}
	// A separate store publishes the latest graph/catalog while the first
	// store holds the pre-wait v1 catalog/token. Its queued work is superseded.
	publisher := NewTenantStore(files, "test")
	publisher.InstanceID = store.InstanceID
	defer publisher.ShutdownTasks(context.Background())
	published, err := publisher.CommitWithReport(ctx, "tenant-a", mutations, CommitOptions{})
	if err != nil || len(published.IndexWarnings) != 0 {
		t.Fatalf("concurrent publication: %+v %v", published, err)
	}
	_, publishedMeta, err := publisher.getIndexCatalogWithMeta(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if cached, _, ok := store.getCachedIndexCatalog("tenant-a"); ok && cached.Version < published.Version {
		t.Fatal("file publication did not invalidate the writer catalog cache")
	}
	resume()
	if err := <-done; err != nil {
		t.Fatalf("superseded work reused stale catalog/CAS token: %v", err)
	}
	current, meta, err := store.getIndexCatalogWithMeta(ctx, "tenant-a")
	if err != nil || current.Version != published.Version || meta.ETag != publishedMeta.ETag {
		t.Fatalf("superseded work rewrote the published catalog: version=%d meta=%+v err=%v", current.Version, meta, err)
	}
}

func TestIndexGapRejectedBeforeResourceWaitOutsideLocalOrder(t *testing.T) {
	for _, replicated := range []bool{false, true} {
		t.Run(map[bool]string{false: "unordered", true: "replicated"}[replicated], func(t *testing.T) {
			ctx := context.Background()
			files, err := OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			store := NewTenantStore(files, "test")
			defer store.ShutdownTasks(context.Background())
			if _, err := store.Commit(ctx, "tenant-a", indexMutations(), CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
				t.Fatal(err)
			}
			_, release, err := store.admitMaintenance(ctx, defaultMaintenanceBytes)
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			waitCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
			defer cancel()
			if replicated {
				waitCtx = context.WithValue(ReplicatedContext(waitCtx, "entry", time.Now()), orderedIndexUpdateKey{}, true)
			}
			err = store.updateIndexesAfterCommit(waitCtx, "tenant-a", nil, nil, graph.Mutations{}, graph.ApplyReport{}, 2, 3, false, false)
			if err == nil || !strings.Contains(err.Error(), "does not match previous graph version") {
				t.Fatalf("unsupported gap waited for resources or silently repaired: %v", err)
			}
		})
	}
}
