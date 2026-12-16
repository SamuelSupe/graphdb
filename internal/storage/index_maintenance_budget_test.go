package storage

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestRebuildPreparesReverseObjectsOutsideTenantLock(t *testing.T) {
	for _, change := range []bool{false, true} {
		name := "publish"
		if change {
			name = "concurrent_commit"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			base := NewMemoryStore()
			store := NewTenantStore(base, "test")
			if _, err := store.Commit(ctx, "a", indexMutations(), CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			objects := &blockOncePutStore{ObjectStore: base, substring: "/reverse-index/v", paused: make(chan struct{}), resume: make(chan struct{})}
			store.Objects = objects
			var once sync.Once
			release := func() { once.Do(func() { close(objects.resume) }) }
			defer release()
			done := make(chan error, 1)
			go func() { _, err := store.RebuildIndexes(ctx, "a"); done <- err }()
			select {
			case <-objects.paused:
			case <-ctx.Done():
				t.Fatal("reverse upload did not start")
			}
			probe, stop := context.WithTimeout(ctx, 200*time.Millisecond)
			unlock, err := store.lockTenantForeground(probe, "a")
			stop()
			if err != nil {
				t.Fatalf("reverse upload holds tenant lock: %v", err)
			}
			unlock()
			if change {
				if _, err := store.Commit(ctx, "a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:later", Kind: "host"}}}, CommitOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			release()
			err = <-done
			if change {
				if !errors.Is(err, ErrConflict) {
					t.Fatalf("stale rebuild published: %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}

type slowIndexCleanupStore struct {
	ObjectStore
	prefix string
}

func (s *slowIndexCleanupStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	if prefix == s.prefix {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return s.ObjectStore.List(ctx, prefix)
}

func TestIndexCleanupBudgetReleasesTenantLock(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "a", indexMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	pressure := NewWritePressure(BackpressureConfig{ObjectErrorThreshold: 1, ObjectErrorWindow: time.Minute})
	store.Backpressure = pressure
	slow := &slowIndexCleanupStore{ObjectStore: store.Objects, prefix: store.commitPrefix("a")}
	store.Objects = NewMeteredObjectStore(slow, pressure, nil)
	_, err := store.runIndexRebuildCleanup(ctx, "a", 20*time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("cleanup error=%v", err)
	}
	probe, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	unlock, err := store.lockTenantForeground(probe, "a")
	if err != nil {
		t.Fatalf("cleanup retained lock: %v", err)
	}
	unlock()
	if _, err := store.GetIndexCatalogAtVersion(ctx, "a", 1); err != nil {
		t.Fatalf("published index lost: %v", err)
	}
	write := func() error {
		_, err := store.Commit(ctx, "a", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:next", Kind: "host"}},
		}, CommitOptions{})
		return err
	}
	if err := write(); err != nil {
		t.Fatalf("cleanup budget blocked foreground commit: %v", err)
	}
	// An earlier caller deadline remains an actual timeout, independent
	// of the best-effort cleanup budget.
	parent, stop := context.WithTimeout(ctx, 30*time.Millisecond)
	defer stop()
	if _, err := store.runIndexRebuildCleanup(parent, "a", time.Second); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("caller deadline: %v", err)
	}
	assertBackpressureReason(t, write(), "object_store_errors_high")
}

type observedRebuildCleanup struct {
	*MemoryStore
	history, indexes string
	historyCalls     bool
	sawBudget        bool
}

func (p *observedRebuildCleanup) ListPage(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, string, error) {
	if prefix == p.history {
		p.historyCalls = true
	}
	if prefix == p.indexes {
		deadline, ok := ctx.Deadline()
		p.sawBudget = ok && time.Until(deadline) <= indexRebuildCleanupBudget
		return nil, "", context.DeadlineExceeded
	}
	return p.MemoryStore.ListPage(ctx, prefix, after, limit)
}

func TestS3IndexRebuildTaskLimitsCleanupAndPreservesPublication(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	files := &observedRebuildCleanup{MemoryStore: NewMemoryStore()}
	store := NewTenantStore(files, "test")
	store.s3IndexOptimizations = true
	t.Cleanup(func() { store.ShutdownTasks(context.Background()) })
	if _, err := store.Commit(ctx, tenant, indexMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	files.history = store.commitPrefix(tenant)
	files.indexes = store.parquetVersionRootPrefix(tenant)
	task, err := store.StartIndexRebuild(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	if status := waitIndexTask(t, store, task.ID).Status; status != TaskStatusSucceeded {
		t.Fatal(status)
	}
	finished, err := store.GetTask(ctx, tenant, task.ID)
	if err != nil || finished.Result["cleanup_warning"] == nil || files.historyCalls || !files.sawBudget {
		t.Fatalf("completion: %+v, history=%v, bounded=%v, err=%v", finished, files.historyCalls, files.sawBudget, err)
	}
	if _, err := store.GetIndexCatalogAtVersion(ctx, tenant, 1); err != nil {
		t.Fatal(err)
	}
	files.indexes = ""
	if _, err := store.RunGC(ctx, tenant, GCOptions{CleanupIndexOrphans: true}); err != nil || !files.historyCalls {
		t.Fatalf("regular GC must still scan history: %t %v", files.historyCalls, err)
	}
}
