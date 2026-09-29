package storage

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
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
	store.Objects = &slowIndexCleanupStore{ObjectStore: store.Objects, prefix: store.commitPrefix("a")}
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
}
