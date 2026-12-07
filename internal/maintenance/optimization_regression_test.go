package maintenance

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

type failingTenantObjectStore struct {
	storage.ObjectStore
	failPrefix string
	failHits   atomic.Int32
}

func (f *failingTenantObjectStore) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.Contains(key, f.failPrefix) {
		f.failHits.Add(1)
		return nil, errors.New("injected tenant storage failure")
	}
	return f.ObjectStore.Get(ctx, key)
}

func (f *failingTenantObjectStore) GetWithMeta(ctx context.Context, key string) ([]byte, storage.ObjectMeta, error) {
	if strings.Contains(key, f.failPrefix) {
		f.failHits.Add(1)
		return nil, storage.ObjectMeta{}, errors.New("injected tenant storage failure")
	}
	return f.ObjectStore.GetWithMeta(ctx, key)
}

func TestContinueGCBacksOffFailingTenantWithoutStarvingHealthyTenant(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemoryStore()
	setupStore := storage.NewTenantStore(mem, "test")
	defer setupStore.ShutdownTasks(ctx)

	for _, tenant := range []string{"alpha-bad", "beta-good"} {
		if _, err := setupStore.CreateTenant(ctx, tenant, storage.TenantCreateOptions{}); err != nil {
			t.Fatal(err)
		}
		cfg := storage.DefaultTenantConfig()
		*cfg.Indexes.AutoRebuild = false
		*cfg.Indexes.RebuildOnStale = false
		if _, err := setupStore.PutTenantConfig(ctx, tenant, cfg); err != nil {
			t.Fatal(err)
		}
		if _, err := setupStore.Commit(ctx, tenant, graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
		}, storage.CommitOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	wrapped := &failingTenantObjectStore{
		ObjectStore: mem,
		failPrefix:  "/tenants/alpha-bad/config",
	}
	store := storage.NewTenantStore(wrapped, "test")
	defer store.ShutdownTasks(ctx)

	var goodCompleted atomic.Int32
	runner := &Runner{
		Store: store,
		Audit: func(event, tenant string, _ error, _ map[string]any) {
			if event == "maintenance_gc_completed" && tenant == "beta-good" {
				goodCompleted.Add(1)
			}
		},
	}
	runner.maintenance.gcCursor = map[string]string{
		"alpha-bad": "cursor-1",
		"beta-good": "cursor-1",
	}

	offset := 0
	runner.continueGC(ctx, &offset)
	if goodCompleted.Load() != 1 {
		t.Fatalf("expected healthy tenant beta-good to advance in same tick after alpha-bad config failure, got %d", goodCompleted.Load())
	}
	if retryAt := runner.gcRetryAfter("alpha-bad"); !retryAt.After(time.Now()) {
		t.Fatalf("expected failing tenant alpha-bad to be placed in backoff, got retryAt=%v", retryAt)
	}
	hitsAfterFirst := wrapped.failHits.Load()
	runner.continueGC(ctx, &offset)
	if wrapped.failHits.Load() != hitsAfterFirst {
		t.Fatalf("expected alpha-bad to be skipped while in backoff (hits %d -> %d)", hitsAfterFirst, wrapped.failHits.Load())
	}
}
