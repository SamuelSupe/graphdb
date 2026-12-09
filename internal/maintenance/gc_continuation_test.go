package maintenance

import (
	"context"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

func TestMultiBatchGCStartsAndContinuesBeforeNextMaintenanceTick(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	defer store.ShutdownTasks(context.Background())
	const tenant = "hot"
	config := storage.DefaultTenantConfig()
	*config.Indexes.AutoRebuild = false
	*config.Indexes.RebuildOnStale = false
	if _, err := store.PutTenantConfig(ctx, tenant, config); err != nil {
		t.Fatal(err)
	}
	const commits = 130
	for i := range commits {
		if _, err := store.CommitWithReport(ctx, tenant, graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host", Fields: graph.Fields{"value": i}}},
		}, storage.CommitOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	countCommits := func() int {
		t.Helper()
		files, err := store.Objects.List(ctx, "test/tenants/hot/commits/")
		if err != nil {
			t.Fatal(err)
		}
		return len(files)
	}
	gc := DefaultGCConfig()
	gc.MaxDeletes = 33
	gc.ContinuationInterval = 20 * time.Millisecond
	passes := make(chan map[string]any, 16)
	runner := &Runner{Store: store, GC: gc, Audit: func(event, _ string, _ error, fields map[string]any) {
		if event == "maintenance_gc_completed" {
			select {
			case passes <- fields:
			default:
			}
		}
	}}
	before := countCommits()
	runner.Start(ctx, time.Hour)
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	deleted := 0
	for {
		select {
		case <-deadline.C:
			t.Fatalf("reclaimable commit objects were left until the next maintenance tick: %d", countCommits())
		case pass := <-passes:
			count := pass["deleted_objects"].(int)
			if count > gc.MaxDeletes || (deleted == 0 && pass["paused"] != true) {
				t.Fatalf("unexpected multi-batch GC pass: %+v", pass)
			}
			deleted += count
			if pass["paused"] == false {
				if remaining := countCommits(); remaining > 64 || before-remaining != deleted {
					t.Fatalf("cleanup did not finish: %d before, %d deleted, %d remaining", before, deleted, remaining)
				}
				g, manifest, err := store.Load(ctx, tenant)
				if err != nil || manifest.Version != commits || len(g.Snapshot().Entities) != 1 {
					t.Fatalf("GC changed the published graph: %+v %v", manifest, err)
				}
				return
			}
		}
	}
}
