package maintenance

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

func TestGCWorkerRotatesBetweenTenantsAcrossBoundedPasses(t *testing.T) {
	objects := storage.NewMemoryStore()
	store, _ := gcBacklogFixture(t, objects, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	defer func() { cancel(); _ = store.ShutdownTasks(context.Background()) }()
	old := "test/tenants/tenant-a/indexes/parquet/versions/v0"
	for i := range 200 {
		key := fmt.Sprintf("%s/adjacency/orphan-%04d/one.adj.json", old, i)
		if err := objects.Put(ctx, key, []byte("{}")); err != nil {
			t.Fatal(err)
		}
	}
	options := storage.GCOptions{CleanupIndexOrphans: true, MaxDeletes: 20}
	report, err := store.RunGC(ctx, "tenant-a", options)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint := report.Checkpoint
	if !checkpoint.Paused || !strings.Contains(checkpoint.NextCursor, "/indexes/parquet/versions/") {
		t.Fatalf("missing resumable index position: %+v", checkpoint)
	}
	lastOrphan := fmt.Sprintf("%s/adjacency/orphan-%04d/one.adj.json", old, 199)
	if _, err := objects.Get(ctx, lastOrphan); err != nil {
		t.Fatal("first bounded turn scanned the whole tenant", err)
	}
	if _, err := store.Commit(ctx, "tenant-b", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}}}, storage.CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-b"); err != nil {
		t.Fatal(err)
	}
	orphan := "test/tenants/tenant-b/indexes/parquet/versions/v0/adjacency/orphan/one.adj.json"
	if err := objects.Put(ctx, orphan, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	type outcome struct {
		err              error
		olderStillExists bool
	}
	done := make(chan outcome, 1)
	runner := &Runner{Store: store, GC: GCConfig{MaxDeletes: 20, RunBudget: time.Second, ContinuationInterval: time.Second}, Audit: func(event, tenant string, err error, fields map[string]any) {
		if tenant != "tenant-b" {
			return
		}
		if event == "maintenance_gc_failed" || (event == "maintenance_gc_completed" && fields["completed"] == true) {
			_, getErr := objects.Get(context.Background(), lastOrphan)
			done <- outcome{err: err, olderStillExists: getErr == nil}
			cancel()
		}
	}}
	runner.maintenance.gcStarted = true
	runner.maintenance.queueGC("tenant-b", 0)
	runner.markGC("tenant-a", time.Now(), checkpoint)
	if !store.StartBackground(ctx, runner.runGCWorker) {
		t.Fatal("failed to start GC worker")
	}
	select {
	case got := <-done:
		if got.err != nil || !got.olderStillExists {
			t.Fatalf("tenant-b rotation failed: err=%v olderStillExists=%v", got.err, got.olderStillExists)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for tenant-b GC turn")
	}
	if _, err := objects.Get(context.Background(), orphan); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("tenant-b orphan not reclaimed: %v", err)
	}
}
