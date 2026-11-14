package maintenance

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestGCWorkerRotatesAfterDirectoryOnlyProgress(t *testing.T) {
	root := t.TempDir()
	files, err := storage.OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store, _ := gcBacklogFixture(t, files, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	defer func() { cancel(); _ = store.ShutdownTasks(context.Background()) }()
	old := "test/tenants/tenant-a/indexes/parquet/versions/v0"
	for i := range 600 {
		if err := os.MkdirAll(filepath.Join(root, old, fmt.Sprintf("empty-%04d", i), "nested"), 0755); err != nil {
			t.Fatal(err)
		}
	}
	options := storage.GCOptions{CleanupIndexOrphans: true, MaxDeletes: 1024, MaxDuration: time.Nanosecond}
	var checkpoint storage.GCCheckpoint
	for turn := 0; turn < 20; turn++ {
		report, err := store.RunGC(ctx, "tenant-a", options)
		if err != nil {
			t.Fatal(err)
		}
		checkpoint = report.Checkpoint
		if checkpoint.Paused && strings.Contains(checkpoint.NextCursor, "/indexes/parquet/versions/") {
			break
		}
		if checkpoint.Completed {
			t.Fatal("large empty tree did not yield a directory checkpoint")
		}
		options.CheckpointCursor = checkpoint.NextCursor
	}
	if !checkpoint.Paused || !strings.Contains(checkpoint.NextCursor, "/indexes/parquet/versions/") {
		t.Fatalf("missing resumable index position: %+v", checkpoint)
	}
	lastEmpty := filepath.Join(root, old, "empty-0599", "nested")
	if _, err := os.Stat(lastEmpty); err != nil {
		t.Fatal("first bounded turn scanned the whole tenant", err)
	}
	if _, err := store.Commit(ctx, "tenant-b", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}}}, storage.CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-b"); err != nil {
		t.Fatal(err)
	}
	orphan := "test/tenants/tenant-b/indexes/parquet/versions/v0/adjacency/orphan/one.adj.json"
	if err := files.Put(ctx, orphan, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	type outcome struct {
		err              error
		olderStillExists bool
	}
	done := make(chan outcome, 1)
	runner := &Runner{Store: store, Audit: func(event, tenant string, err error, fields map[string]any) {
		if tenant != "tenant-b" {
			return
		}
		if event == "maintenance_gc_failed" || (event == "maintenance_gc_completed" && fields["completed"] == true) {
			_, statErr := os.Stat(lastEmpty)
			done <- outcome{err: err, olderStillExists: statErr == nil}
			cancel() // Stop before another tenant turn; no timing-dependent assertions.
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
			t.Fatalf("GC did not rotate before exhausting tenant-a: %+v", got)
		}
	case <-ctx.Done():
		// The audit cancels the context after publishing its result.
		select {
		case got := <-done:
			if got.err != nil || !got.olderStillExists {
				t.Fatalf("GC rotation: %+v", got)
			}
		default:
			t.Fatal("tenant-b never received a GC turn", ctx.Err())
		}
	}
	if err := store.ShutdownTasks(context.Background()); err != nil {
		t.Fatal(err)
	}
	verify, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	if _, err := files.Get(verify, orphan); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("tenant-b orphan remains: %v", err)
	}
	for _, tenant := range []string{"tenant-a", "tenant-b"} {
		g, _, err := store.Load(verify, tenant)
		if err != nil || g.Entities.Len() != 1 {
			t.Fatalf("live graph %s was damaged: %v", tenant, err)
		}
	}
}
