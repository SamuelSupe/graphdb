package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func emptyDirectoryWorkerTenants(workers int) []string {
	tenants := make([]string, workers)
	for i, found := 0, 0; found < workers; i++ {
		tenant := fmt.Sprintf("tenant-%d", i)
		worker := emptyDirectoryTenantWorker(tenant, workers)
		if tenants[worker] == "" {
			tenants[worker] = tenant
			found++
		}
	}
	return tenants
}

func finishEmptyDirectoryWorker(ctx context.Context, files *FileStore, worker, workers int, budget emptyDirectoryBudget) (int, error) {
	deleted := 0
	for range 10000 {
		r, err := files.sweepEmptyDirectoriesWorker(ctx, emptyDirectoryTestScope, budget, worker, workers)
		if err != nil {
			return deleted, err
		}
		if r.Worker != worker || r.Workers != workers || r.Steps > budget.steps || r.DeletedDirectories > budget.deletes {
			return deleted, fmt.Errorf("invalid worker report: %+v", r)
		}
		deleted += r.DeletedDirectories
		if r.Result == "completed" || r.Result == "idle" {
			return deleted, nil
		}
	}
	return deleted, fmt.Errorf("worker %d made no progress", worker)
}

func TestEmptyDirectoryGCWorkersHaveIndependentProgress(t *testing.T) {
	const workers = 4
	files := openEmptyDirectoryTestStore(t, t.TempDir())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tenants := emptyDirectoryWorkerTenants(workers)
	for _, tenant := range tenants {
		historicalDirectory(t, files, emptyDirectoryTestScope+"/"+tenant+"/indexes/old/empty")
		if err := files.Put(ctx, emptyDirectoryTestScope+"/"+tenant+"/indexes/live/data.parquet", []byte("valid")); err != nil {
			t.Fatal(err)
		}
	}
	g, err := files.emptyDirectorySweepFor(emptyDirectoryTestScope, 0, workers)
	if err != nil {
		t.Fatal(err)
	}
	// A slow scanner and a concurrent checkpoint must not serialize other
	// partitions. This would deadlock/starve with the former single scanner lock.
	g.mu.Lock()
	unlockScanner := sync.OnceFunc(g.mu.Unlock)
	defer unlockScanner()
	files.emptyDirectoryGCPool.saveMu.Lock()
	unlockSaver := sync.OnceFunc(files.emptyDirectoryGCPool.saveMu.Unlock)
	defer unlockSaver()
	r, err := files.sweepEmptyDirectoriesWorker(ctx, emptyDirectoryTestScope, emptyDirectoryBudget{256, 16, time.Second}, 0, workers)
	if err != nil || r.BusyReason != "scanner_running" {
		t.Fatalf("same worker did not yield: %+v %v", r, err)
	}
	done := make(chan error, workers-1)
	for worker := 1; worker < workers; worker++ {
		go func() {
			deleted, err := finishEmptyDirectoryWorker(ctx, files, worker, workers, emptyDirectoryBudget{32, 2, time.Second})
			if err == nil && deleted != 2 {
				err = fmt.Errorf("worker %d deleted=%d want=2", worker, deleted)
			}
			done <- err
		}()
	}
	for range workers - 1 {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("unrelated worker/checkpoint blocked cleanup")
		}
	}
	if _, err := os.Stat(filepath.Join(files.root, emptyDirectoryTestScope, tenants[0], "indexes/old/empty")); err != nil {
		t.Fatalf("another worker crossed the partition: %v", err)
	}
	metrics := inodeMetricsText(NewTenantStore(files, "test"))
	requireInodeMetric(t, metrics, "graphdb_empty_directory_gc_workers 4")
	requireInodeMetric(t, metrics, "graphdb_empty_directory_gc_passes 0")
	for worker := 1; worker < workers; worker++ {
		requireInodeMetric(t, metrics, fmt.Sprintf("graphdb_empty_directory_gc_worker_deleted_directories_total{worker=\"%d\"} 2", worker))
	}
	unlockSaver()
	unlockScanner()
	if deleted, err := finishEmptyDirectoryWorker(ctx, files, 0, workers, emptyDirectoryBudget{32, 2, time.Second}); err != nil || deleted != 2 {
		t.Fatalf("worker zero failed to resume: deleted=%d err=%v", deleted, err)
	}
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	files = openEmptyDirectoryTestStore(t, files.root)
	for worker, tenant := range tenants {
		r, err := files.sweepEmptyDirectoriesWorker(ctx, emptyDirectoryTestScope, emptyDirectoryBudget{32, 2, time.Second}, worker, workers)
		if err != nil || r.Result != "idle" || r.Passes != 1 {
			t.Fatalf("checkpoint lost partition %d: %+v %v", worker, r, err)
		}
		if data, err := files.Get(ctx, emptyDirectoryTestScope+"/"+tenant+"/indexes/live/data.parquet"); err != nil || string(data) != "valid" {
			t.Fatalf("worker changed live data: %q %v", data, err)
		}
	}
	requireInodeMetric(t, inodeMetricsText(NewTenantStore(files, "test")), "graphdb_empty_directory_gc_passes 1")
}

func TestEmptyDirectoryGCWorkersResumeAndMigrateLegacyCheckpoint(t *testing.T) {
	for _, initialWorkers := range []int{1, 4} {
		t.Run(fmt.Sprint(initialWorkers), func(t *testing.T) {
			const workers = 4
			ctx := context.Background()
			root := t.TempDir()
			files := openEmptyDirectoryTestStore(t, root)
			tenants := emptyDirectoryWorkerTenants(workers)
			for _, tenant := range tenants {
				for i := range 30 {
					historicalDirectory(t, files, fmt.Sprintf("%s/%s/indexes/old/%d/empty", emptyDirectoryTestScope, tenant, i))
				}
			}
			// Save an active child frame with buffered siblings; migration must
			// retain it only in its owning partition and clone the parent buffers.
			for worker := range initialWorkers {
				g, err := files.emptyDirectorySweepFor(emptyDirectoryTestScope, worker, initialWorkers)
				if err != nil {
					t.Fatal(err)
				}
				for len(g.state.Stack) < 4 {
					if _, err := files.sweepEmptyDirectoriesWorker(ctx, emptyDirectoryTestScope, emptyDirectoryBudget{1, 1, time.Second}, worker, initialWorkers); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := files.Close(); err != nil {
				t.Fatal(err)
			}
			files = openEmptyDirectoryTestStore(t, root)
			for worker := range workers {
				r, err := files.sweepEmptyDirectoriesWorker(ctx, emptyDirectoryTestScope, emptyDirectoryBudget{1, 1, time.Second}, worker, workers)
				if err != nil || !r.Resumed || r.Steps != 1 {
					t.Fatalf("worker %d did not resume: %+v %v", worker, r, err)
				}
			}
			for _, g := range files.emptyDirectoryGCPool.sweeps {
				if err := files.validateEmptyDirectoryState(emptyDirectoryTestScope, g.state, g.worker, workers); err != nil {
					t.Fatal(err)
				}
			}
			for worker := range workers {
				if _, err := finishEmptyDirectoryWorker(ctx, files, worker, workers, emptyDirectoryBudget{48, 3, time.Second}); err != nil {
					t.Fatal(err)
				}
			}
			for _, tenant := range tenants {
				if _, err := os.Stat(filepath.Join(root, emptyDirectoryTestScope, tenant, "indexes/old")); !os.IsNotExist(err) {
					t.Fatalf("resumed cleanup lost subtree %s: %v", tenant, err)
				}
			}
		})
	}
}

func TestEmptyDirectoryGCWorkersRepartitionOnlyOnReopen(t *testing.T) {
	root := t.TempDir()
	files := openEmptyDirectoryTestStore(t, root)
	ctx := context.Background()
	tenants := emptyDirectoryWorkerTenants(4)
	for _, tenant := range tenants {
		historicalDirectory(t, files, emptyDirectoryTestScope+"/"+tenant+"/indexes/old/empty")
	}
	if _, err := files.sweepEmptyDirectoriesWorker(ctx, emptyDirectoryTestScope, emptyDirectoryBudget{1, 1, time.Second}, 0, 4); err != nil {
		t.Fatal(err)
	}
	if _, err := NewTenantStore(files, "test").RunEmptyDirectoryGC(ctx); err == nil {
		t.Fatal("overlapping single-worker layout accepted")
	}
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	files = openEmptyDirectoryTestStore(t, root)
	for worker := range 2 {
		g, err := files.emptyDirectorySweepFor(emptyDirectoryTestScope, worker, 2)
		if err != nil || len(g.state.Stack) != 0 || g.state.Passes != 0 {
			t.Fatalf("new layout reused old cursor: %+v %v", g, err)
		}
		if _, err := finishEmptyDirectoryWorker(ctx, files, worker, 2, emptyDirectoryBudget{256, 16, time.Second}); err != nil {
			t.Fatal(err)
		}
	}
	for _, tenant := range tenants {
		if _, err := os.Stat(filepath.Join(root, emptyDirectoryTestScope, tenant, "indexes/old")); !os.IsNotExist(err) {
			t.Fatalf("repartition missed tenant %s: %v", tenant, err)
		}
	}
}

func TestEmptyDirectoryGCWorkersRejectForeignCheckpoint(t *testing.T) {
	files := openEmptyDirectoryTestStore(t, t.TempDir())
	tenants := emptyDirectoryWorkerTenants(2)
	name := historicalDirectory(t, files, emptyDirectoryTestScope+"/"+tenants[1]+"/indexes/old")
	saved := emptyDirectoryPoolCheckpoint{Version: 2, Platform: runtime.GOOS, Scope: emptyDirectoryTestScope, Workers: 2}
	for worker := range 2 {
		state := emptyDirectoryState{Version: 1, Platform: runtime.GOOS, Scope: emptyDirectoryTestScope}
		if worker == 0 {
			state.Stack = []*emptyDirectoryFrame{{Key: emptyDirectoryTestScope}, {Key: emptyDirectoryTestScope + "/" + tenants[1]}}
		}
		data, _ := json.Marshal(state)
		saved.States = append(saved.States, data)
	}
	data, _ := json.Marshal(saved)
	if err := os.WriteFile(filepath.Join(files.root, emptyDirectoryCheckpoint), data, 0o644); err != nil {
		t.Fatal(err)
	}
	r, err := NewTenantStore(files, "test").RunEmptyDirectoryGCWorker(context.Background(), 0, 2)
	if err == nil || !strings.Contains(err.Error(), "another worker") || r.DeletedDirectories != 0 {
		t.Fatalf("foreign checkpoint accepted: %+v %v", r, err)
	}
	if _, err := os.Stat(name); err != nil {
		t.Fatal(err)
	}
	if err := files.Put(context.Background(), "foreground/value", []byte("live")); err != nil {
		t.Fatalf("advisory checkpoint blocked foreground writes: %v", err)
	}
}

func TestEmptyDirectoryGCWorkersRetryCheckpointFailure(t *testing.T) {
	files := openEmptyDirectoryTestStore(t, t.TempDir())
	ctx := context.Background()
	tenants := emptyDirectoryWorkerTenants(2)
	for _, tenant := range tenants {
		historicalDirectory(t, files, emptyDirectoryTestScope+"/"+tenant+"/indexes/old")
	}
	if _, err := files.emptyDirectorySweepFor(emptyDirectoryTestScope, 0, 2); err != nil {
		t.Fatal(err)
	}
	checkpoint := filepath.Join(files.root, emptyDirectoryCheckpoint)
	// Force atomic publication to fail after workers have loaded their cursors.
	if err := os.Mkdir(checkpoint, 0o755); err != nil {
		t.Fatal(err)
	}
	r, err := files.sweepEmptyDirectoriesWorker(ctx, emptyDirectoryTestScope, emptyDirectoryBudget{256, 16, time.Second}, 0, 2)
	if err == nil || r.DeletedDirectories != 1 {
		t.Fatalf("checkpoint failure lost cleanup progress: %+v %v", r, err)
	}
	if err := os.Remove(checkpoint); err != nil {
		t.Fatal(err)
	}
	// The next worker must persist both its own state and the first worker's
	// already-published in-memory snapshot, even though that scanner is idle.
	if _, err := finishEmptyDirectoryWorker(ctx, files, 1, 2, emptyDirectoryBudget{256, 16, time.Second}); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	var saved emptyDirectoryPoolCheckpoint
	if err := json.Unmarshal(data, &saved); err != nil || len(saved.States) != 2 {
		t.Fatalf("checkpoint retry failed: %s %v", data, err)
	}
	for worker, raw := range saved.States {
		var state emptyDirectoryState
		if err := json.Unmarshal(raw, &state); err != nil || state.Passes != 1 || len(state.Stack) != 0 {
			t.Fatalf("worker %d progress lost: %+v %v", worker, state, err)
		}
	}
}

func TestEmptyDirectoryGCWorkersPreserveConcurrentPublications(t *testing.T) {
	const workers = 4
	files := openEmptyDirectoryTestStore(t, t.TempDir())
	store := NewTenantStore(files, "test")
	t.Cleanup(func() { _ = store.ShutdownTasks(context.Background()) })
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	tenants := emptyDirectoryWorkerTenants(workers)
	for _, tenant := range tenants {
		if _, err := store.InitTenant(ctx, tenant); err != nil {
			t.Fatal(err)
		}
		for i := range 40 {
			historicalDirectory(t, files, fmt.Sprintf("%s/%s/indexes/old/%d", emptyDirectoryTestScope, tenant, i))
		}
	}
	key := emptyDirectoryTestScope + "/" + tenants[0] + "/indexes/active/new.parquet"
	r := &emptyDirectoryBlockingReader{entered: make(chan struct{}), resume: make(chan struct{}), reader: strings.NewReader("in-flight publication")}
	resume := sync.OnceFunc(func() { close(r.resume) })
	defer resume()
	written := make(chan error, 1)
	go func() { written <- files.putReader(ctx, key, r) }()
	select {
	case <-r.entered:
	case <-ctx.Done():
		t.Fatal("writer did not enter")
	}
	done := make(chan error, workers)
	for worker := range workers {
		go func() {
			_, err := finishEmptyDirectoryWorker(ctx, files, worker, workers, emptyDirectoryBudget{24, 2, time.Second})
			done <- err
		}()
	}
	for i := range 3 {
		for _, tenant := range tenants {
			_, err := store.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: fmt.Sprintf("host:%d", i), Kind: "host"}}}, CommitOptions{})
			if err != nil {
				t.Fatal(err)
			}
			g, manifest, err := store.Load(ctx, tenant)
			if err != nil || manifest.Version != int64(i+1) || g.Entities.Len() != i+1 {
				t.Fatalf("concurrent commit/load changed: version=%d err=%v", manifest.Version, err)
			}
		}
	}
	for range workers {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	resume()
	if err := <-written; err != nil {
		t.Fatal(err)
	}
	if data, err := files.Get(ctx, key); err != nil || string(data) != "in-flight publication" {
		t.Fatalf("active publication damaged: %q %v", data, err)
	}
	assertNoDirectoryMutationPins(t, files)
	cancel()
	if _, err := store.RunEmptyDirectoryGCWorker(ctx, 0, workers); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation was lost: %v", err)
	}
}
