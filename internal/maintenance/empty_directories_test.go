package maintenance

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestEmptyDirectoryGCAuditIncludesDeferredBusyReasons(t *testing.T) {
	files, err := storage.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := storage.NewTenantStore(files, "test")
	defer store.ShutdownTasks(context.Background())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const key = "test/tenants/tenant-a/indexes/active/part"
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	removeListener := files.OnChange(func(changed string) {
		if changed == key {
			close(entered)
			<-resume
		}
	})
	defer removeListener()
	writeDone := make(chan error, 1)
	go func() { writeDone <- files.Put(ctx, key, []byte("valid data")) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("writer did not publish")
	}
	// The live mutation holds a pin but does not own the historical sibling.
	if err := files.Put(ctx, "test/tenants/tenant-b/indexes/obsolete/part", []byte("obsolete")); err != nil {
		t.Fatal(err)
	}
	// A delete while the other writer is active defers legacy parent pruning,
	// leaving an empty directory for the independent historical scanner.
	if err := files.Delete(ctx, "test/tenants/tenant-b/indexes/obsolete/part"); err != nil {
		t.Fatal(err)
	}
	results := make(chan map[string]any, 1)
	runner := &Runner{Store: store, EmptyDirectoryGCInterval: time.Millisecond, EmptyDirectoryGCWorkers: 1,
		Audit: func(event, tenant string, err error, fields map[string]any) {
			if event == "maintenance_empty_directory_gc_completed" {
				select {
				case results <- fields:
				default:
				}
			}
		}}
	runner.Start(ctx, time.Hour)
	select {
	case fields := <-results:
		reasons, ok := fields["busy_reasons"].(map[string]int)
		if !ok || reasons["active_mutation"] != 1 || fields["deferred_directories"] != 1 || fields["busy_batches"].(int) < 1 || fields["deleted_directories"] != 1 {
			t.Fatalf("missing busy diagnostics or unrelated progress: %+v", fields)
		}
	case <-ctx.Done():
		t.Fatal("hot writer prevented background sweep completion")
	}
	release()
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}
	if data, err := files.Get(ctx, key); err != nil || string(data) != "valid data" {
		t.Fatalf("background sweep changed data: %q %v", data, err)
	}
}

func TestEmptyDirectoryGCBackgroundIndependentOfTenantGC(t *testing.T) {
	root := t.TempDir()
	files, err := storage.OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := storage.NewTenantStore(files, "test")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	defer store.ShutdownTasks(context.Background())
	// No manifest or tenant metadata exists, and normal tenant maintenance is
	// an hour away. Historic empty directories must still be discovered.
	base := filepath.Join(root, "test/tenants/retired-tenant/indexes/old")
	for i := range 100 {
		if err := os.MkdirAll(filepath.Join(base, fmt.Sprint(i)), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	results := make(chan map[string]any, 4)
	errors := make(chan error, 4)
	runner := &Runner{Store: store, EmptyDirectoryGCInterval: time.Millisecond, EmptyDirectoryGCWorkers: 1,
		Audit: func(event, tenant string, err error, fields map[string]any) {
			if err != nil {
				select {
				case errors <- err:
				default:
				}
				return
			}
			if event == "maintenance_empty_directory_gc_completed" {
				select {
				case results <- fields:
				default:
				}
			}
		}}
	runner.Start(ctx, time.Hour)
	select {
	case fields := <-results:
		if fields["deleted_directories"] != 101 || fields["passes"] != uint64(1) || fields["depth"] != 0 {
			t.Fatalf("incomplete cleanup audit: %+v", fields)
		}
	case err := <-errors:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal("historical cleanup did not run independently of tenant GC")
	}
	if _, err := os.Stat(base); !os.IsNotExist(err) {
		t.Fatalf("old subtree not reclaimed: %v", err)
	}
	if err := store.ShutdownTasks(ctx); err != nil {
		t.Fatalf("background cleanup failed to stop: %v", err)
	}
	// A shutdown store must not start another worker against the still-open
	// FileStore. Its checkpoint and exclusive ownership remain valid until Close.
	if store.StartBackground(ctx, func(context.Context) { t.Error("worker started after shutdown") }) {
		t.Fatal("shutdown accepted a worker")
	}
}

func TestEmptyDirectoryGCDisabledDoesNotScan(t *testing.T) {
	for _, mode := range []string{"zero_interval", "replicated"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			files, err := storage.OpenFileStore(root)
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			store := storage.NewTenantStore(files, "test")
			defer store.ShutdownTasks(context.Background())
			name := filepath.Join(root, "test/tenants/tenant-a/indexes/old/empty")
			if err := os.MkdirAll(name, 0o755); err != nil {
				t.Fatal(err)
			}
			runner := &Runner{Store: store}
			if mode == "replicated" {
				store.ReplicationMode = true
				runner.EmptyDirectoryGCInterval = time.Millisecond
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
			defer cancel()
			runner.Start(ctx, time.Hour)
			<-ctx.Done()
			if err := store.ShutdownTasks(context.Background()); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(name); err != nil {
				t.Fatalf("disabled cleanup altered disk: %v", err)
			}
			if _, err := os.Stat(filepath.Join(root, ".graphdb-empty-directory-gc.json")); !os.IsNotExist(err) {
				t.Fatalf("disabled cleanup wrote checkpoint: %v", err)
			}
		})
	}
}

func TestEmptyDirectoryGCBackgroundWorkers(t *testing.T) {
	for _, tt := range []struct{ configured, want int }{{0, 6}, {1, 1}, {3, 3}} {
		t.Run(fmt.Sprint(tt.configured), func(t *testing.T) {
			root := t.TempDir()
			files, err := storage.OpenFileStore(root)
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			store := storage.NewTenantStore(files, "test")
			defer store.ShutdownTasks(context.Background())
			const tenants = 24
			for i := range tenants {
				if err := os.MkdirAll(filepath.Join(root, "test/tenants", fmt.Sprint(i), "indexes/old/empty"), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			results := make(chan map[string]any, tt.want)
			failures := make(chan error, tt.want)
			runner := &Runner{Store: store, EmptyDirectoryGCInterval: time.Millisecond, EmptyDirectoryGCWorkers: tt.configured,
				Audit: func(event, _ string, err error, fields map[string]any) {
					if event == "maintenance_empty_directory_gc_failed" {
						select {
						case failures <- err:
						default:
						}
					}
					if event == "maintenance_empty_directory_gc_completed" {
						select {
						case results <- fields:
						default:
						}
					}
				}}
			runner.Start(ctx, time.Hour)
			seen, deleted := make(map[int]bool), 0
			for len(seen) < tt.want {
				select {
				case fields := <-results:
					worker := fields["worker"].(int)
					if seen[worker] || worker < 0 || worker >= tt.want || fields["workers"] != tt.want {
						t.Fatalf("unexpected worker completion: %+v", fields)
					}
					seen[worker] = true
					deleted += fields["deleted_directories"].(int)
				case err := <-failures:
					t.Fatal(err)
				case <-ctx.Done():
					t.Fatalf("missing workers: got=%v want=%d", seen, tt.want)
				}
			}
			if deleted != tenants*2 {
				t.Fatalf("partitions skipped or repeated directories: deleted=%d want=%d", deleted, tenants*2)
			}
			if err := store.ShutdownTasks(ctx); err != nil {
				t.Fatal(err)
			}
			if err := files.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
