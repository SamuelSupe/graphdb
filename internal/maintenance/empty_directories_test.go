package maintenance

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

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
	runner := &Runner{Store: store, EmptyDirectoryGCInterval: time.Millisecond,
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
