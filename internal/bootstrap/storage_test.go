package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/config"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestOfflineCommandsPreserveLegacyReceiptLayout(t *testing.T) {
	ctx := context.Background()
	cfg := config.Config{DataDir: t.TempDir(), Prefix: "graphdb", InstanceID: "standalone"}
	marker := filepath.Join(cfg.DataDir, "graphdb", "coordination", "mode.json")
	for _, mutate := range []bool{false, true} {
		runtime, err := NewOfflineStorageRuntime(ctx, cfg, mutate)
		if err != nil {
			t.Fatal(err)
		}
		if mutate {
			_, err = runtime.Store.InitTenant(ctx, "legacy")
		} else {
			_, err = runtime.Store.ListManagedTenants(ctx)
		}
		if err := errors.Join(err, runtime.Close()); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(marker); !os.IsNotExist(err) {
			t.Fatalf("offline operation upgraded a legacy root: mutate=%v err=%v", mutate, err)
		}
	}
	runtime, err := NewStorageRuntime(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("server did not install the rollback guard: %v", err)
	}
	runtime, err = NewOfflineStorageRuntime(ctx, cfg, false)
	if err != nil {
		t.Fatalf("read-only command could not open a guarded root: %v", err)
	}
	defer runtime.Close()
}

func TestStandaloneReopensExistingData(t *testing.T) {
	cfg := config.Config{DataDir: t.TempDir(), Prefix: "graphdb", InstanceID: "standalone"}
	ctx := context.Background()
	runtime, err := NewStorageRuntime(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runtime.Store.InitTenant(ctx, "tenant-a"); err != nil {
		runtime.Close()
		t.Fatal(err)
	}
	if err := runtime.Close(); err != nil {
		t.Fatal(err)
	}
	runtime, err = NewStorageRuntime(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	if _, err := runtime.Store.GetTenantInfo(ctx, "tenant-a"); err != nil {
		t.Fatalf("existing standalone tenant did not reopen: %v", err)
	}
}

func TestStandaloneRejectsRaftDirectoryBeforeFirstApplication(t *testing.T) {
	cfg := config.Config{DataDir: t.TempDir(), Prefix: "graphdb"}
	files, err := storage.OpenFileStore(cfg.DataDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := files.RequireReplicatedWrites(); err != nil {
		files.Close()
		t.Fatal(err)
	}
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	runtime, err := NewStorageRuntime(context.Background(), cfg)
	if runtime != nil {
		runtime.Close()
	}
	if !errors.Is(err, storage.ErrRaftDataDirectory) {
		t.Fatalf("replica was opened without Raft configuration: %v", err)
	}
	cfg.Raft.Enabled = true
	runtime, err = NewStorageRuntime(context.Background(), cfg)
	if err != nil {
		t.Fatalf("rejected standalone startup prevented Raft reopening: %v", err)
	}
	runtime.Close()
}

func TestShutdownRetainsDirectoryUntilBackgroundWorkStops(t *testing.T) {
	root := t.TempDir()
	files, err := storage.OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	store := storage.NewTenantStore(files, "test")
	runtime := &StorageRuntime{Store: store, Files: files}
	canceled, release := make(chan struct{}), make(chan struct{})
	defer runtime.Close()
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	if !store.StartBackground(context.Background(), func(ctx context.Context) { <-ctx.Done(); close(canceled); <-release }) {
		t.Fatal("worker rejected")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := runtime.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown returned before worker exited: %v", err)
	}
	<-canceled
	if second, err := storage.OpenFileStore(root); err == nil {
		second.Close()
		t.Fatal("directory ownership released early")
	}
	if store.StartBackground(context.Background(), func(context.Context) {}) {
		t.Fatal("shutdown accepted new work")
	}
	unblock()
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := runtime.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err := storage.OpenFileStore(root)
	if err != nil {
		t.Fatalf("directory did not reopen: %v", err)
	}
	reopened.Close()
}

func TestStorageRuntimeMaintenanceConcurrency(t *testing.T) {
	for _, tt := range []struct{ configured, want int }{{0, 8}, {1, 1}, {3, 3}, {12, 12}} {
		t.Run(fmt.Sprint(tt.configured), func(t *testing.T) {
			runtime, err := NewStorageRuntime(context.Background(), config.Config{
				DataDir: t.TempDir(), Prefix: "graphdb", MaintenanceMaxConcurrent: tt.configured,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer runtime.Close()
			var releases []func()
			defer func() {
				for _, release := range releases {
					release()
				}
			}()
			// Probe enough tenants to avoid mistaking a tenant-stripe collision
			// for the global limit, without depending on the private hash function.
			for i := 0; i < 128; i++ {
				release, err := runtime.Store.TryAcquireMaintenance(fmt.Sprintf("tenant-%d", i))
				if errors.Is(err, storage.ErrMaintenanceBusy) {
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				releases = append(releases, release)
				if len(releases) > tt.want {
					t.Fatalf("configured capacity %d exceeded", tt.want)
				}
			}
			if len(releases) != tt.want {
				t.Fatalf("admitted=%d want=%d", len(releases), tt.want)
			}
		})
	}
}

func TestStorageRuntimeLeavesHistoricalCleanupOffline(t *testing.T) {
	root := t.TempDir()
	temp := filepath.Join(root, "graphdb/tenants/tenant-a/indexes/parquet/versions/v1/.tmp-part-123")
	if err := os.MkdirAll(filepath.Dir(temp), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(temp, []byte("abandoned"), 0600); err != nil {
		t.Fatal(err)
	}
	runtime, err := NewStorageRuntime(context.Background(), config.Config{DataDir: root, Prefix: "graphdb"})
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(temp); err != nil {
		t.Fatalf("service bootstrap performed historical cleanup: %v", err)
	}
}

func TestStorageRuntimeIndexWritePolicies(t *testing.T) {
	for _, flat := range []bool{false, true} {
		for _, packing := range []bool{false, true} {
			t.Run(fmt.Sprintf("flat=%v/packing=%v", flat, packing), func(t *testing.T) {
				runtime, err := NewStorageRuntime(context.Background(), config.Config{
					DataDir: t.TempDir(), Prefix: "graphdb", IndexFlatLayout: flat, IndexIncrementalPacking: packing,
				})
				if err != nil {
					t.Fatal(err)
				}
				defer runtime.Close()
				if runtime.Store.WriteIndexFlatLayout != flat || runtime.Store.WriteIndexIncrementalPacking != packing {
					t.Fatalf("flat=%v packing=%v", runtime.Store.WriteIndexFlatLayout, runtime.Store.WriteIndexIncrementalPacking)
				}
			})
		}
	}
}
