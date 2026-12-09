package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/config"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

func TestStorageRuntimeModesAndValidation(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"all", "writer", "reader"} {
		t.Run(mode, func(t *testing.T) {
			runtime, err := NewStorageRuntime(ctx, config.Config{
				StoreKind:  "memory",
				Mode:       mode,
				Prefix:     "graphdb",
				InstanceID: "node-" + mode,
			})
			if err != nil {
				t.Fatalf("NewStorageRuntime(%s): %v", mode, err)
			}
			defer runtime.Close()
			if runtime.Store == nil {
				t.Fatal("Store is nil")
			}
		})
	}

	if _, err := NewStorageRuntime(ctx, config.Config{StoreKind: "memory", Mode: "router"}); err == nil || !strings.Contains(err.Error(), "GRAPHDB_MODE") {
		t.Fatalf("expected unsupported mode error, got %v", err)
	}

	if _, err := NewOfflineStorageRuntime(ctx, config.Config{StoreKind: "memory", Mode: "reader"}, true); err == nil || !strings.Contains(err.Error(), "GRAPHDB_MODE=reader") {
		t.Fatalf("expected reader mutation rejection, got %v", err)
	}

	roRuntime, err := NewOfflineStorageRuntime(ctx, config.Config{StoreKind: "memory", Mode: "reader"}, false)
	if err != nil {
		t.Fatalf("read-only offline runtime in reader mode failed: %v", err)
	}
	_ = roRuntime.Close()

	if _, err := NewStorageRuntime(ctx, config.Config{StoreKind: "s3"}); err == nil || !strings.Contains(err.Error(), "GRAPHDB_S3_BUCKET") {
		t.Fatalf("expected missing S3 bucket error, got %v", err)
	}
}

func TestShutdownWaitsForBackgroundWorkAndReleasesWriterLeases(t *testing.T) {
	mem := storage.NewMemoryStore()
	store := storage.NewTenantStoreWithOptions(mem, "test", storage.TenantStoreOptions{
		InstanceID: "writer-a",
		LeaseTTL:   30 * time.Second,
	})
	if _, err := store.InitTenant(context.Background(), "tenant-a"); err != nil {
		t.Fatal(err)
	}
	runtime := &StorageRuntime{Store: store}
	canceled, release := make(chan struct{}), make(chan struct{})
	defer runtime.Close()
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	if !store.StartBackground(context.Background(), func(ctx context.Context) {
		<-ctx.Done()
		close(canceled)
		<-release
	}) {
		t.Fatal("worker rejected")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := runtime.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown returned before worker exited: %v", err)
	}
	<-canceled
	if store.StartBackground(context.Background(), func(context.Context) {}) {
		t.Fatal("shutdown accepted new work")
	}
	unblock()
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := runtime.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	// After graceful Shutdown, another stateless writer instance can take over immediately
	// without waiting for the 30s LeaseTTL to expire.
	successor := storage.NewTenantStoreWithOptions(mem, "test", storage.TenantStoreOptions{
		InstanceID: "writer-b",
		LeaseTTL:   30 * time.Second,
	})
	if _, err := successor.SaveQuery(context.Background(), "tenant-a", storage.SavedQuery{Name: "q1"}); err != nil {
		t.Fatalf("successor writer blocked after graceful shutdown lease release: %v", err)
	}
}

func TestStorageRuntimeMaintenanceConcurrency(t *testing.T) {
	for _, tt := range []struct{ configured, want int }{{0, 8}, {1, 1}, {3, 3}, {12, 12}} {
		t.Run(fmt.Sprint(tt.configured), func(t *testing.T) {
			runtime, err := NewStorageRuntime(context.Background(), config.Config{
				StoreKind: "memory", Prefix: "graphdb", MaintenanceMaxConcurrent: tt.configured,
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

func TestStorageRuntimeIndexWritePolicies(t *testing.T) {
	for _, flat := range []bool{false, true} {
		for _, packing := range []bool{false, true} {
			t.Run(fmt.Sprintf("flat=%v/packing=%v", flat, packing), func(t *testing.T) {
				runtime, err := NewStorageRuntime(context.Background(), config.Config{
					StoreKind: "memory", Prefix: "graphdb", IndexFlatLayout: flat, IndexIncrementalPacking: packing,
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
