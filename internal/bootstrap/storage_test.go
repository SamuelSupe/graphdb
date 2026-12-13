package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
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

func TestStorageRuntimeScopesDiskCachesToS3Backend(t *testing.T) {
	const key = "p/tenants/t/snapshots/v1.parquet"
	var gets atomic.Int32
	server := func(name string) *httptest.Server {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gets.Add(1)
			w.Header().Set("ETag", `"test-etag"`)
			fmt.Fprint(w, name+r.URL.Path)
		}))
		t.Cleanup(srv.Close)
		return srv
	}
	first, second := server("first"), server("second")
	for _, explicit := range []bool{false, true} {
		t.Run(fmt.Sprintf("explicitBlockDir=%t", explicit), func(t *testing.T) {
			indexDir := t.TempDir()
			cfg := config.Config{
				StoreKind: "s3", Mode: "reader", Prefix: "p",
				S3:                  storage.S3Config{PathStyle: true, AccessKeyID: "test", SecretAccessKey: "test"},
				ReaderIndexCacheDir: indexDir, ReaderIndexCacheEntries: 4,
			}
			if explicit {
				cfg.BlockCacheDir = t.TempDir()
			}
			// A pre-existing root may also contain unrelated Parquet files.
			original := filepath.Join(indexDir, "existing.parquet")
			if err := os.WriteFile(original, []byte("original"), 0o600); err != nil {
				t.Fatal(err)
			}
			read := func(endpoint, bucket, want string) {
				t.Helper()
				cfg.S3.Endpoint, cfg.S3.Bucket = endpoint, bucket
				rt, err := NewStorageRuntime(t.Context(), cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer rt.Close()
				got, err := rt.Store.Objects.Get(t.Context(), key)
				if err != nil || string(got) != want+"/"+bucket+"/"+key {
					t.Fatalf("read %s/%s: got %q, err=%v", endpoint, bucket, got, err)
				}
			}
			before := gets.Load()
			read(first.URL, "bucket-a", "first")
			read(first.URL, "bucket-b", "first")
			read(second.URL, "bucket-a", "second")
			read(first.URL, "bucket-a", "first")
			if calls := gets.Load() - before; calls != 3 {
				t.Fatalf("got %d requests, expected one per backend and a warm restart", calls)
			}
			if data, err := os.ReadFile(original); err != nil || string(data) != "original" {
				t.Fatalf("cache initialization changed existing root data: %q, %v", data, err)
			}
		})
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
