package storage

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"go.opentelemetry.io/otel/codes"
)

func TestCreateExistingTenantDoesNotWaitForMaintenanceLock(t *testing.T) {
	for _, state := range []string{TenantStatusActive, TenantStatusDisabled, "expired_lease"} {
		t.Run(state, func(t *testing.T) {
			objects := &putCountingStore{ObjectStore: NewMemoryStore()}
			store := NewTenantStore(objects, "test")
			ctx := context.Background()
			original, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{Name: "original"})
			if err != nil {
				t.Fatal(err)
			}
			if state == TenantStatusDisabled {
				original, err = store.SetTenantStatus(ctx, "tenant-a", state)
				if err != nil {
					t.Fatal(err)
				}
			}
			if state == "expired_lease" {
				lease, meta, _ := store.getCachedWriterLeaseAny("tenant-a")
				lease.ExpiresAt = time.Now().Add(-time.Minute)
				store.setCachedWriterLease("tenant-a", lease, meta)
			}
			unlock, err := store.lockTenantMaintenance(ctx, "tenant-a")
			if err != nil {
				t.Fatal(err)
			}
			defer unlock()
			objects.puts, objects.deletes = 0, 0
			recorder := installStorageSpanRecorder(t)
			ctx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			info, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{
				Name: "must not overwrite", Config: &TenantConfig{}, SourcePolicy: &graph.SourcePolicy{},
			})
			if err != nil || !reflect.DeepEqual(info, original) {
				t.Fatalf("duplicate create while maintenance holds lock = %#v, %v; want %#v", info, err, original)
			}
			if objects.puts != 0 || objects.deletes != 0 {
				t.Fatalf("fast path mutated objects: puts=%d deletes=%d", objects.puts, objects.deletes)
			}
			span := requireStorageSpan(t, recorder.Ended(), "graphdb.storage.tenant.create")
			assertStorageSpanAttribute(t, span, "graphdb.tenant.create.fast_path", true)
			for _, span := range recorder.Ended() {
				if span.Name() == "graphdb.storage.tenant.create.lock_wait" {
					t.Fatal("existing tenant attempted to acquire the tenant lock")
				}
			}
			if len(store.tenantCreates) != 0 {
				t.Fatal("completed create retained admission state")
			}
		})
	}
}

func TestCreateTenantSlowPathRemainsCancelable(t *testing.T) {
	for _, state := range []string{"new", "cold_registry", "cold_fence", "deleted"} {
		t.Run(state, func(t *testing.T) {
			ctx := context.Background()
			store := NewTenantStore(NewMemoryStore(), "test")
			if state != "new" {
				if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			switch state {
			case "cold_registry":
				store.deleteRegisteredTenantCached("tenant-a")
			case "cold_fence":
				store.deleteCachedWriterLease("tenant-a")
			case "deleted":
				if _, err := store.SetTenantStatus(ctx, "tenant-a", TenantStatusDeleted); err != nil {
					t.Fatal(err)
				}
			}
			unlock := store.lockTenant("tenant-a")
			defer unlock()
			recorder := installStorageSpanRecorder(t)
			ctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
			defer cancel()
			if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("create err = %v, want deadline exceeded", err)
			}
			wait := requireStorageSpan(t, recorder.Ended(), "graphdb.storage.tenant.create.lock_wait")
			if wait.Status().Code != codes.Error {
				t.Fatalf("lock wait status = %v", wait.Status())
			}
			if len(store.tenantCreates) != 0 {
				t.Fatal("canceled create retained admission state")
			}
		})
	}
}

func TestCreateExistingTenantReadsFreshLifecycleObjects(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	objects := NewWriterObjectCache(base, WriterObjectCacheConfig{MaxBytes: 1 << 20, MaxKeys: 128})
	store := NewTenantStore(objects, "test")
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	metadata, _, _, err := store.getTenantMetadataWithMeta(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	metadata.Status = TenantStatusDisabled
	metadata.Name = "fresh metadata"
	data, err := marshalParquetTenantMetadata(ctx, metadata)
	if err != nil {
		t.Fatal(err)
	}
	if err := base.Put(ctx, store.tenantMetadataKey("tenant-a"), data); err != nil {
		t.Fatal(err)
	}
	manifest, _, err := store.getManifest(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	manifest.Version = 17
	manifestData, err := marshalParquetManifest(ctx, manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := base.Put(ctx, store.manifestKey("tenant-a"), manifestData); err != nil {
		t.Fatal(err)
	}
	unlock := store.lockTenant("tenant-a")
	defer unlock()
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	info, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{})
	if err != nil || info.Status != TenantStatusDisabled || info.Name != metadata.Name || info.ManifestVersion != 17 {
		t.Fatalf("create returned stale info: %#v, %v", info, err)
	}
}

func TestExistingTenantCreateRejectsConcurrentLifecycleChanges(t *testing.T) {
	for _, change := range []string{"metadata", "purge", "purge_recreate"} {
		t.Run(change, func(t *testing.T) {
			ctx := context.Background()
			base := NewMemoryStore()
			store := NewTenantStore(base, "test")
			if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
				t.Fatal(err)
			}
			reads := 0
			objects := &tenantCreateReadHookStore{ObjectStore: base}
			objects.afterRead = func(key string) error {
				if key != store.tenantMetadataKey("tenant-a") {
					return nil
				}
				reads++
				// Change metadata after the first read; purge after both metadata
				// reads to exercise the final tombstone/ABA validation separately.
				trigger := 2
				if change == "metadata" {
					trigger = 1
				}
				if reads != trigger {
					return nil
				}
				other := NewTenantStore(base, "test")
				if change == "metadata" {
					other.InstanceID = store.InstanceID
					_, err := other.SetTenantStatus(ctx, "tenant-a", TenantStatusDisabled)
					return err
				}
				if err := expireWriterLeaseForTakeover(ctx, base, "tenant-a"); err != nil {
					return err
				}
				if _, err := other.PurgeTenant(ctx, "tenant-a", true); err != nil {
					return err
				}
				if change == "purge_recreate" {
					_, err := other.CreateTenant(ctx, "tenant-a", TenantCreateOptions{Name: "new generation"})
					return err
				}
				return nil
			}
			store.Objects = objects
			if info, hit, err := store.existingTenantForCreate(ctx, "tenant-a"); err != nil || hit {
				t.Fatalf("fast path crossed lifecycle change: info=%#v hit=%t err=%v", info, hit, err)
			}
			if reads < 2 {
				t.Fatalf("metadata reads = %d, lifecycle revalidation not reached", reads)
			}
		})
	}
}

func TestExistingTenantCreateRejectsMissingManifest(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := store.Objects.Delete(ctx, store.manifestKey("tenant-a")); err != nil {
		t.Fatal(err)
	}
	if info, hit, err := store.existingTenantForCreate(ctx, "tenant-a"); err != nil || hit {
		t.Fatalf("missing manifest fast path = %#v, %t, %v", info, hit, err)
	}
}

func TestExistingTenantCreateRejectsWriterTakeoverDespiteCachedManifest(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	cache := NewWriterObjectCache(base, WriterObjectCacheConfig{MaxBytes: 1 << 20, MaxKeys: 128})
	store := NewTenantStore(cache, "test")
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := expireWriterLeaseForTakeover(ctx, base, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	other := NewTenantStore(base, "test")
	if err := other.acquireWriterLease(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	// The old instance still has both its old lease and the old raw manifest.
	// A fresh manifest read must detect the new fence, even without a purge.
	if info, hit, err := store.existingTenantForCreate(ctx, "tenant-a"); err != nil || hit {
		t.Fatalf("fast path trusted stale writer fence: %#v, %t, %v", info, hit, err)
	}
}

func TestCreateTenantColdRegistryStillRepairsRegistration(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := store.removeTenantFromRegistry(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	tenants, err := store.ListManagedTenants(ctx)
	if err != nil || len(tenants) != 1 || tenants[0] != "tenant-a" {
		t.Fatalf("registry not repaired: %v, %v", tenants, err)
	}
}

func TestCreateTenantWaitsForConcurrentCreateTemplates(t *testing.T) {
	ctx := context.Background()
	objects := newBlockingTaskPutStore(NewMemoryStore())
	store := NewTenantStore(objects, "test")
	// A legacy graph already has a manifest, lease and registry entry. Creating
	// its management metadata must still finish templates before a second create.
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := objects.Delete(ctx, store.tenantMetadataKey("tenant-a")); err != nil {
		t.Fatal(err)
	}
	store.deleteCachedTenantMetadata("tenant-a")
	entered, release := objects.blockNextPut(store.tenantConfigKey("tenant-a"))
	defer close(release)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	first := make(chan error, 1)
	go func() {
		_, err := store.CreateTenant(runCtx, "tenant-a", TenantCreateOptions{Config: &TenantConfig{}})
		first <- err
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("first create did not reach config template write")
	}
	secondCtx, secondCancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer secondCancel()
	recorder := installStorageSpanRecorder(t)
	if _, err := store.CreateTenant(secondCtx, "tenant-a", TenantCreateOptions{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second create returned before templates completed: %v", err)
	}
	requireStorageSpan(t, recorder.Ended(), "graphdb.storage.tenant.create.admission_wait")
	// Unrelated tenants do not share this create admission slot.
	if _, err := store.CreateTenant(ctx, "tenant-b", TenantCreateOptions{}); err != nil {
		t.Fatalf("unrelated create: %v", err)
	}
	cancel()
	if err := <-first; !errors.Is(err, context.Canceled) {
		t.Fatalf("first create cancellation: %v", err)
	}
	if len(store.tenantCreates) != 0 {
		t.Fatal("create admission state leaked")
	}
}

type tenantCreateReadHookStore struct {
	ObjectStore
	afterRead func(string) error
}

func (s *tenantCreateReadHookStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	data, meta, err := s.ObjectStore.GetWithMeta(ctx, key)
	if err == nil && s.afterRead != nil {
		if hookErr := s.afterRead(key); hookErr != nil {
			return nil, ObjectMeta{}, hookErr
		}
	}
	return data, meta, err
}
