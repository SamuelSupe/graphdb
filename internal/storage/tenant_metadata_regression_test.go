package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

// A delayed status reader must not overwrite a completed lifecycle mutation.
func TestTenantMetadataCacheDoesNotUndoDisable(t *testing.T) {
	for _, backend := range []string{"memory", "local"} {
		t.Run(backend, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			var objects ObjectStore = NewMemoryStore()
			if backend == "local" {
				files, err := OpenFileStore(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				defer files.Close()
				objects = files
			}
			store := NewTenantStore(objects, "test")
			if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
				t.Fatal(err)
			}
			blocking := newBlockFirstMetadataReadStore(objects, store.tenantMetadataKey("tenant-a"))
			store.Objects = blocking
			store.deleteCachedTenantMetadata("tenant-a")
			done := make(chan error, 1)
			go func() { _, err := store.TenantStatus(ctx, "tenant-a"); done <- err }()
			select {
			case <-blocking.entered:
			case <-ctx.Done():
				t.Fatal("status read did not reach metadata")
			}
			info, err := store.SetTenantStatus(ctx, "tenant-a", TenantStatusDisabled)
			close(blocking.release)
			if err != nil {
				t.Fatalf("disable: %v", err)
			}
			if info.Status != TenantStatusDisabled {
				t.Fatalf("disable returned %q", info.Status)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			disk, configured, _, err := store.getTenantMetadataWithMetaFresh(ctx, "tenant-a")
			if err != nil || !configured || disk.Status != TenantStatusDisabled {
				t.Fatalf("stored metadata=%+v configured=%v err=%v", disk, configured, err)
			}
			status, err := store.TenantStatus(ctx, "tenant-a")
			if err != nil || status != TenantStatusDisabled {
				t.Errorf("completed disable was overwritten in cache: stored=%q API status=%q err=%v", disk.Status, status, err)
			}
			_, err = store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:after-disable", Kind: "host"}}}, CommitOptions{})
			if !errors.Is(err, ErrTenantDisabled) {
				t.Errorf("write after completed disable: err=%v, want ErrTenantDisabled", err)
			}
		})
	}
}

// Metadata is the completion marker on the individual-object publication path.
func TestCreateTenantRetryCompletesTemplates(t *testing.T) {
	for _, state := range []string{"new", "deleted"} {
		for _, failedObject := range []string{"config", "source_policy", "metadata"} {
			t.Run(state+"/"+failedObject, func(t *testing.T) {
				ctx := context.Background()
				base := NewMemoryStore()
				store := NewTenantStore(base, "test")
				if state == "deleted" {
					if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
						t.Fatal(err)
					}
					if _, err := store.SetTenantStatus(ctx, "tenant-a", TenantStatusDeleted); err != nil {
						t.Fatal(err)
					}
				}
				keys := map[string]string{"config": store.tenantConfigKey("tenant-a"), "source_policy": store.sourcePolicyKey("tenant-a"), "metadata": store.tenantMetadataKey("tenant-a")}
				store.Objects = &failPutStore{ObjectStore: base, contains: keys[failedObject]}
				limit := 1
				options := TenantCreateOptions{Name: "with quota", Config: &TenantConfig{Quota: TenantQuotaConfig{MaxEntitiesPerTenant: &limit}}, SourcePolicy: &graph.SourcePolicy{DefaultPriority: 17}}
				if _, err := store.CreateTenant(ctx, "tenant-a", options); err == nil {
					t.Fatal("expected injected create failure")
				}
				metadata, configured, _, err := store.getTenantMetadataWithMetaFresh(ctx, "tenant-a")
				if err != nil {
					t.Fatal(err)
				}
				if failedObject == "metadata" {
					if state == "new" && configured || state == "deleted" && (!configured || metadata.Status != TenantStatusDeleted) {
						t.Fatalf("failed initial metadata write changed lifecycle: %+v", metadata)
					}
				} else if !configured || metadata.Status != TenantStatusInitializing {
					t.Fatalf("failed create must remain initializing: %+v", metadata)
				}

				// Retry with fresh caches, as after a process restart, retaining writer identity.
				retry := NewTenantStore(base, "test")
				retry.InstanceID = store.InstanceID
				retry.Backpressure = NewWritePressure(BackpressureConfig{})
				info, err := retry.CreateTenant(ctx, "tenant-a", options)
				if err != nil || !info.Exists || info.Status != TenantStatusActive {
					t.Fatalf("retry: info=%+v err=%v", info, err)
				}
				config, configured, err := retry.GetTenantConfig(ctx, "tenant-a")
				if err != nil || !configured || config.Quota.MaxEntitiesPerTenant == nil || *config.Quota.MaxEntitiesPerTenant != limit {
					t.Fatalf("retry lost quota: configured=%v config=%+v err=%v", configured, config, err)
				}
				policy, configured, err := retry.GetSourcePolicy(ctx, "tenant-a")
				if err != nil || !configured || policy.DefaultPriority != 17 {
					t.Fatalf("retry lost policy: configured=%v policy=%+v err=%v", configured, policy, err)
				}
				_, err = retry.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}, {ID: "host:b", Kind: "host"}}}, CommitOptions{})
				if !errors.Is(err, ErrBackpressure) {
					t.Fatalf("write ignored restored quota: %v", err)
				}
			})
		}
	}
}

func TestTenantMetadataInvalidationRejectsInflightMissingRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	base := NewMemoryStore()
	store := NewTenantStore(base, "test")
	blocking := newBlockFirstMetadataReadStore(base, store.tenantMetadataKey("tenant-a"))
	store.Objects = blocking
	done := make(chan string, 1)
	go func() { status, _ := store.TenantStatus(ctx, "tenant-a"); done <- status }()
	select {
	case <-blocking.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	putTenantMetadataFixture(t, ctx, base, store.tenantMetadataKey("tenant-a"), TenantMetadata{TenantID: "tenant-a", Status: TenantStatusDisabled})
	store.invalidateTenantObjectCaches("tenant-a")
	close(blocking.release)
	if status := <-done; status != TenantStatusDisabled {
		t.Fatalf("in-flight missing read survived invalidation: %q", status)
	}
}
