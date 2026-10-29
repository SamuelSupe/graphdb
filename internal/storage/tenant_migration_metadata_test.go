package storage

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestCopyTenantObjectsRejectsMissingManagementMetadata(t *testing.T) {
	for _, backend := range []string{"memory", "local"} {
		for _, status := range []string{"empty", TenantStatusActive, TenantStatusDisabled, TenantStatusDeleted} {
			t.Run(backend+"/"+status, func(t *testing.T) {
				ctx := context.Background()
				source := NewTenantStore(NewMemoryStore(), "source")
				if _, err := source.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:source", Kind: "host"}}}, CommitOptions{}); err != nil {
					t.Fatal(err)
				}
				if err := source.Objects.Delete(ctx, source.tenantMetadataKey("tenant-a")); err != nil {
					t.Fatal(err)
				}
				source.deleteCachedTenantMetadata("tenant-a")
				logger := &tenantMetadataTestLogger{}
				source.TaskLogger = logger
				target := newMigrationMetadataTarget(t, backend)
				if status != "empty" {
					seedMigrationMetadataTarget(t, target, status)
				}
				before := migrationMetadataObjects(t, target.Objects)
				_, err := CopyTenantObjects(ctx, source, "tenant-a", target, "tenant-a", TenantMigrationOptions{Overwrite: true})
				if !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), "missing management metadata") {
					t.Fatalf("missing metadata was not rejected: %v", err)
				}
				if after := migrationMetadataObjects(t, target.Objects); !reflect.DeepEqual(before, after) {
					t.Fatal("rejected migration changed target objects, controls or registry")
				}
				if status != "empty" {
					assertMigrationMetadataStatus(t, target, status)
				}
				found := false
				for _, entry := range logger.records {
					if entry["event"] == "tenant_migration_rejected" && entry["reason"] == "metadata_missing" && entry["tenant"] == "tenant-a" {
						found = true
					}
				}
				if !found {
					t.Fatal("missing migration rejection diagnostic")
				}
			})
		}
	}
}

func TestCopyTenantObjectsRejectsMissingStagedMetadata(t *testing.T) {
	for _, backend := range []string{"memory", "local"} {
		t.Run(backend, func(t *testing.T) {
			ctx := context.Background()
			objects := NewMemoryStore()
			source := NewTenantStore(objects, "source")
			if _, err := source.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := source.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:source", Kind: "host"}}}, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			// The initial metadata read succeeds, but the copy omits the object.
			// Validation must inspect the staged tenant, not reuse the source check.
			source.Objects = &omitMigrationMetadataStore{ObjectStore: objects, key: source.tenantMetadataKey("tenant-a")}
			target := newMigrationMetadataTarget(t, backend)
			seedMigrationMetadataTarget(t, target, TenantStatusDisabled)
			before := migrationMetadataObjects(t, target.Objects)
			_, err := CopyTenantObjects(ctx, source, "tenant-a", target, "tenant-a", TenantMigrationOptions{Overwrite: true})
			if !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("incomplete staged tenant was published: %v", err)
			}
			if after := migrationMetadataObjects(t, target.Objects); !reflect.DeepEqual(before, after) {
				t.Fatal("staged validation failure replaced the target")
			}
			assertMigrationMetadataStatus(t, target, TenantStatusDisabled)
		})
	}
}

func TestCopyTenantObjectsPreservesSourceLifecycleStatus(t *testing.T) {
	for _, backend := range []string{"memory", "local"} {
		for _, status := range []string{TenantStatusActive, TenantStatusDisabled, TenantStatusDeleted} {
			t.Run(backend+"/"+status, func(t *testing.T) {
				ctx := context.Background()
				source := NewTenantStore(NewMemoryStore(), "source")
				seedMigrationMetadataTarget(t, source, status)
				target := newMigrationMetadataTarget(t, backend)
				if _, err := CopyTenantObjects(ctx, source, "tenant-a", target, "tenant-a", TenantMigrationOptions{}); err != nil {
					t.Fatal(err)
				}
				assertMigrationMetadataStatus(t, target, status)
				if want, got := migrationMetadataBytes(t, source), migrationMetadataBytes(t, target); string(want) != string(got) {
					t.Fatal("migration rewrote source management metadata")
				}
			})
		}
	}
}

func newMigrationMetadataTarget(t *testing.T, backend string) *TenantStore {
	t.Helper()
	var objects ObjectStore = NewMemoryStore()
	if backend == "local" {
		files, err := OpenFileStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = files.Close() })
		objects = files
	}
	return NewTenantStore(objects, "target")
}

func seedMigrationMetadataTarget(t *testing.T, store *TenantStore, status string) {
	t.Helper()
	ctx := context.Background()
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{Name: "managed", Labels: map[string]string{"team": "original"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:target", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.SetTenantStatus(ctx, "tenant-a", status); err != nil {
		t.Fatal(err)
	}
}

func assertMigrationMetadataStatus(t *testing.T, store *TenantStore, status string) {
	t.Helper()
	// A cold reader must observe the persisted status, not a pre-migration cache.
	cold := NewTenantStore(store.Objects, store.Prefix)
	cold.InstanceID = store.InstanceID
	ctx := context.Background()
	if got, err := cold.TenantStatus(ctx, "tenant-a"); err != nil || got != status {
		t.Fatalf("status = %q, want %q: %v", got, status, err)
	}
	_, err := cold.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:after", Kind: "host"}}}, CommitOptions{})
	switch status {
	case TenantStatusDisabled:
		if !errors.Is(err, ErrTenantDisabled) {
			t.Fatalf("disabled tenant accepted a write: %v", err)
		}
	case TenantStatusDeleted:
		if !errors.Is(err, ErrTenantDeleted) {
			t.Fatalf("deleted tenant accepted a write: %v", err)
		}
	default:
		if err != nil {
			t.Fatalf("active tenant rejected a write: %v", err)
		}
	}
}

func migrationMetadataObjects(t *testing.T, objects ObjectStore) map[string]string {
	t.Helper()
	ctx := context.Background()
	listed, err := objects.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	result := make(map[string]string, len(listed))
	for _, object := range listed {
		data, err := objects.Get(ctx, object.Key)
		if err != nil {
			t.Fatal(err)
		}
		result[object.Key] = string(data)
	}
	return result
}

func migrationMetadataBytes(t *testing.T, store *TenantStore) []byte {
	t.Helper()
	data, err := store.Objects.Get(context.Background(), store.tenantMetadataKey("tenant-a"))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

type omitMigrationMetadataStore struct {
	ObjectStore
	key string
}

func (s *omitMigrationMetadataStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	objects, err := s.ObjectStore.List(ctx, prefix)
	filtered := objects[:0]
	for _, object := range objects {
		if object.Key != s.key {
			filtered = append(filtered, object)
		}
	}
	return filtered, err
}
