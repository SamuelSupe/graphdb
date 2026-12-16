package storage

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestCoordinatedRestoreIgnoresOnlyTaskArchives(t *testing.T) {
	ctx := t.Context()
	engine, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { engine.Close() })
	blobs := newStrictZeroCASS3Server(t, "graphdb-restore")
	store, coordinated := newCoordinatedTestStore(t, blobs, engine, "prod", "writer", 30*time.Second, 0)
	key := seedLocalRestoreBackup(t, store)
	restore := func(tenant string, dryRun bool) Task {
		t.Helper()
		task, err := store.StartTask(ctx, tenant, TaskTypeTenantRestore, map[string]any{
			"backup_key": key, "required_source_tenant": "source", "dry_run": dryRun,
		})
		if err != nil {
			t.Fatal(err)
		}
		return waitForTask(t, ctx, store, tenant, task.ID)
	}
	if dry := restore("target", true); dry.Result["target_exists"] == true {
		t.Fatal("dry-run detected its own task as existing tenant data")
	}
	if err := coordinated.archiver.Enqueue(ctx, store.tenantConfigKey("archived"), []byte("saved"), 1, false); err != nil {
		t.Fatal(err)
	}
	// Even if the archiver lagged behind the dry-run, its records are now visible.
	if err := coordinated.FlushArchive(ctx); err != nil {
		t.Fatal(err)
	}
	if dry := restore("archived", true); dry.Result["target_exists"] != true {
		t.Fatal("dry-run missed the only surviving tenant configuration archive")
	}
	restored := restore("target", false)
	assertTaskActionCompleted(t, restored, "verify_restore")
	if dry := restore("target", true); dry.Result["target_exists"] != true {
		t.Fatal("dry-run failed to detect the restored tenant")
	}
}

func TestRestoreEmptyTenantRebuildsVersionZeroCatalog(t *testing.T) {
	ctx := t.Context()
	objects := NewMemoryStore()
	store := NewTenantStore(objects, "test")
	defer store.ShutdownTasks(ctx)
	if _, err := store.CreateTenant(ctx, "source", TenantCreateOptions{Name: "Empty"}); err != nil {
		t.Fatal(err)
	}
	backup, err := store.StartTask(ctx, "source", TaskTypeTenantBackup, nil)
	if err != nil {
		t.Fatal(err)
	}
	backup = waitForTask(t, ctx, store, "source", backup.ID)
	restore, err := store.StartTask(ctx, "target", TaskTypeTenantRestore, map[string]any{
		"backup_key": backup.Result["backup_manifest_key"], "required_source_tenant": "source",
	})
	if err != nil {
		t.Fatal(err)
	}
	restore = waitForTask(t, ctx, store, "target", restore.ID)
	assertTaskActionCompleted(t, restore, "verify_restore")
	cold := NewTenantStore(objects, "test")
	health, err := cold.IndexHealth(ctx, "target")
	if err != nil || health.Status != "ready" || health.CatalogVersion != 0 {
		t.Fatalf("restored index health = %+v, err = %v", health, err)
	}
	manifest, err := store.Commit(ctx, "target", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:one", Kind: "host"}},
	}, CommitOptions{})
	if err != nil || manifest.Version != 1 {
		t.Fatalf("first commit version = %d, err = %v", manifest.Version, err)
	}
}

func TestRestoreRequiresExplicitSourceForCrossTenantBackup(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	defer store.ShutdownTasks(ctx)
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:secret", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	backup, err := store.StartTask(ctx, "tenant-a", TaskTypeTenantBackup, nil)
	if err != nil {
		t.Fatal(err)
	}
	backup = waitForTask(t, ctx, store, "tenant-a", backup.ID)
	for _, key := range []string{backup.ResultKey, backup.Result["backup_manifest_key"].(string)} {
		restore, err := store.StartTask(ctx, "tenant-b", TaskTypeTenantRestore, map[string]any{"backup_key": key, "dry_run": true})
		if err != nil {
			t.Fatal(err)
		}
		waitForTaskStatus(t, store, "tenant-b", restore.ID, TaskStatusFailed)
		restore, err = store.GetTask(ctx, "tenant-b", restore.ID)
		if err != nil {
			t.Fatal(err)
		}
		if restore.Status != TaskStatusFailed {
			t.Fatalf("implicit cross-tenant restore succeeded: %+v", restore)
		}
		restore, err = store.StartTask(ctx, "tenant-b", TaskTypeTenantRestore, map[string]any{"backup_key": key, "dry_run": true, "required_source_tenant": "tenant-a"})
		if err != nil {
			t.Fatal(err)
		}
		restore = waitForTask(t, ctx, store, "tenant-b", restore.ID)
		if restore.Status != TaskStatusSucceeded {
			t.Fatalf("explicit migration rejected: %+v", restore)
		}
	}
}

func TestLegacyBackupKeyMustMatchRecordTenant(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	ctx := context.Background()
	record := TenantBackupRecord{TenantID: "tenant-a", Version: 1, Snapshot: graph.Snapshot{Version: 1}}
	if err := store.putTaskResult(ctx, "tenant-b", "forged", taskResult(record)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.loadTenantBackupInput(ctx, store.taskResultKey("tenant-b", "forged")); err == nil {
		t.Fatal("legacy key/record tenant mismatch accepted")
	}
}

func TestTenantRestoreFailsWhenFinalIntegrityCheckCannotRun(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	store := NewTenantStore(base, "test")
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("seed source: %v", err)
	}
	backup, err := store.StartTask(
		ctx, "tenant-a", TaskTypeTenantBackup, nil,
	)
	if err != nil {
		t.Fatalf("start backup: %v", err)
	}
	backup = waitForTask(t, ctx, store, "tenant-a", backup.ID)
	backupKey, _ := backup.Result["backup_manifest_key"].(string)
	input, err := store.loadTenantBackupInput(ctx, backupKey)
	if err != nil {
		t.Fatalf("load backup input: %v", err)
	}
	restore, err := store.StartTask(
		ctx,
		"tenant-b",
		TaskTypeTenantRestore,
		map[string]any{"backup_key": backupKey, "required_source_tenant": "tenant-a"},
	)
	if err != nil {
		t.Fatalf("start restore: %v", err)
	}
	restore = waitForTask(t, ctx, store, "tenant-b", restore.ID)
	if restore.Status != TaskStatusSucceeded {
		t.Fatalf("initial restore = %#v", restore)
	}

	verifyStore := NewTenantStore(&failNthGetWithMetaStore{
		ObjectStore: base,
		key:         store.indexCatalogKey("tenant-b"),
		failAt:      2,
	}, "test")
	verifyStore.InstanceID = store.InstanceID
	task := Task{
		ID:       "restore-final-verification",
		TenantID: "tenant-b",
		Type:     TaskTypeTenantRestore,
		Status:   TaskStatusRunning,
		Params:   map[string]any{"backup_key": backupKey, "required_source_tenant": "tenant-a"},
		Checkpoint: map[string]any{
			"backup_key":       backupKey,
			"snapshot_written": true,
			"metadata_written": true,
			"indexes_rebuilt":  true,
		},
	}

	report, err := verifyStore.restoreTenantBackupInputTask(
		ctx, task, backupKey, input,
	)
	if err == nil || !strings.Contains(err.Error(), "restore integrity") {
		t.Fatalf("restore report=%#v err=%v, want integrity failure", report, err)
	}
	if report.RestoreIntegrity.Status != "error" {
		t.Fatalf("restore integrity = %#v, want error", report.RestoreIntegrity)
	}
	persisted, taskErr := verifyStore.GetTask(
		ctx, "tenant-b", task.ID,
	)
	if taskErr != nil ||
		taskActionStatus(persisted, "verify_restore") != "failed" {
		t.Fatalf("persisted task = %#v err=%v", persisted, taskErr)
	}
}

type failNthGetWithMetaStore struct {
	ObjectStore
	key    string
	failAt int
	mu     sync.Mutex
	gets   int
}

func (s *failNthGetWithMetaStore) GetWithMeta(
	ctx context.Context,
	key string,
) ([]byte, ObjectMeta, error) {
	if key == s.key {
		s.mu.Lock()
		s.gets++
		fail := s.gets == s.failAt
		s.mu.Unlock()
		if fail {
			return nil, ObjectMeta{}, errors.New(
				"injected final index catalog read failure",
			)
		}
	}
	return s.ObjectStore.GetWithMeta(ctx, key)
}
