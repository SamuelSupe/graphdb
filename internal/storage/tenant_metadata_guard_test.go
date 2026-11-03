package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestFirstWriteCreatesManagementMetadata(t *testing.T) {
	for _, backend := range []string{"memory", "local"} {
		for _, operation := range []string{"init", "commit", "ingest"} {
			t.Run(backend+"/"+operation, func(t *testing.T) {
				ctx := context.Background()
				s := newMigrationMetadataTarget(t, backend)
				var err error
				switch operation {
				case "init":
					_, err = s.InitTenant(ctx, "tenant-a")
				case "commit":
					_, err = s.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}, CommitOptions{})
				case "ingest":
					_, err = s.Ingest(ctx, "tenant-a", metadataGuardRequest())
				}
				if err != nil {
					t.Fatal(err)
				}
				cold := NewTenantStore(s.Objects, s.Prefix)
				info, err := cold.GetTenantInfo(ctx, "tenant-a")
				if err != nil || !info.Exists || info.Status != TenantStatusActive || info.CreatedAt.IsZero() {
					t.Fatalf("info=%+v err=%v", info, err)
				}
				if _, err := s.Objects.Get(ctx, s.tenantMetadataKey("tenant-a")); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func metadataGuardRequest() IngestRequest {
	return IngestRequest{Source: "audit", CollectorID: "collector", BatchID: "batch", Items: []IngestItem{{Entity: &graph.Entity{ID: "host:ingest", Kind: "host"}}}}
}

func TestPublishedTenantMissingMetadataRejectsWrites(t *testing.T) {
	for _, backend := range []string{"memory", "local"} {
		t.Run(backend, func(t *testing.T) {
			ctx := context.Background()
			s := newMigrationMetadataTarget(t, backend)
			if _, err := s.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:original", Kind: "host"}}}, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			// Exercise the interval before any background repair completes. A
			// valid backup is now recoverable and is not missing management state.
			s.ShutdownTasks(ctx)
			removeTenantMetadataFixture(t, s, "tenant-a")
			checks := map[string]func() error{
				"commit": func() error {
					_, err := s.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:forbidden", Kind: "host"}}}, CommitOptions{})
					return err
				},
				"ingest": func() error { _, err := s.Ingest(ctx, "tenant-a", metadataGuardRequest()); return err },
				"batch": func() error {
					_, err := s.IngestDurableBatch(ctx, "tenant-a", []IngestBatchEntry{{Request: metadataGuardRequest()}})
					return err
				},
				"config": func() error { _, err := s.PutTenantConfig(ctx, "tenant-a", TenantConfig{}); return err },
			}
			for name, check := range checks {
				if err := check(); !errors.Is(err, ErrTenantMetadataMissing) {
					t.Fatalf("%s: %v", name, err)
				}
			}
			if _, err := s.Objects.Get(ctx, s.tenantMetadataKey("tenant-a")); !errors.Is(err, ErrNotFound) {
				t.Fatalf("silently repaired: %v", err)
			}
			infos, err := s.ListManagedTenantInfos(ctx)
			if err != nil || len(infos) != 1 || infos[0].Exists {
				t.Fatalf("list falsely reports metadata exists: %+v %v", infos, err)
			}
			if _, err := s.SetTenantStatus(ctx, "tenant-a", TenantStatusActive); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:after-repair", Kind: "host"}}}, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

type failActiveMetadataStore struct {
	ObjectStore
	key string
}

func (s *failActiveMetadataStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	if key == s.key {
		m, err := decodeParquetTenantMetadata(ctx, data)
		if err != nil {
			return ObjectMeta{}, err
		}
		if m.Status == TenantStatusActive {
			return ObjectMeta{}, errors.New("injected completion failure")
		}
	}
	return s.ObjectStore.PutConditional(ctx, key, data, condition)
}

func TestCreateCompletionFailureRemainsBlockedAndRetryable(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	s := NewTenantStore(base, "test")
	s.Objects = &failActiveMetadataStore{ObjectStore: base, key: s.tenantMetadataKey("tenant-a")}
	options := TenantCreateOptions{Name: "retry name"}
	if _, err := s.CreateTenant(ctx, "tenant-a", options); err == nil {
		t.Fatal("expected completion failure")
	}
	cold := NewTenantStore(base, "test")
	cold.InstanceID = s.InstanceID
	info, err := cold.GetTenantInfo(ctx, "tenant-a")
	if err != nil || !info.Exists || info.Status != TenantStatusInitializing {
		t.Fatalf("info=%+v err=%v", info, err)
	}
	if err := cold.EnsureTenantWritable(ctx, "tenant-a"); !errors.Is(err, ErrTenantInitializing) {
		t.Fatal(err)
	}
	if _, err := cold.SetTenantStatus(ctx, "tenant-a", TenantStatusActive); !errors.Is(err, ErrTenantInitializing) {
		t.Fatalf("enable bypassed failed initialization: %v", err)
	}
	if _, err := cold.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); !errors.Is(err, ErrTenantInitializing) {
		t.Fatalf("different create input bypassed unfinished templates: %v", err)
	}
	if _, err := cold.CreateTenant(ctx, "tenant-a", options); err != nil {
		t.Fatal(err)
	}
	if err := cold.EnsureTenantWritable(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	completed, err := cold.GetTenantInfo(ctx, "tenant-a")
	if err != nil || completed.InitializationOperation != "" || completed.InitializationHash != "" {
		t.Fatalf("pending marker survived completion: %+v %v", completed, err)
	}
}

func TestIncompleteTenantCannotBeExportedOrRepairedAsActive(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	s := NewTenantStore(base, "test")
	s.Objects = &failActiveMetadataStore{ObjectStore: base, key: s.tenantMetadataKey("tenant-a")}
	if _, err := s.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err == nil {
		t.Fatal("expected completion failure")
	}
	s.Objects = base
	if _, err := s.CloneTenant(ctx, "tenant-a", TenantCloneOptions{TargetTenantID: "clone"}); !errors.Is(err, ErrTenantInitializing) {
		t.Fatalf("cloned incomplete source: %v", err)
	}
	if _, err := s.RepairTenant(ctx, "tenant-a", RepairOptions{Apply: true}); !errors.Is(err, ErrTenantInitializing) {
		t.Fatalf("generic repair bypassed incomplete initialization: %v", err)
	}
	if err := s.validateTenantMigrationMetadata(ctx, "tenant-a"); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("migration accepted incomplete source: %v", err)
	}
	if _, _, err := prepareTenantRestoreContext(TenantBackupRecord{Metadata: TenantMetadata{Status: TenantStatusInitializing}}, "restored"); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("restore accepted incomplete backup: %v", err)
	}
}

type competingMetadataStore struct {
	ObjectStore
	key string
	won bool
}

func (s *competingMetadataStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	if key == s.key && !s.won {
		s.won = true
		metadata, err := decodeParquetTenantMetadata(ctx, data)
		if err != nil {
			return ObjectMeta{}, err
		}
		metadata.Status = TenantStatusDisabled
		competing, err := marshalParquetTenantMetadata(ctx, metadata)
		if err != nil {
			return ObjectMeta{}, err
		}
		if _, err := s.ObjectStore.PutConditional(ctx, key, competing, condition); err != nil {
			return ObjectMeta{}, err
		}
	}
	return s.ObjectStore.PutConditional(ctx, key, data, condition)
}

func TestAutoInitializationDoesNotOverwriteCompetingMetadata(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	s := NewTenantStore(base, "test")
	s.Objects = &competingMetadataStore{ObjectStore: base, key: s.tenantMetadataKey("tenant-a")}
	if _, err := s.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}, CommitOptions{}); !errors.Is(err, ErrTenantDisabled) {
		t.Fatalf("competing disable ignored: %v", err)
	}
	metadata, exists, _, err := s.getTenantMetadataWithMetaFresh(ctx, "tenant-a")
	if err != nil || !exists || metadata.Status != TenantStatusDisabled {
		t.Fatalf("competing record overwritten: %+v %v %v", metadata, exists, err)
	}
	if _, err := base.Get(ctx, s.manifestKey("tenant-a")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("graph published despite competing disable: %v", err)
	}
}

func TestFailedObjectMigrationRetainsBlockedMetadata(t *testing.T) {
	ctx := context.Background()
	source := NewTenantStore(NewMemoryStore(), "source")
	if _, err := source.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:source", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	target := newMigrationMetadataTarget(t, "memory")
	seedMigrationMetadataTarget(t, target, TenantStatusActive)
	base := target.Objects
	target.Objects = &failPutStore{ObjectStore: base, contains: target.manifestKey("tenant-a")}
	if _, err := CopyTenantObjects(ctx, source, "tenant-a", target, "tenant-a", TenantMigrationOptions{Overwrite: true}); err == nil {
		t.Fatal("expected copy failure")
	}
	cold := NewTenantStore(base, target.Prefix)
	cold.InstanceID = target.InstanceID
	metadata, exists, _, err := cold.getTenantMetadataWithMeta(ctx, "tenant-a")
	if err != nil || !exists || metadata.Status != TenantStatusInitializing {
		t.Fatalf("metadata=%+v exists=%v err=%v", metadata, exists, err)
	}
	if err := cold.EnsureTenantWritable(ctx, "tenant-a"); !errors.Is(err, ErrTenantInitializing) {
		t.Fatal(err)
	}
	if _, err := cold.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); !errors.Is(err, ErrTenantInitializing) {
		t.Fatalf("create activated partial migration: %v", err)
	}
	target.Objects = base
	if _, err := CopyTenantObjects(ctx, source, "tenant-a", target, "tenant-a", TenantMigrationOptions{Overwrite: true}); err != nil {
		t.Fatal(err)
	}
	assertMigrationMetadataStatus(t, target, TenantStatusActive)
}

func TestAutoInitializationFailureDoesNotPublishGraph(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	s := NewTenantStore(base, "test")
	s.Objects = &failActiveMetadataStore{ObjectStore: base, key: s.tenantMetadataKey("tenant-a")}
	if _, err := s.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}, CommitOptions{}); err == nil {
		t.Fatal("expected management metadata failure")
	}
	if _, err := base.Get(ctx, s.manifestKey("tenant-a")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("published graph despite metadata failure: %v", err)
	}
}

func TestMissingMetadataRejectedBeforeWALAcceptance(t *testing.T) {
	ctx := context.Background()
	s := NewTenantStore(NewMemoryStore(), "test")
	if _, err := s.InitTenant(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	if err := s.Objects.Delete(ctx, s.tenantMetadataKey("tenant-a")); err != nil {
		t.Fatal(err)
	}
	s.invalidateTenantState("tenant-a")
	config := DefaultIngestServiceConfig(t.TempDir())
	config.FlushInterval = time.Hour
	service, err := OpenIngestService(s, config)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, service)
	if _, err := service.Accept(ctx, "tenant-a", metadataGuardRequest()); !errors.Is(err, ErrTenantMetadataMissing) {
		t.Fatalf("WAL accepted write without management metadata: %v", err)
	}
}

func TestFailedObjectRestoreRetainsBlockedMetadata(t *testing.T) {
	for _, phase := range []string{"manifest", "purge"} {
		t.Run(phase, func(t *testing.T) {
			ctx := context.Background()
			base := NewMemoryStore()
			s := NewTenantStore(base, "test")
			defer s.ShutdownTasks(ctx)
			for _, tenant := range []string{"source", "target"} {
				if _, err := s.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:" + tenant, Kind: "host"}}}, CommitOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			backup, err := s.StartTask(ctx, "source", TaskTypeTenantBackup, nil)
			if err != nil {
				t.Fatal(err)
			}
			backup = waitForTask(t, ctx, s, "source", backup.ID)
			if backup.Status != TaskStatusSucceeded {
				t.Fatalf("backup failed: %+v", backup)
			}
			if phase == "manifest" {
				s.Objects = &failPutStore{ObjectStore: base, contains: s.manifestKey("target")}
			} else {
				s.Objects = &failOnceTargetDeleteStore{ObjectStore: base, prefix: s.tenantObjectPrefix("target")}
			}
			params := map[string]any{"backup_key": backup.ResultKey, "required_source_tenant": "source", "overwrite": true}
			restore, err := s.StartTask(ctx, "target", TaskTypeTenantRestore, params)
			if err != nil {
				t.Fatal(err)
			}
			restore = waitForTaskAcrossPurge(t, ctx, s, "target", restore.ID)
			if restore.Status != TaskStatusFailed {
				t.Fatalf("expected restore failure: %+v", restore)
			}
			metadata, exists, _, err := s.getTenantMetadataWithMetaFresh(ctx, "target")
			if err != nil || !exists || metadata.Status != TenantStatusInitializing || metadata.InitializationOperation != "restore" {
				t.Fatalf("lost restore metadata: %+v exists=%v err=%v", metadata, exists, err)
			}
			if _, err := s.CreateTenant(ctx, "target", TenantCreateOptions{}); !errors.Is(err, ErrTenantInitializing) && !errors.Is(err, ErrTenantDeleted) {
				t.Fatalf("create activated partial restore: %v", err)
			}
			s.Objects = base
			restore, err = s.StartTask(ctx, "target", TaskTypeTenantRestore, params)
			if err != nil {
				t.Fatal(err)
			}
			restore = waitForTaskAcrossPurge(t, ctx, s, "target", restore.ID)
			if restore.Status != TaskStatusSucceeded {
				t.Fatalf("restore retry failed: %+v", restore)
			}
			metadata, exists, _, err = s.getTenantMetadataWithMetaFresh(ctx, "target")
			if err != nil || !exists || metadata.Status != TenantStatusActive || metadata.InitializationOperation != "" {
				t.Fatalf("restore did not complete: %+v exists=%v err=%v", metadata, exists, err)
			}
		})
	}
}

func TestDirectoryPublicationRejectsMissingManagementMetadata(t *testing.T) {
	ctx := context.Background()
	s := newMigrationMetadataTarget(t, "local")
	if _, err := s.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	files := s.localFileStore()
	before := migrationMetadataObjects(t, s.Objects)
	dir, err := files.newRestoreDirectory()
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	targetKey := filepath.ToSlash(filepath.Join(s.Prefix, "tenants", "tenant-a"))
	if err := os.MkdirAll(filepath.Join(dir, "build", filepath.FromSlash(targetKey)), 0700); err != nil {
		t.Fatal(err)
	}
	if err := files.publishTenantDirectory(ctx, dir, targetKey); !errors.Is(err, ErrTenantMetadataMissing) {
		t.Fatal(err)
	}
	after := migrationMetadataObjects(t, s.Objects)
	for key, want := range before {
		if after[key] != want {
			t.Fatalf("rejected publication changed %s", key)
		}
	}
}
