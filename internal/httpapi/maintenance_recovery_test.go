package httpapi

import (
	"context"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestMaintenancePriorityRecoversWithoutPeriodicTick(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	for _, id := range []string{"host:a", "host:b"} {
		if _, err := store.Commit(ctx, "a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: id, Kind: "host"}}}, storage.CommitOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	disabled := false
	if _, err := store.PutTenantConfig(ctx, "a", storage.TenantConfig{Indexes: storage.TenantIndexConfig{AutoRebuild: &disabled, RebuildOnStale: &disabled}}); err != nil {
		t.Fatal(err)
	}
	store.Backpressure = storage.NewWritePressure(storage.BackpressureConfig{MaxCommitTail: 2})
	config := storage.DefaultIngestServiceConfig(t.TempDir())
	config.WAL.FsyncInterval = time.Millisecond
	config.FlushMaxRequests = 1
	config.RetryInterval = time.Minute // A successful compact must wake this retry.
	service, err := storage.OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: store, Mode: "all", IngestService: service}
	server.StartMaintenanceLoop(ctx, time.Hour)
	defer func() {
		cancel()
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := server.WaitForMaintenance(cleanup); err != nil {
			t.Error(err)
		}
		if err := service.Close(cleanup); err != nil {
			t.Error(err)
		}
	}()
	accepted, err := service.Accept(ctx, "a", storage.IngestRequest{Source: "agent", CollectorID: "c", BatchID: "pending",
		Items: []storage.IngestItem{{Entity: &graph.Entity{ID: "host:c", Kind: "host"}}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Wait(ctx, accepted); err != nil {
		t.Fatalf("priority recovery did not drain WAL: %v", err)
	}
	manifest, err := store.CurrentManifest(ctx, "a")
	if err != nil || manifest.Version != 3 || manifest.SnapshotVersion != 2 {
		t.Fatalf("manifest=%#v err=%v", manifest, err)
	}
}

type activeMaintenanceIngest struct{ IngestService }

func (activeMaintenanceIngest) HasRecentTenantActivity(string, time.Time) bool { return true }
func (activeMaintenanceIngest) CommitTailRecoveryReason(string) (storage.BackpressureReason, bool) {
	return storage.BackpressureReason{}, false
}

func TestMaintenanceRepairsActiveTenantIndexWithOneOutstandingTask(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	for _, tenant := range []string{"a", "b"} {
		if _, err := store.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}, storage.CommitOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	// Exercise both missing (a) and stale (b) catalogs under active ingestion.
	if _, err := store.RebuildIndexes(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(ctx, "b", graph.Mutations{UpsertCITypes: []graph.CIType{{Name: "extra"}}}, storage.CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	// Keep the first rebuild queued to prove repeated scans cannot install
	// write barriers on every tenant at once.
	release, err := store.TryAcquireMaintenance("a")
	if err != nil {
		t.Fatal(err)
	}
	released := false
	defer func() {
		if !released {
			release()
		}
		_ = store.ShutdownTasks(ctx)
	}()
	server := &Server{Store: store, Mode: "all", IngestService: activeMaintenanceIngest{}}
	report := server.runMaintenanceOnce(ctx, time.Now())
	if report.IndexRebuilds != 1 || len(report.Errors) != 0 || report.Tenants[0].IndexTaskID == "" {
		t.Fatalf("report=%#v", report)
	}
	second := server.runMaintenanceOnce(ctx, time.Now())
	if second.IndexRebuilds != 0 || len(second.Errors) != 0 {
		t.Fatalf("duplicate automatic tasks: %#v", second)
	}
	release()
	released = true
	waitForIndexTask(t, ctx, store, "a", report.Tenants[0].IndexTaskID)
	health, err := store.IndexHealthWithOptions(ctx, "a", storage.IndexHealthOptions{})
	if err != nil || health.Status != "ready" {
		t.Fatalf("health=%#v err=%v", health, err)
	}
	third := server.runMaintenanceOnce(ctx, time.Now())
	if third.IndexRebuilds != 1 || len(third.Errors) != 0 || third.Tenants[1].IndexTaskID == "" {
		t.Fatalf("next tenant was starved: %#v", third)
	}
	waitForIndexTask(t, ctx, store, "b", third.Tenants[1].IndexTaskID)
}

func TestAutomaticIndexRetryCooldownAndDisabledConfig(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}, storage.CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: store, Mode: "all"}
	state := server.maintenanceRuntime()
	state.deferIndexRetry("a", time.Now(), time.Minute)
	report := server.runMaintenanceOnce(ctx, time.Now())
	if report.IndexRebuilds != 0 {
		t.Fatal("cooldown ignored")
	}
	delete(state.indexRetryAt, "a")
	disabled := false
	if _, err := store.PutTenantConfig(ctx, "a", storage.TenantConfig{Indexes: storage.TenantIndexConfig{AutoRebuild: &disabled, RebuildOnStale: &disabled}}); err != nil {
		t.Fatal(err)
	}
	report = server.runMaintenanceOnce(ctx, time.Now())
	if report.IndexRebuilds != 0 {
		t.Fatal("disabled automatic repair started a task")
	}
}
