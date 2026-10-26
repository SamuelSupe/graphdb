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
		if err := store.ShutdownTasks(cleanup); err != nil {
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
