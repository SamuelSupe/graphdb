package maintenance

import (
	"context"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestGCReceiptRetentionPolicyChangeRestartsScan(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	defer store.ShutdownTasks(ctx)
	now := time.Now().UTC()
	for _, batch := range []string{"old", "recent"} {
		at := now
		if batch == "old" {
			at = now.Add(-2 * time.Hour)
		}
		request := storage.IngestRequest{
			Source: "agent", CollectorID: "collector", BatchID: batch, IdempotencyKey: batch + "-idem",
			Items: []storage.IngestItem{{ExternalID: batch, Entity: &graph.Entity{ID: "host:" + batch, Kind: "host"}}},
		}
		if _, err := store.Ingest(storage.ReplicatedContext(ctx, batch, at), "tenant-a", request); err != nil {
			t.Fatal(err)
		}
	}
	var audit map[string]any
	runner := &Runner{Store: store, Audit: func(event, tenant string, err error, fields map[string]any) {
		if event == "maintenance_gc_completed" {
			audit = fields
		}
	}}
	config := storage.DefaultTenantConfig().Maintenance
	if _, ok := runner.claimGC("tenant-a", now, time.Hour, gcPolicy(config)); !ok {
		t.Fatal("initial GC was not admitted")
	}
	// The inherited 12h policy had already scanned past ingest/. Shortening
	// retention must discard that cursor and revalidate from the beginning.
	runner.markGC("tenant-a", now, storage.GCCheckpoint{Paused: true, NextCursor: "test/tenants/tenant-a/tasks/z"})
	seconds := int64(3600)
	config.IngestReceiptMaxAgeSeconds = &seconds
	report, tenantReport := MaintenanceReport{}, TenantMaintenanceReport{TenantID: "tenant-a"}
	runner.maybeRunGC(ctx, "tenant-a", now, config, false, &report, &tenantReport)
	if len(report.Errors) != 0 || audit["deleted_ingest_receipts"] != 2 || audit["ingest_receipt_max_age_seconds"] != seconds {
		t.Fatalf("scheduled receipt cleanup: report=%+v audit=%+v", report, audit)
	}
	if _, err := store.GetIngestBatch(ctx, "tenant-a", "agent", "collector", "old"); err != storage.ErrNotFound {
		t.Fatalf("expired receipt: %v", err)
	}
	if _, err := store.GetIngestBatch(ctx, "tenant-a", "agent", "collector", "recent"); err != nil {
		t.Fatalf("recent receipt: %v", err)
	}
}
