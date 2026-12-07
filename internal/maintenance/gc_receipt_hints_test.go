package maintenance

import (
	"context"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestAutomaticGCReusesReceiptHintsAndReportsObservations(t *testing.T) {
	ctx := context.Background()
	files, err := storage.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := storage.NewTenantStore(files, "test")
	defer store.ShutdownTasks(ctx)
	request := storage.IngestRequest{Source: "agent", CollectorID: "collector", BatchID: "retained",
		Items: []storage.IngestItem{{ExternalID: "a", Entity: &graph.Entity{ID: "host:a", Kind: "host"}}}}
	if _, err := store.Ingest(ctx, "tenant-a", request); err != nil {
		t.Fatal(err)
	}
	var counts storage.GCObjectCounts
	enabled := true
	runner := &Runner{Store: store, IngestReceiptGCEnabled: &enabled, IngestReceiptMaxAge: storage.DefaultIngestReceiptMaxAge,
		Audit: func(event, tenant string, err error, fields map[string]any) {
			if event == "maintenance_gc_completed" {
				counts, _ = fields["objects_by_kind"].(storage.GCObjectCounts)
			}
		}}
	for pass, outcome := range []string{"receipt_hint_retained", "receipt_hint_hit"} {
		runner.forgetGC("tenant-a")
		counts = nil
		report, tenantReport := MaintenanceReport{}, TenantMaintenanceReport{TenantID: "tenant-a"}
		runner.maybeRunGC(ctx, "tenant-a", time.Now(), storage.DefaultTenantConfig().Maintenance, false, &report, &tenantReport)
		if len(report.Errors) != 0 || counts["ingest"][outcome] < 1 || counts["ingest"]["receipt_full_decode"] != 0 {
			t.Fatalf("pass %d did not exercise automatic receipt hints: errors=%v counts=%v", pass, report.Errors, counts)
		}
		if _, err := store.GetIngestBatch(ctx, "tenant-a", request.Source, request.CollectorID, request.BatchID); err != nil {
			t.Fatal(err)
		}
	}
}
