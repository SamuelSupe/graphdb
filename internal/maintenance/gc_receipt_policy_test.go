package maintenance

import (
	"context"
	"errors"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestGlobalReceiptGCDefaultAndTenantOverrides(t *testing.T) {
	no, yes := false, true
	zero, sixHours, twoDays := int64(0), int64(21600), int64(172800)
	for _, tc := range []struct {
		name    string
		enabled *bool
		global  time.Duration
		tenant  *int64
		deleted int
		seconds int64
	}{
		{"default-12h", nil, 0, nil, 2, 43200},
		{"global-disabled", &no, 0, &sixHours, 0, 0},
		{"custom-global", &yes, 72 * time.Hour, nil, 0, 259200},
		{"tenant-disabled", nil, 0, &zero, 0, 0},
		{"tenant-shorter", nil, 0, &sixHours, 4, 21600},
		{"tenant-longer", nil, 12 * time.Hour, &twoDays, 0, 172800},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
			defer store.ShutdownTasks(ctx)
			now := time.Now().UTC()
			for _, batch := range []struct {
				name string
				age  time.Duration
			}{{"old", 13 * time.Hour}, {"retained", 11 * time.Hour}} {
				_, err := store.Ingest(storage.ReplicatedContext(ctx, batch.name, now.Add(-batch.age)), "tenant-a", storage.IngestRequest{
					Source: "agent", CollectorID: "collector", BatchID: batch.name, IdempotencyKey: batch.name + "-idem",
					Items: []storage.IngestItem{{ExternalID: batch.name, Entity: &graph.Entity{ID: "host:" + batch.name, Kind: "host"}}},
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			config := storage.DefaultTenantConfig().Maintenance
			config.IngestReceiptMaxAgeSeconds = tc.tenant
			if tc.tenant != nil {
				if _, err := store.PutTenantConfig(ctx, "tenant-a", storage.TenantConfig{Maintenance: config}); err != nil {
					t.Fatal(err)
				}
			}
			var fields map[string]any
			runner := &Runner{Store: store, IngestReceiptGCEnabled: tc.enabled, IngestReceiptMaxAge: tc.global, Audit: func(event, tenant string, err error, f map[string]any) {
				if event == "maintenance_gc_completed" {
					fields = f
				}
			}}
			report, tenantReport := MaintenanceReport{}, TenantMaintenanceReport{TenantID: "tenant-a"}
			runner.maybeRunGC(ctx, "tenant-a", now, config, false, &report, &tenantReport)
			if len(report.Errors) != 0 || fields["deleted_ingest_receipts"] != tc.deleted || fields["ingest_receipt_max_age_seconds"] != tc.seconds {
				t.Fatalf("global receipt cleanup: %+v fields=%+v", report, fields)
			}
			for _, batch := range []string{"old", "retained"} {
				_, err := store.GetIngestBatch(ctx, "tenant-a", "agent", "collector", batch)
				deleted := tc.deleted == 4 || tc.deleted == 2 && batch == "old"
				if deleted && !errors.Is(err, storage.ErrNotFound) || !deleted && err != nil {
					t.Fatalf("batch=%s deleted=%t err=%v", batch, deleted, err)
				}
			}
			if tc.tenant == nil {
				saved, _, err := store.GetTenantConfig(ctx, "tenant-a")
				if err != nil || saved.Maintenance.IngestReceiptMaxAgeSeconds != nil {
					t.Fatalf("inherited policy was persisted: %+v %v", saved, err)
				}
			}
		})
	}
}
