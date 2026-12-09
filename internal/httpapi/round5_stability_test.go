package httpapi

import (
	"context"
	"net/http"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

// TestProp_Round5_IngestBatchStatusConsistentWithoutIngestService verifies P1-D4:
// GET /v1/ingest/batches/{source}/{collector_id}/{batch_id} returns the canonical
// storage.IngestBatchStatus envelope (with state="committed"/"failed" and result)
// even when Server.IngestService is nil (reader nodes and direct mode).
func TestProp_Round5_IngestBatchStatusConsistentWithoutIngestService(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	defer store.ShutdownTasks(ctx)

	if _, err := store.Ingest(ctx, "tenant-a", storage.IngestRequest{
		Source:      "cmdb",
		CollectorID: "collector-1",
		BatchID:     "batch-direct-1",
		Items: []storage.IngestItem{{
			ExternalID: "host-1",
			Entity:     &graph.Entity{ID: "host:1", Kind: "host"},
		}},
	}); err != nil {
		t.Fatalf("Ingest: %v", err)
	}

	handler := (&Server{Store: store, Mode: "reader", IngestService: nil}).Handler()
	resp := serveJSON(handler, http.MethodGet, "/v1/ingest/batches/cmdb/collector-1/batch-direct-1", "tenant-a", nil)
	if resp.Code != http.StatusOK {
		t.Fatalf("GET status = %d %s", resp.Code, resp.Body.String())
	}
	var status storage.IngestBatchStatus
	decodeResponse(t, resp, &status)
	if status.State != storage.IngestStateCommitted {
		t.Fatalf("status.State = %q, want %q (body=%s)", status.State, storage.IngestStateCommitted, resp.Body.String())
	}
	if status.TenantID != "tenant-a" || status.Source != "cmdb" || status.CollectorID != "collector-1" || status.BatchID != "batch-direct-1" {
		t.Fatalf("status identity mismatch: %+v", status)
	}
	if status.Result == nil || status.Result.Applied != 1 {
		t.Fatalf("status.Result = %+v, want Applied=1", status.Result)
	}
}
