package httpapi

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestHTTPIngestReceiptRetention(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	defer store.ShutdownTasks(ctx)
	handler := (&Server{Store: store, Mode: "all"}).Handler()
	seed := func(batch string, at time.Time) {
		t.Helper()
		_, err := store.Ingest(storage.ReplicatedContext(ctx, batch, at), "tenant-a", storage.IngestRequest{
			Source: "agent", CollectorID: "collector", BatchID: batch, IdempotencyKey: batch + "-idem",
			Items: []storage.IngestItem{{ExternalID: batch, Entity: &graph.Entity{ID: "host:" + batch, Kind: "host"}}},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	seed("old", time.Now().UTC().Add(-2*time.Hour))
	seed("recent", time.Now().UTC())
	configBody := map[string]any{"maintenance": map[string]any{"ingest_receipt_max_age_seconds": 3600}}
	put := serveJSON(handler, http.MethodPut, "/v1/tenant-config", "tenant-a", configBody)
	if put.Code != http.StatusOK {
		t.Fatalf("config PUT: %d %s", put.Code, put.Body)
	}
	configResponse := serveJSON(handler, http.MethodGet, "/v1/tenant-config", "tenant-a", nil)
	var config TenantConfigResponse
	decodeResponse(t, configResponse, &config)
	if configResponse.Code != http.StatusOK || config.Config.Maintenance.IngestReceiptMaxAgeSeconds == nil || *config.Config.Maintenance.IngestReceiptMaxAgeSeconds != 3600 {
		t.Fatalf("config GET: %d %s", configResponse.Code, configResponse.Body)
	}
	gc := func(dry bool) storage.GCReport {
		t.Helper()
		response := serveJSON(handler, http.MethodPost, "/v1/control/gc", "tenant-a", GCRequest{IngestReceiptMaxAgeSeconds: 3600, DryRun: dry})
		if response.Code != http.StatusOK {
			t.Fatalf("GC: %d %s", response.Code, response.Body)
		}
		var report storage.GCReport
		decodeResponse(t, response, &report)
		return report
	}
	if report := gc(true); report.Checkpoint.Planned != 2 || report.DeletedIngestReceipts != 0 {
		t.Fatalf("preview: %+v", report)
	}
	for _, batch := range []string{"old", "recent"} {
		response := serveJSON(handler, http.MethodGet, "/v1/ingest/batches/agent/collector/"+batch, "tenant-a", nil)
		if response.Code != http.StatusOK {
			t.Fatalf("status after dry run: %d %s", response.Code, response.Body)
		}
	}
	if report := gc(false); report.DeletedIngestReceipts != 2 {
		t.Fatalf("cleanup: %+v", report)
	}
	for batch, want := range map[string]int{"old": http.StatusNotFound, "recent": http.StatusOK} {
		response := serveJSON(handler, http.MethodGet, "/v1/ingest/batches/agent/collector/"+batch, "tenant-a", nil)
		if response.Code != want {
			t.Fatalf("%s status after GC: %d %s", batch, response.Code, response.Body)
		}
	}
	seed("task-old", time.Now().UTC().Add(-2*time.Hour))
	response := serveJSON(handler, http.MethodPost, "/v1/tasks", "tenant-a", TaskStartRequest{Type: storage.TaskTypeGC, Params: map[string]any{"ingest_receipt_max_age_seconds": 3600}})
	if response.Code != http.StatusAccepted {
		t.Fatalf("GC task start: %d %s", response.Code, response.Body)
	}
	var task storage.Task
	decodeResponse(t, response, &task)
	task = waitForHTTPTask(t, store, "tenant-a", task.ID)
	if task.Status != storage.TaskStatusSucceeded || fmt.Sprint(task.Result["deleted_ingest_receipts"]) != "2" {
		t.Fatalf("GC task result: %+v", task)
	}
	for _, seconds := range []int64{-1, storage.MaxIngestReceiptMaxAgeSeconds + 1} {
		for _, path := range []string{"/v1/control/gc", "/v1/tenant-config", "/v1/tasks"} {
			method, body := http.MethodPost, any(GCRequest{IngestReceiptMaxAgeSeconds: seconds})
			switch path {
			case "/v1/tenant-config":
				method, body = http.MethodPut, map[string]any{"maintenance": map[string]any{"ingest_receipt_max_age_seconds": seconds}}
			case "/v1/tasks":
				body = TaskStartRequest{Type: storage.TaskTypeGC, Params: map[string]any{"ingest_receipt_max_age_seconds": seconds}}
			}
			response := serveJSON(handler, method, path, "tenant-a", body)
			if response.Code != http.StatusBadRequest {
				t.Fatalf("invalid %s retention %d: %d %s", path, seconds, response.Code, response.Body)
			}
		}
	}
}
