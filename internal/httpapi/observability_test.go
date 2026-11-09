package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/observability"
	"gitlab.jiagouyun.com/guance/graphdb/internal/query"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"

	"go.opentelemetry.io/otel/trace"
)

func TestMetricsEndpointRoutes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		handler func(*Server) http.Handler
		status  int
	}{
		{"combined", (*Server).Handler, http.StatusOK},
		{"admin", func(s *Server) http.Handler { return s.AdminHandler(false) }, http.StatusOK},
		{"data", (*Server).DataHandler, http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
			obs := observability.New(io.Discard, 0)
			obs.Metrics.RecordHTTPRequest(http.MethodGet, "GET /v1/health", http.StatusOK, time.Millisecond)
			handler := tc.handler(&Server{Store: store, Mode: "all", Observability: obs})

			// Metrics must remain accessible without a tenant header.
			rr := serveJSON(handler, http.MethodGet, "/v1/metrics", "", nil)
			if rr.Code != tc.status {
				t.Fatalf("metrics status=%d, want %d; body=%s", rr.Code, tc.status, rr.Body.String())
			}
			if tc.status == http.StatusOK {
				if got := rr.Header().Get("Content-Type"); got != "text/plain; version=0.0.4" {
					t.Fatalf("metrics content type=%q", got)
				}
				want := `graphdb_http_requests_total{method="GET",route="GET /v1/health",status="200"} 1`
				if !strings.Contains(rr.Body.String(), want) {
					t.Fatalf("metrics missing %q in:\n%s", want, rr.Body.String())
				}
				if response := serveJSON(handler, http.MethodPost, "/v1/metrics", "", nil); response.Code != http.StatusMethodNotAllowed {
					t.Fatalf("POST metrics status=%d, want 405", response.Code)
				}
			}

			if legacy := serveJSON(handler, http.MethodGet, "/metrics", "", nil); legacy.Code != http.StatusNotFound {
				t.Fatalf("legacy metrics status=%d, want 404", legacy.Code)
			}
		})
	}
}

func TestMetricsEndpointExposesLocalInodeDiagnostics(t *testing.T) {
	files, err := storage.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	ctx := context.Background()
	if err := files.Put(ctx, "test/tenants/a/indexes/parquet/versions/v1/entities/pages/0.parquet", []byte("page")); err != nil {
		t.Fatal(err)
	}
	store := storage.NewTenantStore(storage.NewMeteredObjectStore(files, nil, nil), "test")
	_, release, err := store.ReadViewContext(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	handler := (&Server{Store: store, Mode: "all", Observability: observability.New(io.Discard, 0)}).Handler()
	rr := serveJSON(handler, http.MethodGet, "/v1/metrics", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("metrics status=%d body=%s", rr.Code, rr.Body)
	}
	for _, want := range []string{
		`graphdb_local_entries_total{entry="file",kind="index_entity_page",operation="created"} 1`,
		`graphdb_local_read_views_active 1`,
		`graphdb_local_parent_prune_pending 0`,
		`graphdb_gc_runs_total{outcome="completed"} 0`,
	} {
		if !strings.Contains(rr.Body.String(), want+"\n") {
			t.Fatalf("missing inode diagnostic %s", want)
		}
	}
}

func TestMetricsEndpointRecordsHTTPQueryAndSuppressedConflicts(t *testing.T) {
	ctx := context.Background()
	obs := observability.New(io.Discard, 0)
	objects := storage.NewMeteredObjectStore(storage.NewMemoryStore(), nil, obs.Metrics)
	store := storage.NewTenantStore(objects, "test")
	if _, err := store.PutSourcePolicy(ctx, "tenant-a", graph.SourcePolicy{
		DefaultPriority: 0,
		Sources: []graph.SourcePolicyItem{
			{Name: "manual", Priority: 1000},
			{Name: "agent", Priority: 100},
		},
	}); err != nil {
		t.Fatalf("source policy: %v", err)
	}
	obs.Metrics.RecordCoordinatorCleanup("ok", 3, 0)
	handler := (&Server{Store: store, Mode: "all", Observability: obs, ReadAdmission: NewQueryAdmission(1, 1, 0)}).Handler()
	if rr := serveJSON(handler, http.MethodPost, "/v1/commits", "tenant-a", CommitRequest{Mutations: graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host", Source: "manual", Fields: graph.Fields{"region": "manual"}}},
	}}); rr.Code != http.StatusOK {
		t.Fatalf("manual commit = %d body=%s", rr.Code, rr.Body.String())
	}
	if rr := serveJSON(handler, http.MethodPost, "/v1/commits", "tenant-a", CommitRequest{Mutations: graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host", Source: "agent", Fields: graph.Fields{"region": "agent"}}},
	}}); rr.Code != http.StatusOK {
		t.Fatalf("agent commit = %d body=%s", rr.Code, rr.Body.String())
	}
	if rr := serveJSON(handler, http.MethodPost, "/v1/ingest/batches", "tenant-b", storage.IngestRequest{
		Source: "agent", CollectorID: "collector-a", BatchID: "batch-1",
		Items: []storage.IngestItem{
			{ExternalID: "host-b", Entity: &graph.Entity{ID: "host:b", Kind: "host"}},
			{ExternalID: "host-c", Entity: &graph.Entity{ID: "host:c", Kind: "host"}},
		},
	}); rr.Code != http.StatusOK {
		t.Fatalf("ingest = %d body=%s", rr.Code, rr.Body.String())
	}
	if rr := serveJSON(handler, http.MethodPost, "/v1/query", "tenant-a", query.Request{Op: "match", Kind: "host"}); rr.Code != http.StatusOK {
		t.Fatalf("query = %d body=%s", rr.Code, rr.Body.String())
	}
	if rr := serveJSON(handler, http.MethodGet, "/v1/entities?kind=host", "tenant-a", nil); rr.Code != http.StatusOK {
		t.Fatalf("scan = %d body=%s", rr.Code, rr.Body.String())
	}
	if rr := serveJSON(handler, http.MethodPost, "/v1/query", "tenant-a", query.Request{Op: "match", Kind: "host", MinVersion: 99}); rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("stale query = %d body=%s", rr.Code, rr.Body.String())
	}
	rr := serveJSON(handler, http.MethodGet, "/v1/metrics", "", nil)
	body := rr.Body.String()
	if rr.Code != http.StatusOK || !strings.Contains(body, "graphdb_http_requests_total") {
		t.Fatalf("metrics = %d body=%s", rr.Code, body)
	}
	for _, want := range []string{
		`graphdb_queries_total{tenant="tenant-a",op="match",status="ok"} 1`,
		`graphdb_queries_total{tenant="tenant-a",op="match",status="error"} 1`,
		`graphdb_write_suppressed_conflicts_total{tenant="tenant-a",resource_type="entity"} 1`,
		`graphdb_reader_not_fresh_total{tenant="tenant-a",reason="manifest_behind"} 1`,
		`graphdb_reader_visible_version{tenant="tenant-a"} 1`,
		`graphdb_reader_catchup_total{tenant="tenant-a",status="ok"} 1`,
		`graphdb_coordinator_status{backend="local",metric="available"} 1`,
		`graphdb_coordinator_cleanup_deleted_total{table="commit_idempotency"} 3`,
		`graphdb_coordinator_cleanup_runs_total{status="ok"} 1`,
		`graphdb_http_requests_total{method="POST",route="POST /v1/query",status="200"} 1`,
		`graphdb_write_requests_total{tenant="tenant-a",operation="commit",status="ok"} 2`,
		`graphdb_write_mutations_total{tenant="tenant-a",operation="commit"} 2`,
		`graphdb_write_batch_size_count{tenant="tenant-a",operation="commit"} 2`,
		`graphdb_object_writes_total{tenant="tenant-a",object_kind="commit",status="ok"} 1`,
		`graphdb_write_requests_total{tenant="tenant-b",operation="ingest",status="ok"} 1`,
		`graphdb_write_mutations_total{tenant="tenant-b",operation="ingest"} 2`,
		`graphdb_write_batch_size_sum{tenant="tenant-b",operation="ingest"} 2`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q in:\n%s", want, body)
		}
	}
	if !strings.Contains(body, `graphdb_read_admission_queue_seconds_bucket{tenant="tenant-a",status="ok",le=`) {
		t.Fatalf("metrics missing read admission histogram in:\n%s", body)
	}
	if !strings.Contains(body, `graphdb_reader_catchup_seconds_bucket{tenant="tenant-a",status="ok",le=`) {
		t.Fatalf("metrics missing reader catchup histogram in:\n%s", body)
	}
}

func TestSuccessfulWALIngestHTTPLogsAreSampledButFailuresAreNot(t *testing.T) {
	var logs bytes.Buffer
	obs := observability.New(&logs, 0)
	status := http.StatusAccepted
	handler := (&Server{Observability: obs}).observeHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Pattern = "POST /v1/ingest/batches"
		w.WriteHeader(status)
	}))

	serveJSON(handler, http.MethodPost, "/v1/ingest/batches", "tenant-a", nil)
	serveJSON(handler, http.MethodPost, "/v1/ingest/batches", "tenant-a", nil)
	status = http.StatusInternalServerError
	serveJSON(handler, http.MethodPost, "/v1/ingest/batches", "tenant-a", nil)

	if got := strings.Count(logs.String(), `"event":"http_request"`); got != 2 {
		t.Fatalf("http request log count = %d, want first success and failure", got)
	}
	metrics := string(obs.Metrics.SnapshotPrometheus())
	for _, want := range []string{
		`graphdb_http_requests_total{method="POST",route="POST /v1/ingest/batches",status="202"} 2`,
		`graphdb_http_requests_total{method="POST",route="POST /v1/ingest/batches",status="500"} 1`,
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("metrics missing %q in:\n%s", want, metrics)
		}
	}
}

func TestWriteMetricsRecordCommitError(t *testing.T) {
	obs := observability.New(io.Discard, 0)
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	handler := (&Server{Store: store, Mode: "all", Observability: obs}).Handler()

	rr := serveJSON(handler, http.MethodPost, "/v1/commits", "tenant-a", CommitRequest{Mutations: graph.Mutations{
		UpsertEntities: []graph.Entity{{Kind: "host"}},
	}})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("commit = %d body=%s", rr.Code, rr.Body.String())
	}

	body := string(obs.Metrics.SnapshotPrometheus())
	for _, want := range []string{
		`graphdb_write_requests_total{tenant="tenant-a",operation="commit",status="error"} 1`,
		`graphdb_write_duration_seconds_count{tenant="tenant-a",operation="commit",status="error"} 1`,
		`graphdb_write_mutations_total{tenant="tenant-a",operation="commit"} 1`,
		`graphdb_write_batch_size_sum{tenant="tenant-a",operation="commit"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q in:\n%s", want, body)
		}
	}
}

func TestIngestLogicalNoopReportsReasonAndMetric(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	obs := observability.New(io.Discard, 0)
	handler := (&Server{Store: store, Mode: "all", Observability: obs}).Handler()
	request := storage.IngestRequest{
		Source:      "agent",
		CollectorID: "collector-a",
		BatchID:     "batch-1",
		Items: []storage.IngestItem{{
			ExternalID: "host-1",
			Entity:     &graph.Entity{ID: "host:1", Kind: "host", Fields: graph.Fields{"hostname": "app-01"}},
		}},
	}
	if rr := serveJSON(handler, http.MethodPost, "/v1/ingest/batches", "tenant-a", request); rr.Code != http.StatusOK {
		t.Fatalf("first ingest = %d body=%s", rr.Code, rr.Body.String())
	}
	request.BatchID = "batch-2"
	rr := serveJSON(handler, http.MethodPost, "/v1/ingest/batches", "tenant-a", request)
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"skip_reason":"logical_noop"`) {
		t.Fatalf("logical no-op ingest = %d body=%s", rr.Code, rr.Body.String())
	}
	metrics := string(obs.Metrics.SnapshotPrometheus())
	if !strings.Contains(metrics, `graphdb_ingest_skipped_total{tenant="tenant-a",source="agent",reason="logical_noop"} 1`) {
		t.Fatalf("logical no-op metric missing:\n%s", metrics)
	}
}

func TestSlowQueryWritesStructuredLog(t *testing.T) {
	var log bytes.Buffer
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	if _, err := store.Commit(context.Background(), "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	obs := observability.New(&log, time.Nanosecond)
	handler := (&Server{Store: store, Mode: "all", Observability: obs}).Handler()
	rr := serveJSON(handler, http.MethodPost, "/v1/query", "tenant-a", query.Request{Op: "match", Kind: "host"})
	if rr.Code != http.StatusOK {
		t.Fatalf("query = %d body=%s", rr.Code, rr.Body.String())
	}
	text := log.String()
	if !strings.Contains(text, `"event":"slow_query"`) || !strings.Contains(text, `"tenant":"tenant-a"`) || !strings.Contains(text, `"op":"match"`) {
		t.Fatalf("slow query log missing fields:\n%s", text)
	}
}

func TestRequestLogsIncludeTraceID(t *testing.T) {
	traceID, err := trace.TraceIDFromHex("99a153b268f158faf1a58241898f8c17")
	if err != nil {
		t.Fatalf("parse trace ID: %v", err)
	}
	spanID, err := trace.SpanIDFromHex("cc7d5b840fec3d46")
	if err != nil {
		t.Fatalf("parse span ID: %v", err)
	}
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID,
		SpanID:  spanID,
	}))

	var log bytes.Buffer
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	handler := (&Server{Store: store, Mode: "all", Observability: observability.New(&log, 0)}).Handler()
	body, err := json.Marshal(CommitRequest{Mutations: graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}})
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/commits", bytes.NewReader(body)).WithContext(ctx)
	req.Header.Set("X-Tenant-ID", "tenant-a")
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("commit = %d body=%s", rr.Code, rr.Body.String())
	}

	wantedEvents := map[string]bool{"commit_applied": false, "http_request": false}
	for _, line := range strings.Split(strings.TrimSpace(log.String()), "\n") {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decode log %q: %v", line, err)
		}
		event, ok := record["event"].(string)
		if !ok {
			continue
		}
		if _, wanted := wantedEvents[event]; !wanted {
			continue
		}
		if got := record["trace_id"]; got != traceID.String() {
			t.Fatalf("%s trace_id = %v, want %s", event, got, traceID)
		}
		wantedEvents[event] = true
	}
	for event, found := range wantedEvents {
		if !found {
			t.Fatalf("missing %s log in:\n%s", event, log.String())
		}
	}
}
