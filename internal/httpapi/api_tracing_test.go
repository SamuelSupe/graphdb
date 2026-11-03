package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/query"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestAPITraceRoutes(t *testing.T) {
	tests := []struct {
		method    string
		path      string
		operation string
		route     string
	}{
		{http.MethodGet, "/v1/health", "health", "GET /v1/health"},
		{http.MethodGet, "/v1/readiness", "readiness", "GET /v1/readiness"},
		{http.MethodGet, "/v1/tenant-usage", "tenant_usage", "GET /v1/tenant-usage"},
		{http.MethodGet, "/v1/tenants", "tenant.list", "GET /v1/tenants"},
		{http.MethodPost, "/v1/tenants", "tenant.create", "POST /v1/tenants"},
		{http.MethodGet, "/v1/tenants/tenant-a", "tenant.get", "GET /v1/tenants/{tenant_id}"},
		{http.MethodPut, "/v1/tenants/tenant-a", "tenant.update", "PUT /v1/tenants/{tenant_id}"},
		{http.MethodDelete, "/v1/tenants/tenant-a", "tenant.delete", "DELETE /v1/tenants/{tenant_id}"},
		{http.MethodPost, "/v1/tenants/tenant-a/disable", "tenant.disable", "POST /v1/tenants/{tenant_id}/disable"},
		{http.MethodPost, "/v1/tenants/tenant-a/enable", "tenant.enable", "POST /v1/tenants/{tenant_id}/enable"},
		{http.MethodPost, "/v1/tenants/tenant-a/purge", "tenant.purge", "POST /v1/tenants/{tenant_id}/purge"},
		{http.MethodPost, "/v1/tenants/tenant-a/clone", "tenant.clone", "POST /v1/tenants/{tenant_id}/clone"},
		{http.MethodPost, "/v1/tenants/tenant-a/backup", "tenant.backup", "POST /v1/tenants/{tenant_id}/backup"},
		{http.MethodPost, "/v1/tenants/tenant-a/restore", "tenant.restore", "POST /v1/tenants/{tenant_id}/restore"},
		{http.MethodPost, "/v1/tenants/tenant-a/restore-drill", "tenant.restore_drill", "POST /v1/tenants/{tenant_id}/restore-drill"},
		{http.MethodPost, "/v1/ingest/batches", "ingest", "POST /v1/ingest/batches"},
		{http.MethodPost, "/v1/imports", "import.start", "POST /v1/imports"},
		{http.MethodGet, "/v1/ingest/collectors/source-a/collector-a", "collector_status", "GET /v1/ingest/collectors/{source}/{collector_id}"},
		{http.MethodGet, "/v1/ingest/deadletters/source-a", "deadletter.list", "GET /v1/ingest/deadletters/{source}"},
		{http.MethodPost, "/v1/ingest/deadletters/source-a/replay", "deadletter.replay", "POST /v1/ingest/deadletters/{source}/replay"},
		{http.MethodGet, "/v1/entities", "entity.list", "GET /v1/entities"},
		{http.MethodGet, "/v1/entities/stream", "entity.stream", "GET /v1/entities/stream"},
		{http.MethodGet, "/v1/entities/host%3Aa", "entity.get", "GET /v1/entities/{id}"},
		{http.MethodGet, "/v1/edges", "edge.list", "GET /v1/edges"},
		{http.MethodGet, "/v1/edges/stream", "edge.stream", "GET /v1/edges/stream"},
		{http.MethodGet, "/v1/export/snapshot", "snapshot.export", "GET /v1/export/snapshot"},
		{http.MethodGet, "/v1/export/snapshot/stream", "snapshot.export_stream", "GET /v1/export/snapshot/stream"},
		{http.MethodGet, "/v1/ci-types", "ci_type.list", "GET /v1/ci-types"},
		{http.MethodGet, "/v1/entity-types", "entity_type.list", "GET /v1/entity-types"},
		{http.MethodGet, "/v1/relation-types", "relation_type.list", "GET /v1/relation-types"},
		{http.MethodGet, "/v1/relation-schemas", "relation_schema.list", "GET /v1/relation-schemas"},
		{http.MethodPut, "/v1/relation-schemas/depends_on", "relation_schema.update", "PUT /v1/relation-schemas/{relation_type}"},
		{http.MethodDelete, "/v1/relation-schemas/depends_on", "relation_schema.delete", "DELETE /v1/relation-schemas/{relation_type}"},
		{http.MethodGet, "/v1/source-policy", "source_policy.get", "GET /v1/source-policy"},
		{http.MethodPut, "/v1/source-policy", "source_policy.update", "PUT /v1/source-policy"},
		{http.MethodGet, "/v1/tenant-config", "tenant_config.get", "GET /v1/tenant-config"},
		{http.MethodPut, "/v1/tenant-config", "tenant_config.update", "PUT /v1/tenant-config"},
		{http.MethodPost, "/v1/query", "query.execute", "POST /v1/query"},
		{http.MethodPost, "/v1/query/stream", "query.stream", "POST /v1/query/stream"},
		{http.MethodPost, "/v1/query/gql", "query.gql", "POST /v1/query/gql"},
		{http.MethodPost, "/v1/query/gql/stream", "query.gql_stream", "POST /v1/query/gql/stream"},
		{http.MethodPost, "/v1/query/graphql", "query.graphql", "POST /v1/query/graphql"},
		{http.MethodGet, "/v1/queries/running", "running_query.list", "GET /v1/queries/running"},
		{http.MethodDelete, "/v1/queries/running/query-a", "running_query.kill", "DELETE /v1/queries/running/{id}"},
		{http.MethodGet, "/v1/query/templates", "query_template.list", "GET /v1/query/templates"},
		{http.MethodPost, "/v1/query/templates", "query_template.save", "POST /v1/query/templates"},
		{http.MethodPost, "/v1/query/templates/template-a/run", "query_template.run", "POST /v1/query/templates/{name}/run"},
		{http.MethodGet, "/v1/tasks", "task.list", "GET /v1/tasks"},
		{http.MethodPost, "/v1/tasks", "task.start", "POST /v1/tasks"},
		{http.MethodGet, "/v1/tasks/task-a", "task.get", "GET /v1/tasks/{id}"},
		{http.MethodPost, "/v1/tasks/task-a/cancel", "task.cancel", "POST /v1/tasks/{id}/cancel"},
		{http.MethodPost, "/v1/tasks/task-a/retry", "task.retry", "POST /v1/tasks/{id}/retry"},
		{http.MethodGet, "/v1/indexes", "index.catalog", "GET /v1/indexes"},
		{http.MethodPost, "/v1/indexes", "index.create", "POST /v1/indexes"},
		{http.MethodGet, "/v1/indexes/definitions", "index.definition_list", "GET /v1/indexes/definitions"},
		{http.MethodDelete, "/v1/indexes/definitions/index-a", "index.drop", "DELETE /v1/indexes/definitions/{name}"},
		{http.MethodGet, "/v1/indexes/health", "index.health", "GET /v1/indexes/health"},
		{http.MethodGet, "/v1/indexes/tasks/task-a", "index.task", "GET /v1/indexes/tasks/{task_id}"},
		{http.MethodPost, "/v1/indexes/rebuild", "index.rebuild", "POST /v1/indexes/rebuild"},
		{http.MethodGet, "/v1/control/writer-lease", "control.writer_lease", "GET /v1/control/writer-lease"},
		{http.MethodGet, "/v1/control/reader-lag", "control.reader_lag", "GET /v1/control/reader-lag"},
		{http.MethodGet, "/v1/control/reader-freshness", "control.reader_freshness", "GET /v1/control/reader-freshness"},
		{http.MethodGet, "/v1/control/reader-fleet-readiness", "control.reader_fleet_readiness", "GET /v1/control/reader-fleet-readiness"},
		{http.MethodGet, "/v1/control/reader-traffic-gate", "control.reader_traffic_gate", "GET /v1/control/reader-traffic-gate"},
		{http.MethodGet, "/v1/control/integrity-audit", "control.integrity_audit", "GET /v1/control/integrity-audit"},
		{http.MethodPost, "/v1/control/recover", "control.recover", "POST /v1/control/recover"},
		{http.MethodPost, "/v1/control/repair", "control.repair", "POST /v1/control/repair"},
		{http.MethodPost, "/v1/control/cleanup-commits", "control.cleanup_commits", "POST /v1/control/cleanup-commits"},
		{http.MethodPost, "/v1/control/gc", "control.gc", "POST /v1/control/gc"},
		{http.MethodPost, "/v1/compact", "compact", "POST /v1/compact"},
		{http.MethodGet, "/v1/not-registered/value-a", "api.request", "GET /v1/unmatched"},
		{"ATTACKER-CONTROLLED-METHOD", "/v1/not-registered/value-a", "api.request", "OTHER /v1/unmatched"},
	}

	for _, test := range tests {
		t.Run(test.operation, func(t *testing.T) {
			r := httptest.NewRequest(test.method, test.path, nil)
			got := apiTraceRouteForRequest(r)
			if got.operation != test.operation || got.route != test.route {
				t.Fatalf("route = %#v, want operation=%q route=%q", got, test.operation, test.route)
			}
		})
	}
}

func TestEntityListEmitsDetailedAPITrace(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	if _, err := store.Commit(context.Background(), "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	recorder := installSpanRecorder(t)
	handler := (&Server{Store: store, Mode: "all", ReadAdmission: NewQueryAdmission(1, 1, 0)}).Handler()
	rr := serveJSON(handler, http.MethodGet, "/v1/entities?kind=host", "tenant-a", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("list entities = %d body=%s", rr.Code, rr.Body.String())
	}

	spans := recorder.Ended()
	top := requireRecordedSpan(t, spans, "graphdb.entity.list.http")
	outer := requireRecordedSpan(t, spans, "GET /v1/entities")
	if top.Parent().SpanID() != outer.SpanContext().SpanID() {
		t.Fatalf("API span parent = %s, want outer HTTP span %s", top.Parent().SpanID(), outer.SpanContext().SpanID())
	}
	for _, name := range []string{
		"graphdb.entity.list.tenant_lifecycle_gate",
		"graphdb.entity.list.resolve_tenant",
		"graphdb.entity.list.read_admission.acquire",
		"graphdb.entity.list.read_target",
		"graphdb.storage.scan.entities",
		"graphdb.entity.list.encode_response",
	} {
		span := requireRecordedSpan(t, spans, name)
		if span.Parent().SpanID() != top.SpanContext().SpanID() {
			t.Fatalf("span %q parent = %s, want API span %s", name, span.Parent().SpanID(), top.SpanContext().SpanID())
		}
	}
	assertSpanAttribute(t, top, "graphdb.api.route", "GET /v1/entities")
	assertSpanAttribute(t, top, "graphdb.api.result", "ok")
	assertSpanAttribute(t, top, "graphdb.scan.kind", "host")
	assertSpanAttribute(t, top, "graphdb.scan.requested_limit", int64(0))
	assertSpanAttribute(t, top, "graphdb.scan.returned", int64(1))
	assertSpanAttribute(t, top, "graphdb.scan.indexed_read", false)
	assertSpanAttribute(t, top, "graphdb.read.allow_stale", false)
	scan := requireRecordedSpan(t, spans, "graphdb.storage.scan.entities")
	assertSpanAttribute(t, scan, "graphdb.scan.returned", int64(1))
}

func TestCanceledTenantCreateMarksBothHTTPSpans(t *testing.T) {
	recorder := installSpanRecorder(t)
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	handler := (&Server{Store: store, Mode: "all"}).Handler()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants", strings.NewReader(`{"tenant_id":"tenant-canceled"}`)).WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	if rr.Code != statusClientClosedRequest {
		t.Fatalf("canceled create: %d %s", rr.Code, rr.Body.String())
	}
	spans := recorder.Ended()
	for _, name := range []string{"/v1/tenants", "graphdb.tenant.create.http"} {
		span := requireRecordedSpan(t, spans, name)
		if span.Status().Code != codes.Error || span.Status().Description == "" {
			t.Fatalf("cancellation reported as success in %s: %+v", name, span.Status())
		}
	}
	assertSpanAttribute(t, requireRecordedSpan(t, spans, "graphdb.tenant.create.http"), "graphdb.api.result", "canceled")
}

func TestMalformedRequestRecordsDecodeFailure(t *testing.T) {
	recorder := installSpanRecorder(t)
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	handler := (&Server{Store: store, Mode: "all"}).Handler()
	req := httptest.NewRequest(http.MethodPut, "/v1/source-policy", strings.NewReader("{"))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Tenant-ID", "tenant-a")
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("source policy = %d body=%s", rr.Code, rr.Body.String())
	}

	spans := recorder.Ended()
	top := requireRecordedSpan(t, spans, "graphdb.source_policy.update.http")
	assertSpanAttribute(t, top, "graphdb.api.result", "client_error")
	decode := requireRecordedSpan(t, spans, "graphdb.source_policy.update.decode_request")
	if decode.Status().Code != codes.Error {
		t.Fatalf("decode status = %v, want error", decode.Status().Code)
	}
}

func TestDirectIngestEmitsDetailedAPITrace(t *testing.T) {
	recorder := installSpanRecorder(t)
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	handler := (&Server{Store: store, Mode: "all"}).Handler()
	rr := serveJSON(handler, http.MethodPost, "/v1/ingest/batches", "tenant-a", storage.IngestRequest{
		Source:      "agent",
		CollectorID: "collector-a",
		BatchID:     "batch-a",
		Items: []storage.IngestItem{{
			Entity: &graph.Entity{ID: "host:a", Kind: "host"},
		}},
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("direct ingest = %d body=%s", rr.Code, rr.Body.String())
	}

	spans := recorder.Ended()
	top := requireRecordedSpan(t, spans, "graphdb.ingest.http")
	direct := requireRecordedSpan(t, spans, "graphdb.ingest.direct_commit")
	encode := requireRecordedSpan(t, spans, "graphdb.ingest.encode_response")
	if direct.Parent().SpanID() != top.SpanContext().SpanID() || encode.Parent().SpanID() != top.SpanContext().SpanID() {
		t.Fatal("direct ingest phases do not retain the API span parent")
	}
	assertSpanAttribute(t, top, "graphdb.ingest.mode", "direct")
	assertSpanAttribute(t, top, "graphdb.ingest.wait_committed_requested", false)
	assertSpanAttribute(t, top, "graphdb.ingest.items", int64(1))
	assertSpanAttribute(t, top, "graphdb.ingest.entities", int64(1))
	assertSpanAttribute(t, top, "graphdb.ingest.response_mode", "committed")
	assertSpanAttribute(t, direct, "graphdb.ingest.result.applied", int64(1))
	assertSpanAttribute(t, encode, "http.response.status_code", int64(http.StatusOK))
}

func TestQueryEmitsExecutionTrace(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	if _, err := store.Commit(context.Background(), "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	recorder := installSpanRecorder(t)
	handler := (&Server{Store: store, Mode: "all", Admission: NewQueryAdmission(1, 1, 0)}).Handler()
	rr := serveJSON(handler, http.MethodPost, "/v1/query", "tenant-a", query.Request{Op: "match", Kind: "host"})
	if rr.Code != http.StatusOK {
		t.Fatalf("query = %d body=%s", rr.Code, rr.Body.String())
	}

	spans := recorder.Ended()
	top := requireRecordedSpan(t, spans, "graphdb.query.execute.http")
	for _, name := range []string{
		"graphdb.query.execute.decode_request",
		"graphdb.query.execute.query_admission.acquire",
		"graphdb.query.execute.execute_query",
		"graphdb.query.execute.read_target",
		"graphdb.query.execute.current_index_catalog",
		"graphdb.query.execute.read_graph_view",
		"graphdb.query.execute.load_graph",
		"graphdb.query.operator.plan",
		"graphdb.query.operator.admission",
		"graphdb.query.operator.cursor",
		"graphdb.query.operator.entity_scan",
		"graphdb.query.operator.filter_project",
	} {
		requireRecordedSpan(t, spans, name)
	}
	assertSpanAttribute(t, top, "graphdb.query.op", "match")
	assertSpanAttribute(t, top, "graphdb.query.kind", "host")
	execute := requireRecordedSpan(t, spans, "graphdb.query.execute.execute_query")
	assertSpanAttribute(t, execute, "graphdb.query.execution_path", "materialized_graph")
	assertSpanAttribute(t, execute, "graphdb.query.returned", int64(1))
	entityScan := requireRecordedSpan(t, spans, "graphdb.query.operator.entity_scan")
	if entityScan.Parent().SpanID() != execute.SpanContext().SpanID() {
		t.Fatalf("entity scan parent = %s, want execute span %s", entityScan.Parent().SpanID(), execute.SpanContext().SpanID())
	}
	assertSpanAttribute(t, entityScan, "graphdb.query.operator.rows", int64(1))
	filterProject := requireRecordedSpan(t, spans, "graphdb.query.operator.filter_project")
	assertSpanAttribute(t, filterProject, "graphdb.query.operator.scanned", int64(1))
}

func TestQueryTraceUsesEffectiveAllowStale(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	if _, err := store.Commit(context.Background(), "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	recorder := installSpanRecorder(t)
	handler := (&Server{Store: store, Mode: "all", Admission: NewQueryAdmission(1, 1, 0)}).Handler()
	rr := serveJSON(handler, http.MethodPost, "/v1/query?allow_stale=true", "tenant-a", query.Request{Op: "match", Kind: "host"})
	if rr.Code != http.StatusOK {
		t.Fatalf("query = %d body=%s", rr.Code, rr.Body.String())
	}

	spans := recorder.Ended()
	assertSpanAttribute(t, requireRecordedSpan(t, spans, "graphdb.query.execute.http"), "graphdb.query.allow_stale", true)
	assertSpanAttribute(t, requireRecordedSpan(t, spans, "graphdb.query.execute.execute_query"), "graphdb.query.allow_stale", true)
	assertSpanAttribute(t, requireRecordedSpan(t, spans, "graphdb.query.execute.read_target"), "graphdb.read.allow_stale", true)
	assertSpanAttribute(t, requireRecordedSpan(t, spans, "graphdb.query.execute.read_graph_view"), "graphdb.read.allow_stale", true)
	assertSpanAttribute(t, requireRecordedSpan(t, spans, "graphdb.query.execute.load_graph"), "graphdb.read.allow_stale", true)
}

func TestLazyQueryNestsPersistedScanUnderQueryOperator(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	if _, err := store.Commit(context.Background(), "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if _, err := store.RebuildIndexes(context.Background(), "tenant-a"); err != nil {
		t.Fatalf("rebuild indexes: %v", err)
	}

	recorder := installSpanRecorder(t)
	handler := (&Server{Store: store, Mode: "all", Admission: NewQueryAdmission(1, 1, 0)}).Handler()
	rr := serveJSON(handler, http.MethodPost, "/v1/query", "tenant-a", query.Request{Op: "match", Kind: "host"})
	if rr.Code != http.StatusOK {
		t.Fatalf("query = %d body=%s", rr.Code, rr.Body.String())
	}

	spans := recorder.Ended()
	execute := requireRecordedSpan(t, spans, "graphdb.query.execute.execute_query")
	assertSpanAttribute(t, execute, "graphdb.query.execution_path", "lazy_index")
	entityScan := requireRecordedSpan(t, spans, "graphdb.query.operator.entity_scan")
	persistedScan := requireRecordedSpan(t, spans, "graphdb.storage.index_lookup.visit_entities")
	if persistedScan.Parent().SpanID() != entityScan.SpanContext().SpanID() {
		t.Fatalf("persisted scan parent = %s, want entity scan %s", persistedScan.Parent().SpanID(), entityScan.SpanContext().SpanID())
	}
	assertSpanAttribute(t, persistedScan, "graphdb.index_lookup.physical_entities_examined", int64(1))
}

func TestLazyQueryUsesExactCompactedSnapshotWhenIndexCatalogIsMissing(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	if _, err := store.Commit(context.Background(), "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "service:a", Kind: "service"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if _, err := store.Compact(context.Background(), "tenant-a"); err != nil {
		t.Fatalf("compact: %v", err)
	}

	recorder := installSpanRecorder(t)
	handler := (&Server{Store: store, Mode: "all", Admission: NewQueryAdmission(1, 1, 0)}).Handler()
	rr := serveJSON(handler, http.MethodPost, "/v1/query", "tenant-a", query.Request{Op: "match", Kind: "service", Limit: 5})
	if rr.Code != http.StatusOK {
		t.Fatalf("query = %d body=%s", rr.Code, rr.Body.String())
	}

	spans := recorder.Ended()
	execute := requireRecordedSpan(t, spans, "graphdb.query.execute.execute_query")
	assertSpanAttribute(t, execute, "graphdb.query.execution_path", "lazy_index")
	assertSpanAttribute(t, execute, "graphdb.query.lazy_catalog_source", "snapshot_catalog")
	assertSpanAttribute(t, execute, "graphdb.query.lazy_catalog_version", int64(1))
	assertSpanAttribute(t, execute, "graphdb.query.lazy_eligible", true)
	for _, span := range spans {
		if span.Name() == "graphdb.query.execute.read_graph_view" {
			t.Fatal("snapshot-backed lazy query unexpectedly materialized the graph")
		}
	}
}

func TestQueryExecutionPathHonorsModeAndReaderCache(t *testing.T) {
	store, cache := tracedQueryFixture(t)
	tests := []struct {
		name              string
		mode              string
		path              string
		cache             *storage.ReaderCache
		wantPath          string
		wantCache         bool
		wantPersistedScan bool
	}{
		{
			name:              "all_warm_regular",
			mode:              "all",
			path:              "/v1/query",
			cache:             cache,
			wantPath:          "materialized_graph",
			wantCache:         true,
			wantPersistedScan: false,
		},
		{
			name:              "all_warm_stream",
			mode:              "all",
			path:              "/v1/query/stream",
			cache:             cache,
			wantPath:          "materialized_graph",
			wantCache:         true,
			wantPersistedScan: false,
		},
		{
			name:              "reader_warm_regular",
			mode:              "reader",
			path:              "/v1/query",
			cache:             cache,
			wantPath:          "lazy_index",
			wantCache:         false,
			wantPersistedScan: true,
		},
		{
			name:              "all_without_cache_regular",
			mode:              "all",
			path:              "/v1/query",
			wantPath:          "lazy_index",
			wantCache:         false,
			wantPersistedScan: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			recorder := installSpanRecorder(t)
			handler := (&Server{
				Store:     store,
				Cache:     test.cache,
				Mode:      test.mode,
				Admission: NewQueryAdmission(1, 1, 0),
			}).Handler()
			request := query.Request{Op: "match", Kind: "host"}
			rr := serveJSON(handler, http.MethodPost, test.path, "tenant-a", request)
			if rr.Code != http.StatusOK {
				t.Fatalf("query = %d body=%s", rr.Code, rr.Body.String())
			}
			if !strings.Contains(rr.Body.String(), `"host:a"`) {
				t.Fatalf("query body missing seeded entity: %s", rr.Body.String())
			}

			spans := recorder.Ended()
			executeName := "graphdb.query.execute.execute_query"
			if strings.HasSuffix(test.path, "/stream") {
				executeName = "graphdb.query.stream.execute_query"
			}
			execute := requireRecordedSpan(t, spans, executeName)
			assertSpanAttribute(t, execute, "graphdb.query.execution_path", test.wantPath)
			if test.wantPath == "materialized_graph" {
				assertSpanAttribute(t, execute, "graphdb.query.materialized_cache_available", test.wantCache)
			}
			persistedScan := hasRecordedSpan(spans, "graphdb.storage.index_lookup.visit_entities")
			if persistedScan != test.wantPersistedScan {
				t.Fatalf("persisted index scan present = %v, want %v", persistedScan, test.wantPersistedScan)
			}
		})
	}
}

func tracedQueryFixture(t *testing.T) (*storage.TenantStore, *storage.ReaderCache) {
	t.Helper()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	if _, err := store.Commit(context.Background(), "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if _, err := store.RebuildIndexes(context.Background(), "tenant-a"); err != nil {
		t.Fatalf("rebuild indexes: %v", err)
	}
	cache := storage.NewReaderCache(store, time.Hour)
	if _, _, err := cache.Load(context.Background(), "tenant-a"); err != nil {
		t.Fatalf("warm reader cache: %v", err)
	}
	return store, cache
}

func hasRecordedSpan(spans []sdktrace.ReadOnlySpan, name string) bool {
	for _, span := range spans {
		if span.Name() == name {
			return true
		}
	}
	return false
}

func TestCommitKeepsExistingTraceNames(t *testing.T) {
	recorder := installSpanRecorder(t)
	handler := (&Server{Store: storage.NewTenantStore(storage.NewMemoryStore(), "test"), Mode: "reader"}).Handler()
	rr := serveJSON(handler, http.MethodPost, "/v1/commits", "tenant-a", CommitRequest{})
	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("commit = %d body=%s", rr.Code, rr.Body.String())
	}

	spans := recorder.Ended()
	requireRecordedSpan(t, spans, "graphdb.commit.http")
	for _, span := range spans {
		if span.Name() == "graphdb.api.request.http" {
			t.Fatalf("commit unexpectedly emitted generic API span")
		}
	}
}

func TestCommitTraceIncludesRequestTimeoutOverrides(t *testing.T) {
	recorder := installSpanRecorder(t)
	handler := (&Server{
		Store:          storage.NewTenantStore(storage.NewMemoryStore(), "test"),
		Mode:           "all",
		WriteAdmission: NewWriteAdmission(1, 1, time.Second),
	}).Handler()
	rr := serveJSON(handler, http.MethodPost, "/v1/commits?write_queue_timeout_ms=250&write_execution_timeout_ms=500", "tenant-a", CommitRequest{Mutations: graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}})
	if rr.Code != http.StatusOK {
		t.Fatalf("commit = %d body=%s", rr.Code, rr.Body.String())
	}

	spans := recorder.Ended()
	top := requireRecordedSpan(t, spans, "graphdb.commit.http")
	assertSpanAttribute(t, top, "graphdb.commit.write_queue_timeout_ms", int64(250))
	assertSpanAttribute(t, top, "graphdb.commit.write_execution_timeout_ms", int64(500))
	acquire := requireRecordedSpan(t, spans, "graphdb.commit.write_admission.acquire")
	assertSpanAttribute(t, acquire, "graphdb.write_admission.queue_timeout_ms", int64(250))
	assertSpanAttribute(t, acquire, "graphdb.write_admission.queue_timeout_overridden", true)
	storeCommit := requireRecordedSpan(t, spans, "graphdb.commit.store_commit")
	assertSpanAttribute(t, storeCommit, "graphdb.write_execution.timeout_ms", int64(500))
	assertSpanAttribute(t, storeCommit, "graphdb.write_execution.timeout_overridden", true)
}

func TestCommitTraceIncludesEffectiveDefaultTimeouts(t *testing.T) {
	recorder := installSpanRecorder(t)
	handler := (&Server{
		Store:                 storage.NewTenantStore(storage.NewMemoryStore(), "test"),
		Mode:                  "all",
		WriteAdmission:        NewWriteAdmission(1, 1, 2*time.Second),
		WriteExecutionTimeout: 5 * time.Second,
	}).Handler()
	rr := serveJSON(handler, http.MethodPost, "/v1/commits", "tenant-a", CommitRequest{Mutations: graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}})
	if rr.Code != http.StatusOK {
		t.Fatalf("commit = %d body=%s", rr.Code, rr.Body.String())
	}

	top := requireRecordedSpan(t, recorder.Ended(), "graphdb.commit.http")
	assertSpanAttribute(t, top, "graphdb.commit.write_queue_timeout_ms", int64(2000))
	assertSpanAttribute(t, top, "graphdb.commit.write_execution_timeout_ms", int64(5000))
}

func installSpanRecorder(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	previous := otel.GetTracerProvider()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		_ = provider.Shutdown(context.Background())
	})
	return recorder
}

func requireRecordedSpan(t *testing.T, spans []sdktrace.ReadOnlySpan, name string) sdktrace.ReadOnlySpan {
	t.Helper()
	for _, span := range spans {
		if span.Name() == name {
			return span
		}
	}
	names := make([]string, 0, len(spans))
	for _, span := range spans {
		names = append(names, span.Name())
	}
	t.Fatalf("span %q not found in %v", name, names)
	return nil
}

func assertSpanAttribute(t *testing.T, span sdktrace.ReadOnlySpan, key string, want any) {
	t.Helper()
	for _, item := range span.Attributes() {
		if string(item.Key) == key {
			if got := traceAttributeValue(item.Value); got != want {
				t.Fatalf("span %q attribute %q = %#v, want %#v", span.Name(), key, got, want)
			}
			return
		}
	}
	t.Fatalf("span %q missing attribute %q", span.Name(), key)
}

func traceAttributeValue(value attribute.Value) any {
	switch value.Type() {
	case attribute.STRING:
		return value.AsString()
	case attribute.INT64:
		return value.AsInt64()
	case attribute.BOOL:
		return value.AsBool()
	default:
		return value.Emit()
	}
}
