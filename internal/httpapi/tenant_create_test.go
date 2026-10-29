package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/observability"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestMissingTenantMetadataRejectsHTTPWrite(t *testing.T) {
	ctx := context.Background()
	objects := storage.NewMemoryStore()
	store := storage.NewTenantStore(objects, "test")
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}, storage.CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := objects.Delete(ctx, "test/tenants/tenant-a/metadata.parquet"); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: storage.NewTenantStore(objects, "test")}
	called := false
	handler := server.tenantLifecycleGate(true, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))
	rr := serveJSON(handler, http.MethodPost, "/v1/commits", "tenant-a", map[string]any{})
	var body ErrorResponse
	decodeResponse(t, rr, &body)
	if called || rr.Code != http.StatusConflict || body.Code != ErrorCodeRepairRequired || body.Retryable {
		t.Fatalf("write reached handler=%v, response=%d %+v", called, rr.Code, body)
	}
}

type failTenantCompletionStore struct {
	storage.ObjectStore
	writes int
}

func (s *failTenantCompletionStore) PutConditional(ctx context.Context, key string, data []byte, condition storage.PutCondition) (storage.ObjectMeta, error) {
	if strings.HasSuffix(key, "/metadata.parquet") {
		s.writes++
		if s.writes == 2 {
			return storage.ObjectMeta{}, errors.New("injected completion failure")
		}
	}
	return s.ObjectStore.PutConditional(ctx, key, data, condition)
}

func TestInitializingTenantRejectsHTTPDataAccess(t *testing.T) {
	objects := storage.NewMemoryStore()
	store := storage.NewTenantStore(&failTenantCompletionStore{ObjectStore: objects}, "test")
	if _, err := store.CreateTenant(context.Background(), "tenant-a", storage.TenantCreateOptions{}); err == nil {
		t.Fatal("expected completion failure")
	}
	server := &Server{Store: storage.NewTenantStore(objects, "test")}
	for _, mutation := range []bool{false, true} {
		called := false
		handler := server.tenantLifecycleGate(mutation, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))
		rr := serveJSON(handler, http.MethodPost, "/v1/query", "tenant-a", map[string]any{})
		var body ErrorResponse
		decodeResponse(t, rr, &body)
		if called || rr.Code != http.StatusConflict || body.Code != ErrorCodeRepairRequired || body.Retryable {
			t.Fatalf("mutation=%v reached handler=%v, response=%d %+v", mutation, called, rr.Code, body)
		}
	}
}

func TestTenantCreateContextErrorsAreNotBadRequests(t *testing.T) {
	for _, test := range []struct {
		name, event, level string
		err                error
		status             int
		code               ErrorCode
	}{
		{"canceled", "tenant_create_canceled", "info", context.Canceled, statusClientClosedRequest, ErrorCodeRequestCanceled},
		{"timeout", "tenant_create_timeout", "error", context.DeadlineExceeded, http.StatusGatewayTimeout, ErrorCodeRequestTimeout},
	} {
		t.Run(test.name, func(t *testing.T) {
			var logs bytes.Buffer
			store := storage.NewTenantStore(&tenantCreateErrorStore{ObjectStore: storage.NewMemoryStore(), err: fmt.Errorf("read lifecycle: %w", test.err)}, "test")
			handler := (&Server{Store: store, Mode: "all", Observability: observability.New(&logs, time.Second)}).Handler()
			rr := serveJSON(handler, http.MethodPost, "/v1/tenants", "", tenantRequest{TenantID: "tenant-a"})
			var body ErrorResponse
			if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if rr.Code != test.status || body.Code != test.code {
				t.Fatalf("response = %d %#v", rr.Code, body)
			}
			found := false
			for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
				var entry map[string]any
				if err := json.Unmarshal([]byte(line), &entry); err != nil {
					t.Fatal(err)
				}
				if entry["event"] == "tenant_create_failed" {
					t.Fatalf("request cancellation logged as create failure: %s", line)
				}
				if entry["event"] == test.event {
					found = true
					if entry["level"] != test.level || entry["tenant"] != "tenant-a" || entry["duration_ms"] == nil {
						t.Fatalf("bad lifecycle log: %s", line)
					}
				}
			}
			if !found {
				t.Fatalf("missing %s: %s", test.event, logs.String())
			}
		})
	}
}

func TestTenantCreateTraceIncludesTenantAndStoragePhases(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	if _, err := store.CreateTenant(context.Background(), "tenant-a", storage.TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	recorder := installSpanRecorder(t)
	handler := (&Server{Store: store, Mode: "all"}).Handler()
	rr := serveJSON(handler, http.MethodPost, "/v1/tenants", "", tenantRequest{TenantID: "tenant-a"})
	if rr.Code != http.StatusOK {
		t.Fatalf("create = %d %s", rr.Code, rr.Body.String())
	}
	spans := recorder.Ended()
	top := requireRecordedSpan(t, spans, "graphdb.tenant.create.http")
	assertSpanAttribute(t, top, "graphdb.tenant", "tenant-a")
	parent := requireRecordedSpan(t, spans, "graphdb.tenant.create.store")
	if parent.Parent().SpanID() != top.SpanContext().SpanID() {
		t.Fatal("storage API phase is not a child of the HTTP phase")
	}
	create := requireRecordedSpan(t, spans, "graphdb.storage.tenant.create")
	assertSpanAttribute(t, create, "graphdb.tenant.create.fast_path", true)
	if create.Parent().SpanID() != parent.SpanContext().SpanID() {
		t.Fatal("storage create does not inherit the API phase context")
	}
	requireRecordedSpan(t, spans, "graphdb.storage.tenant.create.admission_wait")
	requireRecordedSpan(t, spans, "graphdb.storage.tenant.create.existing")
}

func TestTenantCreateInvalidJSONStillReturnsBadRequest(t *testing.T) {
	handler := (&Server{Store: storage.NewTenantStore(storage.NewMemoryStore(), "test"), Mode: "all"}).Handler()
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants", strings.NewReader("{"))
	req.Header.Set("Content-Type", "application/json")
	handler.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("invalid JSON = %d", rr.Code)
	}
}

func TestTenantCreateStartedLogIdentifiesCaller(t *testing.T) {
	var logs bytes.Buffer
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	handler := (&Server{Store: store, Mode: "all", Observability: observability.New(&logs, time.Second)}).Handler()
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants", strings.NewReader(`{"tenant_id":"tenant-a","metadata":{"secret":"do-not-log"}}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "metadata-test-client")
	req.RemoteAddr = "192.0.2.10:1234"
	ctx, cancel := context.WithTimeout(req.Context(), 5*time.Second)
	defer cancel()
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req.WithContext(ctx))
	if rr.Code != http.StatusOK {
		t.Fatalf("create: %d %s", rr.Code, rr.Body.String())
	}
	if strings.Contains(logs.String(), "do-not-log") {
		t.Fatal("request metadata leaked to logs")
	}
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatal(err)
		}
		if entry["event"] == "tenant_create_started" {
			if entry["tenant"] != "tenant-a" || entry["remote_addr"] != req.RemoteAddr || entry["user_agent"] != "metadata-test-client" || entry["deadline_remaining_ms"] == nil {
				t.Fatalf("caller context missing: %+v", entry)
			}
			return
		}
	}
	t.Fatal("missing tenant_create_started")
}

type tenantCreateErrorStore struct {
	storage.ObjectStore
	err error
}

func (s *tenantCreateErrorStore) GetWithMeta(context.Context, string) ([]byte, storage.ObjectMeta, error) {
	return nil, storage.ObjectMeta{}, s.err
}
