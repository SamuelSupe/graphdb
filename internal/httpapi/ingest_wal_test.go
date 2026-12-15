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
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/observability"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

func TestHTTPIngestWALAcceptedStatusAndPreferCommitted(t *testing.T) {
	recorder := installSpanRecorder(t)
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	config := storage.DefaultIngestServiceConfig(t.TempDir())
	config.WAL.FsyncInterval = time.Millisecond
	config.WAL.BufferBytes = 1024
	config.WAL.MaxBytes = 16 * 1024 * 1024
	config.QueueMemoryBytes = 4 << 20
	config.WAL.SegmentBytes = 1024 * 1024
	config.FlushInterval = time.Hour
	config.FlushMaxRequests = 256
	config.FlushTimeout = 5 * time.Second
	service, err := storage.OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := service.Close(ctx); err != nil {
			t.Fatalf("close ingest service: %v", err)
		}
	}()
	handler := (&Server{Store: store, Mode: "all", IngestService: service}).Handler()

	request := storage.IngestRequest{
		Source:      "agent",
		CollectorID: "collector-a",
		BatchID:     "batch-1",
		Items: []storage.IngestItem{{
			Entity: &graph.Entity{ID: "host:1", Kind: "host"},
		}},
	}
	accepted := serveJSON(handler, http.MethodPost, "/v1/ingest/batches", "tenant-a", request)
	if accepted.Code != http.StatusAccepted {
		t.Fatalf("accepted status = %d body=%s", accepted.Code, accepted.Body.String())
	}
	location := accepted.Header().Get("Location")
	if location != "/v1/ingest/batches/agent/collector-a/batch-1" {
		t.Fatalf("Location = %q", location)
	}
	var acceptedBody struct {
		Source      string `json:"source"`
		CollectorID string `json:"collector_id"`
		State       string `json:"state"`
		Durability  string `json:"durability"`
		StatusURL   string `json:"status_url"`
	}
	if err := json.Unmarshal(accepted.Body.Bytes(), &acceptedBody); err != nil {
		t.Fatal(err)
	}
	if acceptedBody.Source != "agent" || acceptedBody.CollectorID != "collector-a" ||
		acceptedBody.State != storage.IngestStateAccepted || acceptedBody.Durability != "durable" || acceptedBody.StatusURL != location {
		t.Fatalf("accepted body = %#v", acceptedBody)
	}

	status := serveJSON(handler, http.MethodGet, location, "tenant-a", nil)
	var body storage.IngestBatchStatus
	if err := json.Unmarshal(status.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if status.Code != http.StatusOK || body.State != storage.IngestStateAccepted {
		t.Fatalf("pending status = %d, %+v", status.Code, body)
	}

	request.BatchID = "batch-2"
	request.Items[0].Entity = &graph.Entity{ID: "host:2", Kind: "host"}
	requestJSON, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	waitRequest := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/ingest/batches", bytes.NewReader(requestJSON))
	waitRequest.Header.Set("X-Tenant-ID", "tenant-a")
	waitRequest.Header.Set("Content-Type", "application/json")
	waitRequest.Header.Set("Prefer", "wait=committed")
	waitResponse := httptest.NewRecorder()
	handler.ServeHTTP(waitResponse, waitRequest)
	if waitResponse.Code != http.StatusOK {
		t.Fatalf("wait status = %d body=%s", waitResponse.Code, waitResponse.Body.String())
	}
	if got := waitResponse.Header().Get("Preference-Applied"); got != "wait=committed" {
		t.Fatalf("Preference-Applied = %q, want wait=committed", got)
	}
	var result storage.IngestResult
	if err := json.Unmarshal(waitResponse.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Version != 2 {
		t.Fatalf("wait result = %#v", result)
	}

	spans := recorder.Ended()
	waitHTTPSpan := requireRecordedSpan(t, spans, "graphdb.ingest.wait_committed")
	waitStorageSpan := requireRecordedSpan(t, spans, "graphdb.storage.ingest.wait_committed")
	waitCompletionSpan := requireRecordedSpan(t, spans, "graphdb.storage.ingest.wait_committed.wait_completion")
	if waitStorageSpan.Parent().SpanID() != waitHTTPSpan.SpanContext().SpanID() {
		t.Fatalf("storage wait parent = %s, want HTTP wait span %s", waitStorageSpan.Parent().SpanID(), waitHTTPSpan.SpanContext().SpanID())
	}
	if waitCompletionSpan.Parent().SpanID() != waitStorageSpan.SpanContext().SpanID() {
		t.Fatalf("wait child %q parent = %s, want %s", waitCompletionSpan.Name(), waitCompletionSpan.Parent().SpanID(), waitStorageSpan.SpanContext().SpanID())
	}
	assertSpanAttribute(t, waitStorageSpan, "graphdb.ingest.wait.phase", "completed")
	assertSpanAttribute(t, waitStorageSpan, "graphdb.ingest.wait.completed", true)
	assertSpanAttribute(t, waitStorageSpan, "graphdb.ingest.wait.result_version", int64(2))
	assertSpanAttribute(t, waitHTTPSpan, "graphdb.ingest.result.version", int64(2))
	requireRecordedSpan(t, spans, "graphdb.ingest.accept_wal")
	requireRecordedSpan(t, spans, "graphdb.ingest.encode_response")
	status = serveJSON(handler, http.MethodGet, location, "tenant-a", nil)
	body = storage.IngestBatchStatus{}
	if err := json.Unmarshal(status.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if status.Code != http.StatusOK || body.State != storage.IngestStateCommitted || body.Result == nil || body.Result.Version != 1 {
		t.Fatalf("earlier batch did not commit in order: %d, %+v", status.Code, body)
	}
}

func TestHTTPIngestWALBatchIdentityConflictUsesStableErrorCode(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	config := storage.DefaultIngestServiceConfig(t.TempDir())
	config.WAL.FsyncInterval = time.Millisecond
	config.WAL.BufferBytes = 1024
	config.WAL.MaxBytes = 16 * 1024 * 1024
	config.QueueMemoryBytes = 4 << 20
	config.WAL.SegmentBytes = 1024 * 1024
	config.FlushInterval = time.Hour
	config.FlushMaxRequests = 8
	service, err := storage.OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := service.Close(ctx); err != nil {
			t.Fatalf("close ingest service: %v", err)
		}
	}()
	handler := (&Server{Store: store, Mode: "all", IngestService: service}).Handler()

	request := storage.IngestRequest{
		Source:         "agent",
		CollectorID:    "collector-a",
		BatchID:        "batch-conflict",
		IdempotencyKey: "idem-a",
		Items: []storage.IngestItem{{
			Entity: &graph.Entity{ID: "host:1", Kind: "host"},
		}},
	}
	accepted := serveJSON(handler, http.MethodPost, "/v1/ingest/batches", "tenant-a", request)
	if accepted.Code != http.StatusAccepted {
		t.Fatalf("accepted status = %d body=%s", accepted.Code, accepted.Body.String())
	}
	request.IdempotencyKey = "idem-b"
	conflict := serveJSON(handler, http.MethodPost, "/v1/ingest/batches", "tenant-a", request)
	var body ErrorResponse
	if err := json.Unmarshal(conflict.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode conflict: %v body=%s", err, conflict.Body.String())
	}
	if conflict.Code != http.StatusConflict || body.Code != ErrorCodeIdempotencyConflict || body.Retryable {
		t.Fatalf("conflict status = %d body=%#v", conflict.Code, body)
	}
}

type walSegmentFailureStore struct {
	storage.ObjectStore
	active          atomic.Bool
	cause           error
	failAfterAccept bool
}

func (s *walSegmentFailureStore) PutConditional(ctx context.Context, key string, data []byte, cond storage.PutCondition) (storage.ObjectMeta, error) {
	if strings.Contains(key, "/segments/") {
		if s.active.Load() {
			return storage.ObjectMeta{}, fmt.Errorf("%w: private-backend/%s", s.cause, key)
		}
		if s.failAfterAccept {
			s.active.Store(true)
		}
	}
	return s.ObjectStore.PutConditional(ctx, key, data, cond)
}

func TestHTTPIngestWALRuntimeFailures(t *testing.T) {
	for _, tt := range []struct {
		name      string
		cause     error
		status    int
		code      ErrorCode
		retryable bool
	}{
		{"lost_lease", storage.ErrLeaseHeld, http.StatusConflict, ErrorCodeLeaseHeld, true},
		{"storage_outage", storage.ErrObjectStoreUnavailable, http.StatusServiceUnavailable, ErrorCodeObjectStoreUnavailable, true},
		{"corrupt", storage.ErrIngestWALCorrupt, http.StatusInternalServerError, ErrorCodeInternal, false},
		{"unknown", errors.New("unknown WAL error"), http.StatusInternalServerError, ErrorCodeInternal, false},
	} {
		for _, phase := range []string{"accept", "prepare", "finalize"} {
			t.Run(tt.name+"/"+phase, func(t *testing.T) {
				store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
				defer store.StopBackground()
				objects := &walSegmentFailureStore{
					ObjectStore: storage.NewMemoryStore(), cause: tt.cause, failAfterAccept: phase == "prepare",
				}
				cfg := storage.DefaultIngestServiceConfig(t.TempDir())
				cfg.WAL.Objects = objects
				cfg.WAL.FsyncInterval = time.Millisecond
				cfg.OnGraphPublished = func(string) { objects.active.Store(true) }
				service, err := storage.OpenIngestService(store, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					if err := service.Close(ctx); !errors.Is(err, storage.ErrIngestWALFailed) {
						t.Errorf("close after WAL failure = %v", err)
					}
				}()
				objects.active.Store(phase == "accept")
				handler := (&Server{Store: store, Mode: "all", IngestService: service}).Handler()
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				body := `{"source":"agent","collector_id":"collector-a","batch_id":"wal-error","items":[{"entity":{"id":"host:1","kind":"host"}}]}`
				req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/ingest/batches", strings.NewReader(body))
				req.Header.Set("X-Tenant-ID", "tenant-a")
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Prefer", "wait=committed")
				rr := httptest.NewRecorder()
				handler.ServeHTTP(rr, req)
				var failure ErrorResponse
				decodeResponse(t, rr, &failure)
				if rr.Code != tt.status || failure.Code != tt.code || failure.Retryable != tt.retryable ||
					rr.Header().Get("X-GraphDB-Error-Code") != string(tt.code) || strings.Contains(rr.Body.String(), "private-backend") {
					t.Fatalf("WAL failure response: %d, %v, %+v", rr.Code, rr.Header(), failure)
				}
				wantLocation := ""
				if phase != "accept" {
					wantLocation = "/v1/ingest/batches/agent/collector-a/wal-error"
				}
				if location := rr.Header().Get("Location"); location != wantLocation {
					t.Fatalf("Location = %q, want %q", location, wantLocation)
				}
			})
		}
	}
}

type repairRequiredWALStore struct{ *storage.TenantStore }

func (s *repairRequiredWALStore) IngestDurableBatchWithHooks(context.Context, string, []storage.IngestBatchEntry, storage.IngestBatchHooks) ([]storage.IngestResult, error) {
	return nil, storage.ErrIngestRepairRequired
}

func TestHTTPWALCommittedWaitReturnsServiceFailure(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	config := storage.DefaultIngestServiceConfig(t.TempDir())
	config.FlushMaxRequests = 1
	config.WAL.FsyncInterval = time.Millisecond
	service, err := storage.OpenIngestService(&repairRequiredWALStore{store}, config)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := service.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	admission := NewWriteAdmission(1, 1, time.Second)
	server := &Server{Store: store, Mode: "all", IngestService: service, WriteAdmission: admission}
	body := `{"source":"agent","collector_id":"collector-a","batch_id":"repair","items":[{"entity":{"id":"host:1","kind":"host"}}]}`
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	request := httptest.NewRequest(http.MethodPost, "/v1/ingest/batches", strings.NewReader(body)).WithContext(ctx)
	request.Header.Set("X-Tenant-ID", "tenant-a")
	request.Header.Set("Prefer", "wait=committed")
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	var failure ErrorResponse
	if err := json.Unmarshal(response.Body.Bytes(), &failure); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusConflict || failure.Code != ErrorCodeRepairRequired || failure.Retryable {
		t.Fatalf("service failure response=%d %+v, want repair_required conflict", response.Code, failure)
	}
	if response.Header().Get("Location") == "" {
		t.Fatal("durable acceptance lost its status URL")
	}
	if admission.active.Load() != 0 || admission.waiting.Load() != 0 {
		t.Fatal("failed committed wait retained HTTP admission")
	}
}

func TestWriteIngestResultMapsAsynchronousFailures(t *testing.T) {
	for _, test := range []struct {
		code   ErrorCode
		status int
	}{
		{ErrorCodeIdempotencyConflict, http.StatusConflict},
		{ErrorCodeMutationBudget, http.StatusUnprocessableEntity},
	} {
		t.Run(string(test.code), func(t *testing.T) {
			result := storage.IngestResult{BatchID: "batch", Failed: 1, ErrorCode: string(test.code)}
			response := httptest.NewRecorder()
			WriteIngestResult(response, result)
			var body struct {
				Code      ErrorCode
				Retryable bool
				Detail    storage.IngestResult
			}
			if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
				t.Fatalf("decode receipt response: %v body=%s", err, response.Body.String())
			}
			if response.Code != test.status || body.Code != test.code || body.Retryable ||
				body.Detail.BatchID != result.BatchID || body.Detail.ErrorCode != result.ErrorCode || body.Detail.Failed != result.Failed {
				t.Fatalf("status=%d body=%+v", response.Code, body)
			}
		})
	}
}

func TestHTTPIngestSingleNodeStrictFailureStatusMappings(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	if _, err := store.PutSourcePolicy(ctx, "tenant-a", graph.SourcePolicy{
		DefaultPriority: 0,
		Sources: []graph.SourcePolicyItem{
			{Name: "manual", Priority: 1000},
			{Name: "agent", Priority: 100},
		},
	}); err != nil {
		t.Fatalf("put source policy: %v", err)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{
		ID: "host:1", Kind: "host", Source: "manual", Fields: graph.Fields{"state": "ready", "owner": "platform"},
	}}}, storage.CommitOptions{}); err != nil {
		t.Fatalf("seed entity: %v", err)
	}
	handler := (&Server{Store: store, Mode: "all"}).Handler()
	versionZero := int64(0)
	cases := []struct {
		name       string
		request    storage.IngestRequest
		wantStatus int
		wantCode   ErrorCode
	}{
		{
			name: "version conflict",
			request: storage.IngestRequest{
				Source: "agent", CollectorID: "collector-a", BatchID: "http-version-conflict", ExpectedVersion: &versionZero,
				Items: []storage.IngestItem{{ExternalID: "host-2", Entity: &graph.Entity{ID: "host:2", Kind: "host"}}},
			},
			wantStatus: http.StatusConflict, wantCode: ErrorCodeVersionConflict,
		},
		{
			name: "precondition failure",
			request: storage.IngestRequest{
				Source: "agent", CollectorID: "collector-a", BatchID: "http-precondition-failure",
				Preconditions: []storage.IngestPrecondition{{ResourceType: "entity", ID: "host:1", Field: "state", Op: "eq", Value: "absent"}},
				Items:         []storage.IngestItem{{ExternalID: "host-1", Entity: &graph.Entity{ID: "host:1", Kind: "host", Fields: graph.Fields{"state": "should-not-publish"}}}},
			},
			wantStatus: http.StatusPreconditionFailed, wantCode: ErrorCodePreconditionFailed,
		},
		{
			name: "atomic validation failure",
			request: storage.IngestRequest{
				Source: "agent", CollectorID: "collector-a", BatchID: "http-atomic-validation", FailureMode: storage.IngestFailureModeAtomic,
				Items: []storage.IngestItem{
					{ExternalID: "host-3", Entity: &graph.Entity{ID: "host:3", Kind: "host"}},
					{ExternalID: "invalid"},
				},
			},
			wantStatus: http.StatusUnprocessableEntity, wantCode: ErrorCodeAtomicValidationFailed,
		},
		{
			name: "atomic source suppression",
			request: storage.IngestRequest{
				Source: "agent", CollectorID: "collector-a", BatchID: "http-atomic-suppressed", FailureMode: storage.IngestFailureModeAtomic,
				Items: []storage.IngestItem{
					{ExternalID: "host-1", Entity: &graph.Entity{ID: "host:1", Kind: "host", Fields: graph.Fields{"owner": "collector"}}},
					{ExternalID: "host-4", Entity: &graph.Entity{ID: "host:4", Kind: "host", Fields: graph.Fields{"owner": "collector"}}},
				},
			},
			wantStatus: http.StatusConflict, wantCode: ErrorCodeAtomicSuppressed,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			response := serveJSON(handler, http.MethodPost, "/v1/ingest/batches", "tenant-a", testCase.request)
			if response.Code != testCase.wantStatus {
				t.Fatalf("status = %d body=%s, want %d", response.Code, response.Body.String(), testCase.wantStatus)
			}
			var body ErrorResponse
			if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
				t.Fatalf("decode error response: %v", err)
			}
			if body.Code != testCase.wantCode {
				t.Fatalf("error code = %q body=%s, want %q", body.Code, response.Body.String(), testCase.wantCode)
			}
		})
	}

	bestEffort := storage.IngestRequest{
		Source: "agent", CollectorID: "collector-a", BatchID: "http-best-effort",
		Items: []storage.IngestItem{
			{ExternalID: "host-5", Entity: &graph.Entity{ID: "host:5", Kind: "host"}},
			{ExternalID: "invalid"},
		},
	}
	response := serveJSON(handler, http.MethodPost, "/v1/ingest/batches", "tenant-a", bestEffort)
	if response.Code != http.StatusMultiStatus {
		t.Fatalf("best-effort status = %d body=%s, want 207", response.Code, response.Body.String())
	}
	var result storage.IngestResult
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode best-effort result: %v", err)
	}
	if result.Applied != 1 || result.Failed != 1 || result.Version == 0 {
		t.Fatalf("best-effort result = %#v, want partial success", result)
	}
}

func TestHTTPIngestWALPreferCommittedStrictFailureStatusMappings(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	if _, err := store.PutSourcePolicy(ctx, "tenant-a", graph.SourcePolicy{
		DefaultPriority: 0,
		Sources: []graph.SourcePolicyItem{
			{Name: "manual", Priority: 1000},
			{Name: "agent", Priority: 100},
		},
	}); err != nil {
		t.Fatalf("put source policy: %v", err)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{
		ID: "host:1", Kind: "host", Source: "manual", Fields: graph.Fields{"state": "ready", "owner": "platform"},
	}}}, storage.CommitOptions{}); err != nil {
		t.Fatalf("seed entity: %v", err)
	}
	config := storage.DefaultIngestServiceConfig(t.TempDir())
	config.WAL.FsyncInterval = time.Millisecond
	config.WAL.BufferBytes = 1024
	config.WAL.MaxBytes = 16 * 1024 * 1024
	config.QueueMemoryBytes = 4 << 20
	config.WAL.SegmentBytes = 1024 * 1024
	config.FlushInterval = time.Millisecond
	config.FlushMaxRequests = 1
	config.FlushTimeout = 5 * time.Second
	config.RetryInterval = time.Millisecond
	service, err := storage.OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := service.Close(closeCtx); err != nil {
			t.Fatalf("close ingest service: %v", err)
		}
	}()
	handler := (&Server{Store: store, Mode: "all", IngestService: service}).Handler()
	versionZero := int64(0)
	cases := []struct {
		name       string
		request    storage.IngestRequest
		wantStatus int
		wantCode   ErrorCode
	}{
		{
			name: "version conflict",
			request: storage.IngestRequest{
				Source: "agent", CollectorID: "collector-a", BatchID: "wal-version-conflict", ExpectedVersion: &versionZero,
				Items: []storage.IngestItem{{ExternalID: "host-2", Entity: &graph.Entity{ID: "host:2", Kind: "host"}}},
			},
			wantStatus: http.StatusConflict, wantCode: ErrorCodeVersionConflict,
		},
		{
			name: "precondition failure",
			request: storage.IngestRequest{
				Source: "agent", CollectorID: "collector-a", BatchID: "wal-precondition-failure",
				Preconditions: []storage.IngestPrecondition{{ResourceType: "entity", ID: "host:1", Field: "state", Op: "eq", Value: "absent"}},
				Items:         []storage.IngestItem{{ExternalID: "host-1", Entity: &graph.Entity{ID: "host:1", Kind: "host", Fields: graph.Fields{"state": "should-not-publish"}}}},
			},
			wantStatus: http.StatusPreconditionFailed, wantCode: ErrorCodePreconditionFailed,
		},
		{
			name: "atomic validation failure",
			request: storage.IngestRequest{
				Source: "agent", CollectorID: "collector-a", BatchID: "wal-atomic-validation", FailureMode: storage.IngestFailureModeAtomic,
				Items: []storage.IngestItem{
					{ExternalID: "host-3", Entity: &graph.Entity{ID: "host:3", Kind: "host"}},
					{ExternalID: "invalid"},
				},
			},
			wantStatus: http.StatusUnprocessableEntity, wantCode: ErrorCodeAtomicValidationFailed,
		},
		{
			name: "atomic source suppression",
			request: storage.IngestRequest{
				Source: "agent", CollectorID: "collector-a", BatchID: "wal-atomic-suppressed", FailureMode: storage.IngestFailureModeAtomic,
				Items: []storage.IngestItem{
					{ExternalID: "host-1", Entity: &graph.Entity{ID: "host:1", Kind: "host", Fields: graph.Fields{"owner": "collector"}}},
					{ExternalID: "host-4", Entity: &graph.Entity{ID: "host:4", Kind: "host", Fields: graph.Fields{"owner": "collector"}}},
				},
			},
			wantStatus: http.StatusConflict, wantCode: ErrorCodeAtomicSuppressed,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			requestJSON, err := json.Marshal(testCase.request)
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(http.MethodPost, "/v1/ingest/batches", bytes.NewReader(requestJSON))
			req.Header.Set("X-Tenant-ID", "tenant-a")
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Prefer", "wait=committed")
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, req)
			if response.Code != testCase.wantStatus {
				t.Fatalf("status = %d body=%s, want %d", response.Code, response.Body.String(), testCase.wantStatus)
			}
			var body ErrorResponse
			if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
				t.Fatalf("decode error response: %v", err)
			}
			if body.Code != testCase.wantCode {
				t.Fatalf("error code = %q body=%s, want %q", body.Code, response.Body.String(), testCase.wantCode)
			}
		})
	}

	request := storage.IngestRequest{
		Source: "agent", CollectorID: "collector-a", BatchID: "wal-best-effort",
		Items: []storage.IngestItem{
			{ExternalID: "host-5", Entity: &graph.Entity{ID: "host:5", Kind: "host"}},
			{ExternalID: "invalid"},
		},
	}
	requestJSON, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/ingest/batches", bytes.NewReader(requestJSON))
	req.Header.Set("X-Tenant-ID", "tenant-a")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Prefer", "wait=committed")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, req)
	if response.Code != http.StatusMultiStatus {
		t.Fatalf("best-effort status = %d body=%s, want 207", response.Code, response.Body.String())
	}
	var result storage.IngestResult
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode best-effort result: %v", err)
	}
	if result.Applied != 1 || result.Failed != 1 || result.Version == 0 {
		t.Fatalf("best-effort result = %#v, want partial success", result)
	}
}

func TestHTTPIngestWALMetricsLogsAndTraceLinks(t *testing.T) {
	recorder := installSpanRecorder(t)
	var logs bytes.Buffer
	obs := observability.New(&logs, 0)
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	config := storage.DefaultIngestServiceConfig(t.TempDir())
	config.WAL.FsyncInterval = time.Millisecond
	config.WAL.BufferBytes = 1024
	config.WAL.MaxBytes = 16 * 1024 * 1024
	config.QueueMemoryBytes = 4 << 20
	config.WAL.SegmentBytes = 1024 * 1024
	config.FlushInterval = time.Hour
	config.FlushMaxRequests = 2
	config.FlushTimeout = 5 * time.Second
	config.Observer = obs.Metrics
	config.Logger = obs.Logger
	service, err := storage.OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	serviceClosed := false
	defer func() {
		if serviceClosed {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := service.Close(ctx); err != nil {
			t.Fatalf("close ingest service: %v", err)
		}
	}()
	handler := (&Server{
		Store:         store,
		Mode:          "all",
		IngestService: service,
		Observability: obs,
	}).Handler()

	request := storage.IngestRequest{
		Source:      "agent",
		CollectorID: "collector-observed",
		BatchID:     "batch-observed",
		Items: []storage.IngestItem{{
			Entity: &graph.Entity{ID: "host:observed", Kind: "host"},
		}},
	}
	accepted := serveJSON(handler, http.MethodPost, "/v1/ingest/batches", "tenant-observed", request)
	if accepted.Code != http.StatusAccepted {
		t.Fatalf("accepted status = %d body=%s", accepted.Code, accepted.Body.String())
	}
	location := accepted.Header().Get("Location")
	status := serveJSON(handler, http.MethodGet, location, "tenant-observed", nil)
	if status.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", status.Code, status.Body.String())
	}
	var statusBody storage.IngestBatchStatus
	if err := json.Unmarshal(status.Body.Bytes(), &statusBody); err != nil {
		t.Fatal(err)
	}
	if statusBody.State != storage.IngestStateAccepted {
		t.Fatalf("status state = %q", statusBody.State)
	}
	if bytes.Contains(obs.Metrics.SnapshotPrometheus(), []byte("graphdb_ingest_wal_terminal_duration_seconds_count")) {
		t.Fatal("pending WAL batch was counted as terminal")
	}

	flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := service.FlushTenant(flushCtx, "tenant-observed"); err != nil {
		t.Fatalf("flush tenant: %v", err)
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := service.Close(closeCtx); err != nil {
		closeCancel()
		t.Fatalf("close ingest service: %v", err)
	}
	closeCancel()
	serviceClosed = true

	metricsRequest := httptest.NewRequest(http.MethodGet, "/v1/metrics", nil)
	metricsResponse := httptest.NewRecorder()
	handler.ServeHTTP(metricsResponse, metricsRequest)
	if metricsResponse.Code != http.StatusOK {
		t.Fatalf("metrics status = %d body=%s", metricsResponse.Code, metricsResponse.Body.String())
	}
	metrics := metricsResponse.Body.String()
	for _, want := range []string{
		`graphdb_http_request_duration_seconds_count{method="POST",route="POST /v1/ingest/batches",status="202"} 1`,
		`graphdb_ingest_wal_terminal_duration_seconds_count{state="committed"} 1`,
		`graphdb_ingest_wal_append_total{record_type="accepted",status="ok"} 1`,
		`graphdb_ingest_wal_fsync_total{status="ok"}`,
		`graphdb_ingest_queue_pending_requests 0`,
		`graphdb_ingest_queue_cache_hits_total 1`,
		`graphdb_ingest_queue_cache_evictions_total 1`,
		`graphdb_ingest_flush_total{status="ok"} 1`,
		`graphdb_ingest_flush_manifest_publishes_count{status="ok"} 1`,
		`graphdb_ingest_wal_recovery_total{status="ok"} 1`,
		`graphdb_object_store_available 1`,
		`graphdb_build_info{`,
		`graphdb_go_heap_objects_bytes`,
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("metrics missing %q:\n%s", want, metrics)
		}
	}
	for _, line := range strings.Split(metrics, "\n") {
		if (strings.HasPrefix(line, "graphdb_ingest_wal_") ||
			strings.HasPrefix(line, "graphdb_ingest_queue_") ||
			strings.HasPrefix(line, "graphdb_ingest_flush_")) &&
			strings.Contains(line, "tenant=") {
			t.Fatalf("ingest WAL metric has high-cardinality tenant label: %s", line)
		}
	}

	logOutput := logs.String()
	for _, want := range []string{
		`"event":"ingest_wal_recovery"`,
		`"event":"ingest_wal_accepted"`,
		`"event":"ingest_flush_started"`,
		`"event":"ingest_flush_completed"`,
		`"event":"ingest_wal_shutdown_completed"`,
		`"tenant":"tenant-observed"`,
		`"trace_id":`,
		`"flush_trace_id":`,
		`"flush_id":`,
		`"first_lsn":1`,
		`"last_lsn":1`,
		`"lsn":`,
	} {
		if !strings.Contains(logOutput, want) {
			t.Fatalf("logs missing %q:\n%s", want, logOutput)
		}
	}

	spans := recorder.Ended()
	apiSpan := requireRecordedSpan(t, spans, "graphdb.ingest.http")
	acceptHTTPSpan := requireRecordedSpan(t, spans, "graphdb.ingest.accept_wal")
	acceptSpan := requireRecordedSpan(t, spans, "graphdb.storage.ingest.accept")
	prepareSpan := requireRecordedSpan(t, spans, "graphdb.storage.ingest.accept.prepare")
	appendSpan := requireRecordedSpan(t, spans, "graphdb.storage.ingest_wal.append")
	enqueueSpan := requireRecordedSpan(t, spans, "graphdb.storage.ingest.accept.enqueue")
	groupSpan := requireRecordedSpan(t, spans, "graphdb.storage.ingest_wal.write_group")
	flushSpan := requireRecordedSpan(t, spans, "graphdb.storage.ingest.flush")
	batchSpan := requireRecordedSpan(t, spans, "graphdb.storage.ingest.batch")
	publishSpan := requireRecordedSpan(t, spans, "graphdb.storage.ingest.publish")
	metadataSpan := requireRecordedSpan(t, spans, "graphdb.storage.ingest.finalize_metadata")

	if acceptHTTPSpan.Parent().SpanID() != apiSpan.SpanContext().SpanID() {
		t.Fatalf("HTTP accept parent = %s, want API span %s", acceptHTTPSpan.Parent().SpanID(), apiSpan.SpanContext().SpanID())
	}
	if acceptSpan.Parent().SpanID() != acceptHTTPSpan.SpanContext().SpanID() {
		t.Fatalf("storage accept parent = %s, want HTTP accept span %s", acceptSpan.Parent().SpanID(), acceptHTTPSpan.SpanContext().SpanID())
	}
	if prepareSpan.Parent().SpanID() != acceptSpan.SpanContext().SpanID() || enqueueSpan.Parent().SpanID() != acceptSpan.SpanContext().SpanID() {
		t.Fatal("accept prepare/enqueue spans do not retain the storage accept parent")
	}
	if appendSpan.Parent().SpanID() != acceptSpan.SpanContext().SpanID() {
		t.Fatalf("append parent = %s, want accept span %s", appendSpan.Parent().SpanID(), acceptSpan.SpanContext().SpanID())
	}
	if batchSpan.Parent().SpanID() != flushSpan.SpanContext().SpanID() {
		t.Fatalf("batch parent = %s, want flush span %s", batchSpan.Parent().SpanID(), flushSpan.SpanContext().SpanID())
	}
	if publishSpan.Parent().SpanID() != batchSpan.SpanContext().SpanID() {
		t.Fatalf("publish parent = %s, want batch span %s", publishSpan.Parent().SpanID(), batchSpan.SpanContext().SpanID())
	}
	if metadataSpan.Parent().SpanID() != batchSpan.SpanContext().SpanID() {
		t.Fatalf("metadata parent = %s, want batch span %s", metadataSpan.Parent().SpanID(), batchSpan.SpanContext().SpanID())
	}
	assertSpanAttribute(t, flushSpan, "graphdb.ingest.flush.first_lsn", int64(1))
	assertSpanAttribute(t, flushSpan, "graphdb.ingest.flush.last_lsn", int64(1))
	assertSpanAttribute(t, groupSpan, "graphdb.ingest.wal.first_lsn", int64(1))
	assertSpanAttribute(t, groupSpan, "graphdb.ingest.wal.last_lsn", int64(1))
	flushID := ""
	for _, item := range flushSpan.Attributes() {
		if string(item.Key) == "graphdb.ingest.flush.id" {
			flushID = item.Value.AsString()
		}
	}
	if flushID == "" {
		t.Fatal("flush span is missing its durable flush ID")
	}
	if !spanHasLink(flushSpan, acceptSpan.SpanContext().SpanID()) {
		t.Fatalf("flush span does not link accepted request span %s", acceptSpan.SpanContext().SpanID())
	}
	if !spanHasLink(groupSpan, appendSpan.SpanContext().SpanID()) {
		t.Fatalf("WAL write group does not link append span %s", appendSpan.SpanContext().SpanID())
	}
}

func spanHasLink(span interface {
	Links() []sdktrace.Link
}, spanID trace.SpanID) bool {
	for _, link := range span.Links() {
		if link.SpanContext.SpanID() == spanID {
			return true
		}
	}
	return false
}

func TestHTTPWALCapacityPressurePreservesRetryContract(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	config := storage.DefaultIngestServiceConfig(t.TempDir())
	config.FlushInterval = time.Hour
	config.QueueMemoryBytes = 2500
	config.WAL.SegmentBytes = 4096
	config.WAL.MaxBytes = 4096
	config.WAL.ControlReserveBytes = 512
	service, err := storage.OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close(context.Background())
	handler := (&Server{Store: store, Mode: "all", IngestService: service}).Handler()
	first := storage.IngestRequest{
		Source: "agent", CollectorID: "collector", BatchID: "seed-fill",
		Items: []storage.IngestItem{{Entity: &graph.Entity{ID: "host:seed", Kind: "host", Fields: graph.Fields{"pad": strings.Repeat("x", 900)}}}},
	}
	if seed := serveJSON(handler, http.MethodPost, "/v1/ingest/batches?async=true", "tenant-a", first); seed.Code != http.StatusAccepted {
		t.Fatalf("seed batch rejected: %d %s", seed.Code, seed.Body.String())
	}
	request := storage.IngestRequest{
		Source: "agent", CollectorID: "collector", BatchID: "wal-full",
		Items: []storage.IngestItem{{Entity: &graph.Entity{ID: "host:full", Kind: "host", Fields: graph.Fields{"pad": strings.Repeat("y", 2000)}}}},
	}
	response := serveJSON(handler, http.MethodPost, "/v1/ingest/batches?async=true", "tenant-a", request)
	var body struct {
		Retryable bool `json:"retryable"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusTooManyRequests || response.Header().Get("Retry-After") == "" || !body.Retryable {
		t.Fatalf("WAL capacity pressure classified as a permanent input error: %d %s", response.Code, response.Body.String())
	}
	status := serveJSON(handler, http.MethodGet, "/v1/ingest/batches/agent/collector/wal-full", "tenant-a", nil)
	if status.Code != http.StatusNotFound {
		t.Fatalf("rejected request was accepted: %d %s", status.Code, status.Body.String())
	}
	if !service.Readiness().Ready {
		t.Fatal("WAL capacity rejection failed the WAL writer")
	}
}

type unreadIngestBody struct{ reads int }

func (b *unreadIngestBody) Read(p []byte) (int, error) { b.reads++; return 0, context.Canceled }
func (b *unreadIngestBody) Close() error               { return nil }
func TestIngestAdmissionPrecedesBodyDecode(t *testing.T) {
	for _, wal := range []bool{false, true} {
		store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
		admission := NewWriteAdmission(1, 1, time.Millisecond)
		release, _, err := admission.Acquire(context.Background(), "tenant-a")
		if err != nil {
			t.Fatal(err)
		}
		server := &Server{Store: store, Mode: "all", WriteAdmission: admission}
		if wal {
			server.IngestService = &storage.IngestService{}
		}
		body := &unreadIngestBody{}
		request := httptest.NewRequest(http.MethodPost, "/v1/ingest/batches", body)
		request.Header.Set("X-Tenant-ID", "tenant-a")
		rr := httptest.NewRecorder()
		server.ingest(rr, request)
		release()
		if rr.Code != http.StatusTooManyRequests || body.reads != 0 {
			t.Fatalf("wal=%v status=%d body reads=%d", wal, rr.Code, body.reads)
		}
	}
}
func TestUnroutedAndUnknownTenantsAreNotMonitored(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	server := &Server{Store: store, Mode: "all"}
	handler := server.Handler()
	for _, tenant := range []string{"../invalid", "unknown"} {
		serveJSON(handler, http.MethodGet, "/does-not-exist", tenant, nil)
		serveJSON(handler, http.MethodGet, "/v1/readiness", tenant, nil)
	}
	if got := server.obs().Tenants(); len(got) != 0 {
		t.Fatalf("untrusted tenants registered: %v", got)
	}
	if _, err := store.Commit(context.Background(), "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}, storage.CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	serveJSON(handler, http.MethodGet, "/v1/entities", "tenant-a", nil)
	if !server.obs().HasTenant("tenant-a") {
		t.Fatal("existing tenant was not registered")
	}
}

func TestHTTPWALAcceptsAndReplaysDuringPublicationBackpressure(t *testing.T) {
	for _, reason := range []string{"commit_tail", "cas_conflicts", "object_errors"} {
		t.Run(reason, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
			for i := 0; i < 2; i++ {
				if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:seed", Kind: "host", Fields: graph.Fields{"revision": i}}}}, storage.CommitOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			pressureConfig := storage.BackpressureConfig{CASConflictThreshold: 1, CASConflictWindow: time.Hour, ObjectErrorThreshold: 1, ObjectErrorWindow: time.Hour}
			if reason == "commit_tail" {
				pressureConfig.MaxCommitTail = 1
			}
			pressure := storage.NewWritePressure(pressureConfig)
			store.Backpressure = pressure
			config := storage.DefaultIngestServiceConfig(t.TempDir())
			config.FlushInterval, config.FlushMaxRequests = time.Hour, 100
			service, err := storage.OpenIngestService(store, config)
			if err != nil {
				t.Fatal(err)
			}
			closePending := func() {
				stopCtx, stop := context.WithCancel(context.Background())
				stop()
				_ = service.Close(stopCtx)
			}
			defer closePending()
			handler := (&Server{Store: store, Mode: "all", IngestService: service, WriteAdmission: NewWriteAdmission(1, 1, 2*time.Second)}).Handler()
			request := storage.IngestRequest{Source: "agent", CollectorID: "c", BatchID: "first", Items: []storage.IngestItem{{Entity: &graph.Entity{ID: "host:first", Kind: "host"}}}}
			first := serveJSON(handler, http.MethodPost, "/v1/ingest/batches", "tenant-a", request)
			if first.Code != http.StatusAccepted {
				t.Fatalf("initial acceptance: %d %s", first.Code, first.Body)
			}
			switch reason {
			case "cas_conflicts":
				pressure.RecordManifestCASConflict("tenant-a")
			case "object_errors":
				pressure.RecordObjectOperation(time.Millisecond, storage.ErrObjectStoreUnavailable)
			}
			if err := store.CheckWriteBackpressure(ctx, "tenant-a"); err == nil {
				t.Fatal("test failed to establish publication pressure")
			}
			replay := serveJSON(handler, http.MethodPost, "/v1/ingest/batches", "tenant-a", request)
			if replay.Code != http.StatusAccepted || replay.Body.String() != first.Body.String() {
				t.Fatalf("replay lost original acknowledgement: first=%s replay=%d %s", first.Body, replay.Code, replay.Body)
			}
			request.BatchID = "second"
			request.Items[0].Entity = &graph.Entity{ID: "host:second", Kind: "host"}
			next := serveJSON(handler, http.MethodPost, "/v1/ingest/batches", "tenant-a", request)
			if next.Code != http.StatusAccepted {
				t.Fatalf("new WAL acceptance: %d %s", next.Code, next.Body)
			}
			direct := (&Server{Store: store, Mode: "all"}).Handler()
			if response := serveJSON(direct, http.MethodPost, "/v1/ingest/batches", "tenant-a", request); response.Code != http.StatusTooManyRequests {
				t.Fatalf("direct ingest bypassed pressure: %d %s", response.Code, response.Body)
			}
			flushCtx, stop := context.WithTimeout(ctx, 50*time.Millisecond)
			err = service.FlushTenant(flushCtx, "tenant-a")
			stop()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("publication should still wait: %v", err)
			}
			manifest, err := store.CurrentManifest(ctx, "tenant-a")
			if err != nil || manifest.Version != 2 {
				t.Fatalf("WAL bypassed publication pressure: version=%d err=%v", manifest.Version, err)
			}
			closePending()
			store.Backpressure = nil // No workers remain; simulate pressure recovery at restart.
			recovered, err := storage.OpenIngestService(store, config)
			if err != nil {
				t.Fatal(err)
			}
			defer recovered.Close(ctx)
			if err := recovered.FlushTenant(ctx, "tenant-a"); err != nil {
				t.Fatal(err)
			}
			g, manifest, err := store.Load(ctx, "tenant-a")
			if err != nil || manifest.Version != 4 || g.Entities.Len() != 3 {
				t.Fatalf("accepted WAL was not recovered exactly once: version=%d err=%v", manifest.Version, err)
			}
		})
	}
}

func TestWALWindowRespectsSharedCapacityAndPressure(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	defer store.StopBackground()
	store.Backpressure = storage.NewWritePressure(storage.BackpressureConfig{MaxObjectsPerTenant: 500})
	cfg := storage.DefaultIngestServiceConfig("window")
	cfg.FlushInterval = time.Hour
	svc, err := storage.OpenIngestService(store, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close(context.Background())
	a := NewWriteAdmission(3, 1, 30*time.Millisecond)
	a.ConfigureWAL(2)
	handler := (&Server{Store: store, Mode: "all", IngestService: svc, WriteAdmission: a}).Handler()
	do := func(tenant string, want int) {
		t.Helper()
		req := storage.IngestRequest{Source: "agent", CollectorID: "collector", BatchID: "batch", Items: []storage.IngestItem{{Entity: &graph.Entity{ID: "host:1", Kind: "host"}}}}
		response := serveJSON(handler, http.MethodPost, "/v1/ingest/batches", tenant, req)
		if response.Code != want {
			t.Fatalf("%s: got %d, want %d: %s", tenant, response.Code, want, response.Body)
		}
	}
	ctx := t.Context()
	write, _, err := a.Acquire(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	defer write()
	one, _, err := a.acquireFor(ctx, "tenant-a", time.Second, svc.WALUnderPressure)
	if err != nil {
		t.Fatal(err)
	}
	defer one.release()
	do("tenant-a", http.StatusAccepted)
	two, _, err := a.acquireFor(ctx, "tenant-a", time.Second, svc.WALUnderPressure)
	if err != nil {
		t.Fatal(err)
	}
	defer two.release()
	do("tenant-b", http.StatusTooManyRequests) // shared global capacity
	two.release()
	store.Backpressure.RecordTenantUsage("tenant-a", 500, 0)
	do("tenant-a", http.StatusTooManyRequests)
	store.Backpressure.RecordTenantUsage("tenant-a", 0, 0)
	do("tenant-a", http.StatusAccepted)
	one.release()
	write()
	if a.active.Load() != 0 || a.waiting.Load() != 0 || len(a.wal.tenants) != 0 {
		t.Fatal("WAL permits leaked after timeout and retry")
	}
}
