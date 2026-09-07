package httpapi

import (
	"context"
	"io"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/observability"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestHTTPCommitBackpressureReturns429(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	pressure := storage.NewWritePressure(storage.BackpressureConfig{ObjectLatencyThreshold: time.Millisecond})
	pressure.RecordObjectLatency(2 * time.Millisecond)
	store.Backpressure = pressure
	obs := observability.New(io.Discard, time.Second)
	handler := (&Server{
		Store: store, Mode: "all", WriteAdmission: NewWriteAdmission(1, 1, time.Second), Observability: obs,
	}).Handler()

	rr := serveJSON(handler, httpMethodPost, "/v1/commits", "tenant-a", CommitRequest{Mutations: graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}})
	body := rr.Body.String()
	if rr.Code != 429 || rr.Header().Get("Retry-After") != "2" {
		t.Fatalf("status=%d retry=%q body=%s", rr.Code, rr.Header().Get("Retry-After"), body)
	}
	if !strings.Contains(body, `"error":"write backpressure"`) ||
		!strings.Contains(body, `"code":"object_store_unavailable"`) ||
		!strings.Contains(body, `"retryable":true`) ||
		!strings.Contains(body, `"detail"`) ||
		!strings.Contains(body, `"code":"object_store_latency_high"`) {
		t.Fatalf("body = %s, want backpressure envelope", body)
	}
	metrics := string(obs.Metrics.SnapshotPrometheus())
	if !strings.Contains(metrics, `graphdb_write_backpressure_total{tenant="tenant-a",reason="object_store_latency_high"} 1`) {
		t.Fatalf("metrics missing backpressure count:\n%s", metrics)
	}
}

func TestHTTPCommitReusesWriteBackpressureCheck(t *testing.T) {
	objects := &countBackpressureStore{ObjectStore: storage.NewMemoryStore()}
	store := storage.NewTenantStore(objects, "test")
	store.Backpressure = storage.NewWritePressure(storage.BackpressureConfig{})
	handler := (&Server{
		Store: store, Mode: "all", WriteAdmission: NewWriteAdmission(1, 1, time.Second),
	}).Handler()

	rr := serveJSON(handler, httpMethodPost, "/v1/commits", "tenant-a", CommitRequest{Mutations: graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}})
	if rr.Code != 200 {
		t.Fatalf("status=%d body=%s", rr.Code, rr.Body.String())
	}
	if got := objects.indexMarkerReads(); got != 1 {
		t.Fatalf("index marker reads = %d, want one backpressure scan", got)
	}
}

func TestHTTPWriteAdmissionQueueTimeoutReturns429(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	store.Backpressure = storage.NewWritePressure(storage.BackpressureConfig{})
	admission := NewWriteAdmission(1, 1, time.Millisecond)
	release, _, err := admission.Acquire(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("pre-acquire: %v", err)
	}
	defer release()
	handler := (&Server{Store: store, Mode: "all", WriteAdmission: admission}).Handler()

	rr := serveJSON(handler, httpMethodPost, "/v1/commits", "tenant-a", CommitRequest{Mutations: graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}})
	body := rr.Body.String()
	if rr.Code != 429 || !strings.Contains(body, `"code":"write_admission_queue_timeout"`) {
		t.Fatalf("status=%d body=%s, want admission backpressure", rr.Code, body)
	}
}

func TestHTTPCommitWriteQueueTimeoutOverrideAllowsLongerWait(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	store.Backpressure = storage.NewWritePressure(storage.BackpressureConfig{})
	admission := NewWriteAdmission(1, 1, time.Millisecond)
	release, _, err := admission.Acquire(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("pre-acquire: %v", err)
	}
	released := make(chan struct{})
	go func() {
		time.Sleep(20 * time.Millisecond)
		release()
		close(released)
	}()
	handler := (&Server{Store: store, Mode: "all", WriteAdmission: admission}).Handler()

	rr := serveJSON(handler, httpMethodPost, "/v1/commits?write_queue_timeout_ms=250", "tenant-a", CommitRequest{Mutations: graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}})
	<-released
	if rr.Code != 200 {
		t.Fatalf("status=%d body=%s, want commit after overridden queue wait", rr.Code, rr.Body.String())
	}
}

func TestHTTPCommitWriteQueueTimeoutOverrideShortensWait(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	store.Backpressure = storage.NewWritePressure(storage.BackpressureConfig{})
	admission := NewWriteAdmission(1, 1, time.Second)
	release, _, err := admission.Acquire(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("pre-acquire: %v", err)
	}
	defer release()
	handler := (&Server{Store: store, Mode: "all", WriteAdmission: admission}).Handler()

	rr := serveJSON(handler, httpMethodPost, "/v1/commits?write_queue_timeout_ms=1", "tenant-a", CommitRequest{Mutations: graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}})
	body := rr.Body.String()
	if rr.Code != 429 || !strings.Contains(body, `"code":"write_admission_queue_timeout"`) || !strings.Contains(body, `"threshold":1`) {
		t.Fatalf("status=%d body=%s, want one millisecond admission timeout", rr.Code, body)
	}
}

func TestHTTPCommitRejectsInvalidWriteQueueTimeout(t *testing.T) {
	tests := []string{
		"/v1/commits?write_queue_timeout_ms=",
		"/v1/commits?write_queue_timeout_ms=-1",
		"/v1/commits?write_queue_timeout_ms=abc",
		"/v1/commits?write_queue_timeout_ms=1&write_queue_timeout_ms=2",
		"/v1/commits?write_queue_timeout_ms=9223372036854775807",
	}
	for _, path := range tests {
		t.Run(path, func(t *testing.T) {
			handler := (&Server{
				Store: storage.NewTenantStore(storage.NewMemoryStore(), "test"), Mode: "all",
				WriteAdmission: NewWriteAdmission(1, 1, time.Second),
			}).Handler()
			rr := serveJSON(handler, httpMethodPost, path, "tenant-a", CommitRequest{})
			body := rr.Body.String()
			if rr.Code != 400 || !strings.Contains(body, `"code":"bad_request"`) || !strings.Contains(body, writeQueueTimeoutParameter) {
				t.Fatalf("status=%d body=%s, want invalid parameter response", rr.Code, body)
			}
		})
	}
}

func TestWriteQueueTimeoutFromRequestPreservesExplicitZero(t *testing.T) {
	r := httptest.NewRequest(httpMethodPost, "/v1/commits?write_queue_timeout_ms=0", nil)
	timeout, err := writeQueueTimeoutFromRequest(r)
	if err != nil {
		t.Fatalf("parse timeout: %v", err)
	}
	if timeout == nil || *timeout != 0 {
		t.Fatalf("timeout = %v, want explicit zero override", timeout)
	}
}

func TestHTTPIngestBackpressureReturns429WithoutFailedItems(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	pressure := storage.NewWritePressure(storage.BackpressureConfig{ObjectLatencyThreshold: time.Millisecond})
	pressure.RecordObjectLatency(2 * time.Millisecond)
	store.Backpressure = pressure
	handler := (&Server{Store: store, Mode: "all", WriteAdmission: NewWriteAdmission(1, 1, time.Second)}).Handler()

	rr := serveJSON(handler, httpMethodPost, "/v1/ingest/batches", "tenant-a", storage.IngestRequest{
		Source: "agent", CollectorID: "collector-a",
		Items: []storage.IngestItem{{Entity: &graph.Entity{ID: "host:a", Kind: "host"}}},
	})
	body := rr.Body.String()
	if rr.Code != 429 || strings.Contains(body, `"failed"`) {
		t.Fatalf("status=%d body=%s, want 429 without ingest failures", rr.Code, body)
	}
}

func TestHTTPCommitTenantObjectCountBackpressureReturns429(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	pressure := storage.NewWritePressure(storage.BackpressureConfig{MaxObjectsPerTenant: 10})
	pressure.RecordTenantUsage("tenant-a", 10, 1024)
	store.Backpressure = pressure
	handler := (&Server{Store: store, Mode: "all", WriteAdmission: NewWriteAdmission(1, 1, time.Second)}).Handler()

	rr := serveJSON(handler, httpMethodPost, "/v1/commits", "tenant-a", CommitRequest{Mutations: graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}})
	body := rr.Body.String()
	if rr.Code != 429 || !strings.Contains(body, `"code":"write_backpressure"`) || !strings.Contains(body, `"code":"tenant_object_count_high"`) {
		t.Fatalf("status=%d body=%s, want object count backpressure", rr.Code, body)
	}
}

func TestHTTPCommitWriteExecutionTimeoutReturnsGatewayTimeout(t *testing.T) {
	store := storage.NewTenantStore(&slowConditionalPutStore{ObjectStore: storage.NewMemoryStore(), delay: 50 * time.Millisecond}, "test")
	handler := (&Server{
		Store: store, Mode: "all", WriteAdmission: NewWriteAdmission(1, 1, time.Second), WriteExecutionTimeout: time.Millisecond,
	}).Handler()

	rr := serveJSON(handler, httpMethodPost, "/v1/commits", "tenant-a", CommitRequest{Mutations: graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}})
	body := rr.Body.String()
	if rr.Code != 504 || !strings.Contains(body, `"code":"request_timeout"`) || !strings.Contains(body, `"retryable":true`) {
		t.Fatalf("status=%d body=%s, want request timeout", rr.Code, body)
	}
}

func TestHTTPCommitWriteExecutionTimeoutOverrideAllowsLongerExecution(t *testing.T) {
	store := storage.NewTenantStore(&slowConditionalPutStore{ObjectStore: storage.NewMemoryStore(), delay: 20 * time.Millisecond}, "test")
	handler := (&Server{
		Store: store, Mode: "all", WriteAdmission: NewWriteAdmission(1, 1, time.Second), WriteExecutionTimeout: time.Millisecond,
	}).Handler()

	rr := serveJSON(handler, httpMethodPost, "/v1/commits?write_execution_timeout_ms=250", "tenant-a", CommitRequest{Mutations: graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}})
	if rr.Code != 200 {
		t.Fatalf("status=%d body=%s, want commit with overridden execution timeout", rr.Code, rr.Body.String())
	}
}

func TestHTTPCommitWriteExecutionTimeoutZeroDisablesDefault(t *testing.T) {
	store := storage.NewTenantStore(&slowConditionalPutStore{ObjectStore: storage.NewMemoryStore(), delay: 20 * time.Millisecond}, "test")
	handler := (&Server{
		Store: store, Mode: "all", WriteAdmission: NewWriteAdmission(1, 1, time.Second), WriteExecutionTimeout: time.Millisecond,
	}).Handler()

	rr := serveJSON(handler, httpMethodPost, "/v1/commits?write_execution_timeout_ms=0", "tenant-a", CommitRequest{Mutations: graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}})
	if rr.Code != 200 {
		t.Fatalf("status=%d body=%s, want execution deadline disabled for request", rr.Code, rr.Body.String())
	}
}

func TestHTTPCommitWriteExecutionTimeoutOverrideShortensExecution(t *testing.T) {
	store := storage.NewTenantStore(&slowConditionalPutStore{ObjectStore: storage.NewMemoryStore(), delay: 50 * time.Millisecond}, "test")
	handler := (&Server{
		Store: store, Mode: "all", WriteAdmission: NewWriteAdmission(1, 1, time.Second), WriteExecutionTimeout: time.Second,
	}).Handler()

	rr := serveJSON(handler, httpMethodPost, "/v1/commits?write_execution_timeout_ms=1", "tenant-a", CommitRequest{Mutations: graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}})
	body := rr.Body.String()
	if rr.Code != 504 || !strings.Contains(body, `"code":"request_timeout"`) {
		t.Fatalf("status=%d body=%s, want request-level execution timeout", rr.Code, body)
	}
}

func TestHTTPCommitRejectsInvalidWriteExecutionTimeout(t *testing.T) {
	tests := []string{
		"/v1/commits?write_execution_timeout_ms=",
		"/v1/commits?write_execution_timeout_ms=-1",
		"/v1/commits?write_execution_timeout_ms=abc",
		"/v1/commits?write_execution_timeout_ms=1&write_execution_timeout_ms=2",
		"/v1/commits?write_execution_timeout_ms=9223372036854775807",
	}
	for _, path := range tests {
		t.Run(path, func(t *testing.T) {
			handler := (&Server{
				Store: storage.NewTenantStore(storage.NewMemoryStore(), "test"), Mode: "all",
				WriteAdmission: NewWriteAdmission(1, 1, time.Second), WriteExecutionTimeout: time.Second,
			}).Handler()
			rr := serveJSON(handler, httpMethodPost, path, "tenant-a", CommitRequest{})
			body := rr.Body.String()
			if rr.Code != 400 || !strings.Contains(body, `"code":"bad_request"`) || !strings.Contains(body, writeExecutionTimeoutParameter) {
				t.Fatalf("status=%d body=%s, want invalid parameter response", rr.Code, body)
			}
		})
	}
}

func TestWriteExecutionTimeoutFromRequestPreservesExplicitZero(t *testing.T) {
	r := httptest.NewRequest(httpMethodPost, "/v1/commits?write_execution_timeout_ms=0", nil)
	timeout, err := writeExecutionTimeoutFromRequest(r)
	if err != nil {
		t.Fatalf("parse timeout: %v", err)
	}
	if timeout == nil || *timeout != 0 {
		t.Fatalf("timeout = %v, want explicit zero override", timeout)
	}
}

func TestHTTPIngestWriteExecutionTimeoutReturnsGatewayTimeout(t *testing.T) {
	store := storage.NewTenantStore(&slowConditionalPutStore{ObjectStore: storage.NewMemoryStore(), delay: 50 * time.Millisecond}, "test")
	handler := (&Server{
		Store: store, Mode: "all", WriteAdmission: NewWriteAdmission(1, 1, time.Second), WriteExecutionTimeout: time.Millisecond,
	}).Handler()

	rr := serveJSON(handler, httpMethodPost, "/v1/ingest/batches", "tenant-a", storage.IngestRequest{
		Source: "agent", CollectorID: "collector-a",
		Items: []storage.IngestItem{{Entity: &graph.Entity{ID: "host:a", Kind: "host"}}},
	})
	body := rr.Body.String()
	if rr.Code != 504 || !strings.Contains(body, `"code":"request_timeout"`) || strings.Contains(body, `"failed"`) {
		t.Fatalf("status=%d body=%s, want request timeout without failed items", rr.Code, body)
	}
}

func TestHTTPCommitIdempotencyReservationTimeoutDoesNotApply(t *testing.T) {
	objects := &timeoutMatchingPutStore{
		ObjectStore: storage.NewMemoryStore(),
		contains:    "/idempotency/commits/",
		hit:         make(chan struct{}),
	}
	store := storage.NewTenantStore(objects, "test")
	handler := (&Server{
		Store: store, Mode: "all", WriteAdmission: NewWriteAdmission(1, 1, time.Second), WriteExecutionTimeout: 5 * time.Second,
	}).Handler()

	rr := serveJSON(handler, httpMethodPost, "/v1/commits", "tenant-a", CommitRequest{
		IdempotencyKey: "idem-timeout",
		Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:after-apply", Kind: "host"}},
		},
	})
	select {
	case <-objects.hit:
	default:
		t.Fatal("idempotency reservation timeout did not reach the injected storage boundary")
	}
	body := rr.Body.String()
	if rr.Code != 504 || !strings.Contains(body, `"code":"request_timeout"`) || !strings.Contains(body, `"retryable":true`) || strings.Contains(body, `"code":"internal_error"`) {
		t.Fatalf("status=%d body=%s, want reservation request timeout", rr.Code, body)
	}
	g, manifest, err := store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if manifest.Version != 0 {
		t.Fatalf("manifest version = %d, want no published commit", manifest.Version)
	}
	if _, ok := g.GetEntity("host:after-apply"); ok {
		t.Fatal("commit must not apply when its idempotency reservation times out")
	}
}

func TestHTTPIngestTimeoutAfterApplyReturnsGatewayTimeout(t *testing.T) {
	objects := &timeoutMatchingPutStore{
		ObjectStore: storage.NewMemoryStore(),
		contains:    "/ingest/",
		hit:         make(chan struct{}),
	}
	store := storage.NewTenantStore(objects, "test")
	handler := (&Server{
		Store: store, Mode: "all", WriteAdmission: NewWriteAdmission(1, 1, time.Second), WriteExecutionTimeout: 5 * time.Second,
	}).Handler()

	rr := serveJSON(handler, httpMethodPost, "/v1/ingest/batches", "tenant-a", storage.IngestRequest{
		Source: "agent", CollectorID: "collector-a", BatchID: "batch-timeout", IdempotencyKey: "idem-timeout",
		Items: []storage.IngestItem{{Entity: &graph.Entity{ID: "host:ingest-after-apply", Kind: "host"}}},
	})
	select {
	case <-objects.hit:
	default:
		t.Fatal("ingest metadata timeout did not reach the injected storage boundary")
	}
	body := rr.Body.String()
	if rr.Code != 504 || !strings.Contains(body, `"code":"request_timeout"`) || !strings.Contains(body, `"retryable":true`) || strings.Contains(body, `"code":"internal_error"`) || strings.Contains(body, `"failed"`) {
		t.Fatalf("status=%d body=%s, want after-apply request timeout", rr.Code, body)
	}
	g, manifest, err := store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if manifest.Version != 1 {
		t.Fatalf("manifest version = %d, want published ingest commit", manifest.Version)
	}
	if _, ok := g.GetEntity("host:ingest-after-apply"); !ok {
		t.Fatal("published ingest commit should remain visible after metadata timeout")
	}
}

const httpMethodPost = "POST"

type slowConditionalPutStore struct {
	storage.ObjectStore
	delay time.Duration
}

func (s *slowConditionalPutStore) PutConditional(ctx context.Context, key string, data []byte, condition storage.PutCondition) (storage.ObjectMeta, error) {
	timer := time.NewTimer(s.delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return s.ObjectStore.PutConditional(ctx, key, data, condition)
	case <-ctx.Done():
		return storage.ObjectMeta{Key: key}, ctx.Err()
	}
}

type timeoutMatchingPutStore struct {
	storage.ObjectStore
	contains string
	hit      chan struct{}
	hitOnce  sync.Once
}

type countBackpressureStore struct {
	storage.ObjectStore
	mu    sync.Mutex
	count int
}

func (s *countBackpressureStore) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.HasSuffix(key, "/tenants/tenant-a/indexes/running/rebuild.parquet") {
		s.mu.Lock()
		s.count++
		s.mu.Unlock()
	}
	return s.ObjectStore.Get(ctx, key)
}

func (s *countBackpressureStore) indexMarkerReads() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.count
}

func (s *timeoutMatchingPutStore) PutConditional(ctx context.Context, key string, data []byte, condition storage.PutCondition) (storage.ObjectMeta, error) {
	if strings.Contains(key, s.contains) {
		s.hitOnce.Do(func() {
			if s.hit != nil {
				close(s.hit)
			}
		})
		return storage.ObjectMeta{Key: key}, context.DeadlineExceeded
	}
	return s.ObjectStore.PutConditional(ctx, key, data, condition)
}
