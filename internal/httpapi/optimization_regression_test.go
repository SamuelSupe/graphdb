package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestInvalidTenantIDReturnsInvalidTenantCodeAcrossRoutes(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	defer store.ShutdownTasks(context.Background())
	server := &Server{Store: store, Mode: "all"}
	handler := server.Handler()

	for _, tc := range []struct {
		name   string
		method string
		path   string
		tenant string
	}{
		{name: "lifecycle_gate_entities", method: http.MethodGet, path: "/v1/entities", tenant: "../escape"},
		{name: "diagnostics_header", method: http.MethodGet, path: "/v1/diagnostics", tenant: "bad tenant!"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			req.Header.Set("X-Tenant-ID", tc.tenant)
			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, req)
			if rr.Code != http.StatusBadRequest {
				t.Fatalf("expected 400, got %d: %s", rr.Code, rr.Body.String())
			}
			var resp ErrorResponse
			if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
				t.Fatalf("invalid error json: %v", err)
			}
			if resp.Code != ErrorCodeInvalidTenant {
				t.Fatalf("expected error code %q, got %q (%s)", ErrorCodeInvalidTenant, resp.Code, rr.Body.String())
			}
		})
	}
}

func TestTenantUsageCacheInvalidationPreventsStaleRepopulation(t *testing.T) {
	cache := newTenantUsageCache(time.Minute)
	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan storage.TenantUsageReport, 1)

	go func() {
		report, err := cache.getOrLoad(context.Background(), "tenant-a", time.Now().UTC(), func(context.Context, string) (storage.TenantUsageReport, error) {
			close(started)
			<-release
			return storage.TenantUsageReport{TenantID: "tenant-a", TotalBytes: 100}, nil
		})
		if err != nil {
			t.Errorf("first load failed: %v", err)
		}
		done <- report
	}()

	<-started
	cache.invalidate("tenant-a")
	close(release)
	first := <-done
	if first.TotalBytes != 100 {
		t.Fatalf("unexpected first load bytes: %d", first.TotalBytes)
	}

	reloaded := false
	second, err := cache.getOrLoad(context.Background(), "tenant-a", time.Now().UTC(), func(context.Context, string) (storage.TenantUsageReport, error) {
		reloaded = true
		return storage.TenantUsageReport{TenantID: "tenant-a", TotalBytes: 250}, nil
	})
	if err != nil {
		t.Fatalf("second load failed: %v", err)
	}
	if !reloaded || second.TotalBytes != 250 || second.Cached {
		t.Fatalf("stale pre-invalidation usage was cached: reloaded=%v report=%+v", reloaded, second)
	}
}

func TestNilRequestBodyHandledWithoutPanic(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	defer store.ShutdownTasks(context.Background())
	handler := (&Server{Store: store, Mode: "all"}).Handler()

	for _, tc := range []struct {
		name string
		path string
	}{
		{name: "query", path: "/v1/query"},
		{name: "import", path: "/v1/imports?format=jsonl"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, tc.path, nil)
			req.Body = nil
			req.Header.Set("X-Tenant-ID", "tenant-a")
			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, req)
			if rr.Code != http.StatusBadRequest {
				t.Fatalf("expected 400 for nil body on %s, got %d: %s", tc.path, rr.Code, rr.Body.String())
			}
		})
	}
}

type deadlineRecordingWriter struct {
	*httptest.ResponseRecorder
	deadlines     []time.Time
	deadlineAtLen []int
}

func (w *deadlineRecordingWriter) SetWriteDeadline(t time.Time) error {
	w.deadlines = append(w.deadlines, t)
	w.deadlineAtLen = append(w.deadlineAtLen, w.Body.Len())
	return nil
}

func TestStreamFlusherSetsDeadlineBeforeWriteAndClearsOnFinish(t *testing.T) {
	rw := &deadlineRecordingWriter{ResponseRecorder: httptest.NewRecorder()}
	flusher := newStreamFlusher(rw)
	enc := json.NewEncoder(rw)
	if err := encodeStreamItem(context.Background(), enc, map[string]any{"ok": true}, flusher); err != nil {
		t.Fatalf("encodeStreamItem failed: %v", err)
	}
	flusher.finish()
	if len(rw.deadlines) < 2 {
		t.Fatalf("expected deadline set before write and cleared on finish, got %v", rw.deadlines)
	}
	if rw.deadlines[0].IsZero() || rw.deadlineAtLen[0] != 0 {
		t.Fatalf("expected non-zero deadline before any bytes written, got deadline=%v len=%d", rw.deadlines[0], rw.deadlineAtLen[0])
	}
	last := rw.deadlines[len(rw.deadlines)-1]
	if !last.IsZero() {
		t.Fatalf("expected zero deadline cleared on finish, got %v", last)
	}
}

func TestControlHandlersMapContextCancellationAndInvalidParams(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	defer store.ShutdownTasks(context.Background())
	handler := (&Server{Store: store, Mode: "all"}).Handler()

	// Invalid min_version on traffic gate remains 400 bad_request.
	req := httptest.NewRequest(http.MethodGet, "/v1/control/reader-traffic-gate?min_version=abc", nil)
	req.Header.Set("X-Tenant-ID", "tenant-a")
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadRequest || !strings.Contains(rr.Body.String(), `"bad_request"`) {
		t.Fatalf("expected 400 bad_request, got %d: %s", rr.Code, rr.Body.String())
	}

	// Canceled context on control endpoints must map to 499, not 400/404.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, path := range []string{"/v1/control/writer-lease", "/v1/control/reader-lag", "/v1/control/reader-traffic-gate"} {
		req := httptest.NewRequest(http.MethodGet, path, nil).WithContext(canceledCtx)
		req.Header.Set("X-Tenant-ID", "tenant-a")
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		if rr.Code != statusClientClosedRequest {
			t.Fatalf("%s with canceled context returned %d (%s), want %d", path, rr.Code, rr.Body.String(), statusClientClosedRequest)
		}
	}
}

func TestIsTenantScopedRouteExcludesTenantLifecycleSubroutesAndUI(t *testing.T) {
	for _, path := range []string{"/v1/tenants", "/v1/tenants/alpha", "/v1/tenants/alpha/purge", "/ui", "/ui/index.html", "/debug/pprof/"} {
		if isTenantScopedRoute(path) {
			t.Fatalf("isTenantScopedRoute(%q) = true, want false", path)
		}
	}
	for _, path := range []string{"/v1/entities", "/v1/commits", "/v1/query"} {
		if !isTenantScopedRoute(path) {
			t.Fatalf("isTenantScopedRoute(%q) = false, want true", path)
		}
	}
}

func TestImportSpoofedContentLengthHandledSafely(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	defer store.ShutdownTasks(context.Background())
	handler := (&Server{Store: store, Mode: "all"}).Handler()

	req := httptest.NewRequest(http.MethodPost, "/v1/imports?format=jsonl", strings.NewReader(""))
	req.ContentLength = maxWriteRequestBytes
	req.Header.Set("Content-Type", "application/x-ndjson")
	req.Header.Set("X-Tenant-ID", "tenant-a")
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("empty spoofed Content-Length import returned %d: %s", rr.Code, rr.Body.String())
	}
}
