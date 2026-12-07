package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestNormalizeQueryExecutionErrorPreservesSuccess(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := normalizeQueryExecutionError(ctx, nil); err != nil {
		t.Fatalf("expected nil error when query already succeeded, got %v", err)
	}
	if err := normalizeQueryExecutionError(ctx, errors.New("query failed")); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled when query failed on canceled ctx, got %v", err)
	}
}

func TestParseReadFreshnessRejectsNegativeBodyMinVersion(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/v1/query", nil)
	if _, err := parseReadFreshness(req, readFreshness{MinVersion: -1}); !errors.Is(err, storage.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for negative body min_version, got %v", err)
	}
}

func TestReadCatchupFailedDoesNotMaskNonTimeoutErrors(t *testing.T) {
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	if readCatchupFailed(ctx, storage.ErrNotFound) {
		t.Fatal("expected non-timeout storage error not to be classified as catchup timeout")
	}
	if !readCatchupFailed(ctx, context.DeadlineExceeded) {
		t.Fatal("expected DeadlineExceeded error on expired ctx to be classified as catchup failure")
	}
	if got := readCatchupReason(ctx, storage.ErrNotFound); got != "catchup_failed" {
		t.Fatalf("expected catchup_failed for non-timeout error, got %q", got)
	}
	if got := readCatchupReason(ctx, context.DeadlineExceeded); got != "catchup_timeout" {
		t.Fatalf("expected catchup_timeout for DeadlineExceeded, got %q", got)
	}
}

func TestTenantLifecycleAllowsHeadAndRejectsWrongSubActionMethod(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	defer store.ShutdownTasks(context.Background())
	if _, err := store.CreateTenant(context.Background(), "tenant-a", storage.TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	handler := (&Server{Store: store, Mode: "all"}).Handler()

	for _, path := range []string{"/v1/tenants", "/v1/tenants/tenant-a"} {
		req := httptest.NewRequest(http.MethodHead, path, nil)
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		if rr.Code != http.StatusOK {
			t.Fatalf("HEAD %s = %d, want 200", path, rr.Code)
		}
	}
	// HEAD /v1/tenants/{id}/backups must match GET rather than returning 405.
	getBackups := httptest.NewRecorder()
	handler.ServeHTTP(getBackups, httptest.NewRequest(http.MethodGet, "/v1/tenants/tenant-a/backups", nil))
	headBackups := httptest.NewRecorder()
	handler.ServeHTTP(headBackups, httptest.NewRequest(http.MethodHead, "/v1/tenants/tenant-a/backups", nil))
	if headBackups.Code != getBackups.Code || headBackups.Code == http.StatusMethodNotAllowed {
		t.Fatalf("HEAD backups=%d GET backups=%d", headBackups.Code, getBackups.Code)
	}
	postBackups := httptest.NewRecorder()
	handler.ServeHTTP(postBackups, httptest.NewRequest(http.MethodPost, "/v1/tenants/tenant-a/backups", nil))
	if postBackups.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /v1/tenants/tenant-a/backups = %d, want 405", postBackups.Code)
	}

	// Wrong method on a 2-segment sub-action must return 405, not fall through to tenantInfo.
	req := httptest.NewRequest(http.MethodGet, "/v1/tenants/tenant-a/disable", nil)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET /v1/tenants/tenant-a/disable = %d, want 405: %s", rr.Code, rr.Body.String())
	}
}

func TestSanitizeRefreshErrorRedactsInternalDetails(t *testing.T) {
	if got := sanitizeRefreshError(context.DeadlineExceeded); got != "reader catchup timed out" {
		t.Fatalf("got %q", got)
	}
	internalErr := errors.New("open /var/secret/path/manifest.json: permission denied")
	got := sanitizeRefreshError(internalErr)
	if strings.Contains(got, "/var/secret") || got != "reader refresh failed" {
		t.Fatalf("expected sanitized message, got %q", got)
	}
}

func TestStreamFlusherFinishFlushesBufferedDataUnderDeadline(t *testing.T) {
	rw := &deadlineRecordingWriter{ResponseRecorder: httptest.NewRecorder()}
	flusher := newBufferedStreamFlusher(rw)
	defer flusher.release()
	enc := json.NewEncoder(flusher.writer())

	// Item 1 flushes immediately (pending starts at streamFlushEvery-1).
	if err := encodeStreamItem(context.Background(), enc, map[string]int{"i": 1}, flusher); err != nil {
		t.Fatal(err)
	}
	// Item 2 stays buffered in bufio.Writer until finish().
	if err := encodeStreamItem(context.Background(), enc, map[string]int{"i": 2}, flusher); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(rw.Body.String(), `"i":2`) {
		t.Fatal("expected item 2 to stay buffered before finish()")
	}
	if err := flusher.finish(); err != nil {
		t.Fatalf("finish failed: %v", err)
	}
	if !strings.Contains(rw.Body.String(), `"i":2`) {
		t.Fatalf("expected finish() to flush buffered item 2, got %q", rw.Body.String())
	}
	lastIdx := len(rw.deadlines) - 1
	if !rw.deadlines[lastIdx].IsZero() {
		t.Fatalf("expected final deadline cleared, got %v", rw.deadlines[lastIdx])
	}
	if rw.deadlineAtLen[lastIdx] != rw.Body.Len() {
		t.Fatalf("expected clearDeadline AFTER flushing buffered bytes: clearAtLen=%d totalLen=%d", rw.deadlineAtLen[lastIdx], rw.Body.Len())
	}
}

func TestAPITraceRoutesCoverIngestStatusDiagnosticsAndBackupAutomation(t *testing.T) {
	cases := []struct {
		method string
		path   string
		wantOp string
	}{
		{http.MethodGet, "/v1/diagnostics", "diagnostics"},
		{http.MethodGet, "/v1/ingest/batches/src/col/b1", "ingest.batch_status"},
		{http.MethodGet, "/v1/ingest/writers/w1/batches/src/col/b1", "ingest.batch_status"},
		{http.MethodGet, "/v1/backup-automation", "backup_automation.get"},
		{http.MethodPost, "/v1/backup-automation/reset", "backup_automation.reset"},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		got := apiTraceRouteForRequest(req)
		if got.operation != tc.wantOp {
			t.Fatalf("%s %s -> op %q, want %q", tc.method, tc.path, got.operation, tc.wantOp)
		}
	}
}
