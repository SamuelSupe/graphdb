package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestHTTPCommitNoopSkipsBusinessLogic(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	if _, err := store.CreateTenant(t.Context(), "tenant-a", storage.TenantCreateOptions{}); err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	if _, err := store.SetTenantStatus(t.Context(), "tenant-a", storage.TenantStatusDisabled); err != nil {
		t.Fatalf("disable tenant: %v", err)
	}
	recorder := installSpanRecorder(t)
	server := &Server{
		Store: store,
		Mode:  "reader",
		AsyncCommitConfig: AsyncCommitConfig{
			Noop: true,
		},
	}
	request := httptest.NewRequest(http.MethodPost, "/v1/commits", strings.NewReader("{not-json"))
	request.Header.Set("X-Tenant-ID", "tenant-a")
	response := httptest.NewRecorder()

	server.Handler().ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("no-op commit = %d body=%s", response.Code, response.Body.String())
	}
	var result struct {
		Skipped bool `json:"skipped"`
		Noop    bool `json:"noop"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode no-op response: %v", err)
	}
	if !result.Skipped || !result.Noop {
		t.Fatalf("no-op result = %#v", result)
	}

	spans := recorder.Ended()
	top := requireRecordedSpan(t, spans, "graphdb.commit.http")
	assertSpanAttribute(t, top, "graphdb.commit.noop", true)
	assertSpanAttribute(t, top, "graphdb.commit.skipped", true)
	assertSpanAttribute(t, top, "graphdb.commit.result", "noop")
	for _, span := range spans {
		switch span.Name() {
		case "graphdb.commit.enter_write",
			"graphdb.commit.decode_request",
			"graphdb.commit.store_commit",
			"graphdb.commit.after_commit",
			"graphdb.commit.tenant_lifecycle_gate":
			t.Fatalf("no-op request unexpectedly emitted business span %q", span.Name())
		}
	}

	manifest, err := store.CurrentManifest(t.Context(), "tenant-a")
	if err != nil {
		t.Fatalf("current manifest: %v", err)
	}
	if manifest.Version != 0 {
		t.Fatalf("manifest version = %d, want 0", manifest.Version)
	}
}
