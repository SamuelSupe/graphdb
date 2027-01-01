package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

func TestCapabilitiesCORSAndTokenRotation(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	srv := &Server{
		Store:              store,
		Mode:               "all",
		StorageBackend:     "memory",
		AuthToken:          "data-old, data-new",
		AdminToken:         "admin-old, admin-new",
		CORSAllowedOrigins: []string{"https://console.example.com"},
		MaxWriteBodyBytes:  64 << 20,
	}
	h := srv.Handler()

	// Capabilities endpoint returns configured limits, task types, and 3.0 backend info.
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/v1/capabilities", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /v1/capabilities = %d, want 200", rr.Code)
	}
	var caps map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &caps); err != nil {
		t.Fatal(err)
	}
	if int64(caps["max_import_bytes"].(float64)) != 64<<20 {
		t.Fatalf("max_import_bytes = %v, want %d", caps["max_import_bytes"], 64<<20)
	}
	if int64(caps["max_writer_forward_bytes"].(float64)) != 64<<20 {
		t.Fatalf("max_writer_forward_bytes = %v, want %d", caps["max_writer_forward_bytes"], 64<<20)
	}
	if caps["storage_backend"] != "memory" {
		t.Fatalf("storage_backend = %v, want memory", caps["storage_backend"])
	}

	// Token rotation accepts both old and new tokens, case-insensitive Bearer scheme.
	for _, header := range []string{"Bearer data-old", "bearer data-new"} {
		req := httptest.NewRequest(http.MethodGet, "/v1/entities", nil)
		req.Header.Set("X-Tenant-ID", "t1")
		req.Header.Set("Authorization", header)
		rr = httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		if rr.Code == http.StatusUnauthorized {
			t.Fatalf("token header %q unexpectedly rejected with 401", header)
		}
	}

	// CORS preflight & allowed origin write pass; unlisted origin blocked.
	optReq := httptest.NewRequest(http.MethodOptions, "/v1/commits", nil)
	optReq.Header.Set("Origin", "https://console.example.com")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, optReq)
	if rr.Code != http.StatusNoContent || rr.Header().Get("Access-Control-Allow-Origin") != "https://console.example.com" {
		t.Fatalf("OPTIONS CORS = %d header=%q", rr.Code, rr.Header().Get("Access-Control-Allow-Origin"))
	}

	blockedReq := httptest.NewRequest(http.MethodPost, "/v1/commits", bytes.NewReader([]byte(`{}`)))
	blockedReq.Host = "api.example.com"
	blockedReq.Header.Set("Origin", "https://evil.example.com")
	blockedReq.Header.Set("Content-Type", "application/json")
	blockedReq.Header.Set("Authorization", "Bearer data-new")
	blockedReq.Header.Set("X-Tenant-ID", "t1")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, blockedReq)
	if rr.Code != http.StatusForbidden {
		t.Fatalf("unlisted CORS origin POST = %d, want 403", rr.Code)
	}
}

func TestAdminRoutesFailClosedWithoutAdminToken(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	srv := &Server{
		Store:     store,
		AuthToken: "data-token",
	}
	h := srv.Handler()

	req := httptest.NewRequest(http.MethodGet, "/v1/diagnostics", nil)
	req.Header.Set("Authorization", "Bearer data-token")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("admin route with only AuthToken = %d, want 401 (fail-closed)", rr.Code)
	}

	// Opt-in escape hatch preserves legacy behavior when explicitly enabled.
	srv.AllowAuthTokenForAdmin = true
	h2 := srv.Handler()
	rr = httptest.NewRecorder()
	h2.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("admin route with AllowAuthTokenForAdmin=true = %d, want 200", rr.Code)
	}
}

func TestTypedGraphQLEndpointAndSchemaSDL(t *testing.T) {
	ctx := t.Context()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "t1", graph.Mutations{
		UpsertCITypes:  []graph.CIType{{Name: "service"}},
		UpsertEntities: []graph.Entity{{ID: "svc:1", Kind: "service", Fields: graph.Fields{"tier": "core"}}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	srv := &Server{Store: store}
	h := srv.Handler()

	// GET SDL
	req := httptest.NewRequest(http.MethodGet, "/v1/query/graphql/schema", nil)
	req.Header.Set("X-Tenant-ID", "t1")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "service(id: ID!") {
		t.Fatalf("GET /v1/query/graphql/schema = %d body=%s", rr.Code, rr.Body.String())
	}

	// POST typed GraphQL query
	body := `{"query":"{ service(id: \"svc:1\") { version results } }"}`
	req = httptest.NewRequest(http.MethodPost, "/v1/query/graphql?schema=typed", strings.NewReader(body))
	req.Header.Set("X-Tenant-ID", "t1")
	req.Header.Set("Content-Type", "application/json")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"svc:1"`) {
		t.Fatalf("POST typed graphql = %d body=%s", rr.Code, rr.Body.String())
	}
}

func TestStructuredVersionBelowRequiredError(t *testing.T) {
	err := &storage.VersionBelowRequiredError{Subject: "custom", VisibleVersion: 4, RequiredVersion: 9}
	if !readCatchupFailed(t.Context(), err) {
		t.Fatal("expected readCatchupFailed=true for VersionBelowRequiredError")
	}
	if got := visibleVersionFromError(err, 0); got != 4 {
		t.Fatalf("visibleVersionFromError = %d, want 4", got)
	}
	resp := errorResponseFor(http.StatusServiceUnavailable, err, "", nil)
	if resp.Code != ErrorCodeReaderNotFresh || !resp.Retryable {
		t.Fatalf("errorResponseFor = %+v, want retryable READER_NOT_FRESH", resp)
	}
}
