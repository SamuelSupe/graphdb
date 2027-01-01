package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

type failingBodyReader struct{}

func (failingBodyReader) Read([]byte) (int, error) { return 0, errors.New("connection reset by peer") }
func (failingBodyReader) Close() error             { return nil }

// TestProp_Round8_WriterForwardSecurityAndEdgeCases verifies Bug #181:
//   - Cloud metadata IPs/hostnames (169.254.169.254, metadata.google.internal) blocked even with empty allowlist.
//   - Canonical default-port & IPv6 self-loop protection (http://[::1]:80 == http://[0:0:0:0:0:0:0:1]).
//   - Same-origin browser writes forwarded from Writer B -> Writer A succeed (no 403 Origin mismatch).
//   - Reader-mode nodes with WriterForwarding still enforce ProtectBrowserWrite against cross-site browser POSTs.
//   - Mid-body read errors return 400 instead of silently feeding empty JSON into the handler.
//   - Post-connect forwarding timeouts return 503 write_outcome_unknown (retryable=false), NOT 502 lease_held (retryable=true).
//   - Hop-by-hop "Trailer" & Connection-nominated headers are stripped.
//   - Path tenant extraction (/v1/tenants/{id}/disable) works without X-Tenant-ID header.
func TestProp_Round8_WriterForwardSecurityAndEdgeCases(t *testing.T) {
	// 1. SSRF metadata & canonical self-loop checks
	srvCheck := &Server{
		AdvertiseURL: "http://[0:0:0:0:0:0:0:1]:80",
	}
	for _, blocked := range []string{
		"http://169.254.169.254",
		"http://169.254.169.254:80",
		"http://metadata.google.internal",
		"http://[fe80::1]:8080",
		"http://[fd00:ec2::254]",
		"http://[::1]",
		"http://[::1]:80",
		"ftp://writer-a:8080",
		"http://user:pass@writer-a:8080",
		"http://writer-a:8080/extra-path",
	} {
		if srvCheck.isAllowedForwardTarget(blocked) {
			t.Fatalf("isAllowedForwardTarget(%q) = true, want false", blocked)
		}
	}

	// 2. Connection-nominated & Trailer hop-by-hop stripping + Origin strip on requests
	dst := http.Header{}
	src := http.Header{
		"Connection":     {"X-Custom-Hop, Keep-Alive"},
		"X-Custom-Hop":   {"drop-me"},
		"Trailer":        {"X-Checksum"},
		"Origin":         {"https://writer-b.example.com"},
		"Sec-Fetch-Site": {"same-origin"},
		"Authorization":  {"Bearer tok"},
	}
	copyForwardHeaders(dst, src, true)
	for _, stripped := range []string{"Connection", "X-Custom-Hop", "Trailer", "Origin", "Sec-Fetch-Site"} {
		if dst.Get(stripped) != "" {
			t.Fatalf("expected header %q stripped, got %q", stripped, dst.Get(stripped))
		}
	}
	if dst.Get("Authorization") != "Bearer tok" {
		t.Fatalf("expected Authorization preserved, got %q", dst.Get("Authorization"))
	}

	// 3. End-to-end browser Origin forwarding + reader-mode CSRF block + mid-body read error + post-connect timeout
	ctx := context.Background()
	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	blobs := storage.NewMemoryStore()
	cA, _ := storage.NewCoordinatedObjectStore(storage.CoordinatedStoreConfig{Blobs: blobs, Coord: eng, Prefix: "graphdb"})
	cB, _ := storage.NewCoordinatedObjectStore(storage.CoordinatedStoreConfig{Blobs: blobs, Coord: eng, Prefix: "graphdb"})
	storeA := storage.NewTenantStoreWithOptions(cA, "graphdb", storage.TenantStoreOptions{InstanceID: "w-a", LeaseTTL: 30 * time.Second})
	storeB := storage.NewTenantStoreWithOptions(cB, "graphdb", storage.TenantStoreOptions{InstanceID: "w-b", LeaseTTL: 30 * time.Second})

	apiA := &Server{Store: storeA, Mode: "all", AuthToken: "tok"}
	srvA := httptest.NewServer(apiA.Handler())
	defer srvA.Close()
	apiA.AdvertiseURL = srvA.URL
	storeA.AdvertiseEndpoint = srvA.URL

	apiB := &Server{Store: storeB, Mode: "reader", AuthToken: "tok", WriterForwarding: true}
	srvB := httptest.NewServer(apiB.Handler())
	defer srvB.Close()
	apiB.AdvertiseURL = srvB.URL
	storeB.AdvertiseEndpoint = srvB.URL

	// Seed tenant lease on Writer A
	if _, err := storeA.Commit(ctx, "t-fwd", graph.Mutations{
		UpsertCITypes:  []graph.CIType{{Name: "host"}},
		UpsertEntities: []graph.Entity{{ID: "h:1", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatal(err)
	}

	// Same-origin browser write to Writer B (reader mode with forwarding) MUST succeed on Writer A (no 403 Origin mismatch!)
	payload, _ := json.Marshal(CommitRequest{Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "h:2", Kind: "host"}}}})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srvB.URL+"/v1/commits", bytes.NewReader(payload))
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Tenant-ID", "t-fwd")
	req.Header.Set("Origin", srvB.URL)
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("browser same-origin forwarded write status = %d, want 200", resp.StatusCode)
	}

	// Cross-site browser write to reader-mode node with WriterForwarding MUST be blocked by ProtectBrowserWrite (403)!
	badReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, srvB.URL+"/v1/commits", bytes.NewReader(payload))
	badReq.Header.Set("Authorization", "Bearer tok")
	badReq.Header.Set("Content-Type", "application/json")
	badReq.Header.Set("X-Tenant-ID", "t-fwd")
	badReq.Header.Set("Origin", "https://evil.example.com")
	badReq.Header.Set("Sec-Fetch-Site", "cross-site")
	badResp, err := http.DefaultClient.Do(badReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = badResp.Body.Close()
	if badResp.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-site browser POST to reader-mode forwarding node status = %d, want 403", badResp.StatusCode)
	}

	// Mid-body read error MUST return 400 and NEVER invoke the downstream handler with an empty body!
	var handlerCalled atomic.Bool
	mw := (&Server{Store: storeB, Mode: "writer", WriterForwarding: true}).writerForwardMiddleware(true, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerCalled.Store(true)
		w.WriteHeader(http.StatusOK)
	}))
	failReq := httptest.NewRequest(http.MethodPost, "/v1/control/gc", nil)
	failReq.Body = failingBodyReader{}
	failReq.ContentLength = 64
	failReq.Header.Set("X-Tenant-ID", "t-unowned")
	failRec := httptest.NewRecorder()
	mw.ServeHTTP(failRec, failReq)
	if handlerCalled.Load() {
		t.Fatalf("downstream handler MUST NOT be invoked when request body read fails")
	}
	if failRec.Code != http.StatusBadRequest {
		t.Fatalf("mid-body read failure status = %d, want 400", failRec.Code)
	}

	// Post-connect response timeout MUST return 503 write_outcome_unknown (retryable=false)!
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		time.Sleep(300 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer slowSrv.Close()
	timeoutSrv := &Server{Store: storeB, Mode: "writer", WriterForwarding: true, WriterForwardTimeout: 50 * time.Millisecond}
	toRec := httptest.NewRecorder()
	toReq := httptest.NewRequest(http.MethodPost, "/v1/commits", strings.NewReader(`{}`))
	timeoutSrv.forwardRequestToWriter(toRec, toReq, slowSrv.URL, []byte(`{}`), true)
	if toRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("post-connect timeout status = %d, want 503", toRec.Code)
	}
	var errBody ErrorResponse
	if err := json.Unmarshal(toRec.Body.Bytes(), &errBody); err != nil {
		t.Fatal(err)
	}
	if errBody.Code != ErrorCodeWriteOutcomeUnknown || errBody.Retryable {
		t.Fatalf("post-connect timeout error = %+v, want code=write_outcome_unknown retryable=false", errBody)
	}

	// Path tenant extraction for /v1/tenants/{id}/disable
	pathReq := httptest.NewRequest(http.MethodPost, "/v1/tenants/tenant-path-1/disable", nil)
	if got := extractMutationTenantID(pathReq); got != "tenant-path-1" {
		t.Fatalf("extractMutationTenantID = %q, want tenant-path-1", got)
	}
}

// TestProp_Round8_PITRBranchTenantScopeAndDRProbeQueryParams verifies Bugs #189 & #191:
//   - POST /v1/tenants/{src}/branch-at enforces tenant scope on BOTH source and target tenant IDs.
//   - GET /v1/ops/dr/probe validates max_time_lag_seconds (rejects negative/non-numeric with 400).
func TestProp_Round8_PITRBranchTenantScopeAndDRProbeQueryParams(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemoryStore()
	store := storage.NewTenantStore(mem, "graphdb")
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes:  []graph.CIType{{Name: "host"}},
		UpsertEntities: []graph.Entity{{ID: "h:1", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatal(err)
	}

	srvScoped := &Server{
		Store:                  store,
		AuthToken:              "tenant-secret",
		AllowAuthTokenForAdmin: true,
		RequireTenantScope:     true,
	}
	scopedHandler := srvScoped.Handler()

	// 1. Scoped to tenant-a attempting to branch into tenant-b -> MUST return 403 Forbidden!
	req1 := httptest.NewRequest(http.MethodPost, "/v1/tenants/tenant-a/branch-at", strings.NewReader(`{"target_tenant_id":"tenant-b","version":1}`))
	req1.Header.Set("Authorization", "Bearer tenant-secret")
	req1.Header.Set("Content-Type", "application/json")
	req1.Header.Set("X-Tenant-ID", "tenant-a")
	rec1 := httptest.NewRecorder()
	scopedHandler.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusForbidden {
		t.Fatalf("cross-tenant target branch-at status = %d (body=%s), want 403", rec1.Code, rec1.Body.String())
	}

	// 2. Scoped to tenant-b attempting to branch FROM tenant-a -> MUST return 403 Forbidden!
	req2 := httptest.NewRequest(http.MethodPost, "/v1/tenants/tenant-a/branch-at", strings.NewReader(`{"target_tenant_id":"tenant-b","version":1}`))
	req2.Header.Set("Authorization", "Bearer tenant-secret")
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("X-Tenant-ID", "tenant-b")
	rec2 := httptest.NewRecorder()
	scopedHandler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusForbidden {
		t.Fatalf("cross-tenant source branch-at status = %d (body=%s), want 403", rec2.Code, rec2.Body.String())
	}

	// 3. DR probe rejects negative / non-numeric max_time_lag_seconds with 400 and accepts valid floats!
	srvAdmin := &Server{
		Store:      store,
		AdminToken: "admin-secret",
	}
	adminHandler := srvAdmin.Handler()
	for _, badQuery := range []string{"max_time_lag_seconds=-1", "max_time_lag_seconds=abc", "max_time_lag_seconds=NaN"} {
		req := httptest.NewRequest(http.MethodGet, "/v1/ops/dr/probe?"+badQuery, nil)
		req.Header.Set("Authorization", "Bearer admin-secret")
		rec := httptest.NewRecorder()
		adminHandler.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("GET /v1/ops/dr/probe?%s status = %d, want 400", badQuery, rec.Code)
		}
	}
	okReq := httptest.NewRequest(http.MethodGet, "/v1/ops/dr/probe?max_time_lag_seconds=30.5", nil)
	okReq.Header.Set("Authorization", "Bearer admin-secret")
	okRec := httptest.NewRecorder()
	adminHandler.ServeHTTP(okRec, okReq)
	if okRec.Code != http.StatusOK {
		t.Fatalf("GET /v1/ops/dr/probe?max_time_lag_seconds=30.5 status = %d (body=%s), want 200", okRec.Code, okRec.Body.String())
	}
}
