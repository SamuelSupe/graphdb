package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

func TestArch_P0_2_MultiWriterTransparentForwardingHintLoopAndSSRFGuard(t *testing.T) {
	ctx := context.Background()
	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory})
	if err != nil {
		t.Fatalf("open coord engine: %v", err)
	}
	defer eng.Close()

	blobs := storage.NewMemoryStore()
	coordObjA, err := storage.NewCoordinatedObjectStore(storage.CoordinatedStoreConfig{Blobs: blobs, Coord: eng, Prefix: "graphdb"})
	if err != nil {
		t.Fatalf("coordObjA: %v", err)
	}
	coordObjB, err := storage.NewCoordinatedObjectStore(storage.CoordinatedStoreConfig{Blobs: blobs, Coord: eng, Prefix: "graphdb"})
	if err != nil {
		t.Fatalf("coordObjB: %v", err)
	}

	storeA := storage.NewTenantStoreWithOptions(coordObjA, "graphdb", storage.TenantStoreOptions{
		InstanceID: "writer-a",
		LeaseTTL:   30 * time.Second,
	})
	storeB := storage.NewTenantStoreWithOptions(coordObjB, "graphdb", storage.TenantStoreOptions{
		InstanceID: "writer-b",
		LeaseTTL:   30 * time.Second,
	})

	apiA := &Server{Store: storeA, Mode: "all", AuthToken: "secret-tok"}
	srvA := httptest.NewServer(apiA.Handler())
	defer srvA.Close()
	apiA.AdvertiseURL = srvA.URL
	storeA.AdvertiseEndpoint = srvA.URL

	apiB := &Server{Store: storeB, Mode: "all", AuthToken: "secret-tok", WriterForwarding: true}
	srvB := httptest.NewServer(apiB.Handler())
	defer srvB.Close()
	apiB.AdvertiseURL = srvB.URL
	storeB.AdvertiseEndpoint = srvB.URL

	// 1. Writer A commits first -> acquires lease with OwnerEndpoint = srvA.URL.
	postCommit := func(baseURL string, entityID string, extraHeaders map[string]string) *http.Response {
		payload, _ := json.Marshal(CommitRequest{
			Mutations: graph.Mutations{
				UpsertEntities: []graph.Entity{{ID: entityID, Kind: "host"}},
			},
		})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/commits", bytes.NewReader(payload))
		if err != nil {
			t.Fatalf("new req: %v", err)
		}
		req.Header.Set("Authorization", "Bearer secret-tok")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Tenant-ID", "tenant-fwd")
		for k, v := range extraHeaders {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("do req to %s: %v", baseURL, err)
		}
		return resp
	}

	resp1 := postCommit(srvA.URL, "host:a1", nil)
	defer resp1.Body.Close()
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("writer A commit status = %d, want 200", resp1.StatusCode)
	}

	// Verify coord lease recorded OwnerEndpoint == srvA.URL
	wl, err := storeB.GetWriterLease(ctx, "tenant-fwd")
	if err != nil {
		t.Fatalf("GetWriterLease: %v", err)
	}
	if wl.OwnerID != "writer-a" || wl.OwnerEndpoint != srvA.URL {
		t.Fatalf("lease = %+v, want owner=writer-a endpoint=%s", wl, srvA.URL)
	}

	// 2. Client writes to Writer B (non-owner) -> transparently forwarded to Writer A and succeeds!
	resp2 := postCommit(srvB.URL, "host:b2", nil)
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("forwarded write via Writer B status = %d, want 200", resp2.StatusCode)
	}
	if gotFwd := resp2.Header.Get(HeaderWriterForwardedTo); gotFwd != srvA.URL {
		t.Fatalf("X-GraphDB-Forwarded-To = %q, want %q", gotFwd, srvA.URL)
	}
	if gotHint := resp2.Header.Get(HeaderWriterHint); gotHint != srvA.URL {
		t.Fatalf("X-GraphDB-Writer-Hint = %q, want %q", gotHint, srvA.URL)
	}

	// Verify both commits are visible in durable storage.
	g, _, err := storeA.Load(ctx, "tenant-fwd")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if _, ok := g.GetEntity("host:a1"); !ok {
		t.Fatalf("missing host:a1")
	}
	if _, ok := g.GetEntity("host:b2"); !ok {
		t.Fatalf("missing forwarded host:b2")
	}

	// 3. Loop guard: request with X-GraphDB-Forwarded: 1 must NEVER re-forward -> returns 409 with Hint!
	resp3 := postCommit(srvB.URL, "host:loop", map[string]string{HeaderWriterForwarded: "1"})
	defer resp3.Body.Close()
	if resp3.StatusCode != http.StatusConflict {
		t.Fatalf("already-forwarded request status = %d, want 409", resp3.StatusCode)
	}
	if gotHint := resp3.Header.Get(HeaderWriterHint); gotHint != srvA.URL {
		t.Fatalf("loop-guarded 409 X-GraphDB-Writer-Hint = %q, want %q", gotHint, srvA.URL)
	}

	// 4. SSRF Allowlist guard: restrict Writer B to an unrelated host -> refuses forwarding and emits 409 + Hint!
	apiB.WriterForwardAllowlist = []string{"writer-only.internal:8080"}
	resp4 := postCommit(srvB.URL, "host:ssrf", nil)
	defer resp4.Body.Close()
	if resp4.StatusCode != http.StatusConflict {
		t.Fatalf("disallowed target status = %d, want 409", resp4.StatusCode)
	}
	if gotHint := resp4.Header.Get(HeaderWriterHint); gotHint != srvA.URL {
		t.Fatalf("disallowed target 409 X-GraphDB-Writer-Hint = %q, want %q", gotHint, srvA.URL)
	}

	// 5. Forwarding disabled: still emits X-GraphDB-Writer-Hint on 409 lease_held!
	apiB.WriterForwardAllowlist = nil
	apiB.WriterForwarding = false
	resp5 := postCommit(srvB.URL, "host:nofwd", nil)
	defer resp5.Body.Close()
	if resp5.StatusCode != http.StatusConflict {
		t.Fatalf("forwarding-disabled status = %d, want 409", resp5.StatusCode)
	}
	if gotHint := resp5.Header.Get(HeaderWriterHint); gotHint != srvA.URL {
		t.Fatalf("forwarding-disabled 409 X-GraphDB-Writer-Hint = %q, want %q", gotHint, srvA.URL)
	}
}
