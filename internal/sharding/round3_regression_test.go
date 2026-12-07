package sharding

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewClientInitializesGraphAdmissionAndShardReadExports(t *testing.T) {
	c := NewClient("secret-token-for-testing-1234567890")
	want := DefaultGraphAdmissionLimits()
	if c.graphAdmission.limits != want {
		t.Fatalf("NewClient graphAdmission limits = %+v, want %+v", c.graphAdmission.limits, want)
	}
	for _, path := range []string{"/cluster/export", "/cluster/export/manifest", "/cluster/export/chunk"} {
		if !shardRead(http.MethodPost, path) {
			t.Fatalf("expected POST %s to be classified as shardRead", path)
		}
	}
	if shardRead(http.MethodPost, "/cluster/graph/action") {
		t.Fatal("expected POST /cluster/graph/action NOT to be shardRead")
	}
}

func TestRouterConflictTo503SetsErrorCodeAndStripsEncoding(t *testing.T) {
	catalogServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/raft/status" {
			_ = json.NewEncoder(w).Encode(map[string]any{"node_id": 1, "leader_id": 1})
			return
		}
		_ = json.NewEncoder(w).Encode(Resolution{
			Shard:     Shard{ID: "s1", ClusterID: "c1", Peers: map[uint64]string{1: "http://1", 2: "http://2", 3: "http://3"}},
			Placement: Placement{Tenant: "t1", Shard: "s1", Epoch: 2, State: "migrating"},
		})
	}))
	defer catalogServer.Close()

	router := NewRouter(Shard{ID: "catalog", ClusterID: "cat", Peers: map[uint64]string{1: catalogServer.URL}}, "token-12345678901234567890123456789012")
	router.Client.HTTP = catalogServer.Client()
	resp := &http.Response{
		StatusCode: http.StatusConflict,
		Status:     "409 Conflict",
		Header: http.Header{
			"Content-Type":      []string{"application/json"},
			"Content-Encoding":  []string{"gzip"},
			"Transfer-Encoding": []string{"chunked"},
		},
		Body: io.NopCloser(bytes.NewBufferString(`{"code":"shard_epoch_changed","error":"moved","retryable":true}`)),
	}
	if err := router.migrationResponse(t.Context(), resp, "t1"); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", resp.StatusCode)
	}
	if got := resp.Header.Get("X-GraphDB-Error-Code"); got != "shard_unavailable" {
		t.Fatalf("expected X-GraphDB-Error-Code=shard_unavailable, got %q", got)
	}
	if got := resp.Header.Get("Content-Encoding"); got != "" {
		t.Fatalf("expected Content-Encoding stripped, got %q", got)
	}
	if got := resp.Header.Get("Transfer-Encoding"); got != "" {
		t.Fatalf("expected Transfer-Encoding stripped, got %q", got)
	}
}

func TestPlacementFlightIsolatedByGlobalEpoch(t *testing.T) {
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var calls atomic.Int32
	catalogServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/raft/status" {
			_ = json.NewEncoder(w).Encode(map[string]any{"node_id": 1, "leader_id": 1})
			return
		}
		n := calls.Add(1)
		if n == 1 {
			close(firstStarted)
			<-releaseFirst
		}
		_ = json.NewEncoder(w).Encode(Resolution{
			Shard:     Shard{ID: "s1", ClusterID: "c1", Peers: map[uint64]string{1: "http://1", 2: "http://2", 3: "http://3"}},
			Placement: Placement{Tenant: "t1", Shard: "s1", Epoch: uint64(n), State: "active"},
		})
	}))
	defer catalogServer.Close()

	router := NewRouter(Shard{ID: "catalog", ClusterID: "cat", Peers: map[uint64]string{1: catalogServer.URL}}, "token-12345678901234567890123456789012")
	router.Client.HTTP = catalogServer.Client()

	firstDone := make(chan Resolution, 1)
	go func() {
		res, err := router.resolve(t.Context(), "t1")
		if err == nil {
			firstDone <- res
		}
	}()
	<-firstStarted
	// Global admin invalidation bumps placementGlobalEpoch; a concurrent resolve
	// must NOT join the pre-invalidation singleflight.
	router.mu.Lock()
	router.placementGlobalEpoch++
	clear(router.placements)
	router.mu.Unlock()
	second, err := router.resolve(t.Context(), "t1")
	if err != nil {
		t.Fatalf("second resolve failed: %v", err)
	}
	if second.Placement.Epoch != 2 {
		t.Fatalf("expected post-invalidation resolve to start fresh flight (epoch=2), got epoch=%d", second.Placement.Epoch)
	}
	close(releaseFirst)
	select {
	case <-firstDone:
	case <-time.After(2 * time.Second):
		t.Fatal("first resolve did not finish")
	}
}
