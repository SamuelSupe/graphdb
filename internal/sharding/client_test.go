package sharding

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

func TestLeaderCacheInvalidationDoesNotReplayMutations(t *testing.T) {
	var leader, probes, mutations atomic.Int64
	leader.Store(1)
	shard := Shard{ID: "data", ClusterID: "data", Peers: map[uint64]string{}}
	for id := uint64(1); id <= 3; id++ {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/raft/status" {
				probes.Add(1)
				json.NewEncoder(w).Encode(map[string]any{"leader_id": leader.Load()})
				return
			}
			mutations.Add(1)
			if int64(id) != leader.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		}))
		t.Cleanup(server.Close)
		shard.Peers[id] = server.URL
	}
	client := NewClient("test")
	defer client.HTTP.CloseIdleConnections()
	for range 100 {
		if _, err := client.Leader(context.Background(), shard); err != nil {
			t.Fatal(err)
		}
	}
	if probes.Load() != 1 {
		t.Fatalf("cache still probes for each request: %d", probes.Load())
	}
	leader.Store(2)
	response, err := client.Do(context.Background(), shard, http.MethodPost, "/write", map[string]any{"id": "one"})
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable || mutations.Load() != 1 {
		t.Fatalf("ambiguous mutation was replayed: status=%d attempts=%d", response.StatusCode, mutations.Load())
	}
	response, err = client.Do(context.Background(), shard, http.MethodPost, "/write", map[string]any{"id": "one"})
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK || mutations.Load() != 2 || probes.Load() != 2 {
		t.Fatalf("explicit retry did not discover the new leader: status=%d attempts=%d probes=%d", response.StatusCode, mutations.Load(), probes.Load())
	}
	var metrics bytes.Buffer
	client.WriteMetrics(&metrics)
	for _, want := range []string{
		`graphdb_sharding_client_events_total{event="leader_cache_hit"} 100`,
		`graphdb_sharding_client_operation_seconds_count{operation="write_request",status="error"} 1`,
		`graphdb_sharding_client_operation_seconds_count{operation="write_request",status="ok"} 1`,
		`graphdb_sharding_client_operations_inflight{operation="write_request"} 0`,
	} {
		if !strings.Contains(metrics.String(), want) {
			t.Fatalf("leader retry diagnostics missing %s: %s", want, &metrics)
		}
	}
}

func TestRouterDrainRemovesReadinessButKeepsInFlightRouting(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/raft/status":
			json.NewEncoder(w).Encode(map[string]any{"leader_id": 1})
		case "/cluster/identity":
			json.NewEncoder(w).Encode(map[string]any{"catalog": true})
		case "/cluster/catalog":
			json.NewEncoder(w).Encode(Catalog{})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	router := NewRouter(Shard{ID: "catalog", ClusterID: "catalog", Peers: map[uint64]string{1: server.URL}}, "secret")
	defer router.Client.HTTP.CloseIdleConnections()
	call := func(method, path, token string) int {
		r := httptest.NewRequest(method, path, nil)
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		return w.Code
	}
	if call("POST", "/v1/router/drain", "wrong") != http.StatusUnauthorized || call("GET", "/v1/readiness", "") != http.StatusOK {
		t.Fatal("unauthorized request drained router")
	}
	if call("POST", "/v1/router/drain", "secret") != http.StatusNoContent || call("GET", "/v1/readiness", "") != http.StatusServiceUnavailable {
		t.Fatal("drain did not remove router readiness")
	}
	if call("GET", "/v1/tenants", "") != http.StatusForbidden {
		t.Fatal("unauthenticated tenant listing bypassed operator authorization")
	}
	if call("GET", "/v1/tenants", "secret") != http.StatusOK {
		t.Fatal("drain interrupted an authorized tenant listing route")
	}
	if call("POST", "/v1/router/resume", "secret") != http.StatusNoContent || call("GET", "/v1/readiness", "") != http.StatusOK {
		t.Fatal("router did not resume")
	}
	server.Close()
	call("POST", "/v1/router/drain", "secret")
	for _, path := range []string{"/v1/metrics", "/v1/diagnostics"} {
		if call("GET", path, "wrong") != http.StatusUnauthorized || call("POST", path, "secret") != http.StatusMethodNotAllowed {
			t.Fatalf("diagnostics authorization/method contract failed: %s", path)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		request := httptest.NewRequest("GET", path, nil).WithContext(ctx)
		request.Header.Set("Authorization", "Bearer secret")
		writer := httptest.NewRecorder()
		router.ServeHTTP(writer, request)
		if writer.Code != http.StatusOK {
			t.Fatalf("drained router diagnostics contacted unavailable catalog: %d %s", writer.Code, writer.Body)
		}
		if path == "/v1/metrics" && !strings.Contains(writer.Body.String(), "graphdb_router_draining 1") {
			t.Fatalf("missing local drain metric: %s", writer.Body)
		}
	}
}

func TestRouterCatalogFallbackRemainsBoundedAndFenced(t *testing.T) {
	var unavailable atomic.Bool
	var state atomic.Int64
	state.Store(1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if unavailable.Load() {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		switch r.URL.Path {
		case "/raft/status":
			json.NewEncoder(w).Encode(map[string]any{"leader_id": 1})
		case "/cluster/placement/known":
			placement := Placement{Tenant: "known", Shard: "data", Epoch: 1, State: "active"}
			if state.Load() == 2 {
				placement.State = "moving"
			}
			json.NewEncoder(w).Encode(Resolution{Placement: placement, Shard: Shard{ID: "data"}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	router := NewRouter(Shard{ID: "catalog", ClusterID: "catalog", Peers: map[uint64]string{1: server.URL}}, "secret")
	defer router.Client.HTTP.CloseIdleConnections()
	ctx := context.Background()
	if _, err := router.resolve(ctx, "known"); err != nil {
		t.Fatal(err)
	}
	unavailable.Store(true)
	router.mu.Lock()
	cached := router.placements["known"]
	cached.expires = time.Now().Add(-time.Second)
	router.placements["known"] = cached
	router.mu.Unlock()
	if route, err := router.resolve(ctx, "known"); err != nil || route.Placement.Epoch != 1 {
		t.Fatalf("known route unavailable: %+v, %v", route, err)
	}
	if _, err := router.resolve(ctx, "unknown"); err == nil {
		t.Fatal("invented a route during catalog outage")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := router.resolve(canceled, "known"); err == nil {
		t.Fatal("fallback ignored caller cancellation")
	}
	router.mu.Lock()
	cached.retainUntil = time.Now().Add(-time.Second)
	router.placements["known"] = cached
	router.mu.Unlock()
	if _, err := router.resolve(ctx, "known"); err == nil {
		t.Fatal("fallback outlived its bound")
	}
	unavailable.Store(false)
	router.catalogRetryAt.Store(0)
	if _, err := router.resolve(ctx, "known"); err != nil {
		t.Fatal(err)
	}
	state.Store(2)
	router.mu.Lock()
	cached = router.placements["known"]
	cached.expires = time.Now().Add(-time.Second)
	router.placements["known"] = cached
	router.mu.Unlock()
	if _, err := router.resolve(ctx, "known"); err == nil {
		t.Fatal("ignored authoritative migration state")
	}
	unavailable.Store(true)
	if _, err := router.resolve(ctx, "known"); err == nil {
		t.Fatal("resurrected route invalidated by migration")
	}
}

func TestRouterCachedPlacementDuringMigration(t *testing.T) {
	const fenced = `{"code":"shard_epoch_changed","error":"tenant is moving or belongs to another shard","retryable":true}`
	for _, tc := range []struct {
		name, method, state, rejection string
		status, refreshes              int
	}{
		{"read", http.MethodGet, "moving", fenced, 503, 1},
		{"write", http.MethodPost, "moving", fenced, 503, 1},
		{"completed_move", http.MethodGet, "active", fenced, 409, 1},
		{"catalog_unavailable", http.MethodPost, "unavailable", fenced, 409, 2},
		{"catalog_timeout", http.MethodGet, "timeout", fenced, 409, 1},
		{"business_conflict", http.MethodPost, "moving", `{"code":"batch_conflict","retryable":false}`, 409, 0},
		{"nonretryable", http.MethodPost, "moving", `{"code":"shard_epoch_changed","retryable":false}`, 409, 0},
		{"large_conflict", http.MethodGet, "moving", `{"code":"shard_epoch_changed","retryable":true,"error":"` + strings.Repeat("x", 8192) + `"}`, 409, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var moving atomic.Bool
			var lookups, attempts atomic.Int64
			shard := Shard{ID: "data", ClusterID: "data", Peers: map[uint64]string{}}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				switch request.URL.Path {
				case "/raft/status":
					json.NewEncoder(w).Encode(map[string]any{"leader_id": 1})
				case "/cluster/placement/tenant-a":
					lookups.Add(1)
					if moving.Load() && tc.state == "unavailable" {
						http.Error(w, "catalog unavailable", http.StatusServiceUnavailable)
						return
					}
					if moving.Load() && tc.state == "timeout" {
						<-request.Context().Done()
						return
					}
					placement := Placement{Tenant: "tenant-a", Shard: "data", Epoch: 1, State: "active"}
					if moving.Load() {
						placement.State = tc.state
						placement.Epoch = 2
					}
					json.NewEncoder(w).Encode(Resolution{Placement: placement, Shard: shard})
				case "/cluster/action":
					moving.Store(true)
					io.WriteString(w, `{}`)
				default:
					attempts.Add(1)
					if request.Header.Get(EpochHeader) != "1" {
						t.Error("request was replayed with a different epoch")
					}
					if moving.Load() {
						w.Header().Set("Content-Type", "application/json")
						w.Header().Set("Content-Length", fmt.Sprint(len(tc.rejection)))
						w.WriteHeader(http.StatusConflict)
						io.WriteString(w, tc.rejection)
					} else {
						io.WriteString(w, `{}`)
					}
				}
			}))
			defer server.Close()
			shard.Peers[1] = server.URL
			first, second := NewRouter(shard, "secret"), NewRouter(shard, "secret")
			defer first.Client.HTTP.CloseIdleConnections()
			defer second.Client.HTTP.CloseIdleConnections()
			call := func(router *Router, method, path, body string) *httptest.ResponseRecorder {
				request := httptest.NewRequest(method, path, strings.NewReader(body))
				request.Header.Set("Authorization", "Bearer secret")
				request.Header.Set("X-Tenant-ID", "tenant-a")
				writer := httptest.NewRecorder()
				router.ServeHTTP(writer, request)
				return writer
			}
			for _, router := range []*Router{first, second} {
				for range 2 {
					if w := call(router, http.MethodGet, "/v1/entities/host:1", ""); w.Code != http.StatusOK {
						t.Fatalf("warm route: %d %s", w.Code, w.Body)
					}
				}
			}
			if lookups.Load() != 2 {
				t.Fatalf("normal requests stopped using the placement cache: %d", lookups.Load())
			}
			if w := call(first, http.MethodPost, "/v1/cluster/moves", `{"tenant_id":"tenant-a","target":"other"}`); w.Code != http.StatusAccepted {
				t.Fatalf("move: %d %s", w.Code, w.Body)
			}
			path, body := "/v1/entities/host:1", ""
			if tc.method == http.MethodPost {
				path, body = "/v1/commits", `{"source":"test"}`
			}
			started := time.Now()
			w := call(second, tc.method, path, body)
			if w.Code != tc.status {
				t.Fatalf("cached router response: %d %s, want %d", w.Code, w.Body, tc.status)
			}
			if attempts.Load() != 5 || lookups.Load() > int64(2+tc.refreshes) {
				t.Fatalf("request replay or unbounded catalog work: data=%d catalog=%d", attempts.Load(), lookups.Load())
			}
			if tc.state == "timeout" && time.Since(started) >= 2*time.Second {
				t.Fatal("placement refresh exceeded the bounded catalog probe")
			}
			if tc.status == 409 && w.Body.String() != tc.rejection {
				t.Fatalf("conflict response was changed: %s", w.Body)
			}
			if tc.status == 503 {
				var result struct {
					Code      string `json:"code"`
					Retryable bool   `json:"retryable"`
				}
				if json.Unmarshal(w.Body.Bytes(), &result) != nil || result.Code != "shard_unavailable" || !result.Retryable || w.Header().Get("Retry-After") != "1" || w.Header().Get("Content-Length") != fmt.Sprint(w.Body.Len()) {
					t.Fatalf("migration response lost retry contract: %s %v", w.Body, w.Header())
				}
			}
		})
	}
}

func TestRouterRefreshesPlacementWhenOldShardHasNoLeader(t *testing.T) {
	var restored atomic.Bool
	var lookups, oldRequests, recoveredRequests atomic.Int64
	old := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/raft/status" {
			oldRequests.Add(1)
		}
		http.Error(w, "shard unavailable", http.StatusServiceUnavailable)
	}))
	defer old.Close()
	recovered := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/raft/status":
			_ = json.NewEncoder(w).Encode(map[string]int{"leader_id": 1})
		case "/cluster/data/v1/entities/host:1":
			recoveredRequests.Add(1)
			if req.Header.Get("X-Tenant-ID") != "tenant-a" || req.Header.Get(EpochHeader) != "4" {
				t.Errorf("forwarded tenant and epoch = %q, %q", req.Header.Get("X-Tenant-ID"), req.Header.Get(EpochHeader))
			}
			_, _ = io.WriteString(w, `{"entity":{"id":"host:1"}}`)
		default:
			http.NotFound(w, req)
		}
	}))
	defer recovered.Close()
	catalog := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/raft/status":
			_ = json.NewEncoder(w).Encode(map[string]int{"leader_id": 1})
		case "/cluster/placement/tenant-a":
			lookups.Add(1)
			epoch, id, peer := uint64(2), "shard-b", old.URL
			if restored.Load() {
				epoch, id, peer = 4, "shard-a", recovered.URL
			}
			_ = json.NewEncoder(w).Encode(Resolution{
				Placement: Placement{Tenant: "tenant-a", Shard: id, State: "active", Epoch: epoch},
				Shard:     Shard{ID: id, ClusterID: id, Peers: map[uint64]string{1: peer}},
			})
		default:
			http.NotFound(w, req)
		}
	}))
	defer catalog.Close()
	router := NewRouter(Shard{ID: "catalog", ClusterID: "catalog", Peers: map[uint64]string{1: catalog.URL}}, "test")
	defer router.Client.HTTP.CloseIdleConnections()
	if _, err := router.resolve(t.Context(), "tenant-a"); err != nil {
		t.Fatal(err)
	}
	read := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/v1/entities/host:1", nil)
		req.Header.Set("X-Tenant-ID", "tenant-a")
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		return w
	}
	restored.Store(true)
	if w := read(); w.Code != http.StatusOK || w.Body.String() != `{"entity":{"id":"host:1"}}` {
		t.Fatalf("read after source recovered = %d %s", w.Code, w.Body)
	}
	if lookups.Load() != 2 || oldRequests.Load() != 0 || recoveredRequests.Load() != 1 {
		t.Fatalf("request counts: catalog=%d old=%d recovered=%d", lookups.Load(), oldRequests.Load(), recoveredRequests.Load())
	}
	restored.Store(false)
	router.forgetPlacement("tenant-a")
	if _, err := router.resolve(t.Context(), "tenant-a"); err != nil {
		t.Fatal(err)
	}
	if w := read(); w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") != "1" {
		t.Fatalf("unchanged unavailable route = %d %s", w.Code, w.Body)
	}
	if lookups.Load() != 4 || oldRequests.Load() != 0 {
		t.Fatalf("unavailable route was forwarded or repeatedly refreshed: catalog=%d old=%d", lookups.Load(), oldRequests.Load())
	}
}

func TestRouterTenantPagesUseCatalogOrderAndOwnershipHeaders(t *testing.T) {
	state := Catalog{Shards: map[string]Shard{}, Tenants: map[string]Placement{}}
	var detailReads atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/raft/status":
			json.NewEncoder(w).Encode(map[string]any{"leader_id": 1})
		case "/cluster/catalog":
			json.NewEncoder(w).Encode(state)
		default:
			id := strings.TrimPrefix(r.URL.Path, "/cluster/data/v1/tenants/")
			if _, ok := state.Tenants[id]; !ok {
				http.NotFound(w, r)
				return
			}
			detailReads.Add(1)
			if r.Header.Get("X-Tenant-ID") != id || r.Header.Get(EpochHeader) != "7" || r.Header.Get("Authorization") != "Bearer secret" || r.Header.Get("X-Raft-Cluster") != "data" {
				t.Errorf("routing headers=%v", r.Header)
			}
			json.NewEncoder(w).Encode(storage.TenantInfo{TenantMetadata: storage.TenantMetadata{TenantID: id}})
		}
	}))
	defer server.Close()
	state.Shards["data"] = Shard{ID: "data", ClusterID: "data", Peers: map[uint64]string{1: server.URL}}
	for i := 0; i < 10000; i++ {
		id := fmt.Sprintf("tenant-%05d", i)
		state.Tenants[id] = Placement{Tenant: id, Shard: "data", Epoch: 7}
	}
	router := NewRouter(Shard{ID: "catalog", ClusterID: "catalog", Peers: map[uint64]string{1: server.URL}}, "secret")
	defer router.Client.HTTP.CloseIdleConnections()
	request := httptest.NewRequest(http.MethodGet, "/v1/tenants?limit=25&cursor=tenant-09974", nil)
	request.Header.Set("Authorization", "Bearer secret")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, request)
	var page storage.TenantInfoPage
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &page) != nil || len(page.Tenants) != 25 || page.Total != 10000 || page.Tenants[0].TenantID != "tenant-09975" || page.NextCursor != "" || detailReads.Load() != 25 {
		t.Fatalf("page=%s reads=%d", w.Body.String(), detailReads.Load())
	}
	request = httptest.NewRequest(http.MethodGet, "/v1/cluster?limit=25&q=TENANT-099", nil)
	request.Header.Set("Authorization", "Bearer secret")
	w = httptest.NewRecorder()
	router.ServeHTTP(w, request)
	var catalogPage struct {
		Tenants map[string]Placement `json:"tenants"`
		Total   int                  `json:"total"`
		Next    string               `json:"next_cursor"`
	}
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &catalogPage) != nil || len(catalogPage.Tenants) != 25 || catalogPage.Total != 100 || catalogPage.Next != "tenant-09924" {
		t.Fatalf("catalog page=%s", w.Body.String())
	}
}

func TestRouterRequiresOperatorTokenForAdministrativeForwarding(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) }))
	defer server.Close()
	router := NewRouter(Shard{ID: "catalog", ClusterID: "catalog", Peers: map[uint64]string{1: server.URL}}, "secret")
	defer router.Client.HTTP.CloseIdleConnections()
	for _, route := range []struct{ method, path string }{{"GET", "/v1/tenants"}, {"POST", "/v1/tenants/tenant-a/purge"}, {"POST", "/v1/control/gc"}, {"POST", "/v1/control/recover"}, {"PUT", "/v1/tenant-config"}} {
		request := httptest.NewRequest(route.method, route.path, strings.NewReader(`{}`))
		request.Header.Set("X-Tenant-ID", "tenant-a")
		response := httptest.NewRecorder()
		router.ServeHTTP(response, request)
		if response.Code != http.StatusForbidden {
			t.Errorf("unauthorized administration %s returned %d", route.path, response.Code)
		}
	}
}

func TestLeaderDiscoveryHedgesAndCoalesces(t *testing.T) {
	var probes atomic.Int64
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { probes.Add(1); <-r.Context().Done() }))
	defer slow.Close()
	fast := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		probes.Add(1)
		time.Sleep(20 * time.Millisecond)
		json.NewEncoder(w).Encode(map[string]any{"leader_id": 2})
	}))
	defer fast.Close()
	client := NewClient("token")
	shard := Shard{ClusterID: "cluster", ID: "a", Peers: map[uint64]string{1: slow.URL, 2: fast.URL}}
	start := time.Now()
	var wg sync.WaitGroup
	for range 24 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			origin, err := client.Leader(context.Background(), shard)
			if err != nil || origin != fast.URL {
				t.Errorf("leader=%s err=%v", origin, err)
			}
		}()
	}
	wg.Wait()
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("dead peer stalls discovery: %s", elapsed)
	}
	if n := probes.Load(); n > 3 {
		t.Errorf("discovery stampede: %d probes", n)
	}
}

func TestRouterLostMutationResponseIsNotRetryable(t *testing.T) {
	for _, test := range []struct{ name, path, body, key string }{
		{"commit", "/v1/commits", "{}", ""},
		{"bodyless", "/v1/tasks/task-a/retry", "", "Idempotency-Key"},
		{"bodyless-alternate-key", "/v1/tasks/task-a/retry", "", "X-Idempotency-Key"},
		{"template-save", "/v1/query/templates", "{}", "Idempotency-Key"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var mutations atomic.Int64
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/raft/status" {
					json.NewEncoder(w).Encode(map[string]any{"leader_id": 1})
					return
				}
				body, err := io.ReadAll(r.Body)
				if err != nil || string(body) != test.body || (test.key != "" && r.Header.Get(test.key) != "caller-key") {
					t.Errorf("forwarded mutation changed: body=%q headers=%v err=%v", body, r.Header, err)
				}
				mutations.Add(1)
				conn, _, err := w.(http.Hijacker).Hijack()
				if err == nil {
					conn.Close()
				}
			}))
			defer backend.Close()
			shard := Shard{ID: "a", ClusterID: "c", Peers: map[uint64]string{1: backend.URL}}
			router := NewRouter(shard, "token")
			defer router.Client.HTTP.CloseIdleConnections()
			response := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodPost, test.path, nil)
			if test.body != "" {
				request.Body = io.NopCloser(strings.NewReader(test.body))
				request.ContentLength = int64(len(test.body))
			}
			if test.key != "" {
				request.Header.Set(test.key, "caller-key")
			}
			router.proxy(response, request, shard, 1, "tenant-a")
			var failure struct {
				Code      string
				Error     string
				Message   string
				Retryable bool
			}
			if err := json.Unmarshal(response.Body.Bytes(), &failure); err != nil || failure.Code != "write_outcome_unknown" || failure.Message == "" || failure.Message != failure.Error || failure.Retryable || response.Code != http.StatusBadGateway || mutations.Load() != 1 {
				t.Fatalf("lost response outcome: %d %s mutations=%d err=%v", response.Code, response.Body.String(), mutations.Load(), err)
			}
		})
	}
}

func TestRouterLostQueryResponseRemainsRetryable(t *testing.T) {
	var queries atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/raft/status" {
			json.NewEncoder(w).Encode(map[string]any{"leader_id": 1})
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		queries.Add(1)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			conn.Close()
		}
	}))
	defer backend.Close()
	shard := Shard{ID: "a", ClusterID: "c", Peers: map[uint64]string{1: backend.URL}}
	router := NewRouter(shard, "token")
	defer router.Client.HTTP.CloseIdleConnections()
	for _, path := range []string{"/v1/query", "/v1/query/stream", "/v1/query/graphql", "/v1/query/gql", "/v1/query/gql/stream", "/v1/query/templates/example"} {
		t.Run(path, func(t *testing.T) {
			before := queries.Load()
			response := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodPost, path, strings.NewReader("{}"))
			router.proxy(response, request, shard, 1, "tenant-a")
			var failure struct {
				Code      string
				Retryable bool
			}
			if err := json.Unmarshal(response.Body.Bytes(), &failure); err != nil || failure.Code != "shard_unavailable" || !failure.Retryable || queries.Load()-before != 1 {
				t.Fatalf("lost query response: %d %s attempts=%d err=%v", response.Code, response.Body, queries.Load()-before, err)
			}
		})
	}
}

func TestClientLostMutationResponseDoesNotReplay(t *testing.T) {
	for _, body := range []any{nil, map[string]any{"operation": "cancel"}} {
		t.Run(fmt.Sprint(body), func(t *testing.T) {
			var attempts atomic.Int64
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/raft/status" {
					json.NewEncoder(w).Encode(map[string]any{"leader_id": 1})
					return
				}
				_, _ = io.Copy(io.Discard, r.Body)
				attempts.Add(1)
				conn, _, err := w.(http.Hijacker).Hijack()
				if err == nil {
					conn.Close()
				}
			}))
			defer backend.Close()
			shard := Shard{ID: "a", ClusterID: "c", Peers: map[uint64]string{1: backend.URL}}
			client := NewClient("token")
			defer client.HTTP.CloseIdleConnections()
			for _, key := range []string{"Idempotency-Key", "X-Idempotency-Key"} {
				before := attempts.Load()
				response, err := client.Do(context.Background(), shard, http.MethodPost, "/cluster/action", body, http.Header{key: []string{"caller-key"}})
				if response != nil {
					response.Body.Close()
				}
				if err == nil || attempts.Load()-before != 1 {
					t.Errorf("lost mutation response with %s: attempts=%d err=%v", key, attempts.Load()-before, err)
				}
			}
		})
	}
}

func TestClientRetriesFragmentReadAfterLeaderFailure(t *testing.T) {
	var attempts atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/raft/status" {
			json.NewEncoder(w).Encode(map[string]any{"leader_id": 1})
			return
		}
		var input []map[string]string
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil || len(input) != 1 || input[0]["tenant_id"] != "t" {
			t.Errorf("fragment request body changed: %+v %v", input, err)
		}
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		json.NewEncoder(w).Encode([]map[string]any{{"rows": []any{}}})
	}))
	defer backend.Close()
	client := NewClient("token")
	defer client.HTTP.CloseIdleConnections()
	shard := Shard{ID: "a", ClusterID: "c", Peers: map[uint64]string{1: backend.URL}}
	var result []map[string]any
	err := client.JSON(context.Background(), shard, http.MethodPost, "/cluster/graph/read-batch", []map[string]string{{"tenant_id": "t"}}, &result)
	if err != nil || attempts.Load() != 2 || len(result) != 1 {
		t.Fatalf("immutable read did not recover: attempts=%d response=%v error=%v", attempts.Load(), result, err)
	}
}

func TestGraphAdmissionKeepsOtherTenantsAndReadsAvailable(t *testing.T) {
	client := NewClient("token")
	releases := make([]func(), 0, 8)
	for range 8 {
		release := client.graphAdmission.acquire(t.Context(), graphScope{"cluster", "slow"}, false)
		if release == nil {
			t.Fatal("slow tenant exhausted its budget early")
		}
		releases = append(releases, release)
	}
	defer func() {
		for _, release := range releases {
			release()
		}
	}()
	if release := client.graphAdmission.acquire(t.Context(), graphScope{"cluster", "slow"}, false); release != nil {
		release()
		t.Fatal("slow tenant exceeded its read budget")
	}
	write := client.graphAdmission.acquire(t.Context(), graphScope{"cluster", "healthy"}, true)
	read := client.graphAdmission.acquire(t.Context(), graphScope{"cluster", "healthy"}, false)
	if write == nil || read == nil {
		t.Fatal("healthy tenant lost access when another tenant filled its read slots")
	}
	write()
	read()
}

func TestCallerTimeoutLeavesOtherTenantCatalogReadsAvailable(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/raft/status":
			json.NewEncoder(w).Encode(map[string]int{"leader_id": 1})
		case "/cluster/placement/a":
			<-r.Context().Done()
		case "/cluster/placement/b":
			json.NewEncoder(w).Encode(map[string]string{"tenant": "b"})
		}
	}))
	defer server.Close()
	catalog := Shard{ID: "catalog", ClusterID: "catalog", Peers: map[uint64]string{1: server.URL}}
	router := NewRouter(catalog, "secret")
	defer router.Client.HTTP.CloseIdleConnections()
	if _, err := router.Client.Leader(t.Context(), catalog); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	var placement map[string]string
	if err := router.catalogRead(ctx, "/cluster/placement/a", &placement); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first tenant: %v", err)
	}
	if err := router.catalogRead(t.Context(), "/cluster/placement/b", &placement); err != nil || placement["tenant"] != "b" {
		t.Fatalf("second tenant: %v, %v", placement, err)
	}
}
