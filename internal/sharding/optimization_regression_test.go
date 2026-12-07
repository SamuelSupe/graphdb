package sharding

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/partition"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestRouterEmptyTokenRejectsAdminMaintenanceAndDiagnostics(t *testing.T) {
	router := NewRouter(Shard{ID: "catalog", ClusterID: "catalog", Peers: map[uint64]string{1: "http://127.0.0.1:1"}}, "")
	defer router.Client.HTTP.CloseIdleConnections()

	cases := []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/v1/router/drain"},
		{http.MethodPost, "/v1/router/resume"},
		{http.MethodGet, "/v1/cluster"},
		{http.MethodGet, "/metrics"},
		{http.MethodGet, "/v1/diagnostics"},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		req.Header.Set("Authorization", "Bearer ")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s %s with empty router token: status=%d want=401", tc.method, tc.path, rec.Code)
		}
	}
}

func TestRouterScopedTenantListFiltersToSingleTenant(t *testing.T) {
	var shardAHits, shardBHits atomic.Int32
	var state Catalog
	serverA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/raft/status" {
			_ = json.NewEncoder(w).Encode(map[string]any{"leader_id": 1})
			return
		}
		shardAHits.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"tenants": []storage.TenantInfo{{TenantMetadata: storage.TenantMetadata{TenantID: "tenant-a"}}}})
	}))
	defer serverA.Close()
	serverB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/raft/status":
			_ = json.NewEncoder(w).Encode(map[string]any{"leader_id": 1})
		case "/cluster/catalog":
			_ = json.NewEncoder(w).Encode(state)
		case "/cluster/data/v1/tenants/tenant-b":
			shardBHits.Add(1)
			_ = json.NewEncoder(w).Encode(storage.TenantInfo{TenantMetadata: storage.TenantMetadata{TenantID: "tenant-b"}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer serverB.Close()

	state = Catalog{
		Shards: map[string]Shard{
			"a": {ID: "a", ClusterID: "a", Peers: map[uint64]string{1: serverA.URL}},
			"b": {ID: "b", ClusterID: "b", Peers: map[uint64]string{1: serverB.URL}},
		},
		Tenants: map[string]Placement{
			"tenant-a": {Tenant: "tenant-a", Shard: "a", Epoch: 1, State: "active"},
			"tenant-b": {Tenant: "tenant-b", Shard: "b", Epoch: 2, State: "active"},
		},
	}
	router := NewRouter(Shard{ID: "catalog", ClusterID: "catalog", Peers: map[uint64]string{1: serverB.URL}}, "secret")
	defer router.Client.HTTP.CloseIdleConnections()

	req := httptest.NewRequest(http.MethodGet, "/v1/tenants", nil)
	req.Header.Set("Authorization", "Bearer secret")
	req.Header.Set("X-Tenant-ID", "tenant-b")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("scoped list status=%d body=%s", rec.Code, rec.Body.String())
	}
	var unpaged struct {
		Tenants []storage.TenantInfo `json:"tenants"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &unpaged); err != nil || len(unpaged.Tenants) != 1 || unpaged.Tenants[0].TenantID != "tenant-b" {
		t.Fatalf("unexpected scoped list response: %s (%v)", rec.Body.String(), err)
	}
	if shardAHits.Load() != 0 || shardBHits.Load() != 1 {
		t.Fatalf("expected single-shard scoped lookup, got shardA=%d shardB=%d", shardAHits.Load(), shardBHits.Load())
	}

	reqPage := httptest.NewRequest(http.MethodGet, "/v1/tenants?limit=10", nil)
	reqPage.Header.Set("Authorization", "Bearer secret")
	reqPage.Header.Set("X-Tenant-ID", "tenant-b")
	recPage := httptest.NewRecorder()
	router.ServeHTTP(recPage, reqPage)
	var paged storage.TenantInfoPage
	if recPage.Code != http.StatusOK || json.Unmarshal(recPage.Body.Bytes(), &paged) != nil || len(paged.Tenants) != 1 || paged.Total != 1 || paged.Tenants[0].TenantID != "tenant-b" {
		t.Fatalf("unexpected paged scoped response: status=%d body=%s", recPage.Code, recPage.Body.String())
	}
}

func TestRouterTransient5xxPreservesCatalogOutageFallback(t *testing.T) {
	var catalogDown, dataBadGateway atomic.Bool
	var dataShard Shard
	dataServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/raft/status" {
			_ = json.NewEncoder(w).Encode(map[string]any{"leader_id": 1})
			return
		}
		if dataBadGateway.Load() {
			http.Error(w, "upstream transient failure", http.StatusBadGateway)
			return
		}
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer dataServer.Close()
	dataShard = Shard{ID: "data", ClusterID: "data", Peers: map[uint64]string{1: dataServer.URL}}

	catalogServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/raft/status" {
			_ = json.NewEncoder(w).Encode(map[string]any{"leader_id": 1})
			return
		}
		if catalogDown.Load() {
			http.Error(w, "catalog down", http.StatusServiceUnavailable)
			return
		}
		if r.URL.Path == "/cluster/placement/tenant-a" {
			_ = json.NewEncoder(w).Encode(Resolution{
				Placement: Placement{Tenant: "tenant-a", Shard: "data", Epoch: 1, State: "active"},
				Shard:     dataShard,
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer catalogServer.Close()

	router := NewRouter(Shard{ID: "catalog", ClusterID: "catalog", Peers: map[uint64]string{1: catalogServer.URL}}, "secret")
	defer router.Client.HTTP.CloseIdleConnections()

	doGet := func() int {
		req := httptest.NewRequest(http.MethodGet, "/v1/entities", nil)
		req.Header.Set("X-Tenant-ID", "tenant-a")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec.Code
	}
	if code := doGet(); code != http.StatusOK {
		t.Fatalf("warm request status=%d", code)
	}
	dataBadGateway.Store(true)
	if code := doGet(); code != http.StatusBadGateway {
		t.Fatalf("transient 502 status=%d", code)
	}
	// Fresh TTL is expired, but retained fallback survives a simultaneous catalog outage.
	dataBadGateway.Store(false)
	catalogDown.Store(true)
	if code := doGet(); code != http.StatusOK {
		t.Fatalf("expected retained fallback route during catalog outage after transient 502, got status=%d", code)
	}
}

func TestGraphMoveCancellingDoesNotReturnIdempotent202(t *testing.T) {
	var state Catalog
	var g partition.Graph
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/raft/status":
			_ = json.NewEncoder(w).Encode(map[string]any{"leader_id": 1})
		case "/cluster/catalog":
			_ = json.NewEncoder(w).Encode(state)
		case "/cluster/graph/descriptor/tenant-a":
			_ = json.NewEncoder(w).Encode(g)
		case "/cluster/identity":
			_ = json.NewEncoder(w).Encode(map[string]any{"graph_partition_format": partition.FormatVersion})
		case "/cluster/action":
			_, _ = io.WriteString(w, `{}`)
		case "/cluster/graph/action":
			http.Error(w, `{"code":"graph_conflict","error":"graph is not ready for this partition move"}`, http.StatusConflict)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	shardA := Shard{ID: "a", ClusterID: "a", Peers: map[uint64]string{1: server.URL}}
	shardB := Shard{ID: "b", ClusterID: "b", Peers: map[uint64]string{1: server.URL}}
	state = Catalog{
		Version: 2,
		Shards:  map[string]Shard{"a": shardA, "b": shardB},
		Tenants: map[string]Placement{"tenant-a": {Tenant: "tenant-a", Shard: "a", Epoch: 1, State: "active", Mode: "partitioned"}},
	}
	g = partition.Graph{
		Format:     partition.FormatVersion,
		Tenant:     "tenant-a",
		Generation: 1,
		State:      "active",
		Move: &partition.Move{
			ID:        "11111111111111111111111111111111",
			Partition: 3,
			Source:    groupDescriptor(shardA),
			Target:    groupDescriptor(shardB),
			Phase:     "cancel",
		},
	}
	g.Partitions[3] = partition.Placement{Group: "a", Epoch: 1}

	router := NewRouter(shardA, "secret")
	defer router.Client.HTTP.CloseIdleConnections()
	req := httptest.NewRequest(http.MethodPost, "/v1/cluster/graphs/tenant-a/partitions/3/move", strings.NewReader(`{"target_group":"b"}`))
	req.Header.Set("Authorization", "Bearer secret")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 when existing move is cancelling, got %d (%s)", rec.Code, rec.Body.String())
	}
}

func TestGraphDescribeDoesNotOverwriteNewerDescriptor(t *testing.T) {
	var respVersion atomic.Int64
	respVersion.Store(5)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/raft/status" {
			_ = json.NewEncoder(w).Encode(map[string]any{"leader_id": 1})
			return
		}
		v := respVersion.Load()
		w.Header().Set("ETag", `"v`+string(rune('0'+v))+`"`)
		_ = json.NewEncoder(w).Encode(partition.Graph{
			Format:     partition.FormatVersion,
			Tenant:     "tenant-a",
			Generation: 1,
			Version:    v,
			State:      "active",
		})
	}))
	defer server.Close()
	client := NewClient("secret")
	defer client.HTTP.CloseIdleConnections()
	remote := GraphRemote{Client: client}
	home := partition.Group{ID: "home", ClusterID: "home", Peers: map[uint64]string{1: server.URL}}

	if _, err := remote.Describe(context.Background(), home, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	respVersion.Store(3)
	if _, err := remote.Describe(context.Background(), home, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	key := "home/home/tenant-a"
	client.mu.RLock()
	cached := client.graphDescriptors[key]
	client.mu.RUnlock()
	if cached.graph.Version != 5 {
		t.Fatalf("stale descriptor overwrote newer cache entry: got version=%d want=5", cached.graph.Version)
	}
}

func TestGraphAdmissionWaiterRetainsSlotOnParentAlive(t *testing.T) {
	adm := &graphAdmission{limits: GraphAdmissionLimits{Reads: 1, Writes: 1, Wait: 40 * time.Millisecond}}
	scope := graphScope{group: "g", tenant: "t"}
	first := adm.acquire(context.Background(), scope, true)
	if first == nil {
		t.Fatal("expected initial slot")
	}
	done := make(chan func(), 1)
	go func() {
		done <- adm.acquire(context.Background(), scope, true)
	}()
	time.Sleep(15 * time.Millisecond)
	first()
	second := <-done
	if second == nil {
		t.Fatal("expected waiter to acquire released slot")
	}
	second()
}

func TestRouterRequireTenantScopeAndCancelValidation(t *testing.T) {
	router := NewRouter(Shard{ID: "catalog", ClusterID: "catalog", Peers: map[uint64]string{1: "http://127.0.0.1:1"}}, "operator-secret")
	router.AuthToken = "user-secret"
	router.AdminToken = "admin-secret"
	router.RequireTenantScope = true
	defer router.Client.HTTP.CloseIdleConnections()

	req := httptest.NewRequest(http.MethodGet, "/v1/entities", nil)
	req.Header.Set("Authorization", "Bearer user-secret")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("missing X-Tenant-ID with RequireTenantScope: status=%d want=403", rec.Code)
	}

	reqBadCancel := httptest.NewRequest(http.MethodPost, "/v1/cluster/moves/bad%20tenant/cancel", nil)
	reqBadCancel.Header.Set("Authorization", "Bearer operator-secret")
	recBadCancel := httptest.NewRecorder()
	router.ServeHTTP(recBadCancel, reqBadCancel)
	if recBadCancel.Code != http.StatusBadRequest {
		t.Fatalf("invalid move-cancel tenant: status=%d want=400", recBadCancel.Code)
	}
}

func TestRouterWriteErrorClassifies4xxWithoutRetryAfter(t *testing.T) {
	router := NewRouter(Shard{ID: "catalog", ClusterID: "catalog", Peers: map[uint64]string{1: "http://127.0.0.1:1"}}, "secret")
	defer router.Client.HTTP.CloseIdleConnections()

	rec404 := httptest.NewRecorder()
	router.writeError(rec404, &HTTPError{Status: http.StatusNotFound, Body: "not here"})
	if rec404.Code != http.StatusNotFound {
		t.Fatalf("404 status = %d", rec404.Code)
	}
	if rec404.Header().Get("Retry-After") != "" {
		t.Fatalf("404 must not set Retry-After, got %q", rec404.Header().Get("Retry-After"))
	}
	var body404 map[string]any
	if err := json.Unmarshal(rec404.Body.Bytes(), &body404); err != nil {
		t.Fatal(err)
	}
	if body404["code"] != "not_found" || body404["retryable"] != false {
		t.Fatalf("unexpected 404 body: %+v", body404)
	}

	rec503 := httptest.NewRecorder()
	router.writeError(rec503, &HTTPError{Status: http.StatusServiceUnavailable, Body: "down"})
	if rec503.Code != http.StatusServiceUnavailable || rec503.Header().Get("Retry-After") != "1" {
		t.Fatalf("503 status=%d retry-after=%q", rec503.Code, rec503.Header().Get("Retry-After"))
	}
}

func TestGraphDescriptorMonotonicSequenceAnd404Invalidation(t *testing.T) {
	var seq atomic.Uint64
	var notFound atomic.Bool
	seq.Store(10)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/raft/status" {
			_ = json.NewEncoder(w).Encode(map[string]any{"leader_id": 1})
			return
		}
		if notFound.Load() {
			http.NotFound(w, r)
			return
		}
		s := seq.Load()
		w.Header().Set("ETag", `"s`+string(rune('0'+s))+`"`)
		_ = json.NewEncoder(w).Encode(partition.Graph{
			Format:         partition.FormatVersion,
			Tenant:         "tenant-a",
			Generation:     1,
			Version:        2,
			LayoutRevision: 1,
			Sequence:       s,
			State:          "active",
		})
	}))
	defer server.Close()
	client := NewClient("secret")
	defer client.HTTP.CloseIdleConnections()
	remote := GraphRemote{Client: client}
	home := partition.Group{ID: "home", ClusterID: "home", Peers: map[uint64]string{1: server.URL}}
	key := "home/home/tenant-a"

	if _, err := remote.Describe(context.Background(), home, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	seq.Store(7)
	if _, err := remote.Describe(context.Background(), home, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	client.mu.RLock()
	cached := client.graphDescriptors[key]
	client.mu.RUnlock()
	if cached.graph.Sequence != 10 {
		t.Fatalf("lower sequence overwrote cache: got %d want 10", cached.graph.Sequence)
	}

	notFound.Store(true)
	if _, err := remote.Describe(context.Background(), home, "tenant-a"); err == nil {
		t.Fatal("expected 404 error")
	}
	client.mu.RLock()
	_, stillCached := client.graphDescriptors[key]
	client.mu.RUnlock()
	if stillCached {
		t.Fatal("expected 404 response to evict cached graph descriptor")
	}
}

func TestClientForgetLeaderBoundsEpochsAndRetryInvalidates(t *testing.T) {
	client := NewClient("secret")
	defer client.HTTP.CloseIdleConnections()
	for i := 0; i < 1100; i++ {
		client.ForgetLeader(Shard{ID: "s", ClusterID: strings.Repeat("c", 1) + string(rune('a'+(i%26))) + time.Duration(i).String()})
	}
	client.mu.RLock()
	epochCount := len(client.discoveryEpochs)
	globalEpoch := client.discoveryGlobalEpoch
	client.mu.RUnlock()
	if epochCount >= 1024 || globalEpoch == 0 {
		t.Fatalf("expected bounded discoveryEpochs (<1024) and globalEpoch>0, got len=%d global=%d", epochCount, globalEpoch)
	}

	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/raft/status" {
			_ = json.NewEncoder(w).Encode(map[string]any{"leader_id": 1})
			return
		}
		calls.Add(1)
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer server.Close()
	shard := Shard{ID: "data", ClusterID: "data", Peers: map[uint64]string{1: server.URL}}
	resp, err := client.Do(context.Background(), shard, http.MethodGet, "/cluster/identity", nil)
	if err != nil {
		t.Fatal(err)
	}
	drainAndClose(resp.Body)
	if calls.Load() != 2 {
		t.Fatalf("expected initial + 1 retry call, got %d", calls.Load())
	}
	client.mu.RLock()
	_, cached := client.leaders["data/data"]
	client.mu.RUnlock()
	if cached {
		t.Fatal("expected failed retry 503 to invalidate cached leader")
	}
}
