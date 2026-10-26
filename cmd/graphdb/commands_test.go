package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/config"
	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/httpapi"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestNewHTTPServerSetsProductionTimeouts(t *testing.T) {
	cfg := config.Config{Addr: "127.0.0.1:0", Mode: "all"}
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	server := newHTTPServer(cfg, &httpapi.Server{Store: store, Mode: cfg.Mode})

	if server.ReadHeaderTimeout != 5*time.Second {
		t.Fatalf("ReadHeaderTimeout = %s, want 5s", server.ReadHeaderTimeout)
	}
	if server.ReadTimeout != time.Minute {
		t.Fatalf("ReadTimeout = %s, want 1m", server.ReadTimeout)
	}
	if server.WriteTimeout != 10*time.Minute {
		t.Fatalf("WriteTimeout = %s, want 10m", server.WriteTimeout)
	}
	if server.IdleTimeout != 2*time.Minute {
		t.Fatalf("IdleTimeout = %s, want 2m", server.IdleTimeout)
	}
	if server.Handler == nil {
		t.Fatal("Handler is nil")
	}
}

func TestRunHTTPServerStopsOnContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	server := &http.Server{Addr: "127.0.0.1:0", Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})}
	if err := runHTTPServer(ctx, server, time.Second); err != nil {
		t.Fatalf("runHTTPServer err = %v, want nil graceful shutdown", err)
	}
}

func TestServeContextReleasesWriterLeaseOnGracefulShutdown(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	store.InstanceID = "writer-a"
	store.LeaseTTL = time.Hour
	if _, err := store.Commit(context.Background(), "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("seed commit: %v", err)
	}
	before, err := store.GetWriterLease(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("get lease before shutdown: %v", err)
	}
	if before.OwnerID != store.InstanceID {
		t.Fatalf("lease owner before shutdown = %q, want %q", before.OwnerID, store.InstanceID)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := serveContext(ctx, config.Config{Addr: "127.0.0.1:0", Mode: "all"}, store); err != nil {
		t.Fatalf("serveContext: %v", err)
	}
	after, err := store.GetWriterLease(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("get lease after shutdown: %v", err)
	}
	if after.OwnerID != "" || !after.ExpiresAt.Before(time.Now().UTC()) || after.FenceEpoch != before.FenceEpoch {
		t.Fatalf("lease after shutdown = %#v, before = %#v", after, before)
	}

	replacement := storage.NewTenantStore(store.Objects, "test")
	replacement.InstanceID = "writer-b"
	replacement.LeaseTTL = time.Hour
	if _, err := replacement.Commit(context.Background(), "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("replacement commit after shutdown: %v", err)
	}
}

func TestNewHTTPServerCombinedPprof(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		name := "disabled"
		if enabled {
			name = "enabled"
		}
		t.Run(name, func(t *testing.T) {
			cfg := config.Config{Addr: "127.0.0.1:0", Mode: "writer", PprofEnabled: enabled}
			store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
			server := newHTTPServer(cfg, &httpapi.Server{Store: store, Mode: cfg.Mode})
			for _, request := range []struct {
				method string
				path   string
				body   string
				status int
			}{
				{http.MethodPost, "/v1/tenants", `{"tenant_id":"tenant-a"}`, http.StatusOK},
				{http.MethodPost, "/v1/commits", `{"mutations":{"upsert_entities":[{"id":"host:a","kind":"host"}]}}`, http.StatusOK},
				{http.MethodGet, "/v1/entities/host:a", "", http.StatusOK},
				{http.MethodGet, "/v1/metrics", "", http.StatusOK},
			} {
				req := httptest.NewRequest(request.method, request.path, strings.NewReader(request.body))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-Tenant-ID", "tenant-a")
				rr := httptest.NewRecorder()
				server.Handler.ServeHTTP(rr, req)
				if rr.Code != request.status {
					t.Fatalf("%s %s: status=%d body=%s", request.method, request.path, rr.Code, rr.Body.String())
				}
			}
			want := http.StatusNotFound
			if enabled {
				want = http.StatusOK
			}
			for _, request := range []struct{ method, path string }{
				{http.MethodGet, "/debug/pprof/"},
				{http.MethodGet, "/debug/pprof/heap?debug=1"},
				{http.MethodPost, "/debug/pprof/symbol"},
			} {
				rr := httptestResponse(server.Handler, request.method, request.path)
				if rr.Code != want {
					t.Fatalf("%s %s: status=%d, want %d", request.method, request.path, rr.Code, want)
				}
			}
		})
	}
}

func TestNewSeparateHTTPServersUseExpectedHandlers(t *testing.T) {
	cfg := config.Config{
		Addr:         "127.0.0.1:0",
		AdminAddr:    "127.0.0.1:0",
		PprofEnabled: true,
		Mode:         "all",
	}
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	api := &httpapi.Server{Store: store, Mode: cfg.Mode}

	data := newDataHTTPServer(cfg, api)
	metrics := httptestResponse(data.Handler, http.MethodGet, "/v1/metrics")
	if metrics.Code != http.StatusNotFound {
		t.Fatalf("data metrics status=%d, want 404", metrics.Code)
	}
	dataPprof := httptestResponse(data.Handler, http.MethodGet, "/debug/pprof/")
	if dataPprof.Code != http.StatusNotFound {
		t.Fatalf("data pprof status=%d, want 404 even when enabled on admin", dataPprof.Code)
	}

	admin := newAdminHTTPServer(cfg, api)
	adminMetrics := httptestResponse(admin.Handler, http.MethodGet, "/v1/metrics")
	if adminMetrics.Code != http.StatusOK {
		t.Fatalf("admin metrics status=%d, want 200", adminMetrics.Code)
	}
	pprof := httptestResponse(admin.Handler, http.MethodGet, "/debug/pprof/")
	if pprof.Code != http.StatusOK {
		t.Fatalf("admin pprof status=%d, want 200", pprof.Code)
	}
	cfg.PprofEnabled = false
	disabled := newAdminHTTPServer(cfg, api)
	if response := httptestResponse(disabled.Handler, http.MethodGet, "/debug/pprof/"); response.Code != http.StatusNotFound {
		t.Fatalf("disabled admin pprof status=%d, want 404", response.Code)
	}
}

func TestStartAndWaitTaskReturnsTerminalState(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	if _, err := store.InitTenant(context.Background(), "tenant-a"); err != nil {
		t.Fatalf("init tenant: %v", err)
	}
	task, err := startAndWaitTask(
		context.Background(),
		store,
		"tenant-a",
		storage.TaskTypeExportSnapshot,
		nil,
	)
	if err != nil {
		t.Fatalf("start and wait task: %v", err)
	}
	if task.Status != storage.TaskStatusSucceeded || task.ResultKey == "" {
		t.Fatalf("terminal task = %#v", task)
	}
}

func httptestResponse(handler http.Handler, method, path string) *httptest.ResponseRecorder {
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(method, path, nil))
	return response
}
