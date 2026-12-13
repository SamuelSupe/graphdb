package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/buildinfo"
	"github.com/SamuelSupe/graphdb/v3/internal/config"
	"github.com/SamuelSupe/graphdb/v3/internal/httpapi"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

func TestVersionAndCoordinatorCommands(t *testing.T) {
	oldStdout := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	runErr := run([]string{"version"})
	_ = w.Close()
	os.Stdout = oldStdout
	if runErr != nil {
		t.Fatalf("version command failed: %v", runErr)
	}
	out, _ := io.ReadAll(r)
	version, err := os.ReadFile("../../VERSION")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), buildinfo.Version) || buildinfo.Version != strings.TrimSpace(string(version)) {
		t.Fatalf("version output = %q (buildinfo=%q), want %s", string(out), buildinfo.Version, version)
	}

	if err := run([]string{"coordinator"}); err == nil || !strings.Contains(err.Error(), "unsupported in the 3.0 object-storage edition") {
		t.Fatalf("coordinator command err = %v, want 3.0 unsupported error", err)
	}

	for _, retired := range []string{"serve-router", "runtime-backup", "runtime-restore", "recover-ingest-wal", "pack-ingest-receipts", "cleanup-empty-dirs"} {
		if err := run([]string{retired}); err == nil || !strings.Contains(err.Error(), "unknown command") {
			t.Fatalf("retired command %q err = %v, want unknown command", retired, err)
		}
	}
}

func TestReaderModeRejectsMutatingCLICommands(t *testing.T) {
	t.Setenv("GRAPHDB_STORAGE", "memory")
	t.Setenv("GRAPHDB_MODE", "reader")
	t.Setenv("GRAPHDB_PREFIX", "graphdb")

	if err := run([]string{"init-tenant", "tenant-a"}); err == nil || !strings.Contains(err.Error(), "GRAPHDB_MODE=reader") {
		t.Fatalf("init-tenant in reader mode err = %v, want reader rejection", err)
	}

	// Read-only CLI commands remain permitted in reader mode.
	oldStdout := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	listErr := run([]string{"list-tenants"})
	_ = w.Close()
	os.Stdout = oldStdout
	_, _ = io.Copy(io.Discard, r)
	if listErr != nil {
		t.Fatalf("read-only list-tenants in reader mode failed: %v", listErr)
	}
}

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

func TestRunHTTPServerCancelsRequestsAfterGracePeriod(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	address := make(chan string, 1)
	entered, ended := make(chan struct{}), make(chan struct{})
	server := &http.Server{Addr: "127.0.0.1:0",
		BaseContext: func(listener net.Listener) context.Context {
			address <- listener.Addr().String()
			return context.Background()
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(entered)
			<-r.Context().Done()
			close(ended)
		}),
	}
	defer server.Close()
	done := make(chan error, 1)
	go func() { done <- runHTTPServer(ctx, server, 30*time.Millisecond) }()
	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		response, err := http.Get("http://" + <-address)
		if err == nil {
			response.Body.Close()
		}
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("request did not reach server")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown did not report expired grace period: %v", err)
	}
	select {
	case <-ended:
	case <-time.After(time.Second):
		t.Fatal("request context survived shutdown")
	}
	<-clientDone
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

	admin := newAdminHTTPServer(cfg, api)
	pprof := httptestResponse(admin.Handler, http.MethodGet, "/debug/pprof/")
	if pprof.Code != http.StatusOK {
		t.Fatalf("admin pprof status=%d, want 200", pprof.Code)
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

func TestHelpOutputDescribesCloudNativeEdition(t *testing.T) {
	var buf bytes.Buffer
	oldStdout := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	printHelp()
	_ = w.Close()
	os.Stdout = oldStdout
	_, _ = io.Copy(&buf, r)
	text := buf.String()
	if !strings.Contains(text, "serve") || strings.Contains(text, "serve-router") || strings.Contains(text, "runtime-backup") {
		t.Fatalf("unexpected help output: %s", text)
	}
}

func httptestResponse(handler http.Handler, method, path string) *httptest.ResponseRecorder {
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(method, path, nil))
	return response
}
