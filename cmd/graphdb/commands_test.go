package main

import (
	"context"
	"net/http"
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
