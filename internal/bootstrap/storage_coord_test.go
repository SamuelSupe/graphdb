package bootstrap

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/config"
	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	coordrpc "github.com/SamuelSupe/graphdb/v3/internal/coord/rpc"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

func TestStorageRuntimeEmbeddedAndRemoteCoordModes(t *testing.T) {
	ctx := context.Background()

	// 1. Embedded local coordinator mode.
	embRuntime, err := NewStorageRuntime(ctx, config.Config{
		StoreKind:    "memory",
		Mode:         "all",
		Prefix:       "prod",
		InstanceID:   "emb-node-1",
		CoordMode:    "embedded",
		CoordStorage: "local",
		CoordDataDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewStorageRuntime embedded: %v", err)
	}
	if embRuntime.Coord == nil {
		t.Fatal("expected non-nil Coord in embedded mode")
	}
	if _, err := embRuntime.Store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:emb-1", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("embedded Commit: %v", err)
	}
	if err := embRuntime.Close(); err != nil {
		t.Fatalf("embedded Close: %v", err)
	}

	// 2. Remote standalone coordinator mode.
	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory})
	if err != nil {
		t.Fatalf("engine.Open: %v", err)
	}
	defer eng.Close()
	srv, err := coordrpc.NewServer(coordrpc.ServerConfig{Store: eng, AuthToken: "rtok"})
	if err != nil {
		t.Fatalf("rpc.NewServer: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	remRuntime, err := NewStorageRuntime(ctx, config.Config{
		StoreKind:      "memory",
		Mode:           "writer",
		Prefix:         "prod",
		InstanceID:     "remote-writer-1",
		CoordMode:      "remote",
		CoordEndpoints: []string{ts.URL},
		CoordAuthToken: "rtok",
	})
	if err != nil {
		t.Fatalf("NewStorageRuntime remote: %v", err)
	}
	if remRuntime.Coord == nil {
		t.Fatal("expected non-nil Coord in remote mode")
	}
	if _, err := remRuntime.Store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:rem-1", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("remote Commit: %v", err)
	}
	if err := remRuntime.Close(); err != nil {
		t.Fatalf("remote Close: %v", err)
	}
}
