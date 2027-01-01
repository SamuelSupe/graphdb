package rpc

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
)

func TestRPCServerCustomReadRoleWritePredicateAndTimeouts(t *testing.T) {
	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer eng.Close()

	srv, err := NewServer(ServerConfig{
		Store:                eng,
		AuthToken:            "rw-secret",
		ReadAuthToken:        "ro-secret",
		MaxBodyBytes:         2 << 20,
		WatchHeartbeatPeriod: 2 * time.Second,
		ReadHeaderTimeout:    3 * time.Second,
		IdleTimeout:          30 * time.Second,
		ReadRoleWriteAllowFunc: func(key string) bool {
			return strings.HasPrefix(key, "/kv/custom/heartbeats/")
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer srv.Shutdown()

	httpSrv := srv.NewHTTPServer(":0")
	if httpSrv.ReadHeaderTimeout != 3*time.Second || httpSrv.IdleTimeout != 30*time.Second {
		t.Fatalf("unexpected HTTP timeouts: header=%v idle=%v", httpSrv.ReadHeaderTimeout, httpSrv.IdleTimeout)
	}

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	roClient, err := NewClient(ClientConfig{Endpoints: []string{ts.URL}, AuthToken: "ro-secret"})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer roClient.Close()

	ctx := context.Background()
	// Custom allowed ephemeral key succeeds under ReadAuthToken.
	if _, err := roClient.CompareAndSwap(ctx, "/kv/custom/heartbeats/node-1", []byte("ok"), time.Minute, coord.CASCondition{Ephemeral: true}); err != nil {
		t.Fatalf("expected custom ephemeral key write to succeed: %v", err)
	}
	// Default reader heartbeat key is now rejected because custom predicate replaced it.
	if _, err := roClient.CompareAndSwap(ctx, "/kv/graphdb/tenants/t1/control/readers/r1", []byte("ok"), time.Minute, coord.CASCondition{Ephemeral: true}); !errors.Is(err, coord.ErrForbidden) {
		t.Fatalf("expected ErrForbidden for key outside custom ReadRoleWriteAllowFunc, got %v", err)
	}
}
