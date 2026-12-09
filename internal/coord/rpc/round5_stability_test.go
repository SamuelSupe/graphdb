package rpc

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
)

// TestProp_Round5_RPCWatchSynchronousAttachAndErrorPropagation verifies P1-A7:
//  1. Client.Watch blocks until the server subscription is actually established
//     so mutations occurring immediately after Watch returns are never missed.
//  2. Client.Watch surfaces ErrWatchCompacted (410 Gone) and 401/403 auth errors
//     directly instead of swallowing them in an async retry loop.
func TestProp_Round5_RPCWatchSynchronousAttachAndErrorPropagation(t *testing.T) {
	ctx := context.Background()
	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	srv, err := NewServer(ServerConfig{Store: eng, AuthToken: "secret-rw"})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer func() {
		srv.Shutdown()
		ts.Close()
	}()

	// 1. Wrong auth token -> Watch MUST immediately return an error (not ch, nil).
	badCli, err := NewClient(ClientConfig{Endpoints: []string{ts.URL}, AuthToken: "wrong-token"})
	if err != nil {
		t.Fatal(err)
	}
	defer badCli.Close()
	badCtx, badCancel := context.WithTimeout(ctx, 2*time.Second)
	defer badCancel()
	if ch, wErr := badCli.Watch(badCtx, "/kv/", 0); wErr == nil {
		t.Fatalf("expected auth error from Watch with wrong token, got ch=%v err=nil", ch)
	}

	// 2. Valid token -> Watch returns ONLY after subscribed on server; immediate mutation is delivered.
	cli, err := NewClient(ClientConfig{Endpoints: []string{ts.URL}, AuthToken: "secret-rw"})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	wCtx, wCancel := context.WithCancel(ctx)
	defer wCancel()
	ch, err := cli.Watch(wCtx, "/kv/", 0)
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}
	// Mutate IMMEDIATELY after Watch returns (no sleep!): MUST be received!
	if _, err := cli.CompareAndSwap(ctx, "/kv/instant", []byte("v1"), 0, coord.CASCondition{}); err != nil {
		t.Fatalf("CAS failed: %v", err)
	}
	select {
	case ev, ok := <-ch:
		if !ok || ev.Entry.Key != "/kv/instant" {
			t.Fatalf("unexpected watch event: ok=%v ev=%+v", ok, ev)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for immediate post-Watch mutation (async attach race!)")
	}

	// 3. 410 Gone server -> Watch MUST return coord.ErrWatchCompacted directly.
	goneTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "watch revision compacted", http.StatusGone)
	}))
	defer goneTS.Close()
	goneCli, err := NewClient(ClientConfig{Endpoints: []string{goneTS.URL}})
	if err != nil {
		t.Fatal(err)
	}
	defer goneCli.Close()
	if _, err := goneCli.Watch(ctx, "/kv/", 1); !errors.Is(err, coord.ErrWatchCompacted) {
		t.Fatalf("Watch on 410 Gone err=%v, want coord.ErrWatchCompacted", err)
	}
}

// TestProp_Round5_RPCHandleWatchClearsWriteDeadlineOnKeepAlive verifies P1-A8:
// after handleWatch returns on an HTTP/1.1 connection, the connection's write
// deadline is cleared so subsequent keep-alive RPCs are not poisoned.
func TestProp_Round5_RPCHandleWatchClearsWriteDeadlineOnKeepAlive(t *testing.T) {
	ctx := context.Background()
	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	srv, err := NewServer(ServerConfig{Store: eng})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer func() {
		srv.Shutdown()
		ts.Close()
	}()

	cli, err := NewClient(ClientConfig{Endpoints: []string{ts.URL}})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	wCtx, wCancel := context.WithCancel(ctx)
	ch, err := cli.Watch(wCtx, "/kv/", 0)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	wCancel()
	for range ch {
	}

	// Subsequent CAS on the same client/server MUST succeed cleanly.
	if _, err := cli.CompareAndSwap(ctx, "/kv/post-watch", []byte("ok"), 0, coord.CASCondition{}); err != nil {
		t.Fatalf("CAS after watch close failed: %v", err)
	}
}
