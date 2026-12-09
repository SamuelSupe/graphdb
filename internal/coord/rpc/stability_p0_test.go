package rpc

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
)

// TestProp_RPCEvenEndpointFailoverAndHintAndProxyHardening verifies P0-B1:
//  1. 2-endpoint (even N!) failover visits ep1 cleanly when ep0 is dead or returning proxy 502/503 HTML.
//  2. Unvalidated / malformed redirect hints are rejected without bricking the client.
//  3. DeleteIfWithRev returns exact atomic (deleted, rev) over RPC.
//  4. Malformed wire counts in ListPrefix/ListLeases do not OOM panic.
func TestProp_RPCEvenEndpointFailoverAndHintAndProxyHardening(t *testing.T) {
	ctx := context.Background()
	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatalf("engine.Open: %v", err)
	}
	defer eng.Close()

	srv, err := NewServer(ServerConfig{Store: eng, AuthToken: "rw-tok", ReadAuthToken: "ro-tok"})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	goodTS := httptest.NewServer(srv.Handler())
	defer goodTS.Close()

	// Dead server (closed immediately -> ECONNREFUSED on ep0, healthy on ep1 -> even N=2!).
	deadTS := httptest.NewServer(http.NotFoundHandler())
	deadURL := deadTS.URL
	deadTS.Close()

	cli, err := NewClient(ClientConfig{
		Endpoints: []string{deadURL, goodTS.URL},
		AuthToken: "rw-tok",
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cli.Close()

	// Even with N=2 endpoints and ep0 dead, BOTH writes and reads MUST fail over to ep1!
	e, err := cli.CompareAndSwap(ctx, "/kv/even", []byte("ok"), 0, coord.CASCondition{MustNotExist: true})
	if err != nil || string(e.Value) != "ok" {
		t.Fatalf("N=2 failover CAS failed: %+v err=%v", e, err)
	}
	got, err := cli.Get(ctx, "/kv/even")
	if err != nil || string(got.Value) != "ok" {
		t.Fatalf("N=2 failover Get failed: %+v err=%v", got, err)
	}
	deleted, rev, err := cli.DeleteIfWithRev(ctx, "/kv/even", coord.CASCondition{ExpectedRevision: e.Revision})
	if err != nil || !deleted || rev <= e.Revision {
		t.Fatalf("DeleteIfWithRev = (%v, %d, %v), want (true, >%d, nil)", deleted, rev, err, e.Revision)
	}
	// Deleting missing key reports deleted=false, rev=0, err=nil!
	deleted2, rev2, err := cli.DeleteIfWithRev(ctx, "/kv/even", coord.CASCondition{})
	if err != nil || deleted2 || rev2 != 0 {
		t.Fatalf("idempotent missing DeleteIfWithRev = (%v, %d, %v), want (false, 0, nil)", deleted2, rev2, err)
	}

	// Proxy returning non-binary HTML 502 on ep0 + healthy ep1 (N=2): idempotent Get & Inspect MUST fail over!
	var proxyHits atomic.Int32
	proxyTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		w.Header().Set("Content-Type", "text/html")
		w.Header().Set("X-Coord-Leader", "http://evil-ssrf.invalid:9090")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("<html>502 Bad Gateway</html>"))
	}))
	defer proxyTS.Close()

	cli2, err := NewClient(ClientConfig{
		Endpoints: []string{proxyTS.URL, goodTS.URL},
		AuthToken: "rw-tok",
	})
	if err != nil {
		t.Fatalf("NewClient proxy: %v", err)
	}
	defer cli2.Close()

	if _, err := cli2.Stats(ctx); err != nil {
		t.Fatalf("Stats over HTML-502 proxy + healthy peer failed: %v", err)
	}
	if _, err := cli2.Inspect(ctx, "", "", 10); err != nil {
		t.Fatalf("Inspect over HTML-502 proxy + healthy peer failed: %v", err)
	}
	// Malformed/untrusted leader hint MUST NOT be cached.
	cli2.rememberLeader("not-a-valid-url")
	cli2.rememberLeader("http://evil-ssrf.invalid:9090")
	if cur := cli2.cachedLeader(); cur != goodTS.URL {
		t.Fatalf("untrusted hint poisoned leader cache: got %q want %q", cur, goodTS.URL)
	}

	// Hostile server returning 0xFFFFFFFF count in ListPrefix/ListLeases MUST fail cleanly without OOM!
	oomTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var opBuf [1]byte
		_, _ = r.Body.Read(opBuf[:])
		w.Header().Set("Content-Type", "application/octet-stream")
		bw := coord.BinWriter{}
		bw.U8(errOK)
		if rpcOp(opBuf[0]) == opList {
			bw.Str("")
		}
		bw.U32(0xFFFFFFFF)
		_, _ = w.Write(bw.B)
	}))
	defer oomTS.Close()
	oomCli, _ := NewClient(ClientConfig{Endpoints: []string{oomTS.URL}})
	defer oomCli.Close()
	if _, _, err := oomCli.ListPrefix(ctx, "", "", 10); err == nil {
		t.Fatalf("expected error on 0xFFFFFFFF ListPrefix wire count")
	}
	if _, err := oomCli.ListLeases(ctx, ""); err == nil {
		t.Fatalf("expected error on 0xFFFFFFFF ListLeases wire count")
	}
}

// TestProp_RPCServerShutdownWatchPromptAndReadOnlyHeartbeatBounds verifies P1-B2:
//  1. Server.Shutdown() immediately terminates active /coord/v1/watch handlers so http.Server.Shutdown finishes in <500ms.
//  2. Read-only token submitting ttl=0 or >64KiB ephemeral heartbeat is rejected with ErrForbidden.
func TestProp_RPCServerShutdownWatchPromptAndReadOnlyHeartbeatBounds(t *testing.T) {
	ctx := context.Background()
	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatalf("engine.Open: %v", err)
	}
	defer eng.Close()

	srv, err := NewServer(ServerConfig{Store: eng, AuthToken: "rw-tok", ReadAuthToken: "ro-tok"})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Read-only heartbeat bounds: ttl=0 (immortal RAM leak) and oversized value MUST be rejected!
	roCli, err := NewClient(ClientConfig{Endpoints: []string{ts.URL}, AuthToken: "ro-tok"})
	if err != nil {
		t.Fatalf("NewClient ro: %v", err)
	}
	defer roCli.Close()
	hbKey := "/kv/p/tenants/t1/control/readers/r1.parquet"
	if _, err := roCli.CompareAndSwap(ctx, hbKey, []byte("hb"), 0, coord.CASCondition{Ephemeral: true}); !errors.Is(err, coord.ErrForbidden) {
		t.Fatalf("ttl=0 read-only heartbeat err=%v, want ErrForbidden", err)
	}
	if _, err := roCli.CompareAndSwap(ctx, hbKey, make([]byte, maxReaderHeartbeatBytes+1), time.Minute, coord.CASCondition{Ephemeral: true}); !errors.Is(err, coord.ErrForbidden) {
		t.Fatalf("oversized read-only heartbeat err=%v, want ErrForbidden", err)
	}

	// 2. Active Watch stream MUST unblock promptly when Server.Shutdown() is invoked!
	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	wch, err := roCli.Watch(watchCtx, "/kv/", 0)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	// Trigger events until the async Watch HTTP stream subscribes and delivers one.
	rwCli, _ := NewClient(ClientConfig{Endpoints: []string{ts.URL}, AuthToken: "rw-tok"})
	defer rwCli.Close()
	pingStop := make(chan struct{})
	var pingWG sync.WaitGroup
	pingWG.Add(1)
	go func() {
		defer pingWG.Done()
		t := time.NewTicker(25 * time.Millisecond)
		defer t.Stop()
		for i := 0; ; i++ {
			_, _ = rwCli.CompareAndSwap(ctx, "/kv/ping", []byte(fmt.Sprintf("%d", i)), 0, coord.CASCondition{})
			select {
			case <-pingStop:
				return
			case <-t.C:
			}
		}
	}()
	select {
	case <-wch:
		close(pingStop)
		pingWG.Wait()
	case <-time.After(2 * time.Second):
		close(pingStop)
		pingWG.Wait()
		t.Fatalf("timed out waiting for initial watch event")
	}

	shutStart := time.Now()
	srv.Shutdown()
	shutCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := ts.Config.Shutdown(shutCtx); err != nil {
		t.Fatalf("http.Server.Shutdown stalled after srv.Shutdown(): %v", err)
	}
	if elapsed := time.Since(shutStart); elapsed > 500*time.Millisecond {
		t.Fatalf("watch shutdown took %s (want <500ms)", elapsed)
	}
}
