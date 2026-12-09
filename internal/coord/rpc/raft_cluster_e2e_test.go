package rpc

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	coordraft "github.com/SamuelSupe/graphdb/v3/internal/coord/raft"
)

func TestCoordRaft3NodeMTLSFailoverAndClientAutoRedirect(t *testing.T) {
	ctx := context.Background()
	pki := generateTestPKI(t)

	// Allocate 3 real loopback TCP ports first so all 3 peers know each other's HTTPS endpoints.
	listeners := make([]net.Listener, 3)
	peers := make([]coordraft.Peer, 3)
	endpoints := make([]string, 3)
	for i := range 3 {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen %d: %v", i, err)
		}
		listeners[i] = ln
		ep := "https://" + ln.Addr().String()
		peers[i] = coordraft.Peer{ID: fmt.Sprintf("coord-%d", i+1), Endpoint: ep}
		endpoints[i] = ep
	}

	peerClientTLS, err := BuildClientTLSConfig(pki.caFile, pki.clientCertFile, pki.clientKeyFile, "", nil)
	if err != nil {
		t.Fatalf("BuildClientTLSConfig: %v", err)
	}

	type liveNode struct {
		peer    coordraft.Peer
		store   *coordraft.Store
		httpSrv *http.Server
	}
	nodes := make([]*liveNode, 3)
	for i := range 3 {
		rs, err := coordraft.OpenStore(coordraft.StoreConfig{
			NodeID:            peers[i].ID,
			Peers:             peers,
			DataDir:           t.TempDir(),
			AuthToken:         "raft-rw-secret",
			ClientTLSConfig:   peerClientTLS,
			HeartbeatInterval: 40 * time.Millisecond,
			ElectionMin:       150 * time.Millisecond,
			ElectionMax:       300 * time.Millisecond,
			SweepInterval:     time.Hour,
		})
		if err != nil {
			t.Fatalf("OpenStore %d: %v", i, err)
		}
		srv, err := NewServer(ServerConfig{
			Store:           rs,
			RaftHandler:     rs,
			AuthToken:       "raft-rw-secret",
			ReadAuthToken:   "raft-ro-secret",
			TLSCertFile:     pki.serverCertFile,
			TLSKeyFile:      pki.serverKeyFile,
			TLSClientCAFile: pki.caFile,
		})
		if err != nil {
			_ = rs.Close()
			t.Fatalf("NewServer %d: %v", i, err)
		}
		tlsLn := tls.NewListener(listeners[i], srv.TLSConfig().Clone())
		httpSrv := srv.NewHTTPServer(listeners[i].Addr().String())
		go func() { _ = httpSrv.Serve(tlsLn) }()
		nodes[i] = &liveNode{peer: peers[i], store: rs, httpSrv: httpSrv}
	}
	defer func() {
		for _, n := range nodes {
			if n == nil {
				continue
			}
			shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = n.httpSrv.Shutdown(shutCtx)
			cancel()
			_ = n.store.Close()
		}
	}()

	// Wait for initial leader election across the real mTLS HTTP/2 cluster.
	findLeaderIdx := func(exclude int) int {
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			for i, n := range nodes {
				if n == nil || i == exclude {
					continue
				}
				if n.store.Node().IsLeader() {
					rctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
					err := n.store.Node().ReadIndex(rctx)
					cancel()
					if err == nil {
						return i
					}
				}
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatal("timed out waiting for 3-node mTLS Raft leader")
		return -1
	}

	leaderIdx := findLeaderIdx(-1)
	// Intentionally put a FOLLOWER first in client's endpoint list to verify automatic redirect!
	followerFirst := []string{
		endpoints[(leaderIdx+1)%3],
		endpoints[(leaderIdx+2)%3],
		endpoints[leaderIdx],
	}
	rwClient, err := NewClient(ClientConfig{
		Endpoints:   followerFirst,
		AuthToken:   "raft-rw-secret",
		TLSCAFile:   pki.caFile,
		TLSCertFile: pki.clientCertFile,
		TLSKeyFile:  pki.clientKeyFile,
	})
	if err != nil {
		t.Fatalf("NewClient rw: %v", err)
	}
	defer rwClient.Close()

	roClient, err := NewClient(ClientConfig{
		Endpoints:   followerFirst,
		AuthToken:   "raft-ro-secret",
		TLSCAFile:   pki.caFile,
		TLSCertFile: pki.clientCertFile,
		TLSKeyFile:  pki.clientKeyFile,
	})
	if err != nil {
		t.Fatalf("NewClient ro: %v", err)
	}
	defer roClient.Close()

	// 1. Write + Lease + Watch through multi-endpoint mTLS client (starting on a Follower!).
	e1, err := rwClient.CompareAndSwap(ctx, "/kv/raft/k1", []byte("before-kill"), 0, coord.CASCondition{MustNotExist: true})
	if err != nil {
		t.Fatalf("CAS via follower-first client failed: %v", err)
	}
	l1, err := rwClient.AcquireLease(ctx, "prod/tenant:t1", "writer-1", time.Minute)
	if err != nil || l1.FenceEpoch != 1 {
		t.Fatalf("AcquireLease via follower-first client: %+v err=%v", l1, err)
	}
	// Read-only client redirects cleanly for reads AND is forbidden from writes.
	if got, err := roClient.Get(ctx, "/kv/raft/k1"); err != nil || string(got.Value) != "before-kill" {
		t.Fatalf("roClient Get = %q err=%v", string(got.Value), err)
	}
	if _, err := roClient.CompareAndSwap(ctx, "/kv/raft/k1", []byte("nope"), 0, coord.CASCondition{}); !errors.Is(err, coord.ErrForbidden) {
		t.Fatalf("roClient CAS err=%v, want ErrForbidden", err)
	}

	watchCtx, watchCancel := context.WithCancel(ctx)
	watchCh, err := roClient.Watch(watchCtx, "/kv/raft/", e1.Revision)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}

	// 2. KILL THE LEADER MID-FLIGHT!
	killed := nodes[leaderIdx]
	nodes[leaderIdx] = nil
	_ = killed.httpSrv.Close()
	_ = killed.store.Close()

	// Wait for surviving 2 nodes to elect a new Leader.
	_ = findLeaderIdx(leaderIdx)

	// 3. Same rwClient transparently fails over (ECONNREFUSED / ErrNotLeader -> new Leader) with ZERO manual intervention!
	var e2 coord.Entry
	var casErr error
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		e2, casErr = rwClient.CompareAndSwap(ctx, "/kv/raft/k2", []byte("after-kill"), 0, coord.CASCondition{MustNotExist: true})
		if casErr == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if casErr != nil {
		t.Fatalf("CAS after leader kill failed: %v", casErr)
	}
	// Pre-kill key k1 and lease l1 MUST still be intact on the new Leader!
	if got, err := rwClient.Get(ctx, "/kv/raft/k1"); err != nil || string(got.Value) != "before-kill" {
		t.Fatalf("post-failover Get k1 = %q err=%v", string(got.Value), err)
	}
	if renewed, err := rwClient.RenewLease(ctx, "prod/tenant:t1", l1.OwnerID, l1.FenceToken, l1.FenceEpoch, time.Minute); err != nil || renewed.FenceToken != l1.FenceToken {
		t.Fatalf("post-failover RenewLease = %+v err=%v", renewed, err)
	}

	// Watch client automatically reconnected to the new Leader and delivers k2!
	select {
	case ev := <-watchCh:
		if ev.Entry.Key != "/kv/raft/k2" || ev.Revision != e2.Revision {
			t.Fatalf("unexpected post-failover watch event: %+v", ev)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for Watch event after Raft leader failover")
	}
	watchCancel()
}
