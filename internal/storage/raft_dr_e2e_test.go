package storage

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"path"
	"testing"
	"time"

	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	coordraft "github.com/SamuelSupe/graphdb/v3/internal/coord/raft"
	coordrpc "github.com/SamuelSupe/graphdb/v3/internal/coord/rpc"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

// TestRaft3NodeZeroS3CASFullStackFailoverAndTotalLossDR exercises all three
// mid-term architectural pillars together end-to-end:
//  1. 3-node Raft coordinator cluster with live Leader kill & client auto-redirect
//  2. Async retryable full control-plane archival + bounded RebuildCoordFromS3
//  3. Strict Zero-S3-CAS compliance + epoch-fenced IngestWAL + Watch-driven ReaderCache
func TestRaft3NodeZeroS3CASFullStackFailoverAndTotalLossDR(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s3Srv := newStrictZeroCASS3Server(t, "raft-full-stack")

	// Start a 3-node disk-backed Raft coordinator cluster over real HTTP/2.
	listeners := make([]net.Listener, 3)
	peers := make([]coordraft.Peer, 3)
	endpoints := make([]string, 3)
	for i := range 3 {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen %d: %v", i, err)
		}
		listeners[i] = ln
		ep := "http://" + ln.Addr().String()
		peers[i] = coordraft.Peer{ID: fmt.Sprintf("r-%d", i+1), Endpoint: ep}
		endpoints[i] = ep
	}
	type raftNode struct {
		store   *coordraft.Store
		httpSrv *http.Server
	}
	nodes := make([]*raftNode, 3)
	for i := range 3 {
		rs, err := coordraft.OpenStore(coordraft.StoreConfig{
			NodeID:            peers[i].ID,
			Peers:             peers,
			DataDir:           t.TempDir(),
			AuthToken:         "e2e-tok",
			HeartbeatInterval: 40 * time.Millisecond,
			ElectionMin:       150 * time.Millisecond,
			ElectionMax:       300 * time.Millisecond,
			SweepInterval:     time.Hour,
		})
		if err != nil {
			t.Fatalf("OpenStore %d: %v", i, err)
		}
		srv, err := coordrpc.NewServer(coordrpc.ServerConfig{Store: rs, RaftHandler: rs, AuthToken: "e2e-tok"})
		if err != nil {
			_ = rs.Close()
			t.Fatalf("NewServer %d: %v", i, err)
		}
		httpSrv := srv.NewHTTPServer(listeners[i].Addr().String())
		go func(l net.Listener, s *http.Server) { _ = s.Serve(l) }(listeners[i], httpSrv)
		nodes[i] = &raftNode{store: rs, httpSrv: httpSrv}
	}
	closeCluster := func() {
		for i, n := range nodes {
			if n == nil {
				continue
			}
			_ = n.httpSrv.Close()
			_ = n.store.Close()
			nodes[i] = nil
		}
	}
	defer closeCluster()

	waitLeader := func() int {
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			for i, n := range nodes {
				if n != nil && n.store.Node().IsLeader() {
					rctx, rcancel := context.WithTimeout(ctx, 300*time.Millisecond)
					err := n.store.Node().ReadIndex(rctx)
					rcancel()
					if err == nil {
						return i
					}
				}
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatal("timed out waiting for Raft leader")
		return -1
	}

	leaderIdx := waitLeader()

	rpcClient, err := coordrpc.NewClient(coordrpc.ClientConfig{
		Endpoints: endpoints,
		AuthToken: "e2e-tok",
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer rpcClient.Close()

	writer, writerCS := newCoordinatedTestStore(t, s3Srv, rpcClient, "e2e", "writer-1", 30*time.Second, 0)
	reader, _ := newCoordinatedTestStore(t, s3Srv, rpcClient, "e2e", "reader-1", 30*time.Second, 0)

	cache := NewReaderCache(reader, 10*time.Minute)
	cache.Start(ctx)
	defer cache.Close()

	// 1. Create tenant, commit v1, write config + saved query + epoch-fenced IngestWAL record.
	if _, err := writer.CreateTenant(ctx, "acme", TenantCreateOptions{Name: "Acme"}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := writer.Commit(ctx, "acme", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "Host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("Commit v1: %v", err)
	}
	queryKey := path.Join("e2e", "tenants", "acme", "queries", "top-hosts.json")
	if err := writerCS.Put(ctx, queryKey, []byte(`{"name":"top-hosts"}`)); err != nil {
		t.Fatalf("Put query: %v", err)
	}

	walCfg := DefaultIngestWALConfig("w1")
	walCfg.Objects = writerCS
	walCfg.Prefix = "e2e"
	walCfg.FsyncInterval = 0
	wal, err := openIngestWAL(walCfg, nil, nil)
	if err != nil {
		t.Fatalf("openIngestWAL: %v", err)
	}
	if _, err := wal.Append(ctx, IngestWALAccepted, []byte(`{"record_id":"wal-1"}`)); err != nil {
		t.Fatalf("wal.Append: %v", err)
	}
	_ = wal.Close()

	// Prime ReaderCache on v1.
	g1, m1, err := cache.Load(ctx, "acme")
	if err != nil || m1.Version != 1 || g1.Entities.Len() != 1 {
		t.Fatalf("ReaderCache load v1 = v%d entities=%d err=%v", m1.Version, g1.Entities.Len(), err)
	}

	// 2. Kill the Raft Leader mid-flight and commit v2 through the surviving 2-node quorum!
	_ = nodes[leaderIdx].httpSrv.Close()
	_ = nodes[leaderIdx].store.Close()
	nodes[leaderIdx] = nil
	_ = waitLeader()

	var commitErr error
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		_, commitErr = writer.Commit(ctx, "acme", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:2", Kind: "Host"}},
		}, CommitOptions{})
		if commitErr == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if commitErr != nil {
		t.Fatalf("Commit v2 after Raft leader kill failed: %v", commitErr)
	}

	// ReaderCache Watch reconnects and observes v2!
	waitDeadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(waitDeadline) {
		g2, m2, err := cache.Load(ctx, "acme")
		if err == nil && m2.Version == 2 && g2.Entities.Len() == 2 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	g2, m2, err := cache.Load(ctx, "acme")
	if err != nil || m2.Version != 2 || g2.Entities.Len() != 2 {
		t.Fatalf("post-failover ReaderCache Load = v%d entities=%d err=%v, want v2/2", m2.Version, g2.Entities.Len(), err)
	}

	// Build indexes + compact snapshot on the post-failover quorum so Deep Integrity Audit
	// validates snapshot catalog, index catalog, and commits across total-loss DR!
	if _, err := writer.RebuildIndexes(ctx, "acme"); err != nil {
		t.Fatalf("RebuildIndexes post-failover: %v", err)
	}
	if _, err := writer.Compact(ctx, "acme"); err != nil {
		t.Fatalf("Compact post-failover: %v", err)
	}

	// 3. Flush async archiver, destroy ALL 3 Raft nodes completely, and rebuild from S3!
	if err := writerCS.FlushArchive(ctx); err != nil {
		t.Fatalf("FlushArchive: %v", err)
	}
	closeCluster()

	rebuiltDir := t.TempDir()
	rawS3 := newZeroCASS3Store(t, s3Srv)
	rep, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{
		Blobs: rawS3, Prefix: "e2e", DataDir: rebuiltDir, IgnoreCoordSnapshots: true,
	})
	if err != nil {
		t.Fatalf("RebuildCoordFromS3: %v", err)
	}
	if len(rep.Tenants) != 1 || rep.Tenants[0].Version != 2 || rep.Tenants[0].NewFenceEpoch < 1001 {
		t.Fatalf("unexpected DR rebuild report: %+v", rep)
	}

	rebuiltEng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageLocal, DataDir: rebuiltDir})
	if err != nil {
		t.Fatalf("Open rebuilt coord: %v", err)
	}
	defer rebuiltEng.Close()
	drStore, drCS := newCoordinatedTestStore(t, s3Srv, rebuiltEng, "e2e", "writer-dr", 30*time.Second, 0)

	audit, err := drStore.AuditIntegrity(ctx, "acme", IntegrityAuditOptions{Deep: true})
	if err != nil || audit.Status != "ok" || audit.ManifestVersion != 2 {
		t.Fatalf("post-DR AuditIntegrity = %+v err=%v", audit, err)
	}
	if gotQ, err := drCS.Get(ctx, queryKey); err != nil || string(gotQ) != `{"name":"top-hosts"}` {
		t.Fatalf("post-DR saved query = %q err=%v", string(gotQ), err)
	}
	if v := s3Srv.conditionalHeaderViolations.Load(); v != 0 {
		t.Fatalf("ZERO-S3-CAS VIOLATION: %d conditional headers sent!", v)
	}
}
