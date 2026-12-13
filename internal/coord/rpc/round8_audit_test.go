package rpc

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
)

// TestProp_Round8_FollowerWatchFreshnessAndLeaderStickiness verifies Bug #184:
//   - ClusterMembers() and AllowFollowerWatch streams NEVER poison Client.cachedLeader() with a follower endpoint.
//   - watchLoop filters duplicate or backwards event revisions across failover.
//   - opAcquireLease / opRenewLease reject unbounded OwnerEndpoint (> 512 bytes).
func TestProp_Round8_FollowerWatchFreshnessAndLeaderStickiness(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 1. Fake follower serving GET /coord/v1/cluster/members and /coord/v1/watch with duplicate rev
	var watchHits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/coord/v1/cluster/members":
			writeJSON(w, http.StatusOK, ClusterMembersResponse{RaftMode: true, Role: "follower"})
		case "/coord/v1/watch":
			watchHits++
			w.Header().Set("Content-Type", "application/x-ndjson")
			enc := json.NewEncoder(w)
			_ = enc.Encode(watchFrame{Heartbeat: true, Revision: 1})
			_ = enc.Encode(watchFrame{Event: &coord.WatchEvent{Type: coord.WatchEventPut, Revision: 2, Entry: coord.Entry{Key: "/kv/k1", Revision: 2}}})
			// Duplicate & backwards revisions that MUST be filtered out by watchLoop!
			_ = enc.Encode(watchFrame{Event: &coord.WatchEvent{Type: coord.WatchEventPut, Revision: 2, Entry: coord.Entry{Key: "/kv/k1-dup", Revision: 2}}})
			_ = enc.Encode(watchFrame{Event: &coord.WatchEvent{Type: coord.WatchEventPut, Revision: 1, Entry: coord.Entry{Key: "/kv/k1-old", Revision: 1}}})
			_ = enc.Encode(watchFrame{Event: &coord.WatchEvent{Type: coord.WatchEventPut, Revision: 3, Entry: coord.Entry{Key: "/kv/k2", Revision: 3}}})
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			<-r.Context().Done()
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cli, err := NewClient(ClientConfig{Endpoints: []string{srv.URL}})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	// ClusterMembers() MUST NOT poison cachedLeader!
	if _, err := cli.ClusterMembers(ctx); err != nil {
		t.Fatalf("ClusterMembers: %v", err)
	}
	if got := cli.cachedLeader(); got != "" {
		t.Fatalf("ClusterMembers poisoned cachedLeader = %q, want empty", got)
	}

	// AllowFollowerWatch MUST NOT poison cachedLeader AND MUST filter duplicate/backwards revisions!
	watchCtx, watchCancel := context.WithCancel(coord.WithAllowFollowerWatch(ctx))
	ch, err := cli.Watch(watchCtx, "/kv/", 1)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	ev1 := <-ch
	ev2 := <-ch
	watchCancel()
	if ev1.Revision != 2 || ev2.Revision != 3 {
		t.Fatalf("watch revisions = [%d, %d], want strictly monotonic [2, 3]", ev1.Revision, ev2.Revision)
	}
	if got := cli.cachedLeader(); got != "" {
		t.Fatalf("AllowFollowerWatch poisoned cachedLeader = %q, want empty", got)
	}

	// 2. Unbounded OwnerEndpoint (> 512 bytes) rejected by RPC server
	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	rpcSrv, err := NewServer(ServerConfig{Store: eng})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(rpcSrv.Handler())
	defer ts.Close()
	cli2, err := NewClient(ClientConfig{Endpoints: []string{ts.URL}})
	if err != nil {
		t.Fatal(err)
	}
	defer cli2.Close()
	hugeEP := "http://writer.internal/" + strings.Repeat("a", 600)
	if _, err := cli2.AcquireLease(coord.WithLeaseOwnerEndpoint(ctx, hugeEP), "ns1", "w1", 10*time.Second); err == nil {
		t.Fatalf("expected oversized OwnerEndpoint (> 512 bytes) to be rejected")
	}
}
