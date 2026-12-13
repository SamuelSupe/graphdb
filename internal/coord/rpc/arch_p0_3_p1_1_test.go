package rpc_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	coordraft "github.com/SamuelSupe/graphdb/v3/internal/coord/raft"
	coordrpc "github.com/SamuelSupe/graphdb/v3/internal/coord/rpc"
)

func TestArch_P0_3_P1_1_ChunkedSnapshotConfChangeLearnerAndFollowerWatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	type member struct {
		id    string
		dir   string
		store *coordraft.Store
		rpc   *coordrpc.Server
		http  *httptest.Server
		url   string
	}
	const token = "cluster-secret"

	// Pre-allocate 4 test HTTP servers so URLs are known up front; start with 3 voters (n1,n2,n3) and add n4 dynamically!
	startPlaceholder := func() (*httptest.Server, *coordrpc.Server) {
		var target *coordrpc.Server
		srv := httptest.NewServer(nil)
		return srv, target
	}
	_ = startPlaceholder

	muxes := make([]*httptest.Server, 4)
	handlers := make([]*coordrpc.Server, 4)
	for i := range muxes {
		idx := i
		muxes[idx] = httptest.NewUnstartedServer(nil)
		muxes[idx].Start()
		defer muxes[idx].Close()
	}

	initialPeers := []coordraft.Peer{
		{ID: "n1", Endpoint: muxes[0].URL},
		{ID: "n2", Endpoint: muxes[1].URL},
		{ID: "n3", Endpoint: muxes[2].URL},
	}

	members := make([]*member, 4)
	startNode := func(idx int, peers []coordraft.Peer, dir string) *member {
		id := fmt.Sprintf("n%d", idx+1)
		st, err := coordraft.OpenStore(coordraft.StoreConfig{
			NodeID:             id,
			ClusterID:          "test-cluster-p03",
			Peers:              peers,
			DataDir:            dir,
			AuthToken:          token,
			HeartbeatInterval:  40 * time.Millisecond,
			ElectionMin:        160 * time.Millisecond,
			ElectionMax:        320 * time.Millisecond,
			SnapshotThreshold:  12,
			SnapshotChunkBytes: 512, // Force multi-chunk streaming InstallSnapshot!
			AllowFollowerWatch: true,
		})
		if err != nil {
			t.Fatalf("OpenStore %s: %v", id, err)
		}
		rs, err := coordrpc.NewServer(coordrpc.ServerConfig{
			Store:     st,
			ClusterID: "test-cluster-p03",
			AuthToken: token,
		})
		if err != nil {
			_ = st.Close()
			t.Fatalf("NewServer %s: %v", id, err)
		}
		handlers[idx] = rs
		muxes[idx].Config.Handler = rs.Handler()
		m := &member{id: id, dir: dir, store: st, rpc: rs, http: muxes[idx], url: muxes[idx].URL}
		members[idx] = m
		return m
	}

	for i := 0; i < 3; i++ {
		startNode(i, initialPeers, t.TempDir())
	}
	defer func() {
		for _, m := range members {
			if m != nil && m.rpc != nil {
				m.rpc.Shutdown()
			}
			if m != nil && m.store != nil {
				_ = m.store.Close()
			}
		}
	}()

	waitLeader := func(indices ...int) int {
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			for _, i := range indices {
				if members[i] != nil && members[i].store != nil && members[i].store.Node().IsLeader() {
					return i
				}
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatalf("no leader elected among %v", indices)
		return -1
	}

	leaderIdx := waitLeader(0, 1, 2)
	cli, err := coordrpc.NewClient(coordrpc.ClientConfig{
		Endpoints: []string{muxes[0].URL, muxes[1].URL, muxes[2].URL},
		AuthToken: token,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cli.Close()

	// 1. Write 25 sizable keys (> SnapshotThreshold=12) so Leader compacts into a multi-kilobyte snapshot!
	bigPayload := bytes.Repeat([]byte("snapshot-stream-payload-"), 128) // ~3 KiB each -> > 6 chunks at 512B/chunk!
	var lastWrite coord.Entry
	for i := 0; i < 25; i++ {
		key := fmt.Sprintf("/kv/k-%03d", i)
		lastWrite, err = cli.CompareAndSwap(ctx, key, bigPayload, 0, coord.CASCondition{})
		if err != nil {
			t.Fatalf("CAS %s: %v", key, err)
		}
	}

	// 2. Follower Watch Fanout: subscribe directly to a Follower endpoint with AllowFollowerWatch!
	followerIdx := (leaderIdx + 1) % 3
	// A quorum commit can leave this follower installing a snapshot. Restore
	// closes existing watches, so wait for local application before subscribing.
	follower := members[followerIdx]
	for deadline := time.Now().Add(5 * time.Second); ; {
		applied, err := follower.store.Engine().Get(ctx, lastWrite.Key)
		if err == nil && applied.Revision == lastWrite.Revision {
			break
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			t.Fatalf("follower %s did not apply %q at revision %d: got revision %d, err=%v", follower.id, lastWrite.Key, lastWrite.Revision, applied.Revision, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	followerCli, err := coordrpc.NewClient(coordrpc.ClientConfig{
		Endpoints: []string{muxes[followerIdx].URL},
		AuthToken: token,
	})
	if err != nil {
		t.Fatalf("follower client: %v", err)
	}
	defer followerCli.Close()

	watchCtx, watchCancel := context.WithCancel(coord.WithAllowFollowerWatch(ctx))
	defer watchCancel()
	watchCh, err := followerCli.Watch(watchCtx, "/kv/watch-test/", 0)
	if err != nil {
		t.Fatalf("follower Watch failed: %v", err)
	}

	// Commit via Leader client and confirm Follower Watch receives the event!
	ent, err := cli.CompareAndSwap(ctx, "/kv/watch-test/a", []byte("hello-follower"), 0, coord.CASCondition{})
	if err != nil {
		t.Fatalf("CAS watch-test: %v", err)
	}
	select {
	case ev, ok := <-watchCh:
		if !ok {
			t.Fatalf("follower %s watch closed before revision %d", follower.id, ent.Revision)
		}
		if ev.Type != coord.WatchEventPut || ev.Entry.Key != "/kv/watch-test/a" || string(ev.Entry.Value) != "hello-follower" || ev.Revision != ent.Revision {
			t.Fatalf("unexpected follower watch event: %+v (want rev=%d)", ev, ent.Revision)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for event on Follower Watch fanout")
	}
	watchCancel()

	// 3. Online Dynamic Membership + Chunked Streaming InstallSnapshot to brand-new Learner n4!
	n4Dir := t.TempDir()
	learnerPeers := append(append([]coordraft.Peer(nil), initialPeers...), coordraft.Peer{ID: "n4", Endpoint: muxes[3].URL, IsLearner: true})
	startNode(3, learnerPeers, n4Dir)

	addResp, err := cli.AddLearner(ctx, "n4", muxes[3].URL)
	if err != nil {
		t.Fatalf("AddLearner n4: %v", err)
	}
	if len(addResp.Members) != 4 {
		t.Fatalf("expected 4 members after AddLearner, got %+v", addResp.Members)
	}
	// Wait until n4 catches up via chunked InstallSnapshot + log tail!
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if e, err := members[3].store.Engine().Get(ctx, "/kv/watch-test/a"); err == nil && string(e.Value) == "hello-follower" {
			if e0, err0 := members[3].store.Engine().Get(ctx, "/kv/k-000"); err0 == nil && bytes.Equal(e0.Value, bigPayload) {
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	if e0, err := members[3].store.Engine().Get(ctx, "/kv/k-000"); err != nil || !bytes.Equal(e0.Value, bigPayload) {
		t.Fatalf("learner n4 did not receive chunked snapshot key /kv/k-000: err=%v", err)
	}
	// Verify zero leftover install-*.tmp staging files in n4's DataDir!
	entries, _ := os.ReadDir(n4Dir)
	for _, de := range entries {
		if strings.HasPrefix(de.Name(), "install-") && strings.HasSuffix(de.Name(), ".tmp") {
			t.Fatalf("leftover snapshot staging temp file %q in %s", de.Name(), filepath.Join(n4Dir, de.Name()))
		}
	}

	// Verify n4 is a Learner and refuses votes while Learner!
	voteResp := members[3].store.HandleRequestVote(coordraft.VoteRequest{Term: 999, CandidateID: "rogue", LastLogIndex: 9999, LastLogTerm: 999})
	if voteResp.VoteGranted {
		t.Fatalf("learner n4 must NEVER grant votes")
	}

	// 4. Promote n4 to Voter!
	promResp, err := cli.PromoteVoter(ctx, "n4")
	if err != nil {
		t.Fatalf("PromoteVoter n4: %v", err)
	}
	promoted := false
	for _, m := range promResp.Members {
		if m.ID == "n4" && !m.IsLearner {
			promoted = true
		}
	}
	if !promoted {
		t.Fatalf("n4 not promoted to voter in %+v", promResp.Members)
	}

	// 5. Remove a non-leader voter and shut it down -> surviving 3 voters (including promoted n4!) must commit!
	removeIdx := (leaderIdx + 2) % 3
	removeID := fmt.Sprintf("n%d", removeIdx+1)
	remResp, err := cli.RemoveNode(ctx, removeID)
	if err != nil {
		t.Fatalf("RemoveNode %s: %v", removeID, err)
	}
	if len(remResp.Members) != 3 {
		t.Fatalf("expected 3 members after RemoveNode, got %+v", remResp.Members)
	}
	members[removeIdx].rpc.Shutdown()
	_ = members[removeIdx].store.Close()
	members[removeIdx] = nil

	// Surviving 3-node cluster commits cleanly!
	if _, err := cli.CompareAndSwap(ctx, "/kv/post-reconfig", []byte("alive"), 0, coord.CASCondition{}); err != nil {
		t.Fatalf("CAS after membership reconfiguration failed: %v", err)
	}
	// Verify n4 received post-reconfig commit!
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if e, err := members[3].store.Engine().Get(ctx, "/kv/post-reconfig"); err == nil && string(e.Value) == "alive" {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("promoted voter n4 did not apply /kv/post-reconfig")
}
