package raft

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

// simNetwork is an in-memory fault-injecting Raft transport supporting node
// isolation/partitions, random packet drops, and crash/restart simulation.
type simNetwork struct {
	mu       sync.RWMutex
	handlers map[string]RPCHandler
	isolated map[string]bool
	dropPct  int
}

func newSimNetwork() *simNetwork {
	return &simNetwork{
		handlers: make(map[string]RPCHandler),
		isolated: make(map[string]bool),
	}
}

func (net *simNetwork) register(id string, h RPCHandler) {
	net.mu.Lock()
	net.handlers[id] = h
	net.mu.Unlock()
}

func (net *simNetwork) unregister(id string) {
	net.mu.Lock()
	delete(net.handlers, id)
	net.mu.Unlock()
}

func (net *simNetwork) setIsolated(id string, isolated bool) {
	net.mu.Lock()
	net.isolated[id] = isolated
	net.mu.Unlock()
}

func (net *simNetwork) setDropPct(pct int) {
	net.mu.Lock()
	net.dropPct = pct
	net.mu.Unlock()
}

type simPeerTransport struct {
	fromID string
	net    *simNetwork
}

func (t *simPeerTransport) lookup(ctx context.Context, peer Peer) (RPCHandler, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t.net.mu.RLock()
	fromIso := t.net.isolated[t.fromID]
	toIso := t.net.isolated[peer.ID]
	drop := t.net.dropPct
	h := t.net.handlers[peer.ID]
	t.net.mu.RUnlock()

	if fromIso || toIso || h == nil {
		return nil, fmt.Errorf("simnet: unreachable %s -> %s", t.fromID, peer.ID)
	}
	if drop > 0 && rand.IntN(100) < drop {
		return nil, fmt.Errorf("simnet: dropped packet %s -> %s", t.fromID, peer.ID)
	}
	return h, nil
}

func (t *simPeerTransport) PreVote(ctx context.Context, peer Peer, req VoteRequest) (VoteResponse, error) {
	h, err := t.lookup(ctx, peer)
	if err != nil {
		return VoteResponse{}, err
	}
	return h.HandlePreVote(req), nil
}

func (t *simPeerTransport) RequestVote(ctx context.Context, peer Peer, req VoteRequest) (VoteResponse, error) {
	h, err := t.lookup(ctx, peer)
	if err != nil {
		return VoteResponse{}, err
	}
	return h.HandleRequestVote(req), nil
}

func (t *simPeerTransport) AppendEntries(ctx context.Context, peer Peer, req AppendEntriesRequest) (AppendEntriesResponse, error) {
	h, err := t.lookup(ctx, peer)
	if err != nil {
		return AppendEntriesResponse{}, err
	}
	return h.HandleAppendEntries(req), nil
}

func (t *simPeerTransport) InstallSnapshot(ctx context.Context, peer Peer, req InstallSnapshotRequest) (InstallSnapshotResponse, error) {
	h, err := t.lookup(ctx, peer)
	if err != nil {
		return InstallSnapshotResponse{}, err
	}
	return h.HandleInstallSnapshot(req), nil
}

type simCluster struct {
	t      *testing.T
	net    *simNetwork
	peers  []Peer
	dirs   map[string]string
	stores map[string]*Store
	snapTh uint64
}

func newSimCluster(t *testing.T, n int, durable bool, snapThreshold uint64) *simCluster {
	t.Helper()
	net := newSimNetwork()
	peers := make([]Peer, n)
	dirs := make(map[string]string, n)
	for i := range n {
		id := fmt.Sprintf("node-%d", i+1)
		peers[i] = Peer{ID: id, Endpoint: fmt.Sprintf("http://%s:9090", id)}
		if durable {
			dirs[id] = t.TempDir()
		}
	}
	c := &simCluster{t: t, net: net, peers: peers, dirs: dirs, stores: make(map[string]*Store, n), snapTh: snapThreshold}
	for _, p := range peers {
		c.startNode(p.ID)
	}
	t.Cleanup(func() { c.closeAll() })
	return c
}

func (c *simCluster) startNode(id string) {
	c.t.Helper()
	st, err := OpenStore(StoreConfig{
		NodeID:            id,
		Peers:             c.peers,
		DataDir:           c.dirs[id],
		Transport:         &simPeerTransport{fromID: id, net: c.net},
		HeartbeatInterval: 25 * time.Millisecond,
		ElectionMin:       90 * time.Millisecond,
		ElectionMax:       180 * time.Millisecond,
		SnapshotThreshold: c.snapTh,
		SweepInterval:     time.Hour,
	})
	if err != nil {
		c.t.Fatalf("OpenStore %s: %v", id, err)
	}
	c.stores[id] = st
	c.net.register(id, st)
}

func (c *simCluster) stopNode(id string) {
	c.net.unregister(id)
	if st, ok := c.stores[id]; ok {
		_ = st.Close()
		delete(c.stores, id)
	}
}

func (c *simCluster) closeAll() {
	for id := range c.stores {
		c.stopNode(id)
	}
}

func (c *simCluster) waitLeader(timeout time.Duration, exclude ...string) (string, *Store) {
	c.t.Helper()
	excluded := make(map[string]bool, len(exclude))
	for _, id := range exclude {
		excluded[id] = true
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var leaders []string
		termLeaders := make(map[uint64][]string)
		for id, st := range c.stores {
			if excluded[id] {
				continue
			}
			role, term, _, _, _, _ := st.Node().Status()
			if role == RoleLeader {
				leaders = append(leaders, id)
				termLeaders[term] = append(termLeaders[term], id)
				if len(termLeaders[term]) > 1 {
					c.t.Fatalf("ELECTION SAFETY VIOLATION: multiple leaders %v in term %d", termLeaders[term], term)
				}
			}
		}
		if len(leaders) == 1 {
			id := leaders[0]
			// Ensure election noop is committed so ReadIndex succeeds promptly.
			rctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			err := c.stores[id].Node().ReadIndex(rctx)
			cancel()
			if err == nil {
				return id, c.stores[id]
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	c.t.Fatalf("timed out waiting for Raft leader (exclude=%v)", exclude)
	return "", nil
}

func (c *simCluster) waitAllConverged(timeout time.Duration) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var (
			leaderCount int
			target      uint64
		)
		for _, st := range c.stores {
			role, _, _, _, commitIdx, _ := st.Node().Status()
			if role == RoleLeader {
				leaderCount++
				target = commitIdx
			}
		}
		if leaderCount != 1 || target == 0 {
			time.Sleep(15 * time.Millisecond)
			continue
		}
		allMatch := true
		for _, st := range c.stores {
			_, _, _, _, _, appliedIdx := st.Node().Status()
			if appliedIdx != target {
				allMatch = false
				break
			}
		}
		if allMatch {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	c.t.Fatal("timed out waiting for all Raft replicas to converge")
}

func (c *simCluster) assertAllFSMsIdentical() {
	c.t.Helper()
	ctx := context.Background()
	var (
		refID      string
		refRev     uint64
		refEntries map[string]coord.Entry
		refLeases  map[string]coord.Lease
	)
	for id, st := range c.stores {
		// Read directly from underlying Engine FSM to inspect replica state without requiring leader.
		items, _, err := st.Engine().ListPrefix(ctx, "", "", 0)
		if err != nil {
			c.t.Fatalf("Engine.ListPrefix %s: %v", id, err)
		}
		leases, err := st.Engine().ListLeases(ctx, "")
		if err != nil {
			c.t.Fatalf("Engine.ListLeases %s: %v", id, err)
		}
		stats, err := st.Engine().Stats(ctx)
		if err != nil {
			c.t.Fatalf("Engine.Stats %s: %v", id, err)
		}
		eMap := make(map[string]coord.Entry, len(items))
		for _, it := range items {
			eMap[it.Key] = it
		}
		lMap := make(map[string]coord.Lease, len(leases))
		for _, l := range leases {
			lMap[l.Namespace] = l
		}
		if refID == "" {
			refID, refRev, refEntries, refLeases = id, stats.Revision, eMap, lMap
			continue
		}
		if stats.Revision != refRev {
			c.t.Fatalf("STATE MACHINE DIVERGENCE: %s rev=%d vs %s rev=%d", id, stats.Revision, refID, refRev)
		}
		if len(eMap) != len(refEntries) {
			c.t.Fatalf("STATE MACHINE DIVERGENCE: %s keys=%d vs %s keys=%d", id, len(eMap), refID, len(refEntries))
		}
		for k, want := range refEntries {
			got, ok := eMap[k]
			if !ok || string(got.Value) != string(want.Value) || got.Revision != want.Revision {
				c.t.Fatalf("STATE MACHINE DIVERGENCE on key %q: %s=%+v vs %s=%+v", k, id, got, refID, want)
			}
		}
		if len(lMap) != len(refLeases) {
			c.t.Fatalf("STATE MACHINE DIVERGENCE leases: %s=%d vs %s=%d", id, len(lMap), refID, len(refLeases))
		}
		for ns, want := range refLeases {
			got, ok := lMap[ns]
			if !ok || got.OwnerID != want.OwnerID || got.FenceToken != want.FenceToken || got.FenceEpoch != want.FenceEpoch {
				c.t.Fatalf("STATE MACHINE DIVERGENCE on lease %q: %s=%+v vs %s=%+v", ns, id, got, refID, want)
			}
		}
	}
}

func TestRaft3NodeElectionReplicationFailoverAndRestart(t *testing.T) {
	ctx := context.Background()
	cluster := newSimCluster(t, 3, true, 4096)

	leaderID, leader := cluster.waitLeader(3 * time.Second)

	// Follower must reject writes and linearizable reads with ErrNotLeader + LeaderEndpoint.
	for id, st := range cluster.stores {
		if id == leaderID {
			continue
		}
		_, err := st.CompareAndSwap(ctx, "/kv/f", []byte("x"), 0, coord.CASCondition{})
		if !errors.Is(err, coord.ErrNotLeader) {
			t.Fatalf("follower %s CAS err=%v, want ErrNotLeader", id, err)
		}
		if ep, ok := coord.LeaderEndpointFromError(err); !ok || ep != leader.node.self.Endpoint {
			t.Fatalf("follower %s leader hint = %q (%v), want %q", id, ep, ok, leader.node.self.Endpoint)
		}
	}

	// Write 20 CAS entries + acquire lease + fenced CAS on Leader 1.
	for i := range 20 {
		if _, err := leader.CompareAndSwap(ctx, fmt.Sprintf("/kv/pre/%02d", i), []byte(fmt.Sprintf("v-%d", i)), 0, coord.CASCondition{MustNotExist: true}); err != nil {
			t.Fatalf("pre-failover CAS %d: %v", i, err)
		}
	}
	lease1, err := leader.AcquireLease(ctx, "prod/tenant:a", "writer-1", time.Minute)
	if err != nil || lease1.FenceEpoch != 1 {
		t.Fatalf("AcquireLease: %+v err=%v", lease1, err)
	}
	if _, err := leader.CompareAndSwap(ctx, "/kv/fenced", []byte("ok-1"), 0, coord.CASCondition{
		RequireFence: &coord.FenceCheck{Namespace: "prod/tenant:a", OwnerID: lease1.OwnerID, FenceToken: lease1.FenceToken, FenceEpoch: lease1.FenceEpoch},
	}); err != nil {
		t.Fatalf("fenced CAS: %v", err)
	}

	// Kill Leader 1! Remaining 2 nodes MUST elect a new leader and keep serving.
	cluster.stopNode(leaderID)
	leader2ID, leader2 := cluster.waitLeader(3 * time.Second)
	if leader2ID == leaderID {
		t.Fatalf("killed leader %s still reported as leader", leaderID)
	}

	// Verify all pre-failover data + lease survived failover!
	for i := range 20 {
		got, err := leader2.Get(ctx, fmt.Sprintf("/kv/pre/%02d", i))
		if err != nil || string(got.Value) != fmt.Sprintf("v-%d", i) {
			t.Fatalf("post-failover Get %d = %q err=%v", i, string(got.Value), err)
		}
	}
	// Renew lease on Leader 2 -> MUST preserve exact same deterministic FenceToken & FenceEpoch!
	renewed, err := leader2.RenewLease(ctx, "prod/tenant:a", lease1.OwnerID, lease1.FenceToken, lease1.FenceEpoch, time.Minute)
	if err != nil || renewed.FenceToken != lease1.FenceToken || renewed.FenceEpoch != 1 {
		t.Fatalf("post-failover RenewLease = %+v err=%v (want token=%q epoch=1)", renewed, err, lease1.FenceToken)
	}
	// Write 20 more entries while Leader 1 is down.
	for i := range 20 {
		if _, err := leader2.CompareAndSwap(ctx, fmt.Sprintf("/kv/post/%02d", i), []byte(fmt.Sprintf("p-%d", i)), 0, coord.CASCondition{MustNotExist: true}); err != nil {
			t.Fatalf("post-failover CAS %d: %v", i, err)
		}
	}

	// Restart killed node from its durable disk directory -> MUST catch up and match 100%!
	cluster.startNode(leaderID)
	cluster.waitAllConverged(3 * time.Second)
	cluster.assertAllFSMsIdentical()
}

func TestRaftInstallSnapshotLaggingFollowerCatchup(t *testing.T) {
	ctx := context.Background()
	cluster := newSimCluster(t, 3, true, 15) // compact every 15 applied entries
	leaderID, leader := cluster.waitLeader(3 * time.Second)

	// Isolate one follower before writing 55 entries -> forces multiple Raft log compactions.
	var laggingID string
	for id := range cluster.stores {
		if id != leaderID {
			laggingID = id
			break
		}
	}
	cluster.net.setIsolated(laggingID, true)

	for i := range 55 {
		if _, err := leader.CompareAndSwap(ctx, fmt.Sprintf("/kv/snap/%03d", i), []byte(fmt.Sprintf("val-%03d", i)), 0, coord.CASCondition{MustNotExist: true}); err != nil {
			t.Fatalf("CAS %d: %v", i, err)
		}
	}
	// Ensure leader compacted its Raft log past index 30.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		snapMeta, _ := leader.Node().storage.Snapshot()
		if snapMeta.LastIncludedIndex >= 30 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	snapMeta, _ := leader.Node().storage.Snapshot()
	if snapMeta.LastIncludedIndex < 30 {
		t.Fatalf("expected leader snapshot compaction >= 30, got %d", snapMeta.LastIncludedIndex)
	}

	// Heal lagging follower -> MUST catch up via InstallSnapshot and match leader byte-for-byte!
	cluster.net.setIsolated(laggingID, false)
	cluster.waitAllConverged(3 * time.Second)
	cluster.assertAllFSMsIdentical()
}

func TestRaftPartitionedOldLeaderCannotServeStaleReadOrWrite(t *testing.T) {
	ctx := context.Background()
	cluster := newSimCluster(t, 3, false, 4096)
	oldLeaderID, oldLeader := cluster.waitLeader(3 * time.Second)

	e1, err := oldLeader.CompareAndSwap(ctx, "/kv/linear", []byte("v1"), 0, coord.CASCondition{MustNotExist: true})
	if err != nil {
		t.Fatalf("initial CAS: %v", err)
	}

	// Partition oldLeader into minority {oldLeader} while majority {other 2} elects a new leader!
	cluster.net.setIsolated(oldLeaderID, true)
	_, newLeader := cluster.waitLeader(3*time.Second, oldLeaderID)

	if _, err := newLeader.CompareAndSwap(ctx, "/kv/linear", []byte("v2"), 0, coord.CASCondition{ExpectedRevision: e1.Revision}); err != nil {
		t.Fatalf("majority CAS v2: %v", err)
	}

	// Old isolated leader MUST NOT serve stale read "v1" via ReadIndex!
	staleCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	got, err := oldLeader.Get(staleCtx, "/kv/linear")
	cancel()
	if err == nil {
		t.Fatalf("LINEARIZABILITY VIOLATION: partitioned old leader served stale value %q!", string(got.Value))
	}

	// Old isolated leader MUST NOT commit a split-brain write!
	writeCtx, cancelW := context.WithTimeout(ctx, 250*time.Millisecond)
	_, wErr := oldLeader.CompareAndSwap(writeCtx, "/kv/linear", []byte("split-brain"), 0, coord.CASCondition{})
	cancelW()
	if wErr == nil {
		t.Fatal("SPLIT-BRAIN VIOLATION: partitioned old leader committed write without quorum!")
	}

	// Heal partition -> old leader steps down and converges to "v2"!
	cluster.net.setIsolated(oldLeaderID, false)
	cluster.waitAllConverged(3 * time.Second)
	cluster.assertAllFSMsIdentical()
}

// TestProp_Raft3NodeLinearizabilityAndPartitionSafety runs 40 randomized chaos
// rounds combining CAS/Delete/Lease mutations, minority partitions, packet drops,
// and leader failovers, verifying Election Safety, zero lost acknowledged commits,
// monotonic FenceEpoch, and identical FSM convergence across all 3 replicas.
func TestProp_Raft3NodeLinearizabilityAndPartitionSafety(t *testing.T) {
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(0x5AF72026, 0xC00D3000))
	cluster := newSimCluster(t, 3, false, 20)

	expected := make(map[string]string)
	var highestEpoch int64
	keys := []string{"/kv/a", "/kv/b", "/kv/c", "/kv/d", "/kv/e", "/kv/f"}
	isolatedID := ""

	for round := range 40 {
		// Randomly inject/heal minority partition or packet loss every few rounds.
		switch round % 10 {
		case 3:
			if isolatedID == "" {
				lid, _ := cluster.waitLeader(3 * time.Second)
				isolatedID = lid
				cluster.net.setIsolated(isolatedID, true)
			}
		case 6:
			cluster.net.setDropPct(10)
		case 8:
			cluster.net.setDropPct(0)
			if isolatedID != "" {
				cluster.net.setIsolated(isolatedID, false)
				isolatedID = ""
			}
		}

		var exclude []string
		if isolatedID != "" {
			exclude = []string{isolatedID}
		}
		_, leader := cluster.waitLeader(3*time.Second, exclude...)

		opCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		switch rng.IntN(4) {
		case 0, 1: // CAS put
			k := keys[rng.IntN(len(keys))]
			v := fmt.Sprintf("r%d-v%d", round, rng.IntN(1000))
			if _, err := leader.CompareAndSwap(opCtx, k, []byte(v), 0, coord.CASCondition{}); err == nil {
				expected[k] = v
			}
		case 2: // Delete
			k := keys[rng.IntN(len(keys))]
			if err := leader.DeleteIf(opCtx, k, coord.CASCondition{}); err == nil {
				delete(expected, k)
			}
		case 3: // Monotonic FenceEpoch bump + AcquireLease
			bump := highestEpoch + int64(1+rng.IntN(5))
			if err := leader.EnsureMinEpoch(opCtx, "prop/tenant:x", bump); err == nil {
				highestEpoch = max(highestEpoch, bump)
				if l, err := leader.AcquireLease(opCtx, "prop/tenant:x", fmt.Sprintf("w-%d", round), time.Minute); err == nil {
					if l.FenceEpoch <= highestEpoch {
						cancel()
						t.Fatalf("round %d: FenceEpoch regressed! got=%d <= highest=%d", round, l.FenceEpoch, highestEpoch)
					}
					highestEpoch = l.FenceEpoch
					_ = leader.ReleaseLease(opCtx, "prop/tenant:x", l.OwnerID, l.FenceToken, l.FenceEpoch)
				}
			}
		}
		cancel()
	}

	// Heal everything and verify ALL 3 replicas converge identically and match model 100%!
	cluster.net.setDropPct(0)
	if isolatedID != "" {
		cluster.net.setIsolated(isolatedID, false)
	}
	cluster.waitAllConverged(4 * time.Second)
	cluster.assertAllFSMsIdentical()

	_, leader := cluster.waitLeader(3 * time.Second)
	for k, want := range expected {
		got, err := leader.Get(ctx, k)
		if err != nil || string(got.Value) != want {
			t.Fatalf("LOST COMMIT on key %q: got=%q err=%v, want=%q", k, string(got.Value), err, want)
		}
	}
}
