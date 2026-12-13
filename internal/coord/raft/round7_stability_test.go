package raft

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type r7InstallSnapTransport struct {
	mu              sync.Mutex
	hbResp          AppendEntriesResponse
	hbCalls         atomic.Int32
	snapStarted     chan struct{}
	snapRelease     chan struct{}
	snapCtxCanceled atomic.Bool
}

func (tr *r7InstallSnapTransport) PreVote(ctx context.Context, peer Peer, req VoteRequest) (VoteResponse, error) {
	return VoteResponse{Term: req.Term, VoteGranted: false}, nil
}

func (tr *r7InstallSnapTransport) RequestVote(ctx context.Context, peer Peer, req VoteRequest) (VoteResponse, error) {
	return VoteResponse{Term: req.Term, VoteGranted: false}, nil
}

func (tr *r7InstallSnapTransport) AppendEntries(ctx context.Context, peer Peer, req AppendEntriesRequest) (AppendEntriesResponse, error) {
	if peer.ID == "node-2" {
		tr.hbCalls.Add(1)
	}
	tr.mu.Lock()
	resp := tr.hbResp
	tr.mu.Unlock()
	if peer.ID != "node-2" {
		return AppendEntriesResponse{Term: req.Term, Success: true}, nil
	}
	return resp, nil
}

func (tr *r7InstallSnapTransport) InstallSnapshot(ctx context.Context, peer Peer, req InstallSnapshotRequest) (InstallSnapshotResponse, error) {
	select {
	case <-tr.snapStarted:
	default:
		close(tr.snapStarted)
	}
	select {
	case <-tr.snapRelease:
		return InstallSnapshotResponse{Term: req.Term}, nil
	case <-ctx.Done():
		tr.snapCtxCanceled.Store(true)
		return InstallSnapshotResponse{}, ctx.Err()
	}
}

// TestProp_Round7_InstallSnapshotHeartbeatUpdatesLeaseAndStopsOnStepDown verifies P1-R7-2:
//  1. During a long InstallSnapshot RPC, the leader's heartbeat goroutine processes
//     successful AppendEntries replies to update lastPeerAck, peerLeaseMono, and
//     refreshReadLeaseLocked so ReadLease stays fresh instead of expiring.
//  2. If a peer responds with a higher term during InstallSnapshot heartbeats, the
//     leader steps down immediately, cancels the in-flight InstallSnapshot context,
//     and stops sending zombie heartbeats.
func TestProp_Round7_InstallSnapshotHeartbeatUpdatesLeaseAndStopsOnStepDown(t *testing.T) {
	newLeaderForSnap := func(tr *r7InstallSnapTransport) (*Node, Peer) {
		dir := t.TempDir()
		peer2 := Peer{ID: "node-2", Endpoint: "http://node-2"}
		peer3 := Peer{ID: "node-3", Endpoint: "http://node-3"}
		node, err := NewNode(NodeConfig{
			ID:                "node-1",
			Peers:             []Peer{{ID: "node-1", Endpoint: "http://node-1"}, peer2, peer3},
			DataDir:           dir,
			FSM:               noopFSM{},
			Transport:         tr,
			HeartbeatInterval: 15 * time.Millisecond,
			ElectionMin:       5 * time.Second,
			ElectionMax:       10 * time.Second,
			SnapshotThreshold: 1000,
		})
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		// Seed a snapshot at index 10 so peer-2 (nextIndex=1) requires InstallSnapshot.
		if err := node.storage.SaveSnapshot(SnapshotMeta{LastIncludedIndex: 10, LastIncludedTerm: 2}, []byte("snap-payload")); err != nil {
			t.Fatalf("SaveSnapshot: %v", err)
		}
		node.mu.Lock()
		node.role = RoleLeader
		node.currentTerm = 2
		node.commitIndex = 10
		node.nextIndex[peer2.ID] = 1
		node.matchIndex[peer2.ID] = 0
		node.nextIndex[peer3.ID] = 11
		node.matchIndex[peer3.ID] = 10
		node.lastPeerAck[peer2.ID] = time.Time{}
		node.lastPeerAck[peer3.ID] = time.Now()
		node.peerLeaseMono[peer2.ID] = 0
		node.peerLeaseMono[peer3.ID] = 0
		node.leaseUntilMono.Store(0)
		node.mu.Unlock()
		return node, peer2
	}

	// Subcase 1: healthy peer acks heartbeats during InstallSnapshot -> updates lease.
	tr1 := &r7InstallSnapTransport{
		hbResp:      AppendEntriesResponse{Term: 2, Success: true},
		snapStarted: make(chan struct{}),
		snapRelease: make(chan struct{}),
	}
	n1, peer2 := newLeaderForSnap(tr1)
	defer func() { _ = n1.Close() }()

	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		n1.replicateOnce(peer2)
	}()
	<-tr1.snapStarted

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		n1.mu.Lock()
		ack := n1.lastPeerAck[peer2.ID]
		leaseMono := n1.peerLeaseMono[peer2.ID]
		readLease := n1.leaseUntilMono.Load()
		n1.mu.Unlock()
		if !ack.IsZero() && leaseMono > 0 && readLease > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	n1.mu.Lock()
	gotAck := n1.lastPeerAck[peer2.ID]
	gotLeaseMono := n1.peerLeaseMono[peer2.ID]
	gotReadLease := n1.leaseUntilMono.Load()
	n1.mu.Unlock()
	close(tr1.snapRelease)
	<-done1

	if gotAck.IsZero() || gotLeaseMono == 0 || gotReadLease == 0 {
		t.Fatalf("InstallSnapshot heartbeats did not refresh peer/read lease: ack=%v peerLeaseMono=%d readLeaseUntil=%d hbCalls=%d",
			gotAck, gotLeaseMono, gotReadLease, tr1.hbCalls.Load())
	}

	// Subcase 2: peer replies with higher term (term=5) -> leader steps down and cancels InstallSnapshot.
	tr2 := &r7InstallSnapTransport{
		hbResp:      AppendEntriesResponse{Term: 5, Success: false},
		snapStarted: make(chan struct{}),
		snapRelease: make(chan struct{}),
	}
	n2, peer2b := newLeaderForSnap(tr2)
	defer func() { _ = n2.Close() }()

	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		n2.replicateOnce(peer2b)
	}()
	select {
	case <-done2:
	case <-time.After(2 * time.Second):
		close(tr2.snapRelease)
		t.Fatal("InstallSnapshot did not cancel promptly after higher-term heartbeat reply")
	}

	if !tr2.snapCtxCanceled.Load() {
		t.Fatal("expected InstallSnapshot rpcCtx to be canceled on leader step-down")
	}
	n2.mu.Lock()
	role, curTerm := n2.role, n2.currentTerm
	n2.mu.Unlock()
	if role != RoleFollower || curTerm != 5 {
		t.Fatalf("after higher-term heartbeat reply: role=%v term=%d, want Follower term=5", role, curTerm)
	}
	callsAfter := tr2.hbCalls.Load()
	time.Sleep(60 * time.Millisecond)
	if tr2.hbCalls.Load() != callsAfter {
		t.Fatalf("zombie heartbeats continued after step-down: before=%d after=%d", callsAfter, tr2.hbCalls.Load())
	}
}
