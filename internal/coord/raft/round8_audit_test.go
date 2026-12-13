package raft

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestProp_Round8_RaftConfChangeVoteAndSnapshotSafety verifies Bug #183:
//   - Removed nodes & Learners CANNOT obtain PreVote or RequestVote grants or bump term.
//   - ValidatePeerEndpoint rejects paths and normalizes case; ParsePeers rejects 0-voter all-learner clusters.
//   - stageSnapshotChunk rejects SnapshotID == "" && !Done and idempotently acks duplicate chunks.
//   - openRaftStorage removes orphaned install-*.tmp files on boot.
//   - HasFreshLeader returns false when follower has not heard from leader within ElectionMax.
func TestProp_Round8_RaftConfChangeVoteAndSnapshotSafety(t *testing.T) {
	// 1. ValidatePeerEndpoint & ParsePeers validation
	if _, err := ValidatePeerEndpoint("http://n1:9090/extra/path"); err == nil {
		t.Fatalf("expected path in peer endpoint to be rejected")
	}
	if got, err := ValidatePeerEndpoint("HTTP://Node1.Internal:9090/"); err != nil || got != "http://node1.internal:9090" {
		t.Fatalf("ValidatePeerEndpoint normalized = (%q, %v), want http://node1.internal:9090", got, err)
	}
	if _, err := ParsePeers("n1=http://n1:9090|learner,n2=http://n2:9090|learner"); err == nil {
		t.Fatalf("expected all-learner 0-voter peer list to be rejected")
	}

	// 2. Removed node and Learner MUST be denied PreVote and RequestVote and MUST NOT disrupt term!
	peers := []Peer{
		{ID: "n1", Endpoint: "http://n1:9090"},
		{ID: "n2", Endpoint: "http://n2:9090"},
		{ID: "n3", Endpoint: "http://n3:9090", IsLearner: true},
	}
	dir := t.TempDir()
	// Plant an orphaned install-*.tmp file to confirm openRaftStorage cleans it on startup.
	orphanTmp := filepath.Join(dir, "install-orphan-123.tmp")
	if err := os.WriteFile(orphanTmp, []byte("junk"), 0o600); err != nil {
		t.Fatal(err)
	}
	node, err := NewNode(NodeConfig{
		ID:                "n1",
		Peers:             peers,
		DataDir:           dir,
		Transport:         benchNopTransport{},
		FSM:               benchNopFSM{},
		HeartbeatInterval: 20 * time.Millisecond,
		ElectionMin:       60 * time.Millisecond,
		ElectionMax:       120 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()

	if _, statErr := os.Stat(orphanTmp); !os.IsNotExist(statErr) {
		t.Fatalf("expected orphaned %s cleaned on openRaftStorage, statErr=%v", orphanTmp, statErr)
	}

	// Learner n3 and unknown/removed node n99 requesting higher term MUST be rejected without term bump!
	for _, cand := range []string{"n3", "n99"} {
		pre := node.HandlePreVote(VoteRequest{Term: 50, CandidateID: cand, LastLogIndex: 999, LastLogTerm: 50, PreVote: true})
		if pre.VoteGranted {
			t.Fatalf("PreVote granted to non-voter/removed candidate %q", cand)
		}
		rv := node.HandleRequestVote(VoteRequest{Term: 50, CandidateID: cand, LastLogIndex: 999, LastLogTerm: 50})
		if rv.VoteGranted {
			t.Fatalf("RequestVote granted to non-voter/removed candidate %q", cand)
		}
		_, curTerm, _, _, _, _ := node.Status()
		if curTerm >= 50 {
			t.Fatalf("non-voter/removed candidate %q bumped term to %d", cand, curTerm)
		}
	}

	// 3. Snapshot chunk validation: SnapshotID == "" && !Done rejected; duplicate chunk idempotently acked.
	respBad := node.HandleInstallSnapshot(InstallSnapshotRequest{
		Term: 2, LeaderID: "n2", LastIncludedIndex: 10, LastIncludedTerm: 2,
		Data: []byte("part"), SnapshotID: "", Offset: 0, TotalBytes: 8, Done: false,
	})
	if respBad.Success {
		t.Fatalf("expected SnapshotID==\"\" && !Done to be rejected")
	}

	// Multi-chunk transfer with duplicate chunk retransmission succeeds cleanly!
	c1 := InstallSnapshotRequest{
		Term: 3, LeaderID: "n2", LastIncludedIndex: 10, LastIncludedTerm: 3,
		Data: []byte("ABCD"), SnapshotID: "snap-dup", Offset: 0, TotalBytes: 8, Done: false,
	}
	if r := node.HandleInstallSnapshot(c1); !r.Success {
		t.Fatalf("chunk 1 failed: %+v", r)
	}
	// Duplicate retransmit of chunk 1 must be idempotently acked!
	if r := node.HandleInstallSnapshot(c1); !r.Success {
		t.Fatalf("duplicate chunk 1 must be idempotently acked, got %+v", r)
	}
	c2 := InstallSnapshotRequest{
		Term: 3, LeaderID: "n2", LastIncludedIndex: 10, LastIncludedTerm: 3,
		Data: []byte("EFGH"), SnapshotID: "snap-dup", Offset: 4, TotalBytes: 8, Done: true, Peers: peers,
	}
	if r := node.HandleInstallSnapshot(c2); !r.Success {
		t.Fatalf("final chunk 2 failed: %+v", r)
	}

	// 4. HasFreshLeader returns true right after contact, and false after ElectionMax elapses (partitioned follower).
	if !node.HasFreshLeader() {
		t.Fatalf("expected HasFreshLeader=true right after leader RPC")
	}
	node.mu.Lock()
	node.lastLeaderContact = time.Now().Add(-time.Second)
	node.mu.Unlock()
	if node.HasFreshLeader() {
		t.Fatalf("expected HasFreshLeader=false when follower has lost leader contact beyond ElectionMax")
	}
}
