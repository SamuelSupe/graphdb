package raft

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

// TestProp_Round6_RaftWALChunkedAppendBeyond64MiBReplaysCleanly verifies P0-R6-2:
// appending or SaveSnapshot-rewriting a log tail exceeding the 64 MiB single-frame
// WAL read cap chunks entries into multiple contiguous GCR1 frames <= raftWALChunkBytes
// and replays 100% cleanly on restart without ErrRaftLogCorrupt.
func TestProp_Round6_RaftWALChunkedAppendBeyond64MiBReplaysCleanly(t *testing.T) {
	dir := t.TempDir()
	st, err := openRaftStorage(dir)
	if err != nil {
		t.Fatalf("openRaftStorage: %v", err)
	}
	// Build 18 entries x 4 MiB = 72 MiB (> 64 MiB maxRaftWALFrameBytes!).
	const (
		numEntries = 18
		entryBytes = 4 << 20
	)
	entries := make([]LogEntry, numEntries)
	for i := range entries {
		buf := make([]byte, entryBytes)
		buf[0] = byte(i + 1)
		buf[len(buf)-1] = byte(i + 1)
		entries[i] = LogEntry{
			Index: uint64(i + 1),
			Term:  1,
			Kind:  EntryCommand,
			Data:  buf,
		}
	}
	if err := st.Append(entries); err != nil {
		t.Fatalf("Append 72 MiB batch: %v", err)
	}
	// Compact through index 1 -> forces SaveSnapshot to rewrite the remaining 17 x 4 MiB = 68 MiB tail!
	if err := st.SaveSnapshot(SnapshotMeta{LastIncludedIndex: 1, LastIncludedTerm: 1}, []byte("snap-1")); err != nil {
		t.Fatalf("SaveSnapshot with 68 MiB tail: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := openRaftStorage(dir)
	if err != nil {
		t.Fatalf("openRaftStorage after 68 MiB chunked tail rewrite failed: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	lastIdx, lastTerm := reopened.LastIndexAndTerm()
	if lastIdx != numEntries || lastTerm != 1 {
		t.Fatalf("reopened LastIndexAndTerm=(%d,%d), want (%d,1)", lastIdx, lastTerm, numEntries)
	}
	got, ok := reopened.EntriesFrom(2, numEntries)
	if !ok || len(got) != numEntries-1 {
		t.Fatalf("reopened EntriesFrom(2) len=%d ok=%v, want %d", len(got), ok, numEntries-1)
	}
	for i, e := range got {
		wantMarker := byte(i + 2)
		if len(e.Data) != entryBytes || e.Data[0] != wantMarker || e.Data[len(e.Data)-1] != wantMarker {
			t.Fatalf("entry %d corrupted after chunked WAL replay", e.Index)
		}
	}
}

type preVoteContactTransport struct {
	onPreVote func()
	voteCalls atomic.Int32
}

func (tr *preVoteContactTransport) PreVote(ctx context.Context, peer Peer, req VoteRequest) (VoteResponse, error) {
	if tr.onPreVote != nil {
		tr.onPreVote()
	}
	return VoteResponse{Term: req.Term, VoteGranted: true}, nil
}

func (tr *preVoteContactTransport) RequestVote(ctx context.Context, peer Peer, req VoteRequest) (VoteResponse, error) {
	tr.voteCalls.Add(1)
	return VoteResponse{Term: req.Term, VoteGranted: true}, nil
}

func (tr *preVoteContactTransport) AppendEntries(ctx context.Context, peer Peer, req AppendEntriesRequest) (AppendEntriesResponse, error) {
	return AppendEntriesResponse{Term: req.Term, Success: true}, nil
}

func (tr *preVoteContactTransport) InstallSnapshot(ctx context.Context, peer Peer, req InstallSnapshotRequest) (InstallSnapshotResponse, error) {
	return InstallSnapshotResponse{Term: req.Term}, nil
}

type noopFSM struct{}

func (noopFSM) Apply([]byte, bool) any { return nil }
func (noopFSM) Snapshot() ([]byte, error) {
	return []byte("snap"), nil
}
func (noopFSM) Restore([]byte) error { return nil }

// TestProp_Round6_RaftPreVoteRespectsLeaderLeaseContactGuard verifies P0-R6-1:
// if a follower receives fresh leader contact during an in-flight PreVote RPC,
// startElection MUST abort before bumping term/starting RequestVote (protecting
// Raft §6.4.1 ReadLease linearizability).
func TestProp_Round6_RaftPreVoteRespectsLeaderLeaseContactGuard(t *testing.T) {
	tr := &preVoteContactTransport{}

	var node *Node
	tr.onPreVote = func() {
		// Leader heartbeat arrives while PreVote RPC is in-flight!
		node.mu.Lock()
		node.lastLeaderContact = time.Now()
		node.mu.Unlock()
	}

	var err error
	node, err = NewNode(NodeConfig{
		ID:                "n2",
		Peers:             []Peer{{ID: "n1", Endpoint: "http://n1"}, {ID: "n2", Endpoint: "http://n2"}, {ID: "n3", Endpoint: "http://n3"}},
		ElectionMin:       200 * time.Millisecond,
		ElectionMax:       400 * time.Millisecond,
		HeartbeatInterval: 40 * time.Millisecond,
		Transport:         tr,
		FSM:               noopFSM{},
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer func() { _ = node.Close() }()

	// Ensure initial lastLeaderContact is expired so startElection enters PreVote.
	node.mu.Lock()
	node.lastLeaderContact = time.Now().Add(-time.Second)
	node.mu.Unlock()

	node.startElection()

	if calls := tr.voteCalls.Load(); calls != 0 {
		t.Fatalf("RequestVote was called %d times despite fresh leader contact arriving during PreVote!", calls)
	}
	node.mu.Lock()
	role, term := node.role, node.currentTerm
	node.mu.Unlock()
	if role != RoleFollower || term != 0 {
		t.Fatalf("node transitioned to role=%v term=%d despite leader contact guard", role, term)
	}
}

// TestProp_Round6_RaftTermAndMarkTrailingGapAndFlock verifies P1-R6-6, P1-R6-7,
// P1-R6-8, and P1-R6-10:
//  1. Concurrent openRaftStorage on the same directory fails with flock exclusion.
//  2. AppendFromLeader rejects entries with a trailing index gap even when earlier
//     entries conflict or are missing.
//  3. TermAndMark atomically updates commitAtomic under s.mu so failed rollback
//     cannot rewind a committed entry.
func TestProp_Round6_RaftTermAndMarkTrailingGapAndFlock(t *testing.T) {
	dir := t.TempDir()
	st, err := openRaftStorage(dir)
	if err != nil {
		t.Fatalf("openRaftStorage #1: %v", err)
	}
	defer func() { _ = st.Close() }()

	// P1-R6-10: second openRaftStorage on same dir MUST fail immediately due to LOCK flock.
	if st2, err := openRaftStorage(dir); err == nil {
		_ = st2.Close()
		t.Fatal("second concurrent openRaftStorage succeeded on locked Raft directory!")
	}

	if err := st.Append([]LogEntry{
		{Index: 1, Term: 1, Kind: EntryCommand, Data: []byte("a")},
		{Index: 2, Term: 1, Kind: EntryCommand, Data: []byte("b")},
	}); err != nil {
		t.Fatalf("Append: %v", err)
	}

	// P1-R6-8: AppendFromLeader with a trailing gap [index 3, index 5] MUST return error!
	_, _, _, _, err = st.AppendFromLeader(2, 1, []LogEntry{
		{Index: 3, Term: 2, Kind: EntryCommand, Data: []byte("c")},
		{Index: 5, Term: 2, Kind: EntryCommand, Data: []byte("gap")},
	})
	if err == nil {
		t.Fatal("AppendFromLeader accepted non-contiguous trailing gap [3, 5]!")
	}

	// P1-R6-6: TermAndMark invokes onMatch atomically under s.mu only when term matches.
	var marked bool
	if st.TermAndMark(2, 99, func() { marked = true }) || marked {
		t.Fatal("TermAndMark(2, 99) matched wrong term!")
	}
	if !st.TermAndMark(2, 1, func() { marked = true }) || !marked {
		t.Fatal("TermAndMark(2, 1) failed to match and invoke onMatch under lock")
	}
}

type failingReadyTransport struct{}

func (failingReadyTransport) PreVote(context.Context, Peer, VoteRequest) (VoteResponse, error) {
	return VoteResponse{}, errors.New("partitioned")
}
func (failingReadyTransport) RequestVote(context.Context, Peer, VoteRequest) (VoteResponse, error) {
	return VoteResponse{}, errors.New("partitioned")
}
func (failingReadyTransport) AppendEntries(context.Context, Peer, AppendEntriesRequest) (AppendEntriesResponse, error) {
	return AppendEntriesResponse{}, errors.New("partitioned")
}
func (failingReadyTransport) InstallSnapshot(context.Context, Peer, InstallSnapshotRequest) (InstallSnapshotResponse, error) {
	return InstallSnapshotResponse{}, errors.New("partitioned")
}

// TestProp_Round6_RaftReadyChecksLiveQuorum verifies P0-R6-4:
// a 3-node Raft store whose peers are unreachable MUST fail Ready(ctx) (so
// /readyz and /v1/readiness return 503 instead of false-positive 200 OK).
func TestProp_Round6_RaftReadyChecksLiveQuorum(t *testing.T) {
	dir := t.TempDir()
	rs, err := OpenStore(StoreConfig{
		NodeID:    "n1",
		ClusterID: "test-cluster",
		DataDir:   dir,
		Peers: []Peer{
			{ID: "n1", Endpoint: "http://127.0.0.1:19101"},
			{ID: "n2", Endpoint: "http://127.0.0.1:19102"},
			{ID: "n3", Endpoint: "http://127.0.0.1:19103"},
		},
		Transport:         failingReadyTransport{},
		ElectionMin:       80 * time.Millisecond,
		ElectionMax:       160 * time.Millisecond,
		HeartbeatInterval: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer func() { _ = rs.Close() }()

	// Verify ClusterID propagates into Stats.
	if st, err := rs.Stats(context.Background()); err != nil || st.ClusterID != "test-cluster" {
		t.Fatalf("Stats ClusterID = %q err=%v, want test-cluster", st.ClusterID, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	if err := rs.Ready(ctx); err == nil {
		t.Fatal("Raft Store.Ready() returned nil despite total quorum loss!")
	}
	var _ coord.ReadyChecker = rs
}
