package raft

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
)

// TestProp_Round5_RaftUnpersistedAppendMemNoGapOnAppendFromLeaderAndTruncateAndAppend
// verifies P0-A1: when AppendMem places entries in memory before WriteWALFrameGuarded
// acquires diskMu, a concurrent AppendFromLeader or TruncateAndAppend (becomeLeaderLocked)
// MUST flush the unpersisted prefix cleanly without creating WAL index gaps or
// ErrRaftLogCorrupt on restart.
func TestProp_Round5_RaftUnpersistedAppendMemNoGapOnAppendFromLeaderAndTruncateAndAppend(t *testing.T) {
	t.Run("TruncateAndAppend_flushes_unpersisted_prefix", func(t *testing.T) {
		dir := t.TempDir()
		st, err := openRaftStorage(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Append([]LogEntry{{Index: 1, Term: 1, Kind: EntryCommand, Data: []byte("a")}}); err != nil {
			t.Fatal(err)
		}
		// Simulate pipelined leader AppendMem([2]) before WriteWALFrameGuarded runs.
		frame, gen := st.AppendMem([]LogEntry{{Index: 2, Term: 1, Kind: EntryCommand, Data: []byte("b")}})

		// Concurrent becomeLeaderLocked appends term-2 no-op at index 3!
		if err := st.Append([]LogEntry{{Index: 3, Term: 2, Kind: EntryNoop}}); err != nil {
			t.Fatalf("Append index 3: %v", err)
		}
		// Late WriteWALFrameGuarded for index 2 MUST NOT create a duplicate/out-of-order frame.
		if err := st.WriteWALFrameGuarded(frame, gen, 2, 2, 1, nil); err != nil && !errors.Is(err, errSupersededWALWrite) {
			t.Fatalf("unexpected late WriteWALFrameGuarded error: %v", err)
		}
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
		reopened, err := openRaftStorage(dir)
		if err != nil {
			t.Fatalf("openRaftStorage after restart failed (WAL gap!): %v", err)
		}
		defer reopened.Close()
		lastIdx, lastTerm := reopened.LastIndexAndTerm()
		if lastIdx != 3 || lastTerm != 2 {
			t.Fatalf("reopened LastIndexAndTerm=(%d,%d), want (3,2)", lastIdx, lastTerm)
		}
	})

	t.Run("AppendFromLeader_flushes_unpersisted_matching_entry", func(t *testing.T) {
		dir := t.TempDir()
		st, err := openRaftStorage(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Append([]LogEntry{{Index: 1, Term: 1, Kind: EntryCommand, Data: []byte("a")}}); err != nil {
			t.Fatal(err)
		}
		// Index 2 is ONLY in memory (unpersisted AppendMem).
		frame, gen := st.AppendMem([]LogEntry{{Index: 2, Term: 1, Kind: EntryCommand, Data: []byte("b")}})

		// New leader sends AppendEntries with matching index 2 and new index 3!
		matched, _, _, persistedEnd, err := st.AppendFromLeader(1, 1, []LogEntry{
			{Index: 2, Term: 1, Kind: EntryCommand, Data: []byte("b")},
			{Index: 3, Term: 2, Kind: EntryCommand, Data: []byte("c")},
		})
		if err != nil || !matched || persistedEnd != 3 {
			t.Fatalf("AppendFromLeader matched=%v persistedEnd=%d err=%v", matched, persistedEnd, err)
		}
		if err := st.WriteWALFrameGuarded(frame, gen, 2, 2, 1, nil); err != nil && !errors.Is(err, errSupersededWALWrite) {
			t.Fatalf("unexpected late WriteWALFrameGuarded error: %v", err)
		}
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
		reopened, err := openRaftStorage(dir)
		if err != nil {
			t.Fatalf("openRaftStorage after AppendFromLeader failed: %v", err)
		}
		defer reopened.Close()
		lastIdx, lastTerm := reopened.LastIndexAndTerm()
		if lastIdx != 3 || lastTerm != 2 {
			t.Fatalf("reopened LastIndexAndTerm=(%d,%d), want (3,2)", lastIdx, lastTerm)
		}
	})
}

// TestProp_Round5_RaftWriteWALFrameGuardedPartialSnapshotOverlapPreservesTail
// verifies P0-A2: if SaveSnapshot compacts the prefix of an in-flight AppendMem
// batch [2,3,4] at snapIdx=3 before WriteWALFrameGuarded executes, entry 4 MUST
// still be written durably to raft.wal so restart never hits ErrRaftLogCorrupt.
func TestProp_Round5_RaftWriteWALFrameGuardedPartialSnapshotOverlapPreservesTail(t *testing.T) {
	dir := t.TempDir()
	st, err := openRaftStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Append([]LogEntry{{Index: 1, Term: 1, Kind: EntryCommand, Data: []byte("e1")}}); err != nil {
		t.Fatal(err)
	}
	// Pipelined batch [2, 3, 4] is in memory before disk write.
	frame, gen := st.AppendMem([]LogEntry{
		{Index: 2, Term: 1, Kind: EntryCommand, Data: []byte("e2")},
		{Index: 3, Term: 1, Kind: EntryCommand, Data: []byte("e3")},
		{Index: 4, Term: 1, Kind: EntryCommand, Data: []byte("e4")},
	})
	// SaveSnapshot compacts through index 3 while [2,3,4] is awaiting WriteWALFrameGuarded!
	if err := st.SaveSnapshot(SnapshotMeta{LastIncludedIndex: 3, LastIncludedTerm: 1}, []byte("snap-3")); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	// WriteWALFrameGuarded MUST persist the uncompacted tail [4] instead of returning errSupersededWALWrite.
	if err := st.WriteWALFrameGuarded(frame, gen, 2, 4, 1, nil); err != nil {
		t.Fatalf("WriteWALFrameGuarded partial overlap failed: %v", err)
	}
	// Subsequent append [5] must remain contiguous!
	if err := st.Append([]LogEntry{{Index: 5, Term: 1, Kind: EntryCommand, Data: []byte("e5")}}); err != nil {
		t.Fatalf("Append 5: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openRaftStorage(dir)
	if err != nil {
		t.Fatalf("openRaftStorage after partial snapshot overlap failed: %v", err)
	}
	defer reopened.Close()
	lastIdx, lastTerm := reopened.LastIndexAndTerm()
	if lastIdx != 5 || lastTerm != 1 {
		t.Fatalf("reopened LastIndexAndTerm=(%d,%d), want (5,1)", lastIdx, lastTerm)
	}
	entries, ok := reopened.EntriesFrom(4, 10)
	if !ok || len(entries) != 2 || entries[0].Index != 4 || entries[1].Index != 5 {
		t.Fatalf("reopened tail entries=%+v ok=%v, want [4,5]", entries, ok)
	}
}

// TestProp_Round5_RaftBatchByteCapAndMaxCommandSize verifies P0-A3:
// ReadReplicationSlice and takeProposeBatch enforce byte caps well below the 64 MiB
// WAL/HTTP limit, and Propose rejects oversized commands upfront.
func TestProp_Round5_RaftBatchByteCapAndMaxCommandSize(t *testing.T) {
	st, err := openRaftStorage("")
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("x"), 512<<10) // 512 KiB each
	entries := make([]LogEntry, 20)               // 10 MiB total > 4 MiB maxBatchBytes
	for i := range entries {
		entries[i] = LogEntry{Index: uint64(i + 1), Term: 1, Kind: EntryCommand, Data: payload}
	}
	if err := st.Append(entries); err != nil {
		t.Fatal(err)
	}
	_, _, _, _, slice, ok := st.ReadReplicationSlice(1, maxBatchEntries, maxBatchBytes)
	if !ok || len(slice) == 0 || len(slice) >= len(entries) {
		t.Fatalf("ReadReplicationSlice len=%d (ok=%v), want 1..%d bounded by %d bytes", len(slice), ok, len(entries)-1, maxBatchBytes)
	}

	peers := []Peer{{ID: "n1", Endpoint: "http://n1"}}
	node, err := NewNode(NodeConfig{
		ID: "n1", Peers: peers, Transport: &simPeerTransport{fromID: "n1", net: newSimNetwork()},
		FSM: &monotonicEpochFSM{}, HeartbeatInterval: time.Hour, ElectionMin: time.Hour, ElectionMax: 2 * time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if _, err := node.Propose(context.Background(), make([]byte, maxRaftCommandBytes+1)); err == nil {
		t.Fatal("expected Propose to reject command exceeding maxRaftCommandBytes")
	}
}

// TestProp_Round5_RaftFollowerRestartGuardsReadLeaseForElectionMin verifies P1-A6:
// a restarted follower with persisted Raft term >= 1 refuses PreVote and RequestVote
// for ElectionMin after boot so an existing leader's ReadLease remains linearizable.
func TestProp_Round5_RaftFollowerRestartGuardsReadLeaseForElectionMin(t *testing.T) {
	dir := t.TempDir()
	peers := []Peer{{ID: "n1", Endpoint: "http://n1"}, {ID: "n2", Endpoint: "http://n2"}, {ID: "n3", Endpoint: "http://n3"}}
	netw := newSimNetwork()

	// Boot follower, receive a term-2 AppendEntries heartbeat, then shut down (crash/restart).
	n2, err := NewNode(NodeConfig{
		ID: "n2", Peers: peers, DataDir: dir, Transport: &simPeerTransport{fromID: "n2", net: netw},
		FSM: &monotonicEpochFSM{}, HeartbeatInterval: 40 * time.Millisecond, ElectionMin: 180 * time.Millisecond, ElectionMax: 360 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp := n2.HandleAppendEntries(AppendEntriesRequest{Term: 2, LeaderID: "n1", LeaderEndpoint: "http://n1"}); !resp.Success {
		t.Fatalf("initial AppendEntries failed: %+v", resp)
	}
	_ = n2.Close()

	// Restart follower immediately: MUST refuse votes for ElectionMin!
	restarted, err := NewNode(NodeConfig{
		ID: "n2", Peers: peers, DataDir: dir, Transport: &simPeerTransport{fromID: "n2", net: netw},
		FSM: &monotonicEpochFSM{}, HeartbeatInterval: 40 * time.Millisecond, ElectionMin: 180 * time.Millisecond, ElectionMax: 360 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()

	if pv := restarted.HandlePreVote(VoteRequest{Term: 3, CandidateID: "n3", LastLogIndex: 10, LastLogTerm: 3}); pv.VoteGranted {
		t.Fatalf("ReadLease safety violation: restarted follower granted PreVote within ElectionMin: %+v", pv)
	}
	if rv := restarted.HandleRequestVote(VoteRequest{Term: 3, CandidateID: "n3", LastLogIndex: 10, LastLogTerm: 3}); rv.VoteGranted {
		t.Fatalf("ReadLease safety violation: restarted follower granted RequestVote within ElectionMin: %+v", rv)
	}
	// After ElectionMin elapses, normal vote succeeds.
	time.Sleep(200 * time.Millisecond)
	if rv := restarted.HandleRequestVote(VoteRequest{Term: 3, CandidateID: "n3", LastLogIndex: 10, LastLogTerm: 3}); !rv.VoteGranted {
		t.Fatalf("expected RequestVote to succeed after ElectionMin elapsed, got %+v", rv)
	}
}

// TestProp_Round5_RaftWriteBootstrapSnapshotBootsCleanly verifies P1-A12:
// WriteBootstrapSnapshot replaces obsolete raft.wal and lets a freshly opened
// Raft Store restore rebuilt entries and epoch watermarks cleanly.
func TestProp_Round5_RaftWriteBootstrapSnapshotBootsCleanly(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	// Seed a stale Raft store with an older WAL.
	oldStore, err := OpenStore(StoreConfig{
		NodeID: "n1", Peers: []Peer{{ID: "n1", Endpoint: "http://n1"}}, DataDir: dir,
		Transport:         &simPeerTransport{fromID: "n1", net: newSimNetwork()},
		HeartbeatInterval: 20 * time.Millisecond, ElectionMin: 60 * time.Millisecond, ElectionMax: 120 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(180 * time.Millisecond)
	_, _ = oldStore.CompareAndSwap(ctx, "/kv/stale", []byte("old"), 0, coord.CASCondition{})
	_ = oldStore.Close()

	// Build fresh DR snapshot with rebuilt key and high epoch watermark.
	now := time.Now().UTC()
	snapBytes, err := engine.BuildSnapshotBytes(
		42,
		[]coord.Entry{{Key: "/kv/rebuilt", Value: []byte("fresh"), Revision: 42, CreatedAt: now, UpdatedAt: now}},
		nil,
		map[string]int64{"p/tenant:t1": 1500},
		now,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteBootstrapSnapshot(dir, 1, 42, snapBytes); err != nil {
		t.Fatalf("WriteBootstrapSnapshot: %v", err)
	}
	rebuilt, err := OpenStore(StoreConfig{
		NodeID: "n1", Peers: []Peer{{ID: "n1", Endpoint: "http://n1"}}, DataDir: dir,
		Transport:         &simPeerTransport{fromID: "n1", net: newSimNetwork()},
		HeartbeatInterval: 20 * time.Millisecond, ElectionMin: 60 * time.Millisecond, ElectionMax: 120 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("OpenStore after WriteBootstrapSnapshot: %v", err)
	}
	defer rebuilt.Close()
	deadline := time.Now().Add(2 * time.Second)
	for !rebuilt.Node().IsLeader() && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	entry, err := rebuilt.Get(ctx, "/kv/rebuilt")
	if err != nil || string(entry.Value) != "fresh" {
		t.Fatalf("Get rebuilt key = %+v, err=%v", entry, err)
	}
	if _, err := rebuilt.Get(ctx, "/kv/stale"); !errors.Is(err, coord.ErrNotFound) {
		t.Fatalf("stale key survived DR bootstrap: err=%v", err)
	}
	lease, err := rebuilt.AcquireLease(ctx, "p/tenant:t1", "w2", time.Minute)
	if err != nil || lease.FenceEpoch <= 1500 {
		t.Fatalf("rebuilt epoch watermark not preserved: lease=%+v err=%v", lease, err)
	}
}
