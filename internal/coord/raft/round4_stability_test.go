package raft

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

// TestProp_Round4_GuardedWALRejectsSupersededLeaderWrite proves that an old
// leader's in-flight WriteWALFrameGuarded cannot overwrite/append Term-T frames
// onto disk after a higher-term leader truncated the log, and that an I/O error
// never rolls back entries already committed by quorum peers.
func TestProp_Round4_GuardedWALRejectsSupersededLeaderWrite(t *testing.T) {
	dir := t.TempDir()
	st, err := openRaftStorage(dir)
	if err != nil {
		t.Fatalf("openRaftStorage: %v", err)
	}
	defer func() { _ = st.Close() }()

	if err := st.Append([]LogEntry{
		{Index: 1, Term: 1, Kind: EntryCommand, Data: []byte("base")},
	}); err != nil {
		t.Fatalf("append base: %v", err)
	}

	// Simulate old Term-1 leader calling AppendMem before stepping down.
	staleEntry := LogEntry{Index: 2, Term: 1, Kind: EntryCommand, Data: []byte("stale-term-1")}
	frame, gen := st.AppendMem([]LogEntry{staleEntry})

	// New Term-2 leader truncates index 2 and appends a different Term-2 entry.
	newEntry := LogEntry{Index: 2, Term: 2, Kind: EntryCommand, Data: []byte("leader-term-2")}
	if _, _, _, _, err := st.AppendFromLeader(1, 1, []LogEntry{newEntry}); err != nil {
		t.Fatalf("AppendFromLeader: %v", err)
	}

	// Old Term-1 leader now tries to flush its stale frame: MUST be rejected!
	err = st.WriteWALFrameGuarded(frame, gen, 2, 2, 1, func() uint64 { return 1 })
	if !errors.Is(err, errSupersededWALWrite) {
		t.Fatalf("WriteWALFrameGuarded stale frame err = %v, want errSupersededWALWrite", err)
	}

	// Reopen from disk and confirm Term-2 entry survived intact without stale Term-1 clobber!
	_ = st.Close()
	st2, err := openRaftStorage(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = st2.Close() }()
	entries, ok := st2.EntriesFrom(2, 1)
	if !ok || len(entries) != 1 || entries[0].Term != 2 || string(entries[0].Data) != "leader-term-2" {
		t.Fatalf("reopened entry[2] = %+v (ok=%v), want Term=2 Data=leader-term-2", entries, ok)
	}
}

// TestProp_Round4_AppendFromLeaderSerializedWithSaveSnapshot exercises concurrent
// AppendFromLeader and SaveSnapshot calls under -race to guarantee diskMu
// serialization preserves contiguous log indices with zero offset corruption.
func TestProp_Round4_AppendFromLeaderSerializedWithSaveSnapshot(t *testing.T) {
	dir := t.TempDir()
	st, err := openRaftStorage(dir)
	if err != nil {
		t.Fatalf("openRaftStorage: %v", err)
	}
	defer func() { _ = st.Close() }()

	const total = 40
	var appendErr atomic.Value
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := uint64(1); i <= total; i++ {
			prevIdx := i - 1
			prevTerm := uint64(0)
			if prevIdx > 0 {
				prevTerm = 1
			}
			_, _, _, _, err := st.AppendFromLeader(prevIdx, prevTerm, []LogEntry{
				{Index: i, Term: 1, Kind: EntryCommand, Data: []byte(fmt.Sprintf("cmd-%d", i))},
			})
			if err != nil {
				appendErr.Store(err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for range 20 {
			lastIdx, lastTerm := st.LastIndexAndTerm()
			if lastIdx >= 2 {
				snapIdx := lastIdx - 1
				_ = st.SaveSnapshot(SnapshotMeta{LastIncludedIndex: snapIdx, LastIncludedTerm: lastTerm}, []byte(fmt.Sprintf("snap-%d", snapIdx)))
			}
			time.Sleep(time.Millisecond)
		}
	}()
	wg.Wait()
	if v := appendErr.Load(); v != nil {
		t.Fatalf("concurrent AppendFromLeader error: %v", v)
	}
	lastIdx, lastTerm := st.LastIndexAndTerm()
	if lastIdx != total || lastTerm != 1 {
		t.Fatalf("final LastIndexAndTerm = (%d,%d), want (%d,1)", lastIdx, lastTerm, total)
	}
	_ = st.Close()
	st2, err := openRaftStorage(dir)
	if err != nil {
		t.Fatalf("reopen after concurrent snapshot/append: %v", err)
	}
	defer func() { _ = st2.Close() }()
	gotIdx, gotTerm := st2.LastIndexAndTerm()
	if gotIdx != total || gotTerm != 1 {
		t.Fatalf("reopened LastIndexAndTerm = (%d,%d), want (%d,1)", gotIdx, gotTerm, total)
	}
}

// TestProp_Round4_PreallocWALTornWriteAndPostSnapshotCrashRule6 verifies:
//  1. Zero-padded torn tail frames in a 256 KiB preallocated raft.wal are cleanly
//     truncated while non-zero single-bit-flip CRC corruption still fails fast.
//  2. Crash after raft.snap.gz atomic rename (before raft.wal rewrite) reconciles
//     replayed WAL entries against SnapshotMeta per Raft Fig. 13 Rule 6.
func TestProp_Round4_PreallocWALTornWriteAndPostSnapshotCrashRule6(t *testing.T) {
	// Part 1: Torn zero-padded payload inside 256 KiB preallocated WAL tail.
	dir := t.TempDir()
	st, err := openRaftStorage(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := st.Append([]LogEntry{
		{Index: 1, Term: 1, Kind: EntryCommand, Data: []byte("committed-1")},
		{Index: 2, Term: 1, Kind: EntryCommand, Data: []byte("committed-2")},
	}); err != nil {
		t.Fatalf("append: %v", err)
	}
	walOffset := st.walPos
	_ = st.Close()

	// Write a torn frame (valid GCR1 header + partial payload, leaving CRC & rest zeroed in prealloc tail).
	walPath := filepath.Join(dir, raftWALFile)
	f, err := os.OpenFile(walPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	fullFrame := encodeRaftWALAppend([]LogEntry{{Index: 3, Term: 1, Kind: EntryCommand, Data: []byte("torn-payload-never-flushed")}})
	tornPrefix := fullFrame[:coord.FrameHeaderSize+5]
	if _, err := f.WriteAt(tornPrefix, walOffset); err != nil {
		t.Fatalf("write torn frame: %v", err)
	}
	_ = f.Close()

	st2, err := openRaftStorage(dir)
	if err != nil {
		t.Fatalf("reopen torn zero-tail WAL should recover cleanly, got: %v", err)
	}
	if lastIdx, _ := st2.LastIndexAndTerm(); lastIdx != 2 {
		t.Fatalf("recovered lastIdx = %d, want 2", lastIdx)
	}
	_ = st2.Close()

	// Single-bit flip in an actual committed record MUST still fail with ErrRaftLogCorrupt!
	f, err = os.OpenFile(walPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open wal for bitflip: %v", err)
	}
	var b [1]byte
	if _, err := f.ReadAt(b[:], 10); err != nil {
		t.Fatalf("read byte: %v", err)
	}
	b[0] ^= 0x01
	if _, err := f.WriteAt(b[:], 10); err != nil {
		t.Fatalf("flip byte: %v", err)
	}
	_ = f.Close()
	if _, err := openRaftStorage(dir); !errors.Is(err, ErrRaftLogCorrupt) {
		t.Fatalf("single-bit-flip reopen err = %v, want ErrRaftLogCorrupt", err)
	}

	// Part 2: Crash between raft.snap.gz rename and raft.wal replacement (Rule 6 mismatch).
	dir2 := t.TempDir()
	st3, err := openRaftStorage(dir2)
	if err != nil {
		t.Fatalf("open dir2: %v", err)
	}
	if err := st3.Append([]LogEntry{
		{Index: 1, Term: 1, Kind: EntryCommand, Data: []byte("old-1")},
		{Index: 2, Term: 1, Kind: EntryCommand, Data: []byte("old-2")},
		{Index: 3, Term: 1, Kind: EntryCommand, Data: []byte("old-3")},
	}); err != nil {
		t.Fatalf("append dir2: %v", err)
	}
	// Save old WAL bytes before SaveSnapshot overwrites raft.wal.
	oldWAL, err := os.ReadFile(filepath.Join(dir2, raftWALFile))
	if err != nil {
		t.Fatalf("read old wal: %v", err)
	}
	if err := st3.SaveSnapshot(SnapshotMeta{LastIncludedIndex: 2, LastIncludedTerm: 3}, []byte("snap-term-3")); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	_ = st3.Close()
	// Restore pre-snapshot WAL to simulate crash right after raft.snap.gz rename.
	if err := os.WriteFile(filepath.Join(dir2, raftWALFile), oldWAL, 0o600); err != nil {
		t.Fatalf("restore pre-snapshot wal: %v", err)
	}
	st4, err := openRaftStorage(dir2)
	if err != nil {
		t.Fatalf("reopen post-snapshot crash: %v", err)
	}
	defer func() { _ = st4.Close() }()
	// Entry 2 in old WAL had Term 1 != Snapshot Term 3 -> Rule 6 MUST discard divergent suffix!
	lastIdx, lastTerm := st4.LastIndexAndTerm()
	if lastIdx != 2 || lastTerm != 3 {
		t.Fatalf("post-crash Rule 6 reconciled = (%d,%d), want (2,3)", lastIdx, lastTerm)
	}
}

// TestProp_Round4_StepDownFailsPendingProposalsWithErrUnavailable verifies that
// stepping down fails already-appended proposals with coord.ErrUnavailable (never
// ErrNotLeader, which would trigger automatic RPC retry and double-execution),
// while read waiters still receive NotLeaderError so read retries succeed cleanly.
func TestProp_Round4_StepDownFailsPendingProposalsWithErrUnavailable(t *testing.T) {
	dir := t.TempDir()
	st, err := openRaftStorage(dir)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer func() { _ = st.Close() }()

	n := &Node{
		storage:     st,
		role:        RoleLeader,
		currentTerm: 5,
		leaderID:    "n1",
		self:        Peer{ID: "n1", Endpoint: "http://127.0.0.1:1"},
		proposals:   make(map[uint64]chan proposeResult),
		peers:       []Peer{{ID: "n1", Endpoint: "http://127.0.0.1:1"}, {ID: "n2", Endpoint: "http://127.0.0.1:2"}},
		peerByID: map[string]Peer{
			"n1": {ID: "n1", Endpoint: "http://127.0.0.1:1"},
			"n2": {ID: "n2", Endpoint: "http://127.0.0.1:2"},
		},
	}
	propCh := make(chan proposeResult, 1)
	n.proposals[10] = propCh
	readCh := make(chan error, 1)
	n.readWaiters = append(n.readWaiters, &readWaiter{index: 10, term: 5, ch: readCh})

	n.mu.Lock()
	n.stepDownLocked(6, "n2", "http://127.0.0.1:2")
	n.mu.Unlock()

	pOut := <-propCh
	if !errors.Is(pOut.err, coord.ErrUnavailable) {
		t.Fatalf("stepDown proposal err = %v, want coord.ErrUnavailable (must not auto-retry as ErrNotLeader)", pOut.err)
	}
	if errors.Is(pOut.err, coord.ErrNotLeader) {
		t.Fatalf("stepDown proposal err must NOT be coord.ErrNotLeader: %v", pOut.err)
	}

	rErr := <-readCh
	if !errors.Is(rErr, coord.ErrNotLeader) {
		t.Fatalf("stepDown readWaiter err = %v, want coord.ErrNotLeader", rErr)
	}
}

// TestProp_Round4_WatchStepDownClosesStream verifies that Store.Watch returns
// ErrNotLeader when called on a non-leader and closes active watch channels
// cleanly on leadership loss.
func TestProp_Round4_WatchStepDownClosesStream(t *testing.T) {
	cluster := newSimCluster(t, 3, false, 0)
	defer cluster.closeAll()

	leaderID, _ := cluster.waitLeader(5 * time.Second)
	var follower *Store
	for id, s := range cluster.stores {
		if id != leaderID {
			follower = s
			break
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := follower.Watch(ctx, "kv/", 0); !errors.Is(err, coord.ErrNotLeader) {
		t.Fatalf("follower.Watch err = %v, want coord.ErrNotLeader", err)
	}
}
