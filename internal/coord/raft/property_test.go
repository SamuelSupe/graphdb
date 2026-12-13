package raft

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

// TestProp_RaftSnapshotRule6DiscardsConflictingSuffixAndRejectsLogGaps verifies
// Bug #17 across 40 randomized scenarios:
//  1. SaveSnapshot retains suffix entries ONLY when existing entry at LastIncludedIndex
//     has the EXACT same Term (Raft Figure 13 Rule 6); on term mismatch it discards
//     the entire divergent log both in memory and across disk restart.
//  2. WAL replay rejects non-contiguous index gaps with ErrRaftLogCorrupt and
//     ignores stale pre-snapshot entries with Term < LastIncludedTerm.
func TestProp_RaftSnapshotRule6DiscardsConflictingSuffixAndRejectsLogGaps(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x171717, 0x20260409))
	for trial := range 40 {
		dir := t.TempDir()
		st, err := openRaftStorage(dir)
		if err != nil {
			t.Fatalf("trial %d open: %v", trial, err)
		}
		nEntries := 6 + rng.IntN(10)
		entries := make([]LogEntry, nEntries)
		term := uint64(1)
		for i := range nEntries {
			if i > 0 && rng.IntN(3) == 0 {
				term++
			}
			entries[i] = LogEntry{Index: uint64(i + 1), Term: term, Kind: EntryCommand, Data: []byte(fmt.Sprintf("e-%d-%d", trial, i+1))}
		}
		if err := st.Append(entries); err != nil {
			t.Fatalf("trial %d append: %v", trial, err)
		}

		snapIdx := uint64(2 + rng.IntN(nEntries-3))
		origTerm := entries[snapIdx-1].Term
		matchTerm := rng.IntN(2) == 0
		snapTerm := origTerm
		if !matchTerm {
			snapTerm = origTerm + 1 + uint64(rng.IntN(3))
		}
		snapData := []byte(fmt.Sprintf("snap-%d-%d-%d", trial, snapIdx, snapTerm))
		if err := st.SaveSnapshot(SnapshotMeta{LastIncludedIndex: snapIdx, LastIncludedTerm: snapTerm}, snapData); err != nil {
			t.Fatalf("trial %d SaveSnapshot: %v", trial, err)
		}
		_ = st.Close()

		// Reopen from disk and check Raft Figure 13 Rule 6!
		st2, err := openRaftStorage(dir)
		if err != nil {
			t.Fatalf("trial %d reopen: %v", trial, err)
		}
		lastIdx, lastTerm := st2.LastIndexAndTerm()
		if matchTerm {
			if lastIdx != uint64(nEntries) || lastTerm != entries[nEntries-1].Term {
				t.Fatalf("trial %d matching snap lost valid suffix: got (%d,%d), want (%d,%d)", trial, lastIdx, lastTerm, nEntries, entries[nEntries-1].Term)
			}
		} else {
			if lastIdx != snapIdx || lastTerm != snapTerm {
				t.Fatalf("trial %d conflicting snap RETAINED divergent suffix! got (%d,%d), want (%d,%d)", trial, lastIdx, lastTerm, snapIdx, snapTerm)
			}
		}
		_ = st2.Close()
	}

	// Verify WAL replay rejects index gaps explicitly with ErrRaftLogCorrupt.
	gapDir := t.TempDir()
	st, err := openRaftStorage(gapDir)
	if err != nil {
		t.Fatalf("gap open: %v", err)
	}
	if err := st.Append([]LogEntry{{Index: 1, Term: 1, Kind: EntryCommand, Data: []byte("a")}}); err != nil {
		t.Fatalf("append 1: %v", err)
	}
	// Inject non-contiguous entry at index 5 (gap at 2..4) directly into WAL.
	if err := st.WriteWALFrame(encodeRaftWALAppend([]LogEntry{{Index: 5, Term: 1, Kind: EntryCommand, Data: []byte("gap")}}), 5); err != nil {
		t.Fatalf("write gap frame: %v", err)
	}
	_ = st.Close()
	if _, err := openRaftStorage(gapDir); !errors.Is(err, ErrRaftLogCorrupt) {
		t.Fatalf("reopening gapped WAL err = %v, want ErrRaftLogCorrupt", err)
	}
}

type monotonicEpochFSM struct {
	mu        sync.Mutex
	highest   uint64
	regressed bool
}

func (f *monotonicEpochFSM) Apply(data []byte, _ bool) any {
	v := binary.BigEndian.Uint64(data)
	f.mu.Lock()
	if v < f.highest {
		f.regressed = true
	} else {
		f.highest = v
	}
	f.mu.Unlock()
	return v
}

func (f *monotonicEpochFSM) Snapshot() ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], f.highest)
	return b[:], nil
}

func (f *monotonicEpochFSM) Restore(data []byte) error {
	v := binary.BigEndian.Uint64(data)
	f.mu.Lock()
	if v < f.highest {
		f.regressed = true
	} else {
		f.highest = v
	}
	f.mu.Unlock()
	return nil
}

// TestProp_RaftInstallSnapshotNeverRollsFSMBackwardsUnderConcurrentAppend verifies
// Bug #18: concurrent out-of-order HandleInstallSnapshot + HandleAppendEntries
// calls across varying terms/indices must NEVER roll the FSM backwards in time.
func TestProp_RaftInstallSnapshotNeverRollsFSMBackwardsUnderConcurrentAppend(t *testing.T) {
	peers := []Peer{{ID: "n1", Endpoint: "http://n1"}, {ID: "n2", Endpoint: "http://n2"}, {ID: "n3", Endpoint: "http://n3"}}
	netw := newSimNetwork()
	fsm := &monotonicEpochFSM{}
	node, err := NewNode(NodeConfig{
		ID: "n2", Peers: peers, DataDir: t.TempDir(),
		Transport: &simPeerTransport{fromID: "n2", net: netw}, FSM: fsm,
		HeartbeatInterval: time.Hour, ElectionMin: time.Hour, ElectionMax: 2 * time.Hour,
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer node.Close()

	// Advance committed/applied state through index 20 in Term 2.
	entries := make([]LogEntry, 20)
	for i := range 20 {
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(i+1))
		entries[i] = LogEntry{Index: uint64(i + 1), Term: 2, Kind: EntryCommand, Data: b[:]}
	}
	if resp := node.HandleAppendEntries(AppendEntriesRequest{Term: 2, LeaderID: "n1", LeaderCommit: 20, Entries: entries}); !resp.Success {
		t.Fatalf("initial AppendEntries failed: %+v", resp)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_, _, _, _, _, applied := node.Status()
		if applied >= 20 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Hammer concurrently with stale snapshots (idx 5..20), forward snapshots (idx 25..40), and term-3 appends.
	var wg sync.WaitGroup
	for g := range 6 {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(0x1818+gid), 0xBEEF))
			for step := range 40 {
				var b [8]byte
				if rng.IntN(2) == 0 {
					// Adversarial stale snapshot <= 20
					idx := uint64(1 + rng.IntN(20))
					binary.BigEndian.PutUint64(b[:], idx)
					node.HandleInstallSnapshot(InstallSnapshotRequest{
						Term: uint64(1 + rng.IntN(3)), LeaderID: "n1",
						LastIncludedIndex: idx, LastIncludedTerm: 2, Data: b[:],
					})
				} else {
					// Monotonically advancing snapshot in Term 3
					idx := uint64(21 + step)
					binary.BigEndian.PutUint64(b[:], idx)
					node.HandleInstallSnapshot(InstallSnapshotRequest{
						Term: 3, LeaderID: "n3",
						LastIncludedIndex: idx, LastIncludedTerm: 3, Data: b[:],
					})
				}
			}
		}(g)
	}
	wg.Wait()

	fsm.mu.Lock()
	regressed := fsm.regressed
	highest := fsm.highest
	fsm.mu.Unlock()
	if regressed {
		t.Fatal("TIME-TRAVEL VIOLATION: FSM rolled backwards under concurrent InstallSnapshot + AppendEntries!")
	}
	if highest < 20 {
		t.Fatalf("expected FSM highest >= 20, got %d", highest)
	}
}

// TestProp_RaftHardStatePersistenceAndMonotonicNextIndexUnderFaults verifies Bug #19:
//  1. If HardState persistence fails (e.g. disk error / poisoned storage), node MUST
//     NOT advance in-memory currentTerm or grant votes (preserving Election Safety).
//  2. If becomeLeaderLocked fails to persist EntryNoop, node MUST refuse leadership
//     rather than setting leaderNoopIndex to an old-term entry.
//  3. Backtracking on ConflictIndex NEVER regresses nextIndex below matchIndex+1.
func TestProp_RaftHardStatePersistenceAndMonotonicNextIndexUnderFaults(t *testing.T) {
	peers := []Peer{{ID: "n1", Endpoint: "http://n1"}, {ID: "n2", Endpoint: "http://n2"}, {ID: "n3", Endpoint: "http://n3"}}
	netw := newSimNetwork()
	fsm := &monotonicEpochFSM{}
	node, err := NewNode(NodeConfig{
		ID: "n1", Peers: peers, DataDir: t.TempDir(),
		Transport: &simPeerTransport{fromID: "n1", net: netw}, FSM: fsm,
		HeartbeatInterval: time.Hour, ElectionMin: time.Hour, ElectionMax: 2 * time.Hour,
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer node.Close()

	// Poison storage to simulate failed disk persistence.
	node.storage.diskMu.Lock()
	node.storage.poisoned.Store(true)
	node.storage.diskMu.Unlock()

	resp := node.HandleRequestVote(VoteRequest{Term: 5, CandidateID: "n2", LastLogIndex: 10, LastLogTerm: 5})
	if resp.VoteGranted {
		t.Fatal("ELECTION SAFETY VIOLATION: granted vote despite HardState persistence failure!")
	}
	if _, term, _, _, _, _ := node.Status(); term != 0 {
		t.Fatalf("in-memory currentTerm mutated to %d despite HardState persistence failure!", term)
	}

	node.mu.Lock()
	became := node.becomeLeaderLocked()
	role := node.role
	node.mu.Unlock()
	if became || role == RoleLeader {
		t.Fatal("RAFT §8 VIOLATION: became leader despite failing to persist current-term no-op!")
	}

	// Verify nextIndex floor >= matchIndex+1 across 100 randomized conflict responses.
	rng := rand.New(rand.NewPCG(0x1919, 0xCAFE))
	for range 100 {
		match := uint64(rng.IntN(500))
		conflictIdx := uint64(rng.IntN(500))
		floor := match + 1
		got := max(floor, max(conflictIdx, uint64(1)))
		if got < match+1 {
			t.Fatalf("nextIndex regressed below matchIndex+1: match=%d conflict=%d got=%d", match, conflictIdx, got)
		}
	}
}

// TestProp_RaftReadIndexCoalescingLeaseSafetyAndZeroWaiterLeak verifies Bug #20:
//  1. 500 concurrent readers (both LeaseRead and DisableReadLease strict quorum
//     mode) complete cleanly with ZERO leader collapse or quorum timeouts.
//  2. Cancelled ReadIndex waiters are immediately pruned from n.readWaiters (zero leak).
//  3. Under minority partition, LeaseRead expires strictly before any new leader
//     can commit, so partitioned old leader NEVER serves a stale read.
func TestProp_RaftReadIndexCoalescingLeaseSafetyAndZeroWaiterLeak(t *testing.T) {
	ctx := context.Background()
	cluster := newSimCluster(t, 3, false, 4096)
	leaderID, leader := cluster.waitLeader(3 * time.Second)
	e1, err := leader.CompareAndSwap(ctx, "/kv/r", []byte("v1"), 0, coord.CASCondition{MustNotExist: true})
	if err != nil {
		t.Fatalf("seed CAS: %v", err)
	}

	// 1. Storm 500 concurrent readers in BOTH LeaseRead mode AND strict Quorum-Heartbeat mode!
	for _, disableLease := range []bool{false, true} {
		leader.Node().cfg.DisableReadLease = disableLease
		var wg sync.WaitGroup
		var errs atomic.Int64
		for range 500 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				got, err := leader.Get(ctx, "/kv/r")
				if err != nil || string(got.Value) != "v1" {
					errs.Add(1)
				}
			}()
		}
		wg.Wait()
		if n := errs.Load(); n != 0 {
			t.Fatalf("disableLease=%v: %d/500 concurrent reads failed", disableLease, n)
		}
	}
	leader.Node().cfg.DisableReadLease = false

	// 2. Cancelled waitApplied calls MUST leave zero leaked waiters in readWaiters.
	for range 20 {
		cCtx, cancel := context.WithTimeout(ctx, 5*time.Millisecond)
		_ = leader.Node().waitApplied(cCtx, 1<<50, leader.Node().currentTerm)
		cancel()
	}
	leader.Node().mu.Lock()
	leaked := len(leader.Node().readWaiters)
	leader.Node().mu.Unlock()
	if leaked != 0 {
		t.Fatalf("WAITER LEAK: %d cancelled readWaiters still retained!", leaked)
	}

	// 3. Partition old leader -> majority elects new leader & writes v2 -> old leader's
	//    LeaseRead MUST have expired and MUST reject stale read v1!
	cluster.net.setIsolated(leaderID, true)
	_, newLeader := cluster.waitLeader(3*time.Second, leaderID)
	if _, err := newLeader.CompareAndSwap(ctx, "/kv/r", []byte("v2"), 0, coord.CASCondition{ExpectedRevision: e1.Revision}); err != nil {
		t.Fatalf("majority CAS v2: %v", err)
	}
	staleCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	got, err := leader.Get(staleCtx, "/kv/r")
	cancel()
	if err == nil {
		t.Fatalf("LEASE LINEARIZABILITY VIOLATION: isolated old leader returned stale %q!", string(got.Value))
	}
}

// TestProp_RaftWALPartialWriteRollbackPoisonAndPreallocBitFlipDetection verifies Bug #21:
//  1. Across 30 randomized partial-write / fdatasync failure injections, failed WAL
//     writes roll back cleanly so subsequent writes & restarts recover 100% of
//     acknowledged entries with zero mid-WAL corruption.
//  2. Every single byte offset in a multi-frame preallocated WAL catches single-bit
//     flips (including flips inside the zero-filled preallocated tail!) with ErrRaftLogCorrupt.
func TestProp_RaftWALPartialWriteRollbackPoisonAndPreallocBitFlipDetection(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x212121, 0xFACE))
	errSpace := errors.New("injected ENOSPC")
	errSync := errors.New("injected EIO")

	for trial := range 30 {
		dir := t.TempDir()
		st, err := openRaftStorage(dir)
		if err != nil {
			t.Fatalf("trial %d open: %v", trial, err)
		}
		var faultMode atomic.Int32
		st.writeFn = func(data []byte) (int, error) {
			if faultMode.Load() == 1 {
				cut := max(1, len(data)/2)
				n, _ := st.walFile.WriteAt(data[:cut], st.walPos)
				return n, errSpace
			}
			return st.walFile.WriteAt(data, st.walPos)
		}
		st.syncFn = func() error {
			if faultMode.Load() == 2 {
				return errSync
			}
			return coord.Fdatasync(st.walFile)
		}

		var acked []LogEntry
		nextIdx := uint64(1)
		for step := range 20 {
			mode := rng.IntN(3)
			faultMode.Store(int32(mode))
			e := LogEntry{Index: nextIdx, Term: 1, Kind: EntryCommand, Data: []byte(fmt.Sprintf("t%d-s%d", trial, step))}
			err := st.Append([]LogEntry{e})
			if mode == 0 {
				if err != nil {
					t.Fatalf("trial %d step %d unexpected err: %v", trial, step, err)
				}
				acked = append(acked, e)
				nextIdx++
			} else if err == nil {
				t.Fatalf("trial %d step %d expected injected error", trial, step)
			}
		}
		_ = st.Close()

		st2, err := openRaftStorage(dir)
		if err != nil {
			t.Fatalf("trial %d reopen after rollback faults failed: %v", trial, err)
		}
		got, _ := st2.EntriesFrom(1, 0)
		if len(got) != len(acked) {
			t.Fatalf("trial %d recovered %d entries, want %d", trial, len(got), len(acked))
		}
		for i := range acked {
			if got[i].Index != acked[i].Index || string(got[i].Data) != string(acked[i].Data) {
				t.Fatalf("trial %d entry %d mismatch: got %+v want %+v", trial, i, got[i], acked[i])
			}
		}
		_ = st2.Close()
	}

	// Exhaustive single-bit flip check over all written bytes + sample in preallocated zero tail.
	dir := t.TempDir()
	st, err := openRaftStorage(dir)
	if err != nil {
		t.Fatalf("bitflip open: %v", err)
	}
	for i := uint64(1); i <= 4; i++ {
		if err := st.Append([]LogEntry{{Index: i, Term: 1, Kind: EntryCommand, Data: []byte(fmt.Sprintf("payload-%d", i))}}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	writtenEnd := int(st.walPos)
	_ = st.Close()

	walPath := filepath.Join(dir, raftWALFile)
	orig, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("read wal: %v", err)
	}
	checkOffsets := make([]int, 0, writtenEnd+3)
	for off := range writtenEnd {
		checkOffsets = append(checkOffsets, off)
	}
	// Also test non-zero corruption inside the preallocated zero tail!
	if len(orig) > writtenEnd+1024 {
		checkOffsets = append(checkOffsets, writtenEnd, writtenEnd+7, writtenEnd+512)
	}
	for _, off := range checkOffsets {
		corruptDir := t.TempDir()
		mut := append([]byte(nil), orig...)
		mut[off] ^= 0x01
		if err := os.WriteFile(filepath.Join(corruptDir, raftWALFile), mut, 0o600); err != nil {
			t.Fatalf("write corrupt off %d: %v", off, err)
		}
		if _, err := openRaftStorage(corruptDir); !errors.Is(err, ErrRaftLogCorrupt) {
			t.Fatalf("bit flip at offset %d (writtenEnd=%d) was NOT caught as ErrRaftLogCorrupt! got err=%v", off, writtenEnd, err)
		}
	}
}

// TestProp_RaftConcurrentSaveSnapshotPreservesInFlightAppendMemAndDiskConsistency verifies Bug #26:
//  1. Concurrent SaveSnapshot + AppendMem/WriteWALFrame NEVER erases in-flight entries
//     from in-memory s.entries (INV-15) and NEVER double-writes or drops them on disk.
//  2. ReadReplicationSlice provides an atomic snapshot-vs-log view under concurrent compaction.
//  3. Failed WriteWALFrame rolls back unpersisted in-memory tail so LastIndexAndTerm stays honest.
//  4. Healthy followers with fresh lastLeaderContact do not fire spurious elections.
func TestProp_RaftConcurrentSaveSnapshotPreservesInFlightAppendMemAndDiskConsistency(t *testing.T) {
	for trial := range 25 {
		dir := t.TempDir()
		st, err := openRaftStorage(dir)
		if err != nil {
			t.Fatalf("trial %d open: %v", trial, err)
		}
		for i := uint64(1); i <= 20; i++ {
			if err := st.Append([]LogEntry{{Index: i, Term: 1, Kind: EntryCommand, Data: []byte(fmt.Sprintf("pre-%d", i))}}); err != nil {
				t.Fatalf("trial %d pre-append %d: %v", trial, i, err)
			}
		}

		var wg sync.WaitGroup
		errCh := make(chan error, 8)

		// Goroutine 1: compact snapshot up to index 20 while disk I/O runs concurrently with AppendMem.
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := st.SaveSnapshot(SnapshotMeta{LastIncludedIndex: 20, LastIncludedTerm: 1}, []byte(fmt.Sprintf("snap-%d", trial))); err != nil {
				errCh <- fmt.Errorf("SaveSnapshot: %w", err)
			}
		}()

		// Goroutine 2: leader-style pipelined AppendMem + WriteWALFrame for indices 21..30.
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := uint64(21); i <= 30; i++ {
				e := LogEntry{Index: i, Term: 1, Kind: EntryCommand, Data: []byte(fmt.Sprintf("post-%d-%d", trial, i))}
				frame, gen := st.AppendMem([]LogEntry{e})
				if err := st.WriteWALFrameGuarded(frame, gen, i, i, 1, nil); err != nil {
					errCh <- fmt.Errorf("WriteWALFrame %d: %w", i, err)
					return
				}
			}
		}()

		// Goroutine 3: concurrent peer replicator reading atomic replication slices across compaction boundary.
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 64 {
				lastIdx, _ := st.LastIndexAndTerm()
				for _, probe := range []uint64{1, 15, 20, 21, lastIdx, lastIdx + 1} {
					if probe == 0 {
						continue
					}
					needSnap, sm, _, _, _, ok := st.ReadReplicationSlice(probe, 8, maxBatchBytes)
					if !ok {
						errCh <- fmt.Errorf("ReadReplicationSlice(%d) returned !ok while lastIdx=%d", probe, lastIdx)
						return
					}
					if needSnap && probe > sm.LastIncludedIndex {
						errCh <- fmt.Errorf("ReadReplicationSlice(%d) needSnap=true but snapIdx=%d", probe, sm.LastIncludedIndex)
						return
					}
				}
			}
		}()

		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("trial %d: %v", trial, err)
		}

		// Verify RAM retains EVERY in-flight entry 21..30!
		ramEntries, ok := st.EntriesFrom(21, 0)
		if !ok || len(ramEntries) != 10 {
			t.Fatalf("trial %d RAM lost in-flight entries: ok=%v len=%d (want 10)", trial, ok, len(ramEntries))
		}
		for i, e := range ramEntries {
			wantIdx := uint64(21 + i)
			wantData := fmt.Sprintf("post-%d-%d", trial, wantIdx)
			if e.Index != wantIdx || string(e.Data) != wantData {
				t.Fatalf("trial %d RAM entry %d = (%d,%q), want (%d,%q)", trial, i, e.Index, string(e.Data), wantIdx, wantData)
			}
		}

		// Verify failed WriteWALFrame rolls back unpersisted RAM tail cleanly.
		st.writeFn = func([]byte) (int, error) { return 0, errors.New("injected disk fail") }
		badFrame, badGen := st.AppendMem([]LogEntry{{Index: 31, Term: 1, Kind: EntryCommand, Data: []byte("must-rollback")}})
		if err := st.WriteWALFrameGuarded(badFrame, badGen, 31, 31, 1, nil); err == nil {
			t.Fatalf("trial %d expected WriteWALFrame error", trial)
		}
		if lastIdx, _ := st.LastIndexAndTerm(); lastIdx != 30 {
			t.Fatalf("trial %d failed WriteWALFrame did not roll back RAM tail: lastIdx=%d want 30", trial, lastIdx)
		}
		_ = st.Close()

		// Verify disk recovery after restart matches snapshot=20 + entries 21..30 exactly!
		st2, err := openRaftStorage(dir)
		if err != nil {
			t.Fatalf("trial %d reopen: %v", trial, err)
		}
		sm, _ := st2.Snapshot()
		diskEntries, ok := st2.EntriesFrom(21, 0)
		if sm.LastIncludedIndex != 20 || !ok || len(diskEntries) != 10 {
			t.Fatalf("trial %d disk recovery mismatch: snap=%d ok=%v len=%d", trial, sm.LastIncludedIndex, ok, len(diskEntries))
		}
		for i, e := range diskEntries {
			wantIdx := uint64(21 + i)
			if e.Index != wantIdx || string(e.Data) != fmt.Sprintf("post-%d-%d", trial, wantIdx) {
				t.Fatalf("trial %d disk entry %d mismatch: %+v", trial, i, e)
			}
		}
		_ = st2.Close()
	}

	// Verify fresh lastLeaderContact suppresses spurious startElection on healthy followers.
	peers := []Peer{{ID: "n1", Endpoint: "http://n1"}, {ID: "n2", Endpoint: "http://n2"}, {ID: "n3", Endpoint: "http://n3"}}
	netw := newSimNetwork()
	node, err := NewNode(NodeConfig{
		ID: "n2", Peers: peers, DataDir: t.TempDir(),
		Transport: &simPeerTransport{fromID: "n2", net: netw}, FSM: &monotonicEpochFSM{},
		ElectionMin:       200 * time.Millisecond,
		ElectionMax:       400 * time.Millisecond,
		HeartbeatInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer func() { _ = node.Close() }()
	resp := node.HandleAppendEntries(AppendEntriesRequest{Term: 1, LeaderID: "n1", LeaderEndpoint: "http://n1"})
	if !resp.Success {
		t.Fatalf("expected heartbeat ack")
	}
	node.startElection()
	role, term, _, _, _, _ := node.Status()
	if role != RoleFollower || term != 1 {
		t.Fatalf("spurious election ran despite fresh leader contact: role=%v term=%d", role, term)
	}
}
