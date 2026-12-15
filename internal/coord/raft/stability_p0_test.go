package raft

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
)

// TestProp_RaftRequestVoteLeaderContactGuardProtectsLeaseRead verifies P0-A1 (Raft §4.2.3 / §6.4.1):
// A follower that received a leader heartbeat within ElectionMin MUST disregard
// disruptive RequestVote RPCs without stepping down or granting its vote, preserving
// monotonic LeaseRead linearizability. Once ElectionMin elapses, elections proceed normally.
func TestProp_RaftRequestVoteLeaderContactGuardProtectsLeaseRead(t *testing.T) {
	peers := []Peer{{ID: "n1", Endpoint: "http://n1"}, {ID: "n2", Endpoint: "http://n2"}, {ID: "n3", Endpoint: "http://n3"}}
	netw := newSimNetwork()
	node, err := NewNode(NodeConfig{
		ID: "n2", Peers: peers, DataDir: t.TempDir(),
		Transport: &simPeerTransport{fromID: "n2", net: netw}, FSM: &monotonicEpochFSM{},
		HeartbeatInterval: 40 * time.Millisecond, ElectionMin: 160 * time.Millisecond, ElectionMax: 320 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer node.Close()

	// Fresh heartbeat from leader n1 in term 2.
	ae := node.HandleAppendEntries(AppendEntriesRequest{Term: 2, LeaderID: "n1", LeaderEndpoint: "http://n1"})
	if !ae.Success {
		t.Fatalf("expected heartbeat success")
	}
	// Disruptive RequestVote for term 3 within ElectionMin MUST be disregarded without bumping term!
	for range 10 {
		vr := node.HandleRequestVote(VoteRequest{Term: 3, CandidateID: "n3", LastLogIndex: 99, LastLogTerm: 3})
		if vr.VoteGranted || vr.Term != 2 {
			t.Fatalf("Raft §4.2.3 violation: follower granted/bumped term on RequestVote within ElectionMin: %+v", vr)
		}
	}
	// Once ElectionMin elapses without heartbeats, valid RequestVote MUST succeed.
	time.Sleep(180 * time.Millisecond)
	vr := node.HandleRequestVote(VoteRequest{Term: 3, CandidateID: "n3", LastLogIndex: 1, LastLogTerm: 2})
	if !vr.VoteGranted || vr.Term != 3 {
		t.Fatalf("expected vote grant after ElectionMin elapsed, got %+v", vr)
	}
}

type blockingInstallTransport struct {
	mu           sync.Mutex
	failSnapResp bool
	blockCh      chan struct{}
	snapCalls    atomic.Int32
}

func (b *blockingInstallTransport) PreVote(ctx context.Context, _ Peer, _ VoteRequest) (VoteResponse, error) {
	<-ctx.Done()
	return VoteResponse{}, ctx.Err()
}
func (b *blockingInstallTransport) RequestVote(ctx context.Context, _ Peer, _ VoteRequest) (VoteResponse, error) {
	<-ctx.Done()
	return VoteResponse{}, ctx.Err()
}
func (b *blockingInstallTransport) AppendEntries(ctx context.Context, _ Peer, _ AppendEntriesRequest) (AppendEntriesResponse, error) {
	select {
	case <-b.blockCh:
		return AppendEntriesResponse{}, context.Canceled
	case <-ctx.Done():
		return AppendEntriesResponse{}, ctx.Err()
	}
}
func (b *blockingInstallTransport) InstallSnapshot(ctx context.Context, _ Peer, req InstallSnapshotRequest) (InstallSnapshotResponse, error) {
	b.snapCalls.Add(1)
	b.mu.Lock()
	fail := b.failSnapResp
	b.mu.Unlock()
	if fail {
		return InstallSnapshotResponse{Term: req.Term, Success: false}, nil
	}
	select {
	case <-b.blockCh:
		return InstallSnapshotResponse{}, context.Canceled
	case <-ctx.Done():
		return InstallSnapshotResponse{}, ctx.Err()
	}
}

// TestProp_RaftInstallSnapshotFailureDoesNotAdvanceMatchIndexAndCloseIsInstant verifies P0-A2:
//  1. Follower failing InstallSnapshot (corrupt snapshot / disk error) returns Success=false
//     and leader NEVER advances matchIndex/nextIndex on Success=false.
//  2. Node.Close() cancels in-flight hanging peer RPCs immediately via nodeCtx (<500ms).
func TestProp_RaftInstallSnapshotFailureDoesNotAdvanceMatchIndexAndCloseIsInstant(t *testing.T) {
	peers := []Peer{{ID: "n1", Endpoint: "http://n1"}, {ID: "n2", Endpoint: "http://n2"}, {ID: "n3", Endpoint: "http://n3"}}
	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory, DisableBackgroundLoop: true, DisableS3AutoLifecycle: true})
	if err != nil {
		t.Fatalf("engine.Open: %v", err)
	}
	defer eng.Close()

	// 1. Corrupt snapshot MUST fail ValidateSnapshot before SaveSnapshot and return Success=false.
	netw := newSimNetwork()
	follower, err := NewNode(NodeConfig{
		ID: "n2", Peers: peers, DataDir: t.TempDir(),
		Transport: &simPeerTransport{fromID: "n2", net: netw}, FSM: engineFSMAdapter{eng: eng},
		HeartbeatInterval: time.Hour, ElectionMin: time.Hour, ElectionMax: 2 * time.Hour,
	})
	if err != nil {
		t.Fatalf("NewNode follower: %v", err)
	}
	defer follower.Close()
	resp := follower.HandleInstallSnapshot(InstallSnapshotRequest{
		Term: 2, LeaderID: "n1", LastIncludedIndex: 10, LastIncludedTerm: 2, Data: []byte("not-a-valid-gzip-snapshot"),
	})
	if resp.Success {
		t.Fatalf("corrupt InstallSnapshot must return Success=false, got %+v", resp)
	}
	if sm, _ := follower.storage.Snapshot(); sm.LastIncludedIndex != 0 {
		t.Fatalf("corrupt snapshot persisted to storage! snapIdx=%d", sm.LastIncludedIndex)
	}

	// 2. Leader seeing Success=false on InstallSnapshot MUST NOT advance matchIndex/nextIndex.
	tr := &blockingInstallTransport{failSnapResp: true, blockCh: make(chan struct{})}
	leader, err := NewNode(NodeConfig{
		ID: "n1", Peers: peers, DataDir: t.TempDir(), Transport: tr, FSM: &monotonicEpochFSM{},
		HeartbeatInterval: time.Hour, ElectionMin: time.Hour, ElectionMax: 2 * time.Hour,
	})
	if err != nil {
		t.Fatalf("NewNode leader: %v", err)
	}
	if err := leader.storage.SaveSnapshot(SnapshotMeta{LastIncludedIndex: 25, LastIncludedTerm: 2}, []byte{0, 0, 0, 0, 0, 0, 0, 25}); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	leader.mu.Lock()
	leader.role, leader.currentTerm = RoleLeader, 2
	leader.nextIndex["n2"], leader.matchIndex["n2"] = 1, 0
	leader.mu.Unlock()
	if cont := leader.replicateOnce(Peer{ID: "n2", Endpoint: "http://n2"}); cont {
		t.Fatalf("expected replicateOnce to stop after Success=false")
	}
	leader.mu.Lock()
	mIdx, nIdx := leader.matchIndex["n2"], leader.nextIndex["n2"]
	leader.mu.Unlock()
	if mIdx != 0 || nIdx != 1 {
		t.Fatalf("leader advanced matchIndex=%d nextIndex=%d despite InstallSnapshot Success=false!", mIdx, nIdx)
	}

	// 3. Node.Close() with hanging peer RPCs MUST complete immediately (nodeCtx cancellation).
	tr.mu.Lock()
	tr.failSnapResp = false
	tr.mu.Unlock()
	leader.wakeAllPeers()
	time.Sleep(25 * time.Millisecond)
	closeStart := time.Now()
	if err := leader.Close(); err != nil {
		t.Fatalf("leader.Close: %v", err)
	}
	if elapsed := time.Since(closeStart); elapsed > 500*time.Millisecond {
		t.Fatalf("Node.Close() hung for %s waiting for in-flight RPCs!", elapsed)
	}
}

type memBackupStore struct {
	mu   sync.Mutex
	data map[string][]byte
	puts atomic.Int32
}

func (m *memBackupStore) Put(_ context.Context, key string, data []byte) error {
	m.puts.Add(1)
	m.mu.Lock()
	if m.data == nil {
		m.data = map[string][]byte{}
	}
	m.data[key] = append([]byte(nil), data...)
	m.mu.Unlock()
	return nil
}
func (m *memBackupStore) Get(_ context.Context, key string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.data[key]
	if !ok {
		return nil, coord.ErrNotFound
	}
	return append([]byte(nil), v...), nil
}
func (m *memBackupStore) List(_ context.Context, _ string) ([]engine.BlobBackupInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]engine.BlobBackupInfo, 0, len(m.data))
	for k, v := range m.data {
		out = append(out, engine.BlobBackupInfo{Key: k, Size: int64(len(v))})
	}
	return out, nil
}

// TestProp_RaftDeterministicSnapshotAcrossClockSkewAndNoFollowerS3Clobber verifies P0-A3:
//  1. SnapshotRaw + RestoreSnapshot preserve TTL entries deterministically regardless of local clock skew.
//  2. Raft OpenStore with BackupStore does NOT auto-restore S3 snapshots underneath Raft appliedIndex=0,
//     and closing a Raft follower NEVER uploads stale snapshots to S3.
func TestProp_RaftDeterministicSnapshotAcrossClockSkewAndNoFollowerS3Clobber(t *testing.T) {
	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	skewedAhead := baseTime.Add(10 * time.Minute) // follower clock 10 minutes ahead

	leaderEng, err := engine.Open(engine.Config{
		Storage: engine.StorageMemory, DisableBackgroundLoop: true, DisableS3AutoLifecycle: true,
		Clock: func() time.Time { return baseTime },
	})
	if err != nil {
		t.Fatalf("leader engine: %v", err)
	}
	defer leaderEng.Close()
	// Apply a key with 1-minute TTL at baseTime -> expires at 12:01:00.
	res := leaderEng.ApplyFSMCommand(engine.FSMCommand{
		Op: engine.FSMOpCAS, ProposedAt: baseTime, Key: "/kv/ttl", Value: []byte("v1"), TTL: time.Minute,
	}, false)
	if res.Err != nil {
		t.Fatalf("ApplyFSMCommand: %v", res.Err)
	}
	// Even if local clock on snapshot taker is skewed 10m ahead, SnapshotRaw MUST keep the key!
	rawSnap, _, err := leaderEng.SnapshotRaw(context.Background())
	if err != nil {
		t.Fatalf("SnapshotRaw: %v", err)
	}

	followerEng, err := engine.Open(engine.Config{
		Storage: engine.StorageMemory, DisableBackgroundLoop: true, DisableS3AutoLifecycle: true,
		Clock: func() time.Time { return skewedAhead },
	})
	if err != nil {
		t.Fatalf("follower engine: %v", err)
	}
	defer followerEng.Close()
	if err := followerEng.RestoreSnapshot(rawSnap); err != nil {
		t.Fatalf("RestoreSnapshot: %v", err)
	}
	// Deterministic CAS at ProposedAt = baseTime+10s MUST see /kv/ttl as existing (ErrKeyExists)
	// on BOTH leader and skewed follower!
	casCmd := engine.FSMCommand{
		Op: engine.FSMOpCAS, ProposedAt: baseTime.Add(10 * time.Second), Key: "/kv/ttl",
		Value: []byte("v2"), Cond: coord.CASCondition{MustNotExist: true},
	}
	rLeader := leaderEng.ApplyFSMCommand(casCmd, false)
	rFollower := followerEng.ApplyFSMCommand(casCmd, false)
	if !errors.Is(rLeader.Err, coord.ErrKeyExists) || !errors.Is(rFollower.Err, coord.ErrKeyExists) {
		t.Fatalf("clock-skewed Raft FSM divergence! leader=%v follower=%v (want ErrKeyExists on both)", rLeader.Err, rFollower.Err)
	}

	// Verify Raft follower with BackupStore does NOT auto-restore S3 on open and does NOT upload on Close.
	backup := &memBackupStore{}
	preSnap, err := engine.BuildSnapshotBytes(99, []coord.Entry{{Key: "/kv/pre-s3", Value: []byte("poison"), Revision: 99}}, nil, nil, baseTime)
	if err != nil {
		t.Fatalf("BuildSnapshotBytes: %v", err)
	}
	_ = backup.Put(context.Background(), engine.S3SnapshotPrefix("p")+"00000000000000000099-20260601T120000Z.snap.gz", preSnap)
	putsBefore := backup.puts.Load()

	peers := []Peer{{ID: "n1", Endpoint: "http://n1"}, {ID: "n2", Endpoint: "http://n2"}, {ID: "n3", Endpoint: "http://n3"}}
	netw := newSimNetwork()
	store, err := OpenStore(StoreConfig{
		NodeID: "n2", Peers: peers, DataDir: t.TempDir(),
		Transport:   &simPeerTransport{fromID: "n2", net: netw},
		BackupStore: backup, BackupPrefix: "p",
		HeartbeatInterval: time.Hour, ElectionMin: time.Hour, ElectionMax: 2 * time.Hour,
	})
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	st, err := store.Engine().Stats(context.Background())
	if err != nil || st.Revision != 0 {
		t.Fatalf("Raft OpenStore improperly restored S3 snapshot underneath appliedIndex=0: stats=%+v err=%v", st, err)
	}
	// Apply a local entry to follower engine, then Close() -> follower MUST NOT upload to S3!
	store.Engine().ApplyFSMCommand(engine.FSMCommand{Op: engine.FSMOpCAS, ProposedAt: baseTime, Key: "/kv/f", Value: []byte("x")}, false)
	if err := store.Close(); err != nil {
		t.Fatalf("store.Close: %v", err)
	}
	if backup.puts.Load() != putsBefore {
		t.Fatalf("shutting-down Raft follower uploaded stale S3 snapshot! puts=%d want %d", backup.puts.Load(), putsBefore)
	}
}

// TestProp_WireCountAndGzipBombGuardsPreventOOMPanics verifies P0-A5 & P1-A6:
// Untrusted uint32 counts in Raft RPC/WAL decode and Engine snapshots, plus invalid
// or duplicate ParsePeers endpoints, fail cleanly without OOM panics.
func TestProp_WireCountAndGzipBombGuardsPreventOOMPanics(t *testing.T) {
	// 1. Malformed AppendEntriesRequest claiming 0xFFFFFFFF entries in a tiny buffer.
	w := coord.BinWriter{}
	w.U64(1)
	w.Str("n1")
	w.Str("http://n1")
	w.U64(0)
	w.U64(0)
	w.U64(0)
	w.U32(0xFFFFFFFF)
	if _, err := decodeAppendReq(w.B); err == nil {
		t.Fatalf("expected error on 0xFFFFFFFF entry count in decodeAppendReq")
	}

	// 2. Malformed gzipped Engine snapshot claiming 0xFFFFFFFF entries.
	var raw bytes.Buffer
	raw.WriteString("GCS2")
	raw.WriteByte(2)
	var u64 [8]byte
	binary.BigEndian.PutUint64(u64[:], 1)
	raw.Write(u64[:]) // revision
	raw.Write(u64[:]) // createdAt
	var u32 [4]byte
	binary.BigEndian.PutUint32(u32[:], 0xFFFFFFFF)
	raw.Write(u32[:]) // nEntries = 4B
	var gzBuf bytes.Buffer
	gz := gzip.NewWriter(&gzBuf)
	_, _ = gz.Write(raw.Bytes())
	_ = gz.Close()
	if _, err := engine.DecodeSnapshot(gzBuf.Bytes()); err == nil {
		t.Fatalf("expected error on 0xFFFFFFFF nEntries in DecodeSnapshot")
	}

	// 3. ParsePeers rejects missing scheme and duplicate endpoints.
	if _, err := ParsePeers("n1=10.0.0.1:9090,n2=http://10.0.0.2:9090"); err == nil {
		t.Fatalf("expected ParsePeers to reject missing scheme")
	}
	if _, err := ParsePeers("n1=http://10.0.0.1:9090,n2=http://10.0.0.1:9090/"); err == nil {
		t.Fatalf("expected ParsePeers to reject duplicate endpoints")
	}
}

// TestProp_EngineWatcherCloseZeroGoroutineLeak verifies P1-A6:
// Closing/evicting watchers created with long-lived contexts exits their cleanup
// goroutines promptly with zero goroutine leak.
func TestProp_EngineWatcherCloseZeroGoroutineLeak(t *testing.T) {
	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatalf("engine.Open: %v", err)
	}
	defer eng.Close()
	cluster := newSimCluster(t, 1, false, 0)
	_, leader := cluster.waitLeader(5 * time.Second)

	runtime.GC()
	before := runtime.NumGoroutine()
	const count = 40
	for range count {
		if _, err := eng.Watch(context.Background(), "/kv/", 0); err != nil {
			t.Fatalf("Watch: %v", err)
		}
		if _, err := leader.Watch(context.Background(), "/kv/", 0); err != nil {
			t.Fatalf("Raft Watch: %v", err)
		}
	}
	eng.CloseAllWatchers()
	leader.Engine().CloseAllWatchers()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= before+5 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("goroutine leak after CloseAllWatchers: before=%d after=%d (launched %d watchers)", before, runtime.NumGoroutine(), 2*count)
}
