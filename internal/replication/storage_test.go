package replication

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/observability"
	bolt "go.etcd.io/bbolt"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/quorum"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

type upgradeStatusRaft struct {
	raft.Node
	commit *atomic.Uint64
}

type transportStepRaft struct {
	raft.Node
	last raftpb.Message
}

func (r *transportStepRaft) Step(_ context.Context, m raftpb.Message) error {
	r.last = m
	return nil
}

func TestLargeRaftMessageAdmissionPreservesHeartbeats(t *testing.T) {
	receiver := &transportStepRaft{}
	node := &Node{
		cfg: Config{ID: 2, ClusterID: "test", Token: "test-token", MaxSnapshotBytes: 16 << 20},
		ctx: t.Context(), raft: receiver, peers: map[uint64]string{1: "http://one"},
		receiveLargeMessage: make(chan struct{}, 1),
	}
	node.receiveLargeMessage <- struct{}{}
	handler := node.Handler()
	request := func(body []byte, claimedSize int64) int {
		r := httptest.NewRequest(http.MethodPost, "/raft/message", bytes.NewReader(body))
		r.ContentLength = claimedSize
		r.Header.Set("Authorization", "Bearer "+node.cfg.Token)
		r.Header.Set("X-Raft-Cluster", node.cfg.ClusterID)
		r.Header.Set(protocolHeader, fmt.Sprint(ProtocolVersion))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w.Code
	}
	if status := request(nil, 4<<20); status != http.StatusServiceUnavailable {
		t.Fatalf("concurrent large receive status = %d", status)
	}
	if status := request(nil, 1<<30); status != http.StatusRequestEntityTooLarge {
		t.Fatalf("outside receive limit status = %d", status)
	}
	heartbeat := raftpb.Message{Type: raftpb.MsgHeartbeat, From: 1, To: 2}
	data, err := heartbeat.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if status := request(data, int64(len(data))); status != http.StatusNoContent || receiver.last.Type != raftpb.MsgHeartbeat {
		t.Fatalf("heartbeat while a large receive is active: HTTP %d, message %s", status, receiver.last.Type)
	}
}

func (r upgradeStatusRaft) Status() raft.Status {
	return raft.Status{
		BasicStatus: raft.BasicStatus{HardState: raftpb.HardState{Commit: r.commit.Load()}, SoftState: raft.SoftState{Lead: 2}},
		Config:      tracker.Config{Voters: quorum.JointConfig{quorum.MajorityConfig{1: {}, 2: {}, 3: {}}}},
	}
}

func TestUpgradeStatusPinsCommitBeforeSamplingFollowers(t *testing.T) {
	for _, lagging := range []bool{false, true} {
		t.Run(fmt.Sprint("lagging=", lagging), func(t *testing.T) {
			var commit atomic.Uint64
			commit.Store(100)
			node := &Node{cfg: Config{ID: 3, ClusterID: "upgrade"}, ctx: context.Background(), raft: upgradeStatusRaft{commit: &commit}, peers: map[uint64]string{}, client: newTransportClient()}
			node.leader.Store(2)
			node.applied.Store(100)
			for _, id := range []uint64{1, 2} {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					position := commit.Load()
					applied := position
					if id == 1 && lagging {
						applied--
					}
					w.Header().Set(protocolHeader, "1")
					json.NewEncoder(w).Encode(PeerStatus{ID: id, ClusterID: "upgrade", LeaderID: 2, Commit: position, Applied: applied, Protocol: 1, Ready: id == 2})
					if id == 1 {
						// A write commits after this follower's response is sampled.
						node.applied.Store(commit.Add(1))
					}
				}))
				t.Cleanup(server.Close)
				node.peers[id] = server.URL
			}
			defer node.client.CloseIdleConnections()
			report := node.UpgradeStatus(context.Background())
			if report.Safe != !lagging || report.CatchingUp != lagging {
				t.Fatalf("upgrade preflight under continuing writes: %+v", report)
			}
		})
	}
}

func TestQuorumReadsContinueWhileAppendTransportIsBlocked(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var endpoints [3]atomic.Pointer[Node]
	var nodes [3]*Node
	var machines [3]membershipMachine
	var blocked atomic.Bool
	var readHeartbeats atomic.Int64
	var entered [3]chan struct{}
	var once [3]sync.Once
	release := make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	peers := map[uint64]string{}
	for i := range endpoints {
		i := i
		entered[i] = make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/raft/message" {
				data, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					return
				}
				r.Body = io.NopCloser(bytes.NewReader(data))
				var message raftpb.Message
				if message.Unmarshal(data) == nil {
					if message.Type == raftpb.MsgHeartbeat && len(message.Context) > 0 {
						readHeartbeats.Add(1)
					}
					if message.Type == raftpb.MsgApp && len(message.Entries) > 0 && blocked.Load() {
						once[i].Do(func() { close(entered[i]) })
						select {
						case <-release:
						case <-r.Context().Done():
							return
						}
					}
				}
			}
			if node := endpoints[i].Load(); node != nil {
				node.Handler().ServeHTTP(w, r)
			} else {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		}))
		t.Cleanup(server.Close)
		peers[uint64(i+1)] = server.URL
	}
	t.Cleanup(func() {
		resume()
		for i, node := range nodes {
			endpoints[i].Store(nil)
			if node != nil {
				node.Close()
			}
		}
	})
	for i := range nodes {
		var err error
		nodes[i], err = Open(ctx, Config{ID: uint64(i + 1), ClusterID: "transport-isolation", Dir: t.TempDir(), Peers: peers, Bootstrap: true, ElectionTicks: 10, Token: strings.Repeat("t", 32), Tick: 50 * time.Millisecond, SnapshotEntries: 1000}, &machines[i])
		if err != nil {
			t.Fatal(err)
		}
		endpoints[i].Store(nodes[i])
	}
	var leader *Node
	for leader == nil {
		for _, node := range nodes {
			read, stop := context.WithTimeout(ctx, 100*time.Millisecond)
			err := node.ReadBarrier(read)
			stop()
			if err == nil {
				leader = node
				break
			}
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
	}
	term := leader.raft.Status().Term
	blocked.Store(true)
	proposed := make(chan error, 1)
	go func() { _, err := leader.Propose(ctx, []byte("slow append")); proposed <- err }()
	for i, node := range nodes {
		if node == leader {
			continue
		}
		select {
		case <-entered[i]:
		case <-ctx.Done():
			t.Fatal("append did not block")
		}
	}
	const burst = 256
	beforeBurst := readHeartbeats.Load()
	start := make(chan struct{})
	replies := make(chan error, burst)
	for range burst {
		go func() {
			<-start
			read, stop := context.WithTimeout(ctx, 3*time.Second)
			defer stop()
			replies <- leader.ReadBarrier(read)
		}()
	}
	close(start)
	for range burst {
		if err := <-replies; err != nil {
			t.Fatalf("concurrent quorum read while append transport is blocked: %v", err)
		}
	}
	if sent := readHeartbeats.Load() - beforeBurst; sent >= burst {
		t.Fatalf("quorum read burst sent %d heartbeats for %d reads", sent, burst)
	} else {
		t.Logf("quorum read burst sent %d heartbeats for %d reads", sent, burst)
	}
	// Hold both replication requests beyond the randomized election timeout.
	// The previously committed state must remain readable through ReadIndex.
	until := time.Now().Add(2 * time.Second)
	for time.Now().Before(until) {
		read, stop := context.WithTimeout(ctx, 500*time.Millisecond)
		err := leader.ReadBarrier(read)
		stop()
		if err != nil {
			t.Fatalf("read blocked behind append transport: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if leader.raft.Status().Term != term {
		t.Fatal("slow append caused an election despite healthy heartbeat transport")
	}
	resume()
	select {
	case err := <-proposed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("write did not finish after transport resumed")
	}
	// A stalled durable log blocks Raft's status channel as well as proposals.
	// Diagnostic HTTP traffic must still be served without bypassing ReadIndex.
	leader.disk.writeMu.Lock()
	unlock := sync.OnceFunc(leader.disk.writeMu.Unlock)
	defer unlock()
	data, err := json.Marshal(proposal{ID: "disk-stall", Data: []byte("blocked")})
	if err != nil {
		t.Fatal(err)
	}
	go leader.raft.Propose(ctx, data)
	// Wait until readyLoop is blocked inside disk.save() on writeMu (ReadBarrier
	// cannot advance while persistence is stalled, even though MVCC storage reads
	// and diagnostics remain non-blocking).
	deadline := time.Now().Add(2 * time.Second)
	for {
		probe, cancelProbe := context.WithTimeout(ctx, 50*time.Millisecond)
		probeErr := leader.ReadBarrier(probe)
		cancelProbe()
		if probeErr != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("durable storage did not block the Raft persistence loop")
		}
		time.Sleep(time.Millisecond)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leader.WriteMetrics(w)
	}))
	defer server.Close()
	client := &http.Client{Timeout: time.Second}
	response, err := client.Get(server.URL)
	if err != nil {
		unlock()
		t.Fatal("diagnostics blocked behind persistence: ", err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatal("diagnostics did not remain available")
	}
	read, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	err = leader.ReadBarrier(read)
	stop()
	if err == nil {
		t.Fatal("blocked persistence unexpectedly bypassed the strong-read barrier")
	}
	unlock()
}

func TestSnapshotCleanupFailurePreservesQuorumAndRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	var endpoints [3]atomic.Pointer[Node]
	var nodes [3]*Node
	var machines [3]membershipMachine
	var configs [3]Config
	peers := map[uint64]string{}
	for i := range endpoints {
		i := i
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if node := endpoints[i].Load(); node != nil {
				node.Handler().ServeHTTP(w, r)
			} else {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		}))
		t.Cleanup(server.Close)
		peers[uint64(i+1)] = server.URL
	}
	t.Cleanup(func() {
		for i, node := range nodes {
			endpoints[i].Store(nil)
			if node != nil {
				node.Close()
			}
		}
	})
	for i := range nodes {
		configs[i] = Config{ID: uint64(i + 1), ClusterID: "cleanup", Dir: t.TempDir(), Peers: peers, Bootstrap: true, ElectionTicks: 10, Tick: 50 * time.Millisecond, Token: strings.Repeat("t", 32), SnapshotEntries: 5}
		var err error
		nodes[i], err = Open(ctx, configs[i], &machines[i])
		if err != nil {
			t.Fatal(err)
		}
		endpoints[i].Store(nodes[i])
	}
	leader := func() *Node {
		for ctx.Err() == nil {
			for _, node := range nodes {
				read, stop := context.WithTimeout(ctx, 100*time.Millisecond)
				err := node.ReadBarrier(read)
				stop()
				if err == nil {
					return node
				}
			}
		}
		t.Fatal("no quorum leader: ", ctx.Err())
		return nil
	}
	firstLeader := leader()
	// A nonempty orphan directory makes Remove fail, including when run as root.
	for _, cfg := range configs {
		orphan := filepath.Join(cfg.Dir, "snapshots", "00000000000000000000-orphan.snap")
		if err := os.MkdirAll(orphan, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(orphan, "unremovable"), []byte("orphan"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 15; i++ {
		write, stop := context.WithTimeout(ctx, time.Second)
		_, err := firstLeader.Propose(write, []byte("cleanup remains nonfatal"))
		stop()
		if err != nil {
			t.Fatal("snapshot cleanup interrupted writes: ", err)
		}
	}
	for _, node := range nodes {
		for node.Status()["snapshot_cleanup_error"] == nil {
			if ctx.Err() != nil {
				t.Fatal("cleanup failure was not diagnosed")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	if err := firstLeader.ReadBarrier(ctx); err != nil {
		t.Fatal("cleanup interrupted strong reads: ", err)
	}
	// Existing durable data must reopen even if the orphan cannot be deleted.
	for i, node := range nodes {
		endpoints[i].Store(nil)
		if err := node.Close(); err != nil {
			t.Fatal(err)
		}
		nodes[i] = nil
	}
	for i := range nodes {
		configs[i].Bootstrap = false
		orphan := filepath.Join(configs[i].Dir, "snapshots", ".snapshot-crash-orphan")
		if err := os.Mkdir(orphan, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(orphan, "unremovable"), []byte("orphan"), 0600); err != nil {
			t.Fatal(err)
		}
		var err error
		nodes[i], err = Open(ctx, configs[i], &machines[i])
		if err != nil {
			t.Fatal("cleanup prevented restart: ", err)
		}
		endpoints[i].Store(nodes[i])
		if err := os.RemoveAll(filepath.Join(configs[i].Dir, "snapshots", "00000000000000000000-orphan.snap")); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(orphan, "unremovable")); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := leader().Propose(ctx, []byte("after restart")); err != nil {
		t.Fatal(err)
	}
	for i, node := range nodes {
		for node.Status()["snapshot_cleanup_error"] != nil {
			if ctx.Err() != nil {
				t.Fatal("cleanup retry did not clear diagnostic")
			}
			time.Sleep(10 * time.Millisecond)
		}
		if _, err := os.Stat(filepath.Join(configs[i].Dir, "snapshots", ".snapshot-crash-orphan")); !os.IsNotExist(err) {
			t.Fatal("startup orphan was not reclaimed: ", err)
		}
	}
}

func TestSnapshotCleanupPreservesRestoreFilesAndReusedOrphanNames(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	node := &Node{ctx: ctx, cfg: Config{Dir: t.TempDir()}, snapshotCleanupWake: make(chan struct{}, 1)}
	t.Cleanup(func() { cancel(); node.workers.Wait() })
	dir := filepath.Join(node.cfg.Dir, "snapshots")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	older := filepath.Join(dir, "00000000000000000005-old.snap")
	obsolete := filepath.Join(dir, "00000000000000000002-old.snap")
	latestFile := snapshotFile{SHA256: strings.Repeat("a", 64), Bytes: 32}
	latest := snapshotPath(node.cfg.Dir, 10, latestFile)
	for _, name := range []string{obsolete, older, latest} {
		if err := os.WriteFile(name, []byte("snapshot"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	orphan, err := os.Lstat(latest)
	if err != nil {
		t.Fatal(err)
	}
	replacement := filepath.Join(dir, ".new-snapshot")
	if err := os.WriteFile(replacement, []byte("new snapshot"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(replacement, latest); err != nil {
		t.Fatal(err)
	}
	node.workers.Add(1)
	go node.snapshotCleanupLoop([]os.FileInfo{orphan})
	node.applied.Store(4)
	node.scheduleSnapshotCleanup(10)
	deadline := time.Now().Add(time.Second)
	for {
		if _, err := os.Stat(obsolete); os.IsNotExist(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("cleanup did not reclaim the already applied file")
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := os.Stat(older); err != nil {
		t.Fatal("unapplied restore file was removed: ", err)
	}
	node.applied.Store(10)
	node.scheduleSnapshotCleanup(10)
	deadline = time.Now().Add(time.Second)
	for {
		_, err := os.Stat(older)
		if os.IsNotExist(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("applied old snapshot was not reclaimed: ", err)
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := os.Stat(latest); err != nil {
		t.Fatal("latest snapshot was removed: ", err)
	}
}

func TestUnsupportedReplicationProtocolDoesNotApply(t *testing.T) {
	data, err := json.Marshal(proposal{ID: "future", Data: []byte("mutate"), Protocol: MaxProtocolVersion + 1})
	if err != nil {
		t.Fatal(err)
	}
	machine := &membershipMachine{}
	node := &Node{machine: machine}
	if err := node.applyEntries([]raftpb.Entry{{Index: 1, Type: raftpb.EntryNormal, Data: data}}); err == nil {
		t.Fatal("future command protocol was applied")
	}
	if machine.applied.Load() != 0 {
		t.Fatal("unsupported command advanced the application checkpoint")
	}
	for _, protocol := range []int{0, ProtocolVersion, MaxProtocolVersion + 1} {
		data, err := json.Marshal(snapshotEnvelope{Version: 1, Protocol: protocol, State: []byte("state"), Peers: map[uint64]string{1: "http://node1:8081"}})
		if err != nil {
			t.Fatal(err)
		}
		_, err = decodeSnapshot(data)
		if (err != nil) != (protocol > MaxProtocolVersion) {
			t.Fatalf("snapshot protocol %d: %v", protocol, err)
		}
	}
}

func TestApplicationBacklogAllowsAppliedIndexToAdvanceBetweenObservations(t *testing.T) {
	node := &Node{ctx: context.Background(), cfg: Config{ID: 1}}
	node.leader.Store(1)
	node.committed.Store(2000)
	node.raft = upgradeStatusRaft{commit: &node.committed}
	for _, applied := range []uint64{975, 976, 2001} {
		node.applied.Store(applied)
		err := node.available(true)
		if (err != nil) != (applied == 975) {
			t.Fatalf("durable commit 2000 / applied %d: %v", applied, err)
		}
	}
}

func TestDurableLogTruncationCompactionAndReopen(t *testing.T) {
	dir := t.TempDir()
	s, existing, err := openStorage(dir, 1, "test")
	if err != nil || existing {
		t.Fatalf("open fresh: %v, %v", existing, err)
	}
	entries := []raftpb.Entry{}
	for i := uint64(1); i <= 5; i++ {
		entries = append(entries, raftpb.Entry{Index: i, Term: 1, Data: []byte("old")})
	}
	if err := s.save(raft.Ready{Entries: entries, HardState: raftpb.HardState{Term: 1, Commit: 2}}, nil); err != nil {
		t.Fatal(err)
	}
	// A new leader replaces an uncommitted suffix; it must disappear on disk.
	if err := s.save(raft.Ready{Entries: []raftpb.Entry{{Index: 3, Term: 2, Data: []byte("new")}, {Index: 4, Term: 2, Data: []byte("tail")}}, HardState: raftpb.HardState{Term: 2, Commit: 4}}, nil); err != nil {
		t.Fatal(err)
	}
	conf := raftpb.ConfState{Voters: []uint64{1, 2, 3}}
	if err := s.saveConf(conf, 2); err != nil {
		t.Fatal(err)
	}
	s.conf, s.confIndex = conf, 2
	snapshot, err := s.CreateSnapshot(2, &conf, []byte("state"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.saveSnapshot(snapshot, 2); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, existing, err = openStorage(dir, 1, "test")
	if err != nil || !existing {
		t.Fatalf("reopen: %v, %v", existing, err)
	}
	defer s.Close()
	first, _ := s.FirstIndex()
	last, _ := s.LastIndex()
	if first != 3 || last != 4 {
		t.Fatalf("persisted range: %d..%d", first, last)
	}
	if _, err := s.Term(1); !errors.Is(err, raft.ErrCompacted) {
		t.Fatalf("compacted term: %v", err)
	}
	if term, err := s.Term(2); err != nil || term != 1 {
		t.Fatalf("snapshot term: %d, %v", term, err)
	}
	if _, err := s.Term(5); !errors.Is(err, raft.ErrUnavailable) {
		t.Fatalf("truncated term: %v", err)
	}
	loaded, err := s.Entries(3, 5, 0)
	if err != nil || len(loaded) != 1 || loaded[0].Term != 2 || string(loaded[0].Data) != "new" {
		t.Fatalf("bounded log read: %v, %v", loaded, err)
	}
	loaded, err = s.Entries(3, 5, ^uint64(0))
	if err != nil || len(loaded) != 2 {
		t.Fatalf("log suffix: %v, %v", loaded, err)
	}
	hard, restoredConf, err := s.InitialState()
	if err != nil || hard.Commit != 4 || len(restoredConf.Voters) != 3 {
		t.Fatalf("consensus state: %v, %v, %v", hard, restoredConf, err)
	}
}

type retrySnapshotMachine struct {
	membershipMachine
	failCapture  atomic.Bool
	failWrite    atomic.Bool
	opened       atomic.Int64
	closed       atomic.Int64
	closeStarted chan struct{}
	closeRelease chan struct{}
}

func (m *retrySnapshotMachine) CaptureSnapshot(context.Context) (SnapshotSource, error) {
	if m.failCapture.Load() {
		return nil, fmt.Errorf("temporary snapshot disk failure")
	}
	m.opened.Add(1)
	return retrySnapshotSource{m}, nil
}

type retrySnapshotSource struct{ machine *retrySnapshotMachine }

func (s retrySnapshotSource) Close() error {
	if s.machine.closeStarted != nil {
		close(s.machine.closeStarted)
		<-s.machine.closeRelease
	}
	s.machine.closed.Add(1)
	return nil
}

func TestSnapshotBuildReleasesSourceBeforeCompletion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	disk, _, err := openStorage(t.TempDir(), 1, "build-close")
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	machine := &retrySnapshotMachine{closeStarted: make(chan struct{}), closeRelease: make(chan struct{})}
	n := &Node{cfg: Config{Dir: disk.dir, StreamSnapshots: true, MaxSnapshotBytes: 1 << 20}, disk: disk, machine: machine, ctx: ctx, cancel: cancel, peers: map[uint64]string{1: "http://one"}, metrics: observability.NewOperationMetrics()}
	releaseClose := sync.OnceFunc(func() { close(machine.closeRelease) })
	defer func() { releaseClose(); n.workers.Wait() }()
	built, err := n.startSnapshot(raftpb.ConfState{Voters: []uint64{1}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-machine.closeStarted:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-built:
		t.Fatal("snapshot completion published before its captured source was released")
	default:
	}
	releaseClose()
	select {
	case result := <-built:
		if result.err != nil || machine.closed.Load() != 1 {
			t.Fatalf("build completion: closed=%d err=%v", machine.closed.Load(), result.err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
func (s retrySnapshotSource) WriteTo(ctx context.Context, w io.WriteSeeker) error {
	if s.machine.failWrite.Load() {
		if _, err := w.Write([]byte("partial")); err != nil {
			return err
		}
		return &os.PathError{Op: "write", Path: "temporary snapshot", Err: syscall.EAGAIN}
	}
	return (testSnapshotSource{}).WriteTo(ctx, w)
}
func (m *retrySnapshotMachine) RestoreSnapshot(_ context.Context, index uint64, _ io.ReadSeeker) error {
	m.applied.Store(index)
	return nil
}

type testSnapshotSource struct{}

func (testSnapshotSource) Close() error { return nil }
func (testSnapshotSource) WriteTo(_ context.Context, writer io.WriteSeeker) error {
	_, err := writer.Write([]byte(strings.Repeat("state", 16)))
	return err
}

func TestStreamingSnapshotRetriesAndRejectsCorruptDurableFile(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var endpoints [3]atomic.Pointer[Node]
	var legacy [3]atomic.Bool
	var nodes [3]*Node
	var machines [3]retrySnapshotMachine
	var configs [3]Config
	peers := map[uint64]string{}
	for i := range endpoints {
		i := i
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if node := endpoints[i].Load(); node != nil {
				if legacy[i].Load() && r.URL.Path == "/raft/status" {
					status := node.Status()
					status["protocol_version"] = 0
					status["protocol_max"] = 0
					json.NewEncoder(w).Encode(status)
				} else {
					node.Handler().ServeHTTP(w, r)
				}
			} else {
				w.WriteHeader(503)
			}
		}))
		defer server.Close()
		peers[uint64(i+1)] = server.URL
	}
	defer func() {
		for i, node := range nodes {
			endpoints[i].Store(nil)
			if node != nil {
				node.Close()
			}
		}
	}()
	for i := range nodes {
		machines[i].failCapture.Store(true)
		configs[i] = Config{Protocol: 2, ID: uint64(i + 1), ClusterID: "retry", Dir: t.TempDir(), Peers: peers, Token: strings.Repeat("t", 32), Bootstrap: true, ElectionTicks: 10, Tick: 100 * time.Millisecond, SnapshotEntries: 1, StreamSnapshots: true, AllowLegacyProtocol: true}
		node, err := Open(ctx, configs[i], &machines[i])
		if err != nil {
			t.Fatal(err)
		}
		nodes[i] = node
		endpoints[i].Store(node)
	}
	wait := func(check func() bool) {
		t.Helper()
		for !check() {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	leader := -1
	wait(func() bool {
		for i, node := range nodes {
			if node.LeaderID() == uint64(i+1) {
				leader = i
				return node.Status()["snapshot_error"] != nil
			}
		}
		return false
	})
	node := nodes[leader]
	if _, err := node.Propose(ctx, []byte("blocked")); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("failed snapshot accepted writes: %v", err)
	}
	if err := node.ReadBarrier(ctx); err != nil {
		t.Fatalf("failed snapshot prevented reads: %v", err)
	}
	for i := range machines {
		machines[i].failCapture.Store(false)
	}
	wait(func() bool {
		snap, err := node.disk.Snapshot()
		return err == nil && snap.Metadata.Index > 0 && node.Status()["snapshot_error"] == nil
	})
	legacy[(leader+1)%3].Store(true)
	if _, err := node.peerStatus(ctx, uint64((leader+1)%3+1)); err == nil {
		t.Fatal("legacy window admitted an unversioned peer after protocol 2 configuration")
	}
	if _, err := node.Propose(ctx, []byte("premature protocol activation")); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("old voter did not prevent protocol activation: %v", err)
	}
	legacy[(leader+1)%3].Store(false)
	if _, err := node.Propose(ctx, []byte("resumed")); err != nil {
		t.Fatal(err)
	}
	endpoints[leader].Store(nil)
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	nodes[leader] = nil
	var replacement *Node
	wait(func() bool {
		for _, candidate := range nodes {
			if candidate != nil && candidate.LeaderID() == candidate.ID() {
				replacement = candidate
				return true
			}
		}
		return false
	})
	if _, err := replacement.Propose(ctx, []byte("activated protocol survives missing voter")); err != nil {
		t.Fatalf("activated protocol lost majority availability: %v", err)
	}
	cfg := configs[leader]
	cfg.Protocol = 1
	node, err := Open(ctx, cfg, &machines[leader])
	if err != nil {
		t.Fatal(err)
	}
	nodes[leader] = node
	if node.protocolVersion() != 2 {
		t.Fatal("reopen discarded durable protocol minimum")
	}
	node.Close()
	nodes[leader] = nil
	disk, _, err := openStorage(cfg.Dir, cfg.ID, "retry")
	if err != nil {
		t.Fatal(err)
	}
	snap, err := disk.Snapshot()
	disk.Close()
	if err != nil {
		t.Fatal(err)
	}
	envelope, err := decodeSnapshot(snap.Data)
	if err != nil || envelope.File == nil {
		t.Fatalf("stream snapshot: %v", err)
	}
	if err := os.WriteFile(snapshotPath(cfg.Dir, snap.Metadata.Index, *envelope.File), []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	if reopened, err := Open(ctx, cfg, &machines[leader]); err == nil {
		reopened.Close()
		t.Fatal("already applied corrupt snapshot passed startup")
	}
}

type snapshotFailureReporter struct {
	raft.Node
	reports chan uint64
}

func (r snapshotFailureReporter) ReportSnapshot(id uint64, status raft.SnapshotStatus) {
	if status == raft.SnapshotFailure {
		r.reports <- id
	}
}

func TestMissingOutgoingSnapshotReportsFailureWithoutStoppingNode(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reports := make(chan uint64, 1)
	n := &Node{cfg: Config{ID: 1, Dir: t.TempDir()}, ctx: ctx, cancel: cancel, stateChanged: make(chan struct{}), raft: snapshotFailureReporter{reports: reports}, metrics: observability.NewOperationMetrics()}
	file, err := persistSnapshotFile(n.cfg.Dir, 10, strings.NewReader(strings.Repeat("state", 16)), nil, 1024)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(snapshotEnvelope{Version: 2, Peers: map[uint64]string{1: "http://one", 2: "http://two"}, File: &file})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pruneSnapshotFilesBefore(n.cfg.Dir, 20, "", false); err != nil {
		t.Fatal(err)
	}
	n.send([]raftpb.Message{{To: 2, Type: raftpb.MsgSnap, Snapshot: &raftpb.Snapshot{Data: data, Metadata: raftpb.SnapshotMetadata{Index: 10}}}})
	select {
	case id := <-reports:
		if id != 2 {
			t.Fatalf("reported peer %d", id)
		}
	default:
		t.Fatal("missing SnapshotFailure report")
	}
	if n.failure != nil || ctx.Err() != nil {
		t.Fatalf("node stopped: failure=%v context=%v", n.failure, ctx.Err())
	}
}

type budgetSnapshotMachine struct {
	preparationError   error
	preparationFailure bool
	membershipMachine
	small atomic.Bool
}

type pausedSnapshotMachine struct {
	membershipMachine
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func TestDefaultSnapshotBudgetLeavesNoPublishedOrphan(t *testing.T) {
	dir := t.TempDir()
	n := &Node{cfg: Config{Dir: dir, MaxSnapshotBytes: 64}, ctx: context.Background(), metrics: observability.NewOperationMetrics()}
	built := make(chan snapshotBuild, 1)
	n.workers.Add(1)
	n.buildStreamSnapshot(testSnapshotSource{}, 1, raftpb.ConfState{}, snapshotEnvelope{Version: 1, Peers: map[uint64]string{1: "http://one"}}, built)
	if result := <-built; !errors.Is(result.err, ErrSnapshotTooLarge) {
		t.Fatalf("snapshot error=%v", result.err)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "snapshots"))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".snap") {
			t.Fatalf("over-budget snapshot published orphan %s", entry.Name())
		}
	}
}

type checksummedSnapshotSource struct {
	testSnapshotSource
	archive []byte
	digest  [sha256.Size]byte
}

func (s checksummedSnapshotSource) WriteTo(_ context.Context, w io.WriteSeeker) error {
	_, err := w.Write(s.archive)
	return err
}

func (s checksummedSnapshotSource) WriteToWithPayloadDigest(ctx context.Context, w io.WriteSeeker) ([sha256.Size]byte, error) {
	return s.digest, s.WriteTo(ctx, w)
}

func TestSnapshotSealReusesArchiveDigestAtProtocol13(t *testing.T) {
	payload := bytes.Repeat([]byte("compressed archive contents"), 8192)
	digest := sha256.Sum256(payload)
	archive := append(bytes.Clone(digest[:]), payload...)
	for _, protocol := range []int{12, 13} {
		t.Run(fmt.Sprint(protocol), func(t *testing.T) {
			dir := t.TempDir()
			ctx := t.Context()
			n := &Node{cfg: Config{Dir: dir, MaxSnapshotBytes: 1 << 20}, ctx: ctx, metrics: observability.NewOperationMetrics()}
			built := make(chan snapshotBuild, 1)
			n.workers.Add(1)
			n.buildStreamSnapshot(checksummedSnapshotSource{archive: archive, digest: digest}, 1, raftpb.ConfState{},
				snapshotEnvelope{Protocol: protocol, Peers: map[uint64]string{1: "http://one"}}, built)
			result := <-built
			if result.err != nil {
				t.Fatal(result.err)
			}
			envelope, err := decodeSnapshot(result.request.data)
			if err != nil {
				t.Fatal(err)
			}
			want := digest
			if protocol == 12 {
				want = sha256.Sum256(archive)
			}
			descriptor := *envelope.File
			if descriptor.Bytes != int64(len(archive)) || descriptor.SHA256 != hex.EncodeToString(want[:]) || descriptor.PayloadDigest != (protocol == 13) {
				t.Fatalf("unexpected descriptor: %+v", descriptor)
			}
			file, err := os.ReadFile(snapshotPath(dir, 1, descriptor))
			if err != nil || !bytes.Equal(file, archive) {
				t.Fatalf("published archive changed: %v", err)
			}
			receiverDir := t.TempDir()
			if _, err := persistSnapshotFile(receiverDir, 1, bytes.NewReader(file), &descriptor, 1<<20); err != nil {
				t.Fatal(err)
			}
			if err := validateSnapshotFile(receiverDir, 1, descriptor); err != nil {
				t.Fatal(err)
			}
			for _, offset := range []int{0, sha256.Size} {
				broken := bytes.Clone(file)
				broken[offset] ^= 1
				if _, err := persistSnapshotFile(receiverDir, 2, bytes.NewReader(broken), &descriptor, 1<<20); err == nil {
					t.Fatalf("received archive with changed byte %d", offset)
				}
				if err := os.WriteFile(snapshotPath(receiverDir, 1, descriptor), broken, 0600); err != nil {
					t.Fatal(err)
				}
				if err := validateSnapshotFile(receiverDir, 1, descriptor); err == nil {
					t.Fatalf("accepted corrupt persisted archive with changed byte %d", offset)
				}
			}
		})
	}
}

func (m *pausedSnapshotMachine) pause() {
	m.once.Do(func() { close(m.started) })
	<-m.release
}

func (m *pausedSnapshotMachine) Snapshot(context.Context) ([]byte, error) {
	m.pause()
	return []byte(strings.Repeat("state", 16)), nil
}

func (m *pausedSnapshotMachine) CaptureSnapshot(context.Context) (SnapshotSource, error) {
	return pausedSnapshotSource{m}, nil
}

func (m *pausedSnapshotMachine) RestoreSnapshot(ctx context.Context, index uint64, _ io.ReadSeeker) error {
	return m.Restore(ctx, index, nil)
}

type pausedSnapshotSource struct{ machine *pausedSnapshotMachine }

func (s pausedSnapshotSource) Close() error { return nil }
func (s pausedSnapshotSource) WriteTo(_ context.Context, w io.WriteSeeker) error {
	s.machine.pause()
	_, err := w.Write([]byte(strings.Repeat("state", 16)))
	return err
}

func TestDefaultSnapshotBuildDoesNotBlockApplication(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var endpoints [3]atomic.Pointer[Node]
	var nodes [3]*Node
	var machines [3]pausedSnapshotMachine
	peers := map[uint64]string{}
	for i := range machines {
		machines[i].started, machines[i].release = make(chan struct{}), make(chan struct{})
		i := i
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if n := endpoints[i].Load(); n != nil {
				n.Handler().ServeHTTP(w, r)
			} else {
				w.WriteHeader(503)
			}
		}))
		defer server.Close()
		peers[uint64(i+1)] = server.URL
	}
	defer func() {
		for i := range machines {
			close(machines[i].release)
		}
		for i, n := range nodes {
			endpoints[i].Store(nil)
			if n != nil {
				n.Close()
			}
		}
	}()
	for i := range nodes {
		n, err := Open(ctx, Config{ID: uint64(i + 1), ClusterID: "default-snapshot", Dir: t.TempDir(), Peers: peers, Token: strings.Repeat("t", 32), Bootstrap: true, Tick: 20 * time.Millisecond, ElectionTicks: 10, SnapshotEntries: 1}, &machines[i])
		if err != nil {
			t.Fatal(err)
		}
		nodes[i] = n
		endpoints[i].Store(n)
	}
	for i := range machines {
		select {
		case <-machines[i].started:
		case <-ctx.Done():
			t.Fatal("snapshot did not start")
		}
	}
	var leader *Node
	for leader == nil {
		for i, node := range nodes {
			if node.LeaderID() == uint64(i+1) {
				leader = node
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("no leader during snapshot build")
		case <-time.After(10 * time.Millisecond):
		}
	}
	writeCtx, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	if _, err := leader.Propose(writeCtx, []byte("during snapshot")); err != nil {
		t.Fatalf("default snapshot blocked committed application: %v", err)
	}
}

func (m *budgetSnapshotMachine) Snapshot(context.Context) ([]byte, error) {
	if m.small.Load() {
		return []byte("state"), nil
	}
	if m.preparationError != nil {
		return nil, m.preparationError
	}
	if m.preparationFailure {
		return nil, ErrSnapshotTemporarilyUnavailable
	}
	return []byte(strings.Repeat("state", 512)), nil
}

func (m *budgetSnapshotMachine) Apply(ctx context.Context, index uint64, data []byte) ([]byte, error) {
	if string(data) == `{"cleanup":true}` {
		m.small.Store(true)
	}
	return m.membershipMachine.Apply(ctx, index, data)
}

func TestNonStreamingSnapshotRecoversFromPreparationFailures(t *testing.T) {
	for _, scenario := range []struct {
		name         string
		preparation  bool
		err          error
		fileCapture  bool
		fileWrite    bool
		changeLeader bool
	}{
		{name: "budget"}, {name: "temporary_unavailable", preparation: true}, {name: "temporary_io", err: &os.PathError{Op: "write", Path: "temporary snapshot", Err: syscall.EAGAIN}},
		{name: "default_capture_io", fileCapture: true}, {name: "default_write_io", fileWrite: true},
		{name: "leader_change", preparation: true, changeLeader: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			var endpoints [3]atomic.Pointer[Node]
			var nodes [3]*Node
			var machines [3]budgetSnapshotMachine
			var fileMachines [3]retrySnapshotMachine
			for i := range machines {
				machines[i].preparationFailure = scenario.preparation
				machines[i].preparationError = scenario.err
				fileMachines[i].failCapture.Store(scenario.fileCapture)
				fileMachines[i].failWrite.Store(scenario.fileWrite)
			}
			peers := map[uint64]string{}
			for i := range endpoints {
				i := i
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if n := endpoints[i].Load(); n != nil {
						n.Handler().ServeHTTP(w, r)
					} else {
						w.WriteHeader(503)
					}
				}))
				defer server.Close()
				peers[uint64(i+1)] = server.URL
			}
			defer func() {
				for i, n := range nodes {
					endpoints[i].Store(nil)
					if n != nil {
						n.Close()
						if fileMachines[i].opened.Load() != fileMachines[i].closed.Load() {
							t.Errorf("snapshot source leak: opened=%d closed=%d", fileMachines[i].opened.Load(), fileMachines[i].closed.Load())
						}
						temporary, _ := filepath.Glob(filepath.Join(n.cfg.Dir, "snapshots", ".build-*"))
						if len(temporary) != 0 {
							t.Errorf("temporary snapshot files retained: %v", temporary)
						}
					}
				}
			}()
			for i := range nodes {
				var machine StateMachine = &machines[i]
				if scenario.fileCapture || scenario.fileWrite {
					machine = &fileMachines[i]
				}
				n, err := Open(ctx, Config{ID: uint64(i + 1), ClusterID: "budget", Dir: t.TempDir(), Peers: peers, Token: strings.Repeat("t", 32), Bootstrap: true, Tick: 20 * time.Millisecond, ElectionTicks: 10, SnapshotEntries: 1, MaxSnapshotBytes: 1024}, machine)
				if err != nil {
					t.Fatal(err)
				}
				nodes[i] = n
				endpoints[i].Store(n)
			}
			var leader *Node
			for leader == nil {
				for i, n := range nodes {
					if n.ctx.Err() != nil {
						n.mu.Lock()
						failure := n.failure
						n.mu.Unlock()
						t.Fatalf("snapshot preparation stopped replica: %v", failure)
					}
					if n.LeaderID() == uint64(i+1) && n.applied.Load() >= 4 && n.Status()["snapshot_error"] != nil {
						leader = n
						break
					}
				}
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(10 * time.Millisecond):
				}
			}
			if _, err := leader.Propose(ctx, []byte("blocked")); !errors.Is(err, ErrUnavailable) {
				t.Fatalf("oversize mutation: %v", err)
			}
			if err := leader.ReadBarrier(ctx); err != nil {
				t.Fatal(err)
			}
			if scenario.name == "budget" {
				cleanup := []byte(`{"cleanup":true}`)
				if _, err := leader.Propose(ctx, cleanup); !errors.Is(err, ErrUnavailable) {
					t.Fatalf("regular proposal bypassed snapshot budget: %v", err)
				}
				if response, err := leader.ProposeSnapshotCleanup(ctx, cleanup); err != nil || !bytes.Equal(response, cleanup) {
					t.Fatalf("cleanup could not commit under snapshot pressure: %s (%v)", response, err)
				}
			} else {
				for i := range machines {
					machines[i].small.Store(true)
					fileMachines[i].failCapture.Store(false)
					fileMachines[i].failWrite.Store(false)
				}
			}
			for leader.Status()["snapshot_error"] != nil {
				select {
				case <-ctx.Done():
					t.Fatal("snapshot did not recover: ", ctx.Err())
				case <-time.After(20 * time.Millisecond):
				}
			}
			if scenario.changeLeader {
				target := leader.ID()%3 + 1
				leader.raft.TransferLeadership(ctx, leader.ID(), target)
				for nodes[target-1].LeaderID() != target {
					select {
					case <-ctx.Done():
						t.Fatal("leader transfer did not finish: ", ctx.Err())
					case <-time.After(10 * time.Millisecond):
					}
				}
			}
			// Snapshot retry can outlast a leadership term. The recovered write
			// must use the current healthy leader, not the one seen before retry.
			for {
				current := false
				for _, node := range nodes {
					if node.LeaderID() == node.ID() && node.Status()["snapshot_error"] == nil {
						leader = node
						current = true
						break
					}
				}
				if current {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal("no recovered leader: ", ctx.Err())
				case <-time.After(10 * time.Millisecond):
				}
			}
			if _, err := leader.Propose(ctx, []byte("after retry")); err != nil {
				t.Fatalf("recovered mutation: %v", err)
			}
		})
	}
}
func TestRemovingPeerStopsIdleSendersAndClosesQueuedFiles(t *testing.T) {
	disk, _, err := openStorage(t.TempDir(), 1, "senders")
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n := &Node{ctx: ctx, disk: disk, peers: map[uint64]string{1: "http://one", 2: "http://two"}, senders: map[uint64]peerSender{}, controlSenders: map[uint64]peerSender{}}
	var stopped []chan struct{}
	var files []*os.File
	for _, senders := range []map[uint64]peerSender{n.senders, n.controlSenders} {
		peerCtx, stop := context.WithCancel(ctx)
		sender := peerSender{ctx: peerCtx, cancel: stop, queue: make(chan packet, 1)}
		file, err := os.CreateTemp(t.TempDir(), "queued")
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		files = append(files, file)
		senders[2] = sender
		done := make(chan struct{})
		stopped = append(stopped, done)
		n.workers.Add(1)
		go func() { <-peerCtx.Done(); n.sendLoop(2, sender); close(done) }()
		sender.queue <- packet{file: file}
	}
	data, _ := json.Marshal(memberChange{ID: 2, Action: "remove"})
	if err := n.applyPeerChange(data, 10); err != nil {
		t.Fatal(err)
	}
	for _, done := range stopped {
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("removed peer sender did not exit")
		}
	}
	for _, file := range files {
		if _, err := file.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("queued snapshot file not closed: %v", err)
		}
	}
	n.send([]raftpb.Message{{To: 2, Type: raftpb.MsgHeartbeat}})
	for _, senders := range []map[uint64]peerSender{n.senders, n.controlSenders} {
		if len(senders[2].queue) != 0 {
			t.Fatal("removed peer accepted another packet")
		}
	}
}

func TestInstalledSnapshotClearsPreviousBuildFailure(t *testing.T) {
	disk, _, err := openStorage(t.TempDir(), 1, "restore")
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	machine := &membershipMachine{}
	n := &Node{cfg: Config{SnapshotEntries: 10}, disk: disk, machine: machine, ctx: ctx, cancel: cancel, stateChanged: make(chan struct{}), application: make(chan applicationBatch), snapshotFailure: ErrSnapshotTooLarge, metrics: observability.NewOperationMetrics()}
	n.workers.Add(1)
	go n.applyLoop()
	defer func() { cancel(); n.workers.Wait() }()
	data, err := json.Marshal(snapshotEnvelope{Version: 1, State: []byte("valid"), Peers: map[uint64]string{1: "http://one"}})
	if err != nil {
		t.Fatal(err)
	}
	n.application <- applicationBatch{snapshot: raftpb.Snapshot{Data: data, Metadata: raftpb.SnapshotMetadata{Index: 10}}}
	deadline := time.Now().Add(time.Second)
	for {
		n.mu.Lock()
		failure := n.snapshotFailure
		n.mu.Unlock()
		if n.applied.Load() == 10 && failure == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("installed snapshot retained failure: applied=%d error=%v", n.applied.Load(), failure)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestInstalledSnapshotCompletesPendingProbeDuringBuild(t *testing.T) {
	dir := t.TempDir()
	disk, _, err := openStorage(dir, 1, "restore")
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	ctx, cancel := context.WithCancel(context.Background())
	machine := &pausedSnapshotMachine{started: make(chan struct{}), release: make(chan struct{})}
	n := &Node{cfg: Config{ID: 1, Dir: dir, SnapshotEntries: 1000, MaxSnapshotBytes: 1 << 20}, disk: disk, machine: machine, ctx: ctx, cancel: cancel, stateChanged: make(chan struct{}), application: make(chan applicationBatch), snapshotProbes: make(chan snapshotProbe), snapshotRequests: make(chan snapshotRequest), peers: map[uint64]string{1: "http://one", 2: "http://two", 3: "http://three"}, metrics: observability.NewOperationMetrics()}
	n.raft = snapshotHandoffRaft{node: n}
	n.leader.Store(2)
	n.applied.Store(8)
	n.workers.Add(1)
	go n.applyLoop()
	defer func() { close(machine.release); cancel(); n.workers.Wait() }()
	probe := snapshotProbe{Index: 8, Leader: 2, Term: 3, ctx: ctx, done: make(chan error, 1)}
	n.snapshotProbes <- probe
	select {
	case <-machine.started:
	case <-time.After(time.Second):
		t.Fatal("probe build did not start")
	}
	data, err := json.Marshal(snapshotEnvelope{Version: 1, State: []byte("valid"), Peers: n.peers})
	if err != nil {
		t.Fatal(err)
	}
	// The Raft run loop persists and observes an incoming snapshot before
	// handing it to application. An older captured build is still paused.
	n.snapshotIndex.Store(9)
	n.application <- applicationBatch{snapshot: raftpb.Snapshot{Data: data, Metadata: raftpb.SnapshotMetadata{Index: 9}}}
	select {
	case err := <-probe.done:
		if err != nil || n.applied.Load() != 9 {
			t.Fatalf("covered probe: applied=%d err=%v", n.applied.Load(), err)
		}
	case <-time.After(time.Second):
		t.Fatal("installed snapshot did not complete the covered probe")
	}
}

func TestSnapshotIncludesMembershipChangedDuringBuild(t *testing.T) {
	disk, _, err := openStorage(t.TempDir(), 1, "membership-snapshot")
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	if err := disk.save(raft.Ready{Entries: []raftpb.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}}}, nil); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var pause sync.Once
	n := &Node{cfg: Config{Dir: disk.dir, StreamSnapshots: true, SnapshotEntries: 100, MaxSnapshotBytes: 1 << 20,
		SnapshotPreflight: func(ctx context.Context, _ int64) error {
			pause.Do(func() {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
				}
			})
			return ctx.Err()
		}}, disk: disk, machine: &retrySnapshotMachine{}, ctx: ctx, cancel: cancel,
		stateChanged: make(chan struct{}), application: make(chan applicationBatch), snapshotRequests: make(chan snapshotRequest),
		peers: map[uint64]string{1: "http://one", 2: "http://two", 3: "http://three", 4: "http://four"}, metrics: observability.NewOperationMetrics()}
	n.workers.Add(1)
	go n.applyLoop()
	defer func() { cancel(); n.workers.Wait() }()
	conf := raftpb.ConfState{Voters: []uint64{1, 2, 3}}
	n.application <- applicationBatch{first: 1, last: 1, conf: conf, configurationChanged: true}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	conf.Learners = []uint64{4}
	n.application <- applicationBatch{first: 2, last: 2, conf: conf, configurationChanged: true}
	for n.applied.Load() != 2 {
		select {
		case <-time.After(time.Millisecond):
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(release)
	for _, index := range []uint64{1, 2} {
		select {
		case snapshot := <-n.snapshotRequests:
			if snapshot.index != index || (index == 2 && (len(snapshot.conf.Learners) != 1 || snapshot.conf.Learners[0] != 4)) {
				t.Fatalf("membership snapshot: index=%d conf=%+v", snapshot.index, snapshot.conf)
			}
			snapshot.done <- nil
		case <-ctx.Done():
			t.Fatalf("no snapshot for applied membership at %d: %v", index, ctx.Err())
		}
	}
}

type drainedHandoffRaft struct {
	raft.Node
	node *Node
}

func (r drainedHandoffRaft) Status() raft.Status {
	return raft.Status{
		BasicStatus: raft.BasicStatus{HardState: raftpb.HardState{Commit: 8}},
		Config:      tracker.Config{Voters: quorum.JointConfig{quorum.MajorityConfig{1: {}, 2: {}}}},
		Progress:    map[uint64]tracker.Progress{2: {RecentActive: true}},
	}
}

func (r drainedHandoffRaft) TransferLeadership(_ context.Context, _, target uint64) {
	r.node.leader.Store(target)
}

func TestDrainedHandoffAcceptsCaughtUpFollower(t *testing.T) {
	node := &Node{cfg: Config{ID: 1, ClusterID: "handoff", Tick: 10 * time.Millisecond, ElectionTicks: 10}, ctx: context.Background(), peers: map[uint64]string{}, client: newTransportClient()}
	node.raft = drainedHandoffRaft{node: node}
	node.leader.Store(1)
	node.draining.Store(true)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(protocolHeader, "1")
		leader := node.LeaderID()
		json.NewEncoder(w).Encode(PeerStatus{ID: 2, ClusterID: "handoff", LeaderID: leader, Commit: 8, Applied: 8, Protocol: 1, Ready: leader == 2})
	}))
	defer server.Close()
	defer node.client.CloseIdleConnections()
	node.peers[2] = server.URL
	node.handoffDrainedLeadership()
	node.workers.Wait()
	if node.LeaderID() != 2 || !node.Draining() {
		t.Fatal("drained leader failed to hand off to its caught-up follower")
	}
}

func TestInlineSnapshotBudgetCountsRawState(t *testing.T) {
	dir := t.TempDir()
	node := &Node{cfg: Config{Dir: dir, MaxSnapshotBytes: 80}, ctx: context.Background(), metrics: observability.NewOperationMetrics()}
	done := make(chan snapshotBuild, 1)
	node.workers.Add(1)
	node.buildStreamSnapshot(testSnapshotSource{}, 1, raftpb.ConfState{Voters: []uint64{1}}, snapshotEnvelope{Version: 1, Peers: map[uint64]string{1: "http://one"}}, done)
	result := <-done
	if result.err != nil {
		t.Fatalf("raw state at budget rejected due to encoding: %v", result.err)
	}
	envelope, err := decodeSnapshot(result.request.data)
	if err != nil || envelope.File == nil || envelope.File.Bytes != 80 {
		t.Fatalf("snapshot: %+v %v", envelope, err)
	}
}

func TestSnapshotPreservesProtocolOfLaterLogEntries(t *testing.T) {
	dir := t.TempDir()
	disk, _, err := openStorage(dir, 1, "test")
	if err != nil {
		t.Fatal(err)
	}
	write := func(index uint64, protocol int) {
		data, err := json.Marshal(proposal{ID: "write", Protocol: protocol})
		if err != nil {
			t.Fatal(err)
		}
		if err := disk.save(raft.Ready{Entries: []raftpb.Entry{{Index: index, Term: 1, Data: data}}}, nil); err != nil {
			t.Fatal(err)
		}
	}
	write(1, 11)
	data, err := json.Marshal(snapshotEnvelope{Version: 1, Protocol: 11, State: []byte("snapshot"), Peers: map[uint64]string{1: "http://localhost"}})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := disk.CreateSnapshot(1, &raftpb.ConfState{Voters: []uint64{1}}, data)
	if err != nil {
		t.Fatal(err)
	}
	write(2, 12)
	if err := disk.saveSnapshot(snapshot, 1); err != nil {
		t.Fatal(err)
	}
	if minimum, err := disk.minimumProtocol(); err != nil || minimum != 12 {
		t.Fatalf("minimum after delayed snapshot = %d, err = %v", minimum, err)
	}
	// Recreate the bbolt metadata left behind by an unpatched 2.6.2 snapshot.
	if err := disk.db.Update(func(tx *bolt.Tx) error {
		meta := tx.Bucket([]byte("meta"))
		if err := meta.Delete([]byte(verifiedProtocolFloorSnapshot)); err != nil {
			return err
		}
		return meta.Put([]byte("minimum-protocol"), indexKey(11))
	}); err != nil {
		t.Fatal(err)
	}
	if err := disk.Close(); err != nil {
		t.Fatal(err)
	}
	disk, _, err = openStorage(dir, 1, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	if minimum, err := disk.minimumProtocol(); err != nil || minimum != 12 {
		t.Fatalf("reopened minimum protocol = %d, err = %v", minimum, err)
	}
}

func TestOpenStorageReconcilesStaleCompactedMetaAfterLegacyRollback(t *testing.T) {
	dir := t.TempDir()
	disk, _, err := openStorage(dir, 3, "rolling")
	if err != nil {
		t.Fatal(err)
	}
	conf := raftpb.ConfState{Voters: []uint64{1, 2, 3}}
	envData, err := json.Marshal(snapshotEnvelope{
		Version:  1,
		Protocol: 1,
		State:    []byte("v27-snap"),
		Peers:    map[uint64]string{1: "http://n1", 2: "http://n2", 3: "http://n3"},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Step 1: v2.7.0 persists snapshot and compacted-meta at index 19.
	snap19 := raftpb.Snapshot{
		Data:     envData,
		Metadata: raftpb.SnapshotMetadata{Index: 19, Term: 2, ConfState: conf},
	}
	if err := disk.save(raft.Ready{
		Snapshot:  snap19,
		HardState: raftpb.HardState{Term: 2, Vote: 1, Commit: 19},
	}, &snapshotEnvelope{
		Version:  1,
		Protocol: 1,
		Peers:    map[uint64]string{1: "http://n1", 2: "http://n2", 3: "http://n3"},
	}); err != nil {
		t.Fatal(err)
	}
	// Step 2: Simulate rolling back to an older binary (e.g. v2.3.0) that
	// installs snapshot index 76 (deleting entries <= 76), appends entries
	// 77..92, and advances HardState.Commit to 92 without touching compacted-meta.
	snap76 := raftpb.Snapshot{
		Data:     envData,
		Metadata: raftpb.SnapshotMetadata{Index: 76, Term: 3, ConfState: conf},
	}
	snap76Raw, err := snap76.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	hard92Raw, err := (&raftpb.HardState{Term: 3, Vote: 2, Commit: 92}).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if err := disk.db.Update(func(tx *bolt.Tx) error {
		meta := tx.Bucket([]byte("meta"))
		if err := meta.Put([]byte("snapshot"), snap76Raw); err != nil {
			return err
		}
		if err := meta.Put([]byte("hard"), hard92Raw); err != nil {
			return err
		}
		entries := tx.Bucket([]byte("entries"))
		cursor := entries.Cursor()
		for k, _ := cursor.First(); k != nil; k, _ = cursor.Next() {
			if err := cursor.Delete(); err != nil {
				return err
			}
		}
		for idx := uint64(77); idx <= 92; idx++ {
			raw, err := (&raftpb.Entry{Index: idx, Term: 3, Type: raftpb.EntryNormal}).Marshal()
			if err != nil {
				return err
			}
			if err := entries.Put(indexKey(idx), raw); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := disk.Close(); err != nil {
		t.Fatal(err)
	}

	// Step 3: Upgrade back to v2.7.0; openStorage must reconcile compacted-meta
	// to 76 and load entries 77..92 so raft.RestartNode does not panic with
	// "state.commit 92 is out of range [19, 19]".
	reopened, existing, err := openStorage(dir, 3, "rolling")
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if !existing {
		t.Fatal("expected existing storage")
	}
	first, err := reopened.FirstIndex()
	if err != nil || first != 77 {
		t.Fatalf("FirstIndex() = (%d, %v), want (77, nil)", first, err)
	}
	last, err := reopened.LastIndex()
	if err != nil || last != 92 {
		t.Fatalf("LastIndex() = (%d, %v), want (92, nil)", last, err)
	}
	if term, err := reopened.Term(76); err != nil || term != 3 {
		t.Fatalf("Term(76) = (%d, %v), want (3, nil)", term, err)
	}
	if _, err := reopened.Entries(20, 77, 1<<20); err != raft.ErrCompacted {
		t.Fatalf("Entries(20, 77) err = %v, want ErrCompacted", err)
	}
	got, err := reopened.Entries(77, 93, 1<<20)
	if err != nil || len(got) != 16 || got[0].Index != 77 || got[len(got)-1].Index != 92 {
		t.Fatalf("Entries(77, 93) = (%d entries, %v), want 16 entries [77..92]", len(got), err)
	}
	rn := raft.RestartNode(&raft.Config{
		ID:              3,
		ElectionTick:    10,
		HeartbeatTick:   1,
		Storage:         reopened,
		MaxSizePerMsg:   1 << 20,
		MaxInflightMsgs: 64,
	})
	rn.Stop()
}

func TestOpenStoragePreservesValidRetainedTailAndRejectsPartialGap(t *testing.T) {
	dir := t.TempDir()
	disk, _, err := openStorage(dir, 1, "tail")
	if err != nil {
		t.Fatal(err)
	}
	conf := raftpb.ConfState{Voters: []uint64{1}}
	entries := make([]raftpb.Entry, 0, 20)
	for idx := uint64(1); idx <= 20; idx++ {
		entries = append(entries, raftpb.Entry{Index: idx, Term: 2, Type: raftpb.EntryNormal})
	}
	if err := disk.save(raft.Ready{
		Entries:   entries,
		HardState: raftpb.HardState{Term: 2, Vote: 1, Commit: 20},
	}, nil); err != nil {
		t.Fatal(err)
	}
	envData, err := json.Marshal(snapshotEnvelope{
		Version:  1,
		Protocol: 1,
		State:    []byte("snap"),
		Peers:    map[uint64]string{1: "http://n1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	snap15, err := disk.CreateSnapshot(15, &conf, envData)
	if err != nil {
		t.Fatal(err)
	}
	// Retain tail (10, 20] while snapshot is at 15.
	if err := disk.saveSnapshot(snap15, 10); err != nil {
		t.Fatal(err)
	}
	if err := disk.Close(); err != nil {
		t.Fatal(err)
	}

	// Normal reopen must preserve retained tail starting at 11.
	reopened, _, err := openStorage(dir, 1, "tail")
	if err != nil {
		t.Fatal(err)
	}
	if first, _ := reopened.FirstIndex(); first != 11 {
		reopened.Close()
		t.Fatalf("FirstIndex() after normal reopen = %d, want 11", first)
	}
	if last, _ := reopened.LastIndex(); last != 20 {
		reopened.Close()
		t.Fatalf("LastIndex() after normal reopen = %d, want 20", last)
	}
	// Simulate an older binary pruning entries <= 12 without updating compacted-meta (still 10).
	if err := reopened.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("entries"))
		if err := b.Delete(indexKey(11)); err != nil {
			return err
		}
		return b.Delete(indexKey(12))
	}); err != nil {
		reopened.Close()
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen must detect the gap in (10, 15], advance compacted-meta to 15, and keep [16..20].
	repaired, _, err := openStorage(dir, 1, "tail")
	if err != nil {
		t.Fatal(err)
	}
	defer repaired.Close()
	if first, _ := repaired.FirstIndex(); first != 16 {
		t.Fatalf("FirstIndex() after partial-gap repair = %d, want 16", first)
	}
	if last, _ := repaired.LastIndex(); last != 20 {
		t.Fatalf("LastIndex() after partial-gap repair = %d, want 20", last)
	}
	if _, err := repaired.Entries(13, 16, 1<<20); err != raft.ErrCompacted {
		t.Fatalf("Entries(13, 16) err = %v, want ErrCompacted", err)
	}
}

func TestRestartDoesNotSnapshotBootstrapConfChangeBeforeThreshold(t *testing.T) {
	dir := t.TempDir()
	disk, _, err := openStorage(dir, 1, "bootstrap-conf")
	if err != nil {
		t.Fatal(err)
	}
	conf := raftpb.ConfState{Voters: []uint64{1}}
	bootstrapEntry := raftpb.Entry{Index: 1, Term: 1, Type: raftpb.EntryConfChange}
	normalEntry := raftpb.Entry{Index: 2, Term: 1, Type: raftpb.EntryNormal}
	if err := disk.save(raft.Ready{
		Entries:   []raftpb.Entry{bootstrapEntry, normalEntry},
		HardState: raftpb.HardState{Term: 1, Vote: 1, Commit: 2},
	}, nil); err != nil {
		disk.Close()
		t.Fatal(err)
	}
	if err := disk.saveConf(conf, 1); err != nil {
		disk.Close()
		t.Fatal(err)
	}
	if err := disk.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, _, err := openStorage(dir, 1, "bootstrap-conf")
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	machine := &round5BatchMachine{}
	n := &Node{
		cfg:              Config{ID: 1, Dir: dir, SnapshotEntries: 1000, MaxSnapshotBytes: 1 << 20},
		disk:             reopened,
		machine:          machine,
		ctx:              ctx,
		cancel:           cancel,
		stateChanged:     make(chan struct{}),
		appliedChanged:   make(chan struct{}),
		application:      make(chan applicationBatch),
		snapshotRequests: make(chan snapshotRequest, 1),
		snapshotProbes:   make(chan snapshotProbe),
		peers:            map[uint64]string{1: "http://one"},
		metrics:          observability.NewOperationMetrics(),
	}
	n.applied.Store(1)
	n.workers.Add(1)
	go n.applyLoop()
	n.application <- applicationBatch{first: 2, last: 2, conf: conf, confIndex: 1}

	deadline := time.Now().Add(2 * time.Second)
	for n.applied.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n.applied.Load() != 2 {
		t.Fatalf("applied = %d, want 2", n.applied.Load())
	}
	select {
	case req := <-n.snapshotRequests:
		t.Fatalf("unexpected snapshot request at index %d for bootstrap EntryConfChange with SnapshotEntries=1000", req.index)
	case <-time.After(150 * time.Millisecond):
	}
	cancel()
	n.workers.Wait()
}

func TestRestartSnapshotsPendingDynamicConfChangeV2(t *testing.T) {
	dir := t.TempDir()
	disk, _, err := openStorage(dir, 1, "dynamic-conf")
	if err != nil {
		t.Fatal(err)
	}
	conf := raftpb.ConfState{Voters: []uint64{1}}
	bootstrapEntry := raftpb.Entry{Index: 1, Term: 1, Type: raftpb.EntryConfChange}
	dynamicEntry := raftpb.Entry{Index: 2, Term: 1, Type: raftpb.EntryConfChangeV2}
	if err := disk.save(raft.Ready{
		Entries:   []raftpb.Entry{bootstrapEntry, dynamicEntry},
		HardState: raftpb.HardState{Term: 1, Vote: 1, Commit: 2},
	}, nil); err != nil {
		disk.Close()
		t.Fatal(err)
	}
	if err := disk.saveConf(conf, 2); err != nil {
		disk.Close()
		t.Fatal(err)
	}
	if err := disk.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, _, err := openStorage(dir, 1, "dynamic-conf")
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	machine := &round5BatchMachine{}
	n := &Node{
		cfg:              Config{ID: 1, Dir: dir, SnapshotEntries: 1000, MaxSnapshotBytes: 1 << 20},
		disk:             reopened,
		machine:          machine,
		ctx:              ctx,
		cancel:           cancel,
		stateChanged:     make(chan struct{}),
		appliedChanged:   make(chan struct{}),
		application:      make(chan applicationBatch),
		snapshotRequests: make(chan snapshotRequest, 1),
		snapshotProbes:   make(chan snapshotProbe),
		peers:            map[uint64]string{1: "http://one"},
		metrics:          observability.NewOperationMetrics(),
	}
	n.applied.Store(1)
	n.workers.Add(1)
	go n.applyLoop()
	n.application <- applicationBatch{first: 2, last: 2, conf: conf, confIndex: 2}

	select {
	case req := <-n.snapshotRequests:
		if req.index != 2 {
			t.Fatalf("snapshot index = %d, want 2", req.index)
		}
		req.done <- nil
	case <-time.After(2 * time.Second):
		t.Fatal("expected snapshot request after restart with pending EntryConfChangeV2")
	}
	cancel()
	n.workers.Wait()
}
