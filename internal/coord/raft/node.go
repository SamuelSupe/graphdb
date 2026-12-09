package raft

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

const (
	defaultHeartbeatInterval = 100 * time.Millisecond
	defaultElectionMin       = 300 * time.Millisecond
	defaultElectionMax       = 600 * time.Millisecond
	defaultSnapshotThreshold = uint64(4096)
	maxBatchEntries          = 512
	maxBatchBytes            = 4 << 20  // 4 MiB keeps WAL frames & AppendEntries RPCs well below 64 MiB limits
	maxRaftCommandBytes      = 32 << 20 // single command hard cap below 64 MiB WAL/HTTP limits
)

type StateMachine interface {
	Apply(data []byte, emitWatch bool) any
	Snapshot() ([]byte, error)
	Restore(data []byte) error
}
type BatchStateMachine interface {
	ApplyBatch(cmds [][]byte, emitWatch bool) []any
}
type SnapshotValidator interface {
	ValidateSnapshot(data []byte) error
}

type NodeConfig struct {
	ID                string
	Peers             []Peer
	DataDir           string
	Transport         Transport
	FSM               StateMachine
	HeartbeatInterval time.Duration
	ElectionMin       time.Duration
	ElectionMax       time.Duration
	SnapshotThreshold uint64
	DisableReadLease  bool
	OnLeaderChange    func(isLeader bool, term uint64)
}

type proposeResult struct {
	val any
	err error
}
type proposeItem struct {
	ctx  context.Context
	data []byte
	ch   chan proposeResult
}
type readBatch struct {
	done chan struct{}
	err  error
}
type readWaiter struct {
	index, term uint64
	ch          chan error
}

// Node implements Raft with Pre-Vote, CheckQuorum, parallel group-commit WAL,
// per-peer pipelined replication, Raft §6.4.1 monotonic LeaseRead + coalesced
// quorum ReadIndex fallback, and InstallSnapshot compaction.
type Node struct {
	cfg            NodeConfig
	bootTime       time.Time
	self           Peer
	peers          []Peer
	peerByID       map[string]Peer
	quorum         int
	storage        *raftStorage
	transport      Transport
	fsm            StateMachine
	batchFSM       BatchStateMachine
	onLeaderChange func(bool, uint64)

	leaseUntilMono atomic.Int64
	commitAtomic   atomic.Uint64
	appliedAtomic  atomic.Uint64
	noopAtomic     atomic.Uint64

	mu                sync.Mutex // lock order: applyMu -> mu -> storage.diskMu -> storage.mu
	closed            bool
	role              Role
	currentTerm       uint64
	votedFor          string
	leaderID          string
	leaderEndpoint    string
	leaderNoopIndex   uint64
	persistedIndex    uint64
	commitIndex       uint64
	appliedIndex      uint64
	lastLeaderContact time.Time
	nextIndex         map[string]uint64
	matchIndex        map[string]uint64
	lastPeerAck       map[string]time.Time
	peerLeaseMono     map[string]int64
	proposals         map[uint64]chan proposeResult
	readWaiters       []*readWaiter

	inboxMu       sync.Mutex
	proposeInbox  []*proposeItem
	proposeWakeCh chan struct{}

	readMu       sync.Mutex
	pendingReads *readBatch
	readWakeCh   chan struct{}

	applyMu       sync.Mutex
	applyNotifyCh chan struct{}
	peerWakeCh    map[string]chan struct{}
	resetElectCh  chan struct{}
	nodeCtx       context.Context
	nodeCancel    context.CancelFunc
	stopCh        chan struct{}
	wg            sync.WaitGroup
}

func NewNode(cfg NodeConfig) (*Node, error) {
	if cfg.ID == "" || cfg.Transport == nil || cfg.FSM == nil {
		return nil, fmt.Errorf("coord raft: ID, Transport, and FSM are required")
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = defaultHeartbeatInterval
	}
	if cfg.ElectionMin <= 0 {
		cfg.ElectionMin = defaultElectionMin
	}
	if cfg.ElectionMax <= cfg.ElectionMin {
		cfg.ElectionMax = cfg.ElectionMin * 2
	}
	if cfg.SnapshotThreshold == 0 {
		cfg.SnapshotThreshold = defaultSnapshotThreshold
	}
	var self Peer
	foundSelf := false
	others := make([]Peer, 0, len(cfg.Peers))
	peerByID := make(map[string]Peer, len(cfg.Peers))
	peerWake := make(map[string]chan struct{}, len(cfg.Peers))
	for _, p := range cfg.Peers {
		peerByID[p.ID] = p
		if p.ID == cfg.ID {
			self, foundSelf = p, true
		} else {
			others = append(others, p)
			peerWake[p.ID] = make(chan struct{}, 1)
		}
	}
	if !foundSelf {
		return nil, fmt.Errorf("coord raft: node ID %q not found in peers", cfg.ID)
	}
	st, err := openRaftStorage(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	hs := st.HardState()
	snapMeta, snapData := st.Snapshot()
	if snapMeta.LastIncludedIndex > 0 && len(snapData) > 0 {
		if err := cfg.FSM.Restore(snapData); err != nil {
			_ = st.Close()
			return nil, fmt.Errorf("coord raft: restore snapshot: %w", err)
		}
	}
	lastIdx, _ := st.LastIndexAndTerm()
	batchFSM, _ := cfg.FSM.(BatchStateMachine)
	nodeCtx, nodeCancel := context.WithCancel(context.Background())
	var initialLeaderContact time.Time
	// Raft §6.4.1 ReadLease safety across follower restarts: if this node has
	// persisted Raft state from any prior term >= 1, an existing leader may still
	// hold a valid ReadLease backed by our prior AppendEntries acks. Guard vote
	// grants for one ElectionMin window after restart so no new leader can be
	// elected while the old leader's ReadLease is still valid.
	if !cfg.DisableReadLease && len(others) > 0 && (hs.CurrentTerm > 0 || lastIdx > 0 || snapMeta.LastIncludedIndex > 0) {
		initialLeaderContact = time.Now()
	}
	n := &Node{
		cfg: cfg, bootTime: time.Now(), self: self, peers: others, peerByID: peerByID,
		quorum: len(cfg.Peers)/2 + 1, storage: st, transport: cfg.Transport,
		fsm: cfg.FSM, batchFSM: batchFSM, onLeaderChange: cfg.OnLeaderChange,
		role: RoleFollower, currentTerm: hs.CurrentTerm, votedFor: hs.VotedFor,
		persistedIndex: lastIdx, commitIndex: snapMeta.LastIncludedIndex, appliedIndex: snapMeta.LastIncludedIndex,
		lastLeaderContact: initialLeaderContact,
		nextIndex:         make(map[string]uint64, len(others)), matchIndex: make(map[string]uint64, len(others)),
		lastPeerAck: make(map[string]time.Time, len(others)), peerLeaseMono: make(map[string]int64, len(others)),
		proposals:     make(map[uint64]chan proposeResult),
		proposeWakeCh: make(chan struct{}, 1), readWakeCh: make(chan struct{}, 1),
		applyNotifyCh: make(chan struct{}, 1), peerWakeCh: peerWake,
		resetElectCh: make(chan struct{}, 1), nodeCtx: nodeCtx, nodeCancel: nodeCancel, stopCh: make(chan struct{}),
	}
	n.commitAtomic.Store(snapMeta.LastIncludedIndex)
	n.appliedAtomic.Store(snapMeta.LastIncludedIndex)
	n.wg.Add(4 + len(others))
	go n.runLoop()
	go n.proposeLoop()
	go n.readIndexLoop()
	go n.applyLoop()
	for _, p := range others {
		go n.peerReplicator(p)
	}
	return n, nil
}

func (n *Node) monoNow() int64 { return time.Since(n.bootTime).Nanoseconds() }
func (n *Node) Status() (Role, uint64, string, string, uint64, uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role, n.currentTerm, n.leaderID, n.leaderEndpoint, n.commitIndex, n.appliedIndex
}
func (n *Node) IsLeader() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role == RoleLeader && !n.closed
}
func (n *Node) LeaderEndpoint() string { n.mu.Lock(); defer n.mu.Unlock(); return n.leaderEndpoint }
func (n *Node) notLeaderErrLocked() error {
	return &coord.NotLeaderError{LeaderEndpoint: n.leaderEndpoint}
}
func (n *Node) randomElectionTimeout() time.Duration {
	if span := n.cfg.ElectionMax - n.cfg.ElectionMin; span > 0 {
		return n.cfg.ElectionMin + time.Duration(rand.Int64N(int64(span)))
	}
	return n.cfg.ElectionMin
}
func signalCh(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
func (n *Node) wakeAllPeers() {
	for _, ch := range n.peerWakeCh {
		signalCh(ch)
	}
}

func quorumMedian[T cmp.Ordered](self T, peers []Peer, vals map[string]T, quorum int) T {
	var stack [8]T
	total := 1 + len(peers)
	arr := stack[:0]
	if total > len(stack) {
		arr = make([]T, 0, total)
	}
	arr = append(arr, self)
	for _, p := range peers {
		arr = append(arr, vals[p.ID])
	}
	slices.Sort(arr)
	return arr[total-quorum]
}

func (n *Node) refreshReadLeaseLocked() {
	if n.role != RoleLeader || n.closed {
		n.leaseUntilMono.Store(0)
		return
	}
	quorumSent := quorumMedian(n.monoNow(), n.peers, n.peerLeaseMono, n.quorum)
	if quorumSent <= 0 {
		return
	}
	if until := quorumSent + int64(n.cfg.ElectionMin/2); until > n.leaseUntilMono.Load() {
		n.leaseUntilMono.Store(until)
	}
}

func (n *Node) failWaitersLocked(proposalErr, readErr error) {
	for idx, ch := range n.proposals {
		select {
		case ch <- proposeResult{err: proposalErr}:
		default:
		}
		delete(n.proposals, idx)
	}
	for _, rw := range n.readWaiters {
		select {
		case rw.ch <- readErr:
		default:
		}
	}
	n.readWaiters = nil
}

func (n *Node) acceptLeaderLocked(term uint64, leaderID, leaderEP string) error {
	if term > n.currentTerm || n.role != RoleFollower {
		if err := n.stepDownLocked(term, leaderID, leaderEP); err != nil {
			return err
		}
	} else if leaderID != "" {
		n.leaderID = leaderID
		if leaderEP != "" {
			n.leaderEndpoint = leaderEP
		} else if p, ok := n.peerByID[leaderID]; ok {
			n.leaderEndpoint = p.Endpoint
		}
	}
	n.lastLeaderContact = time.Now()
	signalCh(n.resetElectCh)
	return nil
}

func (n *Node) stepDownLocked(newTerm uint64, leaderID, leaderEP string) error {
	wasLeader, termChanged := n.role == RoleLeader, newTerm > n.currentTerm
	if termChanged {
		if err := n.storage.SaveHardState(HardState{CurrentTerm: newTerm}); err != nil {
			return err
		}
		n.currentTerm, n.votedFor = newTerm, ""
	}
	n.role = RoleFollower
	n.leaseUntilMono.Store(0)
	n.noopAtomic.Store(0)
	if leaderID != "" {
		n.leaderID = leaderID
		if leaderEP != "" {
			n.leaderEndpoint = leaderEP
		} else if p, ok := n.peerByID[leaderID]; ok {
			n.leaderEndpoint = p.Endpoint
		}
	} else if termChanged || wasLeader {
		n.leaderID, n.leaderEndpoint = "", ""
	}
	if wasLeader {
		// Already-appended proposals have ambiguous commit status (may already be replicated to
		// followers and committed by the next leader): NEVER fail them with ErrNotLeader so
		// rpc.Client will not blindly re-execute non-idempotent writes!
		n.failWaitersLocked(coord.ErrUnavailable, n.notLeaderErrLocked())
		if n.onLeaderChange != nil {
			term := n.currentTerm
			go n.onLeaderChange(false, term)
		}
	}
	return nil
}

func (n *Node) runLoop() {
	defer n.wg.Done()
	electTimer := time.NewTimer(n.randomElectionTimeout())
	defer electTimer.Stop()
	hbTicker := time.NewTicker(n.cfg.HeartbeatInterval)
	defer hbTicker.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-n.resetElectCh:
			if !electTimer.Stop() {
				select {
				case <-electTimer.C:
				default:
				}
			}
			electTimer.Reset(n.randomElectionTimeout())
		case <-electTimer.C:
			n.mu.Lock()
			tryElect := !n.closed && n.role != RoleLeader
			n.mu.Unlock()
			if tryElect {
				n.startElection()
			}
			electTimer.Reset(n.randomElectionTimeout())
		case <-hbTicker.C:
			n.mu.Lock()
			isLeader := !n.closed && n.role == RoleLeader
			if isLeader && len(n.peers) > 0 {
				now, active := time.Now(), 1
				for _, p := range n.peers {
					if ack, ok := n.lastPeerAck[p.ID]; ok && now.Sub(ack) <= n.cfg.ElectionMax {
						active++
					}
				}
				if active < n.quorum {
					_ = n.stepDownLocked(n.currentTerm, "", "")
					isLeader = false
				}
			}
			n.mu.Unlock()
			if isLeader {
				n.wakeAllPeers()
			}
		}
	}
}

func (n *Node) startElection() {
	n.mu.Lock()
	if n.closed || n.role == RoleLeader ||
		(!n.lastLeaderContact.IsZero() && time.Since(n.lastLeaderContact) < n.cfg.ElectionMin) {
		n.mu.Unlock()
		return
	}
	if len(n.peers) == 0 {
		if nextTerm := n.currentTerm + 1; n.storage.SaveHardState(HardState{CurrentTerm: nextTerm, VotedFor: n.self.ID}) == nil {
			n.currentTerm, n.votedFor = nextTerm, n.self.ID
			n.becomeLeaderLocked()
		}
		n.mu.Unlock()
		return
	}
	preTerm := n.currentTerm + 1
	preIdx, preLastTerm := n.storage.LastIndexAndTerm()
	selfID := n.self.ID
	n.mu.Unlock()

	if !n.collectVotes(true, VoteRequest{Term: preTerm, CandidateID: selfID, LastLogIndex: preIdx, LastLogTerm: preLastTerm, PreVote: true}) {
		return
	}
	n.mu.Lock()
	if n.closed || n.role == RoleLeader || n.currentTerm+1 != preTerm ||
		n.storage.SaveHardState(HardState{CurrentTerm: preTerm, VotedFor: selfID}) != nil {
		n.mu.Unlock()
		return
	}
	n.role, n.currentTerm, n.votedFor, n.leaderID, n.leaderEndpoint = RoleCandidate, preTerm, selfID, "", ""
	voteIdx, voteLastTerm := n.storage.LastIndexAndTerm()
	n.mu.Unlock()

	if n.collectVotes(false, VoteRequest{Term: preTerm, CandidateID: selfID, LastLogIndex: voteIdx, LastLogTerm: voteLastTerm}) {
		n.mu.Lock()
		became := !n.closed && n.role == RoleCandidate && n.currentTerm == preTerm && n.becomeLeaderLocked()
		n.mu.Unlock()
		if became {
			n.wakeAllPeers()
		}
	}
}

func (n *Node) collectVotes(preVote bool, req VoteRequest) bool {
	ch := make(chan VoteResponse, len(n.peers))
	for _, p := range n.peers {
		go func(peer Peer) {
			rpcCtx, cancel := context.WithTimeout(n.nodeCtx, n.cfg.ElectionMin)
			defer cancel()
			var (
				resp VoteResponse
				err  error
			)
			if preVote {
				resp, err = n.transport.PreVote(rpcCtx, peer, req)
			} else {
				resp, err = n.transport.RequestVote(rpcCtx, peer, req)
			}
			if err != nil {
				ch <- VoteResponse{}
				return
			}
			ch <- resp
		}(p)
	}
	votes := 1
	for range n.peers {
		select {
		case resp := <-ch:
			if resp.Term > req.Term {
				n.mu.Lock()
				if resp.Term > n.currentTerm {
					_ = n.stepDownLocked(resp.Term, "", "")
				}
				n.mu.Unlock()
				return false
			}
			if resp.VoteGranted {
				if votes++; votes >= n.quorum {
					return true
				}
			}
		case <-n.stopCh:
			return false
		}
	}
	return votes >= n.quorum
}

func (n *Node) becomeLeaderLocked() bool {
	lastIdx, _ := n.storage.LastIndexAndTerm()
	noopIdx := lastIdx + 1
	if err := n.storage.Append([]LogEntry{{Index: noopIdx, Term: n.currentTerm, Kind: EntryNoop}}); err != nil {
		n.role = RoleFollower
		return false
	}
	n.role, n.leaderID, n.leaderEndpoint = RoleLeader, n.self.ID, n.self.Endpoint
	n.leaderNoopIndex, n.persistedIndex = noopIdx, noopIdx
	n.noopAtomic.Store(noopIdx)
	n.leaseUntilMono.Store(0)
	now := time.Now()
	for _, p := range n.peers {
		n.nextIndex[p.ID], n.matchIndex[p.ID], n.lastPeerAck[p.ID], n.peerLeaseMono[p.ID] = noopIdx+1, 0, now, 0
	}
	if len(n.peers) == 0 {
		n.commitIndex = noopIdx
		n.commitAtomic.Store(noopIdx)
		n.refreshReadLeaseLocked()
		signalCh(n.applyNotifyCh)
	}
	if n.onLeaderChange != nil {
		term := n.currentTerm
		go n.onLeaderChange(true, term)
	}
	return true
}

func (n *Node) logUpToDateLocked(candTerm, candIdx uint64) bool {
	myIdx, myTerm := n.storage.LastIndexAndTerm()
	return candTerm > myTerm || (candTerm == myTerm && candIdx >= myIdx)
}

func (n *Node) hasActiveQuorumLocked(now time.Time, window time.Duration) bool {
	if len(n.peers) == 0 {
		return true
	}
	active := 1
	for _, p := range n.peers {
		if ack, ok := n.lastPeerAck[p.ID]; ok && now.Sub(ack) <= window {
			active++
		}
	}
	return active >= n.quorum
}

// hasFreshLeaderLocked enforces Raft §4.2.3 / §6.4.1: disregard disruptive votes
// while a follower has heard from its current leader within ElectionMin, or while
// a healthy leader still holds an active quorum within ElectionMin.
func (n *Node) hasFreshLeaderLocked(now time.Time) bool {
	if n.role == RoleLeader {
		return n.hasActiveQuorumLocked(now, n.cfg.ElectionMin)
	}
	return !n.lastLeaderContact.IsZero() && now.Sub(n.lastLeaderContact) < n.cfg.ElectionMin
}

func (n *Node) HandlePreVote(req VoteRequest) VoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed || n.role == RoleLeader || req.Term < n.currentTerm || n.hasFreshLeaderLocked(time.Now()) {
		return VoteResponse{Term: n.currentTerm}
	}
	return VoteResponse{Term: n.currentTerm, VoteGranted: n.logUpToDateLocked(req.LastLogTerm, req.LastLogIndex)}
}

func (n *Node) HandleRequestVote(req VoteRequest) VoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed || req.Term < n.currentTerm || n.hasFreshLeaderLocked(time.Now()) {
		return VoteResponse{Term: n.currentTerm}
	}
	if req.Term > n.currentTerm {
		if err := n.stepDownLocked(req.Term, "", ""); err != nil {
			return VoteResponse{Term: n.currentTerm}
		}
	}
	if (n.votedFor == "" || n.votedFor == req.CandidateID) && n.logUpToDateLocked(req.LastLogTerm, req.LastLogIndex) {
		if err := n.storage.SaveHardState(HardState{CurrentTerm: n.currentTerm, VotedFor: req.CandidateID}); err != nil {
			return VoteResponse{Term: n.currentTerm}
		}
		n.votedFor, n.lastLeaderContact = req.CandidateID, time.Now()
		signalCh(n.resetElectCh)
		return VoteResponse{Term: n.currentTerm, VoteGranted: true}
	}
	return VoteResponse{Term: n.currentTerm}
}

func (n *Node) HandleAppendEntries(req AppendEntriesRequest) AppendEntriesResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return AppendEntriesResponse{Term: 0}
	}
	if req.Term < n.currentTerm || n.acceptLeaderLocked(req.Term, req.LeaderID, req.LeaderEndpoint) != nil {
		return AppendEntriesResponse{Term: n.currentTerm}
	}
	matched, conflictIdx, conflictTerm, persistedEnd, err := n.storage.AppendFromLeader(req.PrevLogIndex, req.PrevLogTerm, req.Entries)
	if err != nil {
		return AppendEntriesResponse{Term: n.currentTerm}
	}
	if !matched {
		n.lastLeaderContact = time.Now()
		return AppendEntriesResponse{Term: n.currentTerm, ConflictIndex: conflictIdx, ConflictTerm: conflictTerm}
	}
	n.persistedIndex = max(n.persistedIndex, persistedEnd)
	if verifiedLast := req.PrevLogIndex + uint64(len(req.Entries)); req.LeaderCommit > n.commitIndex && verifiedLast > n.commitIndex {
		n.commitIndex = min(req.LeaderCommit, verifiedLast)
		n.commitAtomic.Store(n.commitIndex)
		signalCh(n.applyNotifyCh)
	}
	n.lastLeaderContact = time.Now()
	return AppendEntriesResponse{Term: n.currentTerm, Success: true}
}

func (n *Node) HandleInstallSnapshot(req InstallSnapshotRequest) InstallSnapshotResponse {
	n.applyMu.Lock()
	defer n.applyMu.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return InstallSnapshotResponse{Term: 0}
	}
	if req.Term < n.currentTerm || n.acceptLeaderLocked(req.Term, req.LeaderID, req.LeaderEndpoint) != nil {
		return InstallSnapshotResponse{Term: n.currentTerm}
	}
	lastIdx, _ := n.storage.LastIndexAndTerm()
	if req.LastIncludedIndex <= n.appliedIndex && req.LastIncludedIndex <= lastIdx {
		n.lastLeaderContact = time.Now()
		return InstallSnapshotResponse{Term: n.currentTerm, Success: true}
	}
	if v, ok := n.fsm.(SnapshotValidator); ok {
		if v.ValidateSnapshot(req.Data) != nil {
			return InstallSnapshotResponse{Term: n.currentTerm}
		}
	}
	if n.storage.SaveSnapshot(SnapshotMeta{LastIncludedIndex: req.LastIncludedIndex, LastIncludedTerm: req.LastIncludedTerm}, req.Data) != nil ||
		n.fsm.Restore(req.Data) != nil {
		return InstallSnapshotResponse{Term: n.currentTerm}
	}
	lastIdx, _ = n.storage.LastIndexAndTerm()
	n.persistedIndex = max(req.LastIncludedIndex, lastIdx)
	n.commitIndex, n.appliedIndex = max(n.commitIndex, req.LastIncludedIndex), max(n.appliedIndex, req.LastIncludedIndex)
	n.commitAtomic.Store(n.commitIndex)
	n.appliedAtomic.Store(n.appliedIndex)
	n.lastLeaderContact = time.Now()
	signalCh(n.applyNotifyCh)
	return InstallSnapshotResponse{Term: n.currentTerm, Success: true}
}

func (n *Node) peerReplicator(peer Peer) {
	defer n.wg.Done()
	for {
		select {
		case <-n.stopCh:
			return
		case <-n.peerWakeCh[peer.ID]:
			for n.replicateOnce(peer) {
				select {
				case <-n.stopCh:
					return
				default:
				}
			}
		}
	}
}

func (n *Node) replicateOnce(peer Peer) bool {
	sentMono := n.monoNow()
	n.mu.Lock()
	if n.closed || n.role != RoleLeader {
		n.mu.Unlock()
		return false
	}
	term, leaderID, leaderEP, commitIdx := n.currentTerm, n.self.ID, n.self.Endpoint, n.commitIndex
	nextIdx := max(n.nextIndex[peer.ID], uint64(1))
	needSnap, snapMeta, snapData, prevTerm, entries, ok := n.storage.ReadReplicationSlice(nextIdx, maxBatchEntries, maxBatchBytes)
	if !ok {
		lastIdx, _ := n.storage.LastIndexAndTerm()
		n.nextIndex[peer.ID] = max(n.matchIndex[peer.ID]+1, min(nextIdx, lastIdx+1))
		n.mu.Unlock()
		return false
	}
	if needSnap {
		req := InstallSnapshotRequest{Term: term, LeaderID: leaderID, LeaderEndpoint: leaderEP, LastIncludedIndex: snapMeta.LastIncludedIndex, LastIncludedTerm: snapMeta.LastIncludedTerm, Data: snapData}
		n.mu.Unlock()
		rpcCtx, cancel := context.WithTimeout(n.nodeCtx, 30*time.Second)
		resp, err := n.transport.InstallSnapshot(rpcCtx, peer, req)
		cancel()
		if err != nil {
			return false
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		if resp.Term > n.currentTerm {
			_ = n.stepDownLocked(resp.Term, "", "")
			return false
		}
		if n.role != RoleLeader || n.currentTerm != term {
			return false
		}
		if !resp.Success {
			return false
		}
		n.lastPeerAck[peer.ID], n.peerLeaseMono[peer.ID] = time.Now(), max(n.peerLeaseMono[peer.ID], sentMono)
		n.refreshReadLeaseLocked()
		n.matchIndex[peer.ID] = max(n.matchIndex[peer.ID], snapMeta.LastIncludedIndex)
		n.nextIndex[peer.ID] = max(n.nextIndex[peer.ID], snapMeta.LastIncludedIndex+1)
		lastIdx, _ := n.storage.LastIndexAndTerm()
		return n.nextIndex[peer.ID] <= lastIdx
	}
	prevIdx := nextIdx - 1
	n.mu.Unlock()
	rpcCtx, cancel := context.WithTimeout(n.nodeCtx, 2*time.Second)
	resp, err := n.transport.AppendEntries(rpcCtx, peer, AppendEntriesRequest{
		Term: term, LeaderID: leaderID, LeaderEndpoint: leaderEP,
		PrevLogIndex: prevIdx, PrevLogTerm: prevTerm, Entries: entries, LeaderCommit: commitIdx,
	})
	cancel()
	if err != nil {
		return false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if resp.Term > n.currentTerm {
		_ = n.stepDownLocked(resp.Term, "", "")
		return false
	}
	if n.role != RoleLeader || n.currentTerm != term {
		return false
	}
	if resp.Term == term && (resp.Success || resp.ConflictIndex > 0) {
		n.lastPeerAck[peer.ID] = time.Now()
		n.peerLeaseMono[peer.ID] = max(n.peerLeaseMono[peer.ID], sentMono)
		n.refreshReadLeaseLocked()
	}
	if resp.Success {
		matched := prevIdx + uint64(len(entries))
		n.matchIndex[peer.ID] = max(n.matchIndex[peer.ID], matched)
		n.nextIndex[peer.ID] = max(n.nextIndex[peer.ID], matched+1)
		n.advanceCommitIndexLocked()
		lastIdx, _ := n.storage.LastIndexAndTerm()
		return n.nextIndex[peer.ID] <= lastIdx
	}
	// Non-conflict failure (e.g. closed follower or follower disk error): wait for next heartbeat instead of hot-spinning.
	if resp.ConflictIndex == 0 && resp.ConflictTerm == 0 {
		return false
	}
	var cand uint64
	if resp.ConflictTerm > 0 {
		if lastOfTerm, found := n.storage.LastIndexOfTerm(resp.ConflictTerm); found {
			cand = lastOfTerm + 1
		} else {
			cand = resp.ConflictIndex
		}
	} else {
		cand = resp.ConflictIndex
	}
	if cand == 0 && n.nextIndex[peer.ID] > 1 {
		cand = n.nextIndex[peer.ID] - 1
	}
	n.nextIndex[peer.ID] = max(n.matchIndex[peer.ID]+1, max(cand, uint64(1)))
	return true
}

func (n *Node) advanceCommitIndexLocked() {
	if qIdx := quorumMedian(n.persistedIndex, n.peers, n.matchIndex, n.quorum); qIdx > n.commitIndex {
		if t, ok := n.storage.Term(qIdx); ok && t == n.currentTerm {
			n.commitIndex = qIdx
			n.commitAtomic.Store(qIdx)
			signalCh(n.applyNotifyCh)
			n.wakeAllPeers()
		}
	}
}

func (n *Node) Propose(ctx context.Context, cmdData []byte) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(cmdData) > maxRaftCommandBytes {
		return nil, fmt.Errorf("coord raft: proposal size %d exceeds maximum %d bytes", len(cmdData), maxRaftCommandBytes)
	}
	item := &proposeItem{ctx: ctx, data: append([]byte(nil), cmdData...), ch: make(chan proposeResult, 1)}
	n.inboxMu.Lock()
	n.proposeInbox = append(n.proposeInbox, item)
	n.inboxMu.Unlock()
	signalCh(n.proposeWakeCh)
	select {
	case res := <-item.ch:
		return res.val, res.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.stopCh:
		return nil, coord.ErrUnavailable
	}
}

func (n *Node) proposeLoop() {
	defer n.wg.Done()
	var batch []*proposeItem
	lastBatch := 1
	for {
		select {
		case <-n.stopCh:
			n.inboxMu.Lock()
			items := n.proposeInbox
			n.proposeInbox = nil
			n.inboxMu.Unlock()
			for _, it := range items {
				select {
				case it.ch <- proposeResult{err: coord.ErrUnavailable}:
				default:
				}
			}
			return
		case <-n.proposeWakeCh:
			for {
				batch = n.takeProposeBatch(batch[:0])
				if len(batch) == 0 {
					break
				}
				if len(batch) < maxBatchEntries && lastBatch >= 4 {
					for tries := 0; tries < 8 && len(batch) < lastBatch && len(batch) < maxBatchEntries; tries++ {
						runtime.Gosched()
						prev := len(batch)
						batch = n.takeProposeBatch(batch)
						if len(batch) == prev && tries >= 2 {
							break
						}
					}
				}
				lastBatch = len(batch)
				n.commitProposeBatch(batch)
			}
		}
	}
}

func (n *Node) takeProposeBatch(dst []*proposeItem) []*proposeItem {
	n.inboxMu.Lock()
	if len(n.proposeInbox) > 0 {
		totalBytes := 0
		for _, it := range dst {
			totalBytes += 21 + len(it.data)
		}
		maxTake := min(len(n.proposeInbox), maxBatchEntries-len(dst))
		take := 0
		for take < maxTake {
			itemBytes := 21 + len(n.proposeInbox[take].data)
			if len(dst)+take > 0 && totalBytes+itemBytes > maxBatchBytes {
				break
			}
			totalBytes += itemBytes
			take++
		}
		if take > 0 {
			dst = append(dst, n.proposeInbox[:take]...)
			rem := copy(n.proposeInbox, n.proposeInbox[take:])
			clear(n.proposeInbox[rem:])
			n.proposeInbox = n.proposeInbox[:rem]
		}
	}
	n.inboxMu.Unlock()
	return dst
}

func (n *Node) commitProposeBatch(batch []*proposeItem) {
	active := batch[:0]
	for _, it := range batch {
		if it.ctx.Err() == nil {
			active = append(active, it)
		}
	}
	if len(active) == 0 {
		return
	}
	n.mu.Lock()
	if n.closed || n.role != RoleLeader {
		err := coord.ErrUnavailable
		if !n.closed {
			err = n.notLeaderErrLocked()
		}
		n.mu.Unlock()
		for _, it := range active {
			select {
			case it.ch <- proposeResult{err: err}:
			default:
			}
		}
		return
	}
	term := n.currentTerm
	lastIdx, _ := n.storage.LastIndexAndTerm()
	entries := make([]LogEntry, len(active))
	for i, it := range active {
		entries[i] = LogEntry{Index: lastIdx + 1 + uint64(i), Term: term, Kind: EntryCommand, Data: it.data}
		n.proposals[entries[i].Index] = it.ch
	}
	frame, logGen := n.storage.AppendMem(entries)
	batchStart, batchEnd, singleNode := entries[0].Index, entries[len(entries)-1].Index, len(n.peers) == 0
	n.mu.Unlock()

	if !singleNode {
		n.wakeAllPeers()
	}
	if err := n.storage.WriteWALFrameGuarded(frame, logGen, batchStart, batchEnd, term, n.commitAtomic.Load); err != nil {
		n.mu.Lock()
		if !errors.Is(err, errSupersededWALWrite) && n.role == RoleLeader && n.currentTerm == term {
			_ = n.stepDownLocked(n.currentTerm, "", "")
		}
		n.mu.Unlock()
		clientErr := err
		if errors.Is(err, errSupersededWALWrite) {
			clientErr = coord.ErrUnavailable
		}
		for _, it := range active {
			select {
			case it.ch <- proposeResult{err: clientErr}:
			default:
			}
		}
		return
	}
	n.mu.Lock()
	if !n.closed && n.role == RoleLeader && n.currentTerm == term {
		n.persistedIndex = max(n.persistedIndex, batchEnd)
		n.advanceCommitIndexLocked()
	}
	n.mu.Unlock()
}

func (n *Node) ReadIndex(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !n.cfg.DisableReadLease && n.monoNow() < n.leaseUntilMono.Load() {
		if noop := n.noopAtomic.Load(); noop > 0 {
			if applied := n.appliedAtomic.Load(); applied >= noop && applied >= n.commitAtomic.Load() {
				return nil
			}
		}
	}
	if len(n.peers) == 0 {
		n.mu.Lock()
		if n.closed || n.role != RoleLeader {
			err := coord.ErrUnavailable
			if !n.closed {
				err = n.notLeaderErrLocked()
			}
			n.mu.Unlock()
			return err
		}
		readIdx, term := max(n.commitIndex, n.leaderNoopIndex), n.currentTerm
		n.mu.Unlock()
		return n.waitApplied(ctx, readIdx, term)
	}
	n.readMu.Lock()
	if n.pendingReads == nil {
		n.pendingReads = &readBatch{done: make(chan struct{})}
	}
	rb := n.pendingReads
	n.readMu.Unlock()
	signalCh(n.readWakeCh)
	select {
	case <-rb.done:
		return rb.err
	case <-ctx.Done():
		return ctx.Err()
	case <-n.stopCh:
		return coord.ErrUnavailable
	}
}

func (n *Node) readIndexLoop() {
	defer n.wg.Done()
	for {
		select {
		case <-n.stopCh:
			n.readMu.Lock()
			rb := n.pendingReads
			n.pendingReads = nil
			n.readMu.Unlock()
			if rb != nil {
				rb.err = coord.ErrUnavailable
				close(rb.done)
			}
			return
		case <-n.readWakeCh:
			for {
				n.readMu.Lock()
				rb := n.pendingReads
				n.pendingReads = nil
				n.readMu.Unlock()
				if rb == nil {
					break
				}
				rb.err = n.executeReadRound()
				close(rb.done)
			}
		}
	}
}

func (n *Node) executeReadRound() error {
	sentMono := n.monoNow()
	n.mu.Lock()
	if n.closed || n.role != RoleLeader {
		err := coord.ErrUnavailable
		if !n.closed {
			err = n.notLeaderErrLocked()
		}
		n.mu.Unlock()
		return err
	}
	term, readIdx := n.currentTerm, max(n.commitIndex, n.leaderNoopIndex)
	prevIdx, prevTerm := n.storage.LastIndexAndTerm()
	req := AppendEntriesRequest{Term: term, LeaderID: n.self.ID, LeaderEndpoint: n.self.Endpoint, PrevLogIndex: prevIdx, PrevLogTerm: prevTerm, LeaderCommit: n.commitIndex}
	n.mu.Unlock()

	type ackMsg struct {
		peerID string
		term   uint64
		ok     bool
	}
	ackCh := make(chan ackMsg, len(n.peers))
	for _, p := range n.peers {
		go func(peer Peer) {
			rpcCtx, cancel := context.WithTimeout(n.nodeCtx, n.cfg.ElectionMin)
			resp, err := n.transport.AppendEntries(rpcCtx, peer, req)
			cancel()
			if err != nil {
				ackCh <- ackMsg{}
				return
			}
			ackCh <- ackMsg{peerID: peer.ID, term: resp.Term, ok: resp.Term == term && (resp.Success || resp.ConflictIndex > 0)}
		}(p)
	}
	acks, confirmed := 1, false
	for range n.peers {
		select {
		case msg := <-ackCh:
			if msg.term > term {
				n.mu.Lock()
				if msg.term > n.currentTerm {
					_ = n.stepDownLocked(msg.term, "", "")
				}
				err := n.notLeaderErrLocked()
				n.mu.Unlock()
				return err
			}
			if msg.ok {
				n.mu.Lock()
				if n.role == RoleLeader && n.currentTerm == term {
					n.lastPeerAck[msg.peerID], n.peerLeaseMono[msg.peerID] = time.Now(), max(n.peerLeaseMono[msg.peerID], sentMono)
					n.refreshReadLeaseLocked()
				}
				n.mu.Unlock()
				if acks++; acks >= n.quorum {
					confirmed = true
				}
			}
		case <-n.stopCh:
			return coord.ErrUnavailable
		}
		if confirmed {
			break
		}
	}
	if !confirmed {
		return fmt.Errorf("%w: failed to confirm read quorum", coord.ErrUnavailable)
	}
	waitCtx, cancel := context.WithTimeout(n.nodeCtx, n.cfg.ElectionMax)
	defer cancel()
	if err := n.waitApplied(waitCtx, readIdx, term); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("%w: timed out waiting for read index %d to apply", coord.ErrUnavailable, readIdx)
		}
		return err
	}
	return nil
}

func (n *Node) waitApplied(ctx context.Context, readIdx, term uint64) error {
	n.mu.Lock()
	if n.closed || n.role != RoleLeader || n.currentTerm != term {
		err := coord.ErrUnavailable
		if !n.closed {
			err = n.notLeaderErrLocked()
		}
		n.mu.Unlock()
		return err
	}
	if n.appliedIndex >= readIdx {
		n.mu.Unlock()
		return nil
	}
	w := &readWaiter{index: readIdx, term: term, ch: make(chan error, 1)}
	n.readWaiters = append(n.readWaiters, w)
	n.mu.Unlock()
	n.wakeAllPeers()
	select {
	case err := <-w.ch:
		return err
	case <-ctx.Done():
		n.mu.Lock()
		for i, cur := range n.readWaiters {
			if cur == w {
				n.readWaiters = append(n.readWaiters[:i], n.readWaiters[i+1:]...)
				break
			}
		}
		n.mu.Unlock()
		return ctx.Err()
	case <-n.stopCh:
		return coord.ErrUnavailable
	}
}

func (n *Node) applyLoop() {
	defer n.wg.Done()
	for {
		select {
		case <-n.stopCh:
			return
		case <-n.applyNotifyCh:
			n.applyCommitted()
		}
	}
}

func (n *Node) applyCommitted() {
	n.applyMu.Lock()
	defer n.applyMu.Unlock()
	for {
		n.mu.Lock()
		if n.closed || n.appliedIndex >= n.commitIndex {
			n.wakeReadWaitersLocked()
			n.mu.Unlock()
			return
		}
		nextApply, target, isLeader := n.appliedIndex+1, n.commitIndex, n.role == RoleLeader
		n.mu.Unlock()
		entries, ok := n.storage.EntriesFrom(nextApply, int(min(target-nextApply+1, maxBatchEntries)))
		if !ok || len(entries) == 0 {
			return
		}
		var results []any
		if n.batchFSM != nil {
			cmds := make([][]byte, len(entries))
			for i, e := range entries {
				if e.Kind == EntryCommand {
					cmds[i] = e.Data
				}
			}
			results = n.batchFSM.ApplyBatch(cmds, isLeader)
		} else {
			results = make([]any, len(entries))
			for i, e := range entries {
				if e.Kind == EntryCommand {
					results[i] = n.fsm.Apply(e.Data, isLeader)
				}
			}
		}
		lastEntry := entries[len(entries)-1]
		n.mu.Lock()
		n.appliedIndex = lastEntry.Index
		n.appliedAtomic.Store(lastEntry.Index)
		for i, e := range entries {
			if ch, ok := n.proposals[e.Index]; ok {
				delete(n.proposals, e.Index)
				select {
				case ch <- proposeResult{val: results[i]}:
				default:
				}
			}
		}
		n.wakeReadWaitersLocked()
		applied := n.appliedIndex
		n.mu.Unlock()
		if snapMeta, _ := n.storage.Snapshot(); applied > snapMeta.LastIncludedIndex &&
			applied-snapMeta.LastIncludedIndex >= n.cfg.SnapshotThreshold && lastEntry.Term > 0 {
			if snapData, err := n.fsm.Snapshot(); err == nil {
				_ = n.storage.SaveSnapshot(SnapshotMeta{LastIncludedIndex: applied, LastIncludedTerm: lastEntry.Term}, snapData)
			}
		}
	}
}

func (n *Node) wakeReadWaitersLocked() {
	rem := n.readWaiters[:0]
	for _, rw := range n.readWaiters {
		if n.role != RoleLeader || n.currentTerm != rw.term {
			select {
			case rw.ch <- n.notLeaderErrLocked():
			default:
			}
		} else if n.appliedIndex >= rw.index {
			select {
			case rw.ch <- nil:
			default:
			}
		} else {
			rem = append(rem, rw)
		}
	}
	n.readWaiters = rem
}

func (n *Node) Close() error {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return nil
	}
	n.closed = true
	n.leaseUntilMono.Store(0)
	n.noopAtomic.Store(0)
	n.failWaitersLocked(coord.ErrUnavailable, coord.ErrUnavailable)
	n.mu.Unlock()
	n.nodeCancel()
	close(n.stopCh)
	n.wg.Wait()
	return n.storage.Close()
}
