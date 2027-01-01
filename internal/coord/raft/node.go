package raft

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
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
	ID                     string
	Peers                  []Peer
	DataDir                string
	Transport              Transport
	FSM                    StateMachine
	HeartbeatInterval      time.Duration
	ElectionMin            time.Duration
	ElectionMax            time.Duration
	SnapshotThreshold      uint64
	SnapshotChunkBytes     int
	MaxBatchEntries        int
	MaxBatchBytes          int
	MaxCommandBytes        int
	MaxStreamSnapshotBytes int64
	DisableReadLease       bool
	AllowFollowerWatch     bool
	OnLeaderChange         func(isLeader bool, term uint64)
}

func (n *Node) maxBatchEntries() int {
	if n.cfg.MaxBatchEntries > 0 {
		return n.cfg.MaxBatchEntries
	}
	return maxBatchEntries
}

func (n *Node) maxBatchBytes() int {
	if n.cfg.MaxBatchBytes > 0 {
		return n.cfg.MaxBatchBytes
	}
	return maxBatchBytes
}

func (n *Node) maxCommandBytes() int {
	if n.cfg.MaxCommandBytes > 0 {
		return n.cfg.MaxCommandBytes
	}
	return maxRaftCommandBytes
}

func (n *Node) maxStreamSnapshotBytes() int64 {
	if n.cfg.MaxStreamSnapshotBytes > 0 {
		return n.cfg.MaxStreamSnapshotBytes
	}
	return maxStreamSnapshotBytes
}

type proposeResult struct {
	val any
	err error
}
type proposeItem struct {
	ctx  context.Context
	kind EntryKind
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
	voters         []Peer
	selfIsVoter    bool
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

	applyMu        sync.Mutex
	snapStage      *snapStreamStage
	applyNotifyCh  chan struct{}
	peerWakeCh     map[string]chan struct{}
	peerStops      map[string]chan struct{}
	appliedPeers   []Peer
	pendingConfIdx uint64
	resetElectCh   chan struct{}
	nodeCtx        context.Context
	nodeCancel     context.CancelFunc
	stopCh         chan struct{}
	wg             sync.WaitGroup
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
	for _, p := range cfg.Peers {
		if p.ID == cfg.ID {
			self, foundSelf = p, true
			break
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
	lastIdx, lastTerm := st.LastIndexAndTerm()
	if hs.CurrentTerm < lastTerm {
		_ = st.Close()
		return nil, fmt.Errorf("%w: hard state term %d precedes persisted log term %d", ErrRaftLogCorrupt, hs.CurrentTerm, lastTerm)
	}
	snapMeta, snapData := st.Snapshot()
	if snapMeta.LastIncludedIndex > 0 {
		if err := cfg.FSM.Restore(snapData); err != nil {
			_ = st.Close()
			return nil, fmt.Errorf("coord raft: restore snapshot: %w", err)
		}
	}
	basePeers := cfg.Peers
	if len(snapMeta.Peers) > 0 {
		basePeers = snapMeta.Peers
	}
	activePeers := clonePeers(basePeers)
	_, confEntries := st.ConfChangeEntries()
	var highestConf uint64
	for _, e := range confEntries {
		if cc, err := decodeConfChange(e.Data); err == nil {
			if next, err := applyConfChangeToPeers(activePeers, cc); err == nil {
				activePeers = next
				if e.Index > highestConf {
					highestConf = e.Index
				}
			}
		}
	}
	batchFSM, _ := cfg.FSM.(BatchStateMachine)
	nodeCtx, nodeCancel := context.WithCancel(context.Background())
	var initialLeaderContact time.Time
	// Raft §6.4.1 ReadLease safety across follower restarts: if this node has
	// persisted Raft state from any prior term >= 1, an existing leader may still
	// hold a valid ReadLease backed by our prior AppendEntries acks. Guard vote
	// grants for one ElectionMin window after restart so no new leader can be
	// elected while the old leader's ReadLease is still valid.
	if !cfg.DisableReadLease && len(activePeers) > 1 && (hs.CurrentTerm > 0 || lastIdx > 0 || snapMeta.LastIncludedIndex > 0) {
		initialLeaderContact = time.Now()
	}
	n := &Node{
		cfg: cfg, bootTime: time.Now(), self: self,
		storage: st, transport: cfg.Transport,
		fsm: cfg.FSM, batchFSM: batchFSM, onLeaderChange: cfg.OnLeaderChange,
		role: RoleFollower, currentTerm: hs.CurrentTerm, votedFor: hs.VotedFor,
		persistedIndex: lastIdx, commitIndex: snapMeta.LastIncludedIndex, appliedIndex: snapMeta.LastIncludedIndex,
		lastLeaderContact: initialLeaderContact,
		nextIndex:         make(map[string]uint64, len(activePeers)), matchIndex: make(map[string]uint64, len(activePeers)),
		lastPeerAck: make(map[string]time.Time, len(activePeers)), peerLeaseMono: make(map[string]int64, len(activePeers)),
		proposals:     make(map[uint64]chan proposeResult),
		proposeWakeCh: make(chan struct{}, 1), readWakeCh: make(chan struct{}, 1),
		applyNotifyCh:  make(chan struct{}, 1),
		peerWakeCh:     make(map[string]chan struct{}, len(activePeers)),
		peerStops:      make(map[string]chan struct{}, len(activePeers)),
		appliedPeers:   clonePeers(basePeers),
		pendingConfIdx: highestConf,
		resetElectCh:   make(chan struct{}, 1), nodeCtx: nodeCtx, nodeCancel: nodeCancel, stopCh: make(chan struct{}),
	}
	n.applyMembershipUpdateLocked(activePeers, false)
	n.commitAtomic.Store(snapMeta.LastIncludedIndex)
	n.appliedAtomic.Store(snapMeta.LastIncludedIndex)
	n.wg.Add(4 + len(n.peers))
	go n.runLoop()
	go n.proposeLoop()
	go n.readIndexLoop()
	go n.applyLoop()
	for _, p := range n.peers {
		go n.peerReplicator(p, n.peerWakeCh[p.ID], n.peerStops[p.ID])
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

// HasFreshLeader reports whether this node is an active leader OR a follower
// that has received a valid leader contact within ElectionMax (so partitioned
// followers immediately reject/close AllowFollowerWatch streams).
func (n *Node) HasFreshLeader() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return false
	}
	if n.role == RoleLeader {
		return n.hasActiveQuorumLocked(time.Now(), n.cfg.ElectionMax)
	}
	return n.role == RoleFollower && n.leaderID != "" && !n.lastLeaderContact.IsZero() && time.Since(n.lastLeaderContact) < n.cfg.ElectionMax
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
func (n *Node) wakeAllPeersLocked() {
	for _, ch := range n.peerWakeCh {
		signalCh(ch)
	}
}
func (n *Node) wakeAllPeers() {
	n.mu.Lock()
	n.wakeAllPeersLocked()
	n.mu.Unlock()
}

func quorumMedianVoters[T cmp.Ordered](includeSelf bool, self T, voters []Peer, vals map[string]T, quorum int) T {
	var stack [8]T
	total := len(voters)
	if includeSelf {
		total++
	}
	if total == 0 || quorum <= 0 || quorum > total {
		var zero T
		return zero
	}
	arr := stack[:0]
	if total > len(stack) {
		arr = make([]T, 0, total)
	}
	if includeSelf {
		arr = append(arr, self)
	}
	for _, p := range voters {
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
	quorumSent := quorumMedianVoters(n.selfIsVoterLocked(), n.monoNow(), n.votersLocked(), n.peerLeaseMono, n.quorum)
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
			tryElect := !n.closed && n.role != RoleLeader && n.selfIsVoterLocked()
			n.mu.Unlock()
			if tryElect {
				n.startElection()
			}
			electTimer.Reset(n.randomElectionTimeout())
		case <-hbTicker.C:
			n.mu.Lock()
			isLeader := !n.closed && n.role == RoleLeader
			if isLeader && len(n.votersLocked()) > 0 && !n.hasActiveQuorumLocked(time.Now(), n.cfg.ElectionMax) {
				_ = n.stepDownLocked(n.currentTerm, "", "")
				isLeader = false
			}
			if isLeader {
				n.wakeAllPeersLocked()
			}
			n.mu.Unlock()
		}
	}
}

func (n *Node) startElection() {
	n.mu.Lock()
	if n.closed || n.role == RoleLeader || !n.selfIsVoterLocked() || n.currentTerm == math.MaxUint64 ||
		(!n.lastLeaderContact.IsZero() && time.Since(n.lastLeaderContact) < n.cfg.ElectionMin) {
		n.mu.Unlock()
		return
	}
	voters := n.votersLocked()
	quorum := n.quorum
	if len(voters) == 0 {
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

	if !n.collectVotes(true, voters, quorum, VoteRequest{Term: preTerm, CandidateID: selfID, LastLogIndex: preIdx, LastLogTerm: preLastTerm, PreVote: true}) {
		return
	}
	n.mu.Lock()
	if n.closed || n.role == RoleLeader || !n.selfIsVoterLocked() || n.currentTerm+1 != preTerm ||
		(!n.lastLeaderContact.IsZero() && time.Since(n.lastLeaderContact) < n.cfg.ElectionMin) ||
		n.storage.SaveHardState(HardState{CurrentTerm: preTerm, VotedFor: selfID}) != nil {
		n.mu.Unlock()
		return
	}
	n.role, n.currentTerm, n.votedFor, n.leaderID, n.leaderEndpoint = RoleCandidate, preTerm, selfID, "", ""
	voteIdx, voteLastTerm := n.storage.LastIndexAndTerm()
	voters, quorum = n.votersLocked(), n.quorum
	n.mu.Unlock()

	if n.collectVotes(false, voters, quorum, VoteRequest{Term: preTerm, CandidateID: selfID, LastLogIndex: voteIdx, LastLogTerm: voteLastTerm}) {
		n.mu.Lock()
		became := !n.closed && n.role == RoleCandidate && n.currentTerm == preTerm && n.selfIsVoterLocked() && n.becomeLeaderLocked()
		if became {
			n.wakeAllPeersLocked()
		}
		n.mu.Unlock()
	}
}

func (n *Node) collectVotes(preVote bool, voters []Peer, quorum int, req VoteRequest) bool {
	ch := make(chan VoteResponse, len(voters))
	for _, p := range voters {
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
	for range voters {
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
				if votes++; votes >= quorum {
					return true
				}
			}
		case <-n.stopCh:
			return false
		}
	}
	return votes >= quorum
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
	if len(n.votersLocked()) == 0 && n.selfIsVoterLocked() {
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
	voters := n.votersLocked()
	if len(voters) == 0 {
		return n.selfIsVoterLocked()
	}
	active := 0
	if n.selfIsVoterLocked() {
		active = 1
	}
	for _, p := range voters {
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

func (n *Node) candidateIsVoterLocked(candidateID string) bool {
	p, ok := n.peerByID[candidateID]
	return ok && !p.IsLearner
}

func (n *Node) HandlePreVote(req VoteRequest) VoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed || n.role == RoleLeader || !n.selfIsVoterLocked() || !n.candidateIsVoterLocked(req.CandidateID) || req.Term < n.currentTerm || n.hasFreshLeaderLocked(time.Now()) {
		return VoteResponse{Term: n.currentTerm}
	}
	return VoteResponse{Term: n.currentTerm, VoteGranted: n.logUpToDateLocked(req.LastLogTerm, req.LastLogIndex)}
}

func (n *Node) HandleRequestVote(req VoteRequest) VoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed || !n.selfIsVoterLocked() || !n.candidateIsVoterLocked(req.CandidateID) || req.Term < n.currentTerm || n.hasFreshLeaderLocked(time.Now()) {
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
	matched, truncated, conflictIdx, conflictTerm, persistedEnd, err := n.storage.appendFromLeader(req.PrevLogIndex, req.PrevLogTerm, req.Entries)
	if err != nil {
		return AppendEntriesResponse{Term: n.currentTerm}
	}
	if !matched {
		n.lastLeaderContact = time.Now()
		return AppendEntriesResponse{Term: n.currentTerm, ConflictIndex: conflictIdx, ConflictTerm: conflictTerm}
	}
	n.persistedIndex = persistedEnd
	hasConf := false
	for _, e := range req.Entries {
		if e.Kind == EntryConfChange {
			hasConf = true
			break
		}
	}
	// Reconcile membership ONLY when ConfChange entries arrived or conflicting suffix
	// entries were truncated (eliminates O(log) scan + map rebuild on every heartbeat!).
	if hasConf || truncated {
		n.reconcileConfigFromStorageLocked()
	}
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
	if n.closed {
		n.mu.Unlock()
		return InstallSnapshotResponse{Term: 0}
	}
	if req.Term < n.currentTerm || n.acceptLeaderLocked(req.Term, req.LeaderID, req.LeaderEndpoint) != nil {
		curTerm := n.currentTerm
		n.mu.Unlock()
		return InstallSnapshotResponse{Term: curTerm}
	}
	reqTerm := n.currentTerm
	lastIdx, _ := n.storage.LastIndexAndTerm()
	alreadyCovered := req.LastIncludedIndex <= n.appliedIndex && req.LastIncludedIndex <= lastIdx
	if alreadyCovered {
		n.lastLeaderContact = time.Now()
	}
	n.mu.Unlock()

	if alreadyCovered {
		if n.snapStage != nil {
			n.snapStage.cleanup()
			n.snapStage = nil
		}
		return InstallSnapshotResponse{Term: reqTerm, Success: true}
	}

	// Perform chunk staging, validation, SaveSnapshot, and fsm.Restore while holding
	// n.applyMu WITHOUT holding n.mu so concurrent heartbeats and Status() never stall!
	snapData, done, stageErr := n.stageSnapshotChunk(req)
	if stageErr != nil {
		return InstallSnapshotResponse{Term: reqTerm, Success: false}
	}
	if !done {
		n.mu.Lock()
		n.lastLeaderContact = time.Now()
		curTerm := n.currentTerm
		n.mu.Unlock()
		return InstallSnapshotResponse{Term: curTerm, Success: true}
	}
	if v, ok := n.fsm.(SnapshotValidator); ok {
		if v.ValidateSnapshot(snapData) != nil {
			return InstallSnapshotResponse{Term: reqTerm}
		}
	}
	// Re-check term/closed before committing snapshot to disk & FSM.
	n.mu.Lock()
	if n.closed || n.currentTerm != reqTerm || req.LastIncludedIndex <= n.appliedIndex {
		curTerm := n.currentTerm
		covered := !n.closed && n.currentTerm == reqTerm && req.LastIncludedIndex <= n.appliedIndex
		n.mu.Unlock()
		return InstallSnapshotResponse{Term: curTerm, Success: covered}
	}
	n.mu.Unlock()

	meta := SnapshotMeta{
		LastIncludedIndex: req.LastIncludedIndex,
		LastIncludedTerm:  req.LastIncludedTerm,
		Peers:             clonePeers(req.Peers),
	}
	if err := n.storage.SaveSnapshot(meta, snapData); err != nil {
		return InstallSnapshotResponse{Term: reqTerm}
	}
	if err := n.fsm.Restore(snapData); err != nil {
		// Disk snapshot already advanced while FSM restore failed: poison storage so this
		// node cannot serve diverged state until restarted/recovered.
		n.storage.poisoned.Store(true)
		return InstallSnapshotResponse{Term: reqTerm}
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if len(meta.Peers) > 0 {
		n.appliedPeers = clonePeers(meta.Peers)
	} else {
		n.appliedPeers = clonePeers(n.cfg.Peers)
	}
	// Always reconcile config from storage even for legacy snapshots with empty meta.Peers.
	n.reconcileConfigFromStorageLocked()
	lastIdx, _ = n.storage.LastIndexAndTerm()
	n.persistedIndex = max(req.LastIncludedIndex, lastIdx)
	n.commitIndex, n.appliedIndex = max(n.commitIndex, req.LastIncludedIndex), max(n.appliedIndex, req.LastIncludedIndex)
	n.commitAtomic.Store(n.commitIndex)
	n.appliedAtomic.Store(n.appliedIndex)
	n.lastLeaderContact = time.Now()
	signalCh(n.applyNotifyCh)
	return InstallSnapshotResponse{Term: n.currentTerm, Success: true}
}

func (n *Node) peerReplicator(peer Peer, wakeCh chan struct{}, stopCh chan struct{}) {
	defer n.wg.Done()
	for {
		select {
		case <-n.stopCh:
			return
		case <-stopCh:
			return
		case <-wakeCh:
			for n.replicateOnce(peer) {
				select {
				case <-n.stopCh:
					return
				case <-stopCh:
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
	needSnap, snapMeta, snapData, prevTerm, entries, ok := n.storage.ReadReplicationSlice(nextIdx, n.maxBatchEntries(), n.maxBatchBytes())
	if !ok {
		lastIdx, _ := n.storage.LastIndexAndTerm()
		n.nextIndex[peer.ID] = max(n.matchIndex[peer.ID]+1, min(nextIdx, lastIdx+1))
		n.mu.Unlock()
		return false
	}
	if needSnap {
		chunkSize := n.snapshotChunkBytes()
		snapPeers := clonePeers(snapMeta.Peers)
		if len(snapPeers) == 0 {
			// Fall back to initial pre-ConfChange cfg.Peers (NEVER post-ConfChange appliedPeers!)
			// so followers replaying intermediate ConfChanges after an older snapshot cannot split-brain.
			snapPeers = clonePeers(n.cfg.Peers)
		}
		hbInterval := n.cfg.HeartbeatInterval
		n.mu.Unlock()
		rpcCtx, cancel := context.WithTimeout(n.nodeCtx, 60*time.Second)
		// Keep empty leader heartbeats flowing while a large snapshot streams so
		// the follower does not time out its election timer and bump term mid-transfer.
		hbDone := make(chan struct{})
		go func() {
			defer close(hbDone)
			if hbInterval <= 0 {
				return
			}
			tk := time.NewTicker(hbInterval)
			defer tk.Stop()
			for {
				select {
				case <-rpcCtx.Done():
					return
				case <-tk.C:
					n.mu.Lock()
					stillLeader := !n.closed && n.role == RoleLeader && n.currentTerm == term
					curCommit := n.commitIndex
					n.mu.Unlock()
					if !stillLeader {
						cancel()
						return
					}
					hbSentMono := n.monoNow()
					hbCtx, hbCancel := context.WithTimeout(rpcCtx, hbInterval)
					hbResp, hbErr := n.transport.AppendEntries(hbCtx, peer, AppendEntriesRequest{
						Term: term, LeaderID: leaderID, LeaderEndpoint: leaderEP, LeaderCommit: curCommit,
					})
					hbCancel()
					if hbErr != nil {
						continue
					}
					n.mu.Lock()
					if hbResp.Term > n.currentTerm {
						_ = n.stepDownLocked(hbResp.Term, "", "")
						n.mu.Unlock()
						cancel()
						return
					}
					if !n.closed && n.role == RoleLeader && n.currentTerm == term && hbResp.Term == term &&
						(hbResp.Success || hbResp.ConflictIndex > 0) {
						n.lastPeerAck[peer.ID] = time.Now()
						if hbSentMono > n.peerLeaseMono[peer.ID] {
							n.peerLeaseMono[peer.ID] = hbSentMono
						}
						n.refreshReadLeaseLocked()
					}
					n.mu.Unlock()
				}
			}
		}()
		var (
			resp InstallSnapshotResponse
			err  error
		)
		if len(snapData) <= chunkSize {
			req := InstallSnapshotRequest{
				Term: term, LeaderID: leaderID, LeaderEndpoint: leaderEP,
				LastIncludedIndex: snapMeta.LastIncludedIndex, LastIncludedTerm: snapMeta.LastIncludedTerm,
				Data: snapData, TotalBytes: int64(len(snapData)), Done: true, Peers: snapPeers,
			}
			resp, err = n.transport.InstallSnapshot(rpcCtx, peer, req)
		} else {
			snapID := fmt.Sprintf("t%d-i%d-%d", term, snapMeta.LastIncludedIndex, sentMono)
			total := len(snapData)
			for off := 0; off < total; off += chunkSize {
				end := min(off+chunkSize, total)
				isDone := end == total
				req := InstallSnapshotRequest{
					Term: term, LeaderID: leaderID, LeaderEndpoint: leaderEP,
					LastIncludedIndex: snapMeta.LastIncludedIndex, LastIncludedTerm: snapMeta.LastIncludedTerm,
					Data: snapData[off:end], SnapshotID: snapID, Offset: int64(off), TotalBytes: int64(total), Done: isDone,
				}
				if isDone {
					req.Peers = snapPeers
				}
				resp, err = n.transport.InstallSnapshot(rpcCtx, peer, req)
				if err != nil || resp.Term > term || !resp.Success {
					break
				}
			}
		}
		cancel()
		<-hbDone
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
	rpcTimeout := min(2*time.Second, max(n.cfg.ElectionMin, 2*n.cfg.HeartbeatInterval))
	if rpcTimeout <= 0 {
		rpcTimeout = 500 * time.Millisecond
	}
	n.mu.Unlock()
	rpcCtx, cancel := context.WithTimeout(n.nodeCtx, rpcTimeout)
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
	oldNext := n.nextIndex[peer.ID]
	n.nextIndex[peer.ID] = max(n.matchIndex[peer.ID]+1, max(cand, uint64(1)))
	return n.nextIndex[peer.ID] != oldNext
}

func (n *Node) advanceCommitIndexLocked() {
	if qIdx := quorumMedianVoters(n.selfIsVoterLocked(), n.persistedIndex, n.votersLocked(), n.matchIndex, n.quorum); qIdx > n.commitIndex {
		if n.storage.TermAndMark(qIdx, n.currentTerm, func() { n.commitAtomic.Store(qIdx) }) {
			n.commitIndex = qIdx
			signalCh(n.applyNotifyCh)
			n.wakeAllPeersLocked()
		}
	}
}

func (n *Node) Propose(ctx context.Context, cmdData []byte) (any, error) {
	maxCmd := n.maxCommandBytes()
	if len(cmdData) > maxCmd {
		return nil, fmt.Errorf("coord raft: proposal size %d exceeds maximum %d bytes", len(cmdData), maxCmd)
	}
	return n.proposeEntry(ctx, EntryCommand, append([]byte(nil), cmdData...))
}

func (n *Node) proposeEntry(ctx context.Context, kind EntryKind, data []byte) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	item := &proposeItem{ctx: ctx, kind: kind, data: data, ch: make(chan proposeResult, 1)}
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
				maxEntries := n.maxBatchEntries()
				if len(batch) < maxEntries && lastBatch >= 4 {
					for tries := 0; tries < 8 && len(batch) < lastBatch && len(batch) < maxEntries; tries++ {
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
		maxTake := min(len(n.proposeInbox), n.maxBatchEntries()-len(dst))
		batchByteCap := n.maxBatchBytes()
		take := 0
		for take < maxTake {
			itemBytes := 21 + len(n.proposeInbox[take].data)
			if len(dst)+take > 0 && totalBytes+itemBytes > batchByteCap {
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
	accepted := make([]*proposeItem, 0, len(active))
	entries := make([]LogEntry, 0, len(active))
	var (
		confNextPeers []Peer
		confIdx       uint64
	)
	for _, it := range active {
		if n.storage.poisoned.Load() || lastIdx >= maxRaftLogIndex-uint64(len(entries)) {
			select {
			case it.ch <- proposeResult{err: coord.ErrUnavailable}:
			default:
			}
			continue
		}
		kind := it.kind
		if kind == 0 {
			kind = EntryCommand
		}
		if kind == EntryConfChange {
			// Ongaro §4.1 + §6: leader must have committed an entry from its current term
			// (leaderNoopIndex) AND have at most ONE uncommitted ConfChange in flight.
			if n.commitIndex < n.leaderNoopIndex || n.pendingConfIdx > n.commitIndex || confIdx > 0 {
				select {
				case it.ch <- proposeResult{err: ErrConfChangeInProgress}:
				default:
				}
				continue
			}
			cc, err := decodeConfChange(it.data)
			if err != nil {
				select {
				case it.ch <- proposeResult{err: fmt.Errorf("%w: %v", ErrInvalidConfChange, err)}:
				default:
				}
				continue
			}
			nextPeers, err := applyConfChangeToPeers(n.allMembersLocked(), cc)
			if err != nil {
				select {
				case it.ch <- proposeResult{err: err}:
				default:
				}
				continue
			}
			idx := lastIdx + 1 + uint64(len(entries))
			entries = append(entries, LogEntry{Index: idx, Term: term, Kind: EntryConfChange, Data: it.data})
			n.proposals[idx] = it.ch
			accepted = append(accepted, it)
			confNextPeers = nextPeers
			confIdx = idx
			continue
		}
		idx := lastIdx + 1 + uint64(len(entries))
		entries = append(entries, LogEntry{Index: idx, Term: term, Kind: kind, Data: it.data})
		n.proposals[idx] = it.ch
		accepted = append(accepted, it)
	}
	if len(entries) == 0 {
		n.mu.Unlock()
		return
	}
	frame, logGen := n.storage.AppendMem(entries)
	if confIdx > 0 {
		n.pendingConfIdx = confIdx
		n.applyMembershipUpdateLocked(confNextPeers, true)
	}
	batchStart, batchEnd, singleNode := entries[0].Index, entries[len(entries)-1].Index, len(n.peers) == 0
	if !singleNode {
		n.wakeAllPeersLocked()
	}
	n.mu.Unlock()

	if err := n.storage.WriteWALFrameGuarded(frame, logGen, batchStart, batchEnd, term, n.commitAtomic.Load); err != nil {
		n.mu.Lock()
		if confIdx > 0 {
			n.reconcileConfigFromStorageLocked()
		}
		if !errors.Is(err, errSupersededWALWrite) && n.role == RoleLeader && n.currentTerm == term {
			_ = n.stepDownLocked(n.currentTerm, "", "")
		}
		n.mu.Unlock()
		clientErr := err
		if errors.Is(err, errSupersededWALWrite) {
			clientErr = coord.ErrUnavailable
		}
		for _, it := range accepted {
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
	n.mu.Lock()
	singleVoter := len(n.votersLocked()) == 0 && n.selfIsVoterLocked()
	if singleVoter {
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
	n.mu.Unlock()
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
	voters, quorum, selfVoter := n.votersLocked(), n.quorum, n.selfIsVoterLocked()
	req := AppendEntriesRequest{Term: term, LeaderID: n.self.ID, LeaderEndpoint: n.self.Endpoint, PrevLogIndex: prevIdx, PrevLogTerm: prevTerm, LeaderCommit: n.commitIndex}
	n.mu.Unlock()

	if len(voters) == 0 && selfVoter {
		waitCtx, cancel := context.WithTimeout(n.nodeCtx, n.cfg.ElectionMax)
		defer cancel()
		return n.waitApplied(waitCtx, readIdx, term)
	}
	type ackMsg struct {
		peerID string
		term   uint64
		ok     bool
	}
	ackCh := make(chan ackMsg, len(voters))
	for _, p := range voters {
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
	acks := 0
	if selfVoter {
		acks = 1
	}
	confirmed := acks >= quorum
	for range voters {
		if confirmed {
			break
		}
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
				if acks++; acks >= quorum {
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
		emitWatch := isLeader || n.cfg.AllowFollowerWatch
		n.mu.Unlock()
		entries, ok := n.storage.EntriesFrom(nextApply, int(min(target-nextApply+1, uint64(n.maxBatchEntries()))))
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
			results = n.batchFSM.ApplyBatch(cmds, emitWatch)
		} else {
			results = make([]any, len(entries))
			for i, e := range entries {
				if e.Kind == EntryCommand {
					results[i] = n.fsm.Apply(e.Data, emitWatch)
				}
			}
		}
		lastEntry := entries[len(entries)-1]
		n.mu.Lock()
		n.appliedIndex = lastEntry.Index
		n.appliedAtomic.Store(lastEntry.Index)
		stepDownSelf := false
		for i, e := range entries {
			if e.Kind == EntryConfChange {
				if cc, err := decodeConfChange(e.Data); err == nil {
					if nextApplied, err := applyConfChangeToPeers(n.appliedPeers, cc); err == nil {
						n.appliedPeers = nextApplied
					}
					if cc.Op == ConfRemoveNode && strings.TrimSpace(cc.Peer.ID) == n.self.ID && n.role == RoleLeader {
						stepDownSelf = true
					}
				}
			}
			if ch, ok := n.proposals[e.Index]; ok {
				delete(n.proposals, e.Index)
				select {
				case ch <- proposeResult{val: results[i]}:
				default:
				}
			}
		}
		if stepDownSelf {
			_ = n.stepDownLocked(n.currentTerm, "", "")
		}
		n.wakeReadWaitersLocked()
		applied := n.appliedIndex
		snapMeta, _ := n.storage.Snapshot()
		shouldSnap := applied > snapMeta.LastIncludedIndex &&
			applied-snapMeta.LastIncludedIndex >= n.cfg.SnapshotThreshold && lastEntry.Term > 0
		var snapPeers []Peer
		if shouldSnap {
			snapPeers = clonePeers(n.appliedPeers)
		}
		n.mu.Unlock()
		if shouldSnap {
			if snapData, err := n.fsm.Snapshot(); err == nil {
				_ = n.storage.SaveSnapshot(SnapshotMeta{LastIncludedIndex: applied, LastIncludedTerm: lastEntry.Term, Peers: snapPeers}, snapData)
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
	n.applyMu.Lock()
	if n.snapStage != nil {
		n.snapStage.cleanup()
		n.snapStage = nil
	}
	n.applyMu.Unlock()
	return n.storage.Close()
}
