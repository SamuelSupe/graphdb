package replication

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/observability"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// ErrOutcomeUnknown means proposal submission succeeded but completion could not
// be observed. Callers must resolve its identity before repeating a mutation.
var ErrOutcomeUnknown = errors.New("proposal outcome is unknown after submission")

// Two JSON/base64 envelopes must fit the32MiB public HTTP body contract.
const MaxProposalBytes = 64 << 20

var ErrNotLeader = errors.New("Raft node is not the leader")
var ErrUnavailable = errors.New("Raft node is unavailable")
var ErrSnapshotTooLarge = errors.New("replication snapshot exceeds configured byte budget")
var ErrSnapshotTemporarilyUnavailable = errors.New("replication snapshot temporarily unavailable")

type StateMachine interface {
	Applied() (uint64, error)
	Apply(context.Context, uint64, []byte) ([]byte, error)
	Snapshot(context.Context) ([]byte, error)
	Restore(context.Context, uint64, []byte) error
}

type Config struct {
	Protocol                 int
	ID                       uint64
	ClusterID                string
	Dir                      string
	Peers                    map[uint64]string
	Bootstrap                bool
	AllowSingleNode          bool
	MinVoters                int
	Token                    string
	Tick                     time.Duration
	ElectionTicks            int
	SnapshotEntries          uint64
	MaxSnapshotBytes         int64
	MaxSizePerMsg            uint64
	MaxCommittedSizePerReady uint64
	MaxInflightMsgs          int
	MaxProposalBytes         int64
	ApplyLagLimit            uint64
	ApplyBacklogBytes        int64
	RetainLogTail            uint64
	SnapshotSendTimeout      time.Duration
	SnapshotMinBytesPerSec   int64
	StreamSnapshots          bool
	SnapshotPreflight        func(context.Context, int64) error
	AllowLegacyProtocol      bool
}

func (n *Node) minVoters() int {
	if n.cfg.MinVoters > 0 {
		return n.cfg.MinVoters
	}
	if n.cfg.AllowSingleNode {
		return 1
	}
	return 3
}

func (n *Node) maxProposalBytes() int64 {
	if n.cfg.MaxProposalBytes > 0 {
		return n.cfg.MaxProposalBytes
	}
	return MaxProposalBytes
}

func (n *Node) applyLagLimit() uint64 {
	if n.cfg.ApplyLagLimit > 0 {
		return n.cfg.ApplyLagLimit
	}
	return 1024
}

func (n *Node) applyBacklogBytes() int64 {
	if n.cfg.ApplyBacklogBytes > 0 {
		return n.cfg.ApplyBacklogBytes
	}
	return 64 << 20
}

func (n *Node) retainLogTail() uint64 {
	limit := n.cfg.RetainLogTail
	if limit == 0 {
		limit = 256
	}
	return min(n.cfg.SnapshotEntries/4, limit)
}

func (n *Node) snapshotSendTimeout(contentLength int64) time.Duration {
	base := n.cfg.SnapshotSendTimeout
	if base <= 0 {
		base = 10 * time.Minute
	}
	minRate := n.cfg.SnapshotMinBytesPerSec
	if minRate <= 0 {
		minRate = 2 << 20 // 2 MiB/s conservative floor
	}
	size := contentLength
	if size <= 0 {
		size = n.cfg.MaxSnapshotBytes
	}
	if size > 0 {
		scaled := time.Duration(size/minRate) * time.Second
		if scaled > base {
			return scaled
		}
	}
	return base
}

type proposal struct {
	ID       string          `json:"id"`
	Data     []byte          `json:"data,omitempty"`
	JSON     json.RawMessage `json:"json,omitempty"`
	Protocol int             `json:"protocol,omitempty"`
}

const JSONPayloadProtocol = 13

type result struct {
	data []byte
	err  error
}

type applicationBatch struct {
	configurationChanged bool
	snapshot             raftpb.Snapshot
	snapshotBaseBytes    int64
	first, last          uint64
	conf                 raftpb.ConfState
	confIndex            uint64
}

type Node struct {
	cfg                     Config
	raft                    raft.Node
	disk                    *diskStorage
	machine                 StateMachine
	ctx                     context.Context
	cancel                  context.CancelFunc
	workers                 sync.WaitGroup
	applied                 atomic.Uint64
	committed               atomic.Uint64
	inMemoryApplyBytes      atomic.Int64
	committedEntryBytes     atomic.Int64
	appliedEntryBytes       atomic.Int64
	applicationCommits      atomic.Uint64
	applicationEntries      atomic.Uint64
	proposalBytes           atomic.Int64
	leader                  atomic.Uint64
	mu                      sync.Mutex
	stateChanged            chan struct{}
	appliedChanged          chan struct{}
	leaderCtx               context.Context
	leaderCancel            context.CancelFunc
	failed                  atomic.Bool
	snapshotFailed          atomic.Bool
	failure                 error
	snapshotFailure         error
	snapshotFailedSince     time.Time
	snapshotFailureIndex    uint64
	snapshotHandoffAttempt  time.Time
	snapshotCleanupFailure  error
	proposals               map[string]chan result
	readWake                chan struct{}
	queuedReads             *readIndexRound
	activeReads             map[string]*readIndexRound
	readWaiters             int
	peerMu                  sync.RWMutex
	retired                 atomic.Pointer[map[uint64]uint64]
	peers                   map[uint64]string
	senders                 map[uint64]peerSender
	controlSenders          map[uint64]peerSender
	client                  transportClient
	controlClient           transportClient
	receiveSnapshotSlots    chan struct{}
	receiveLargeMessage     chan struct{}
	snapshotReceiveMu       sync.Mutex
	application             chan applicationBatch
	snapshotRequests        chan snapshotRequest
	snapshotProbes          chan snapshotProbe
	snapshotProbeMu         sync.Mutex
	snapshotCleanupTarget   atomic.Uint64
	snapshotCleanupWake     chan struct{}
	maintenanceMu           sync.Mutex
	membershipMu            sync.Mutex
	protocolMu              sync.Mutex
	handoff                 bool
	activeProposals         int
	draining                atomic.Bool
	protocolValidated       atomic.Bool
	metrics                 *observability.OperationMetrics
	leaderChanges           atomic.Uint64
	snapshotIndex           atomic.Uint64
	snapshotBytes           atomic.Int64
	diagnostics             atomic.Pointer[diagnosticObservation]
}

type snapshotRequest struct {
	index uint64
	data  []byte
	conf  raftpb.ConfState
	done  chan error
}

func Open(parent context.Context, cfg Config, machine StateMachine) (*Node, error) {
	if cfg.Protocol == 0 {
		cfg.Protocol = ProtocolVersion
	}
	if cfg.Protocol < ProtocolVersion || cfg.Protocol > MaxProtocolVersion {
		return nil, fmt.Errorf("unsupported configured Raft protocol")
	}
	if cfg.ID == 0 || cfg.ClusterID == "" || cfg.Dir == "" || len(cfg.Token) < 32 {
		return nil, fmt.Errorf("Raft requires node ID, cluster ID, directory and a token of at least 32 bytes")
	}
	if cfg.Tick <= 0 {
		cfg.Tick = 100 * time.Millisecond
	}
	if cfg.ElectionTicks == 0 {
		cfg.ElectionTicks = 30
	}
	if cfg.ElectionTicks < 2 || cfg.ElectionTicks > 1000 {
		return nil, fmt.Errorf("Raft election ticks must be between 2 and 1000")
	}
	if cfg.SnapshotEntries == 0 {
		cfg.SnapshotEntries = 1000
	}
	if cfg.MaxSnapshotBytes <= 0 {
		cfg.MaxSnapshotBytes = 512 << 20
	}
	if cfg.MaxSnapshotBytes > 1<<40 {
		return nil, fmt.Errorf("snapshot budget cannot exceed 1 TiB")
	}
	disk, existing, err := openStorage(cfg.Dir, cfg.ID, cfg.ClusterID)
	if err != nil {
		return nil, err
	}
	minimum, err := disk.minimumProtocol()
	if err != nil || minimum > MaxProtocolVersion {
		disk.Close()
		return nil, fmt.Errorf("Raft data requires protocol %d: %v", minimum, err)
	}
	cfg.Protocol = max(cfg.Protocol, minimum)
	applied, err := machine.Applied()
	if err != nil {
		disk.Close()
		return nil, err
	}
	if !existing && applied > 0 {
		disk.Close()
		return nil, fmt.Errorf("application checkpoint exists without its Raft log; replace this replica using a fresh node ID and empty directories")
	}
	snapshot, err := disk.Snapshot()
	if err != nil {
		disk.Close()
		return nil, err
	}
	var snapshotPeers map[uint64]string
	var snapshotRetired []uint64
	if snapshot.Metadata.Index > 0 {
		envelope, decodeErr := decodeSnapshot(snapshot.Data)
		if decodeErr != nil {
			disk.Close()
			return nil, decodeErr
		}
		// Pending snapshots are verified by restoreSnapshot before installation.
		if envelope.File != nil && snapshot.Metadata.Index <= applied {
			if err := validateSnapshotFile(cfg.Dir, snapshot.Metadata.Index, *envelope.File); err != nil {
				disk.Close()
				return nil, err
			}
		}
		snapshotPeers = envelope.Peers
		snapshotRetired = envelope.Retired
	}
	if snapshot.Metadata.Index > applied {
		if err := restoreSnapshot(parent, machine, cfg.Dir, snapshot); err != nil {
			disk.Close()
			return nil, err
		}
		applied = snapshot.Metadata.Index
	}
	cleanupOrphans, cleanupErr := pruneSnapshotFiles(cfg.Dir, snapshot, true)
	hard, _, err := disk.InitialState()
	if err != nil {
		disk.Close()
		return nil, err
	}
	if existing && applied > hard.Commit {
		disk.Close()
		return nil, fmt.Errorf("application checkpoint %d exceeds durable Raft commit %d", applied, hard.Commit)
	}
	ctx, cancel := context.WithCancel(parent)
	n := &Node{cfg: cfg, disk: disk, machine: machine, ctx: ctx, cancel: cancel, stateChanged: make(chan struct{}), appliedChanged: make(chan struct{}), proposals: make(map[string]chan result), readWake: make(chan struct{}, 1), peers: make(map[uint64]string), senders: make(map[uint64]peerSender), controlSenders: make(map[uint64]peerSender), application: make(chan applicationBatch), snapshotRequests: make(chan snapshotRequest), snapshotProbes: make(chan snapshotProbe)}
	n.metrics = observability.NewOperationMetrics()
	n.snapshotCleanupWake = make(chan struct{}, 1)
	n.snapshotCleanupFailure = cleanupErr
	n.scheduleSnapshotCleanup(snapshot.Metadata.Index)
	n.observeSnapshot(snapshot)
	n.applied.Store(applied)
	n.committed.Store(hard.Commit)
	for id, address := range cfg.Peers {
		n.peers[id] = address
	}
	for id, address := range snapshotPeers {
		n.peers[id] = address
	}
	if err := n.loadPeers(); err != nil {
		cancel()
		disk.Close()
		return nil, err
	}
	// Recover snapshots saved by versions that persisted peers separately.
	if len(snapshotPeers) > 0 && disk.confIndex <= snapshot.Metadata.Index {
		if err := n.installPeers(snapshotPeers); err != nil {
			cancel()
			disk.Close()
			return nil, err
		}
	}
	if err := n.installRetired(snapshotRetired, snapshot.Metadata.Index); err != nil {
		cancel()
		disk.Close()
		return nil, err
	}
	if _, err := n.retiredMembers(); err != nil {
		cancel()
		disk.Close()
		return nil, err
	}
	n.client = newTransportClient()
	controlTimeout := min(5*time.Second, max(time.Second, cfg.Tick*time.Duration(cfg.ElectionTicks)/2))
	n.controlClient = transportClient{&http.Client{
		Timeout:       controlTimeout,
		Transport:     n.client.Transport,
		CheckRedirect: n.client.CheckRedirect,
	}}
	n.receiveSnapshotSlots = make(chan struct{}, 2)
	n.receiveLargeMessage = make(chan struct{}, 1)
	maxSizePerMsg := cfg.MaxSizePerMsg
	if maxSizePerMsg == 0 {
		maxSizePerMsg = 1 << 20
	}
	maxCommitted := cfg.MaxCommittedSizePerReady
	if maxCommitted == 0 {
		maxCommitted = 4 << 20
	}
	maxInflight := cfg.MaxInflightMsgs
	if maxInflight <= 0 {
		maxInflight = 64
	}
	rc := &raft.Config{ID: cfg.ID, ElectionTick: cfg.ElectionTicks, HeartbeatTick: 1, Storage: disk, Applied: applied, MaxSizePerMsg: maxSizePerMsg, MaxCommittedSizePerReady: maxCommitted, MaxInflightMsgs: maxInflight, MaxUncommittedEntriesSize: uint64(n.applyBacklogBytes()), CheckQuorum: true, PreVote: true, DisableProposalForwarding: true, ReadOnlyOption: raft.ReadOnlySafe, StepDownOnRemoval: true}
	if existing || !cfg.Bootstrap {
		n.raft = raft.RestartNode(rc)
	} else {
		var peers []raft.Peer
		if cfg.Bootstrap {
			validCount := len(cfg.Peers) >= 3 && len(cfg.Peers)%2 == 1
			if cfg.AllowSingleNode && len(cfg.Peers) == 1 {
				validCount = true
			}
			if !validCount {
				cancel()
				disk.Close()
				return nil, fmt.Errorf("bootstrap requires an odd number of voting nodes (at least 3, or 1 with AllowSingleNode)")
			}
			for id := range cfg.Peers {
				peers = append(peers, raft.Peer{ID: id})
			}
		}
		sort.Slice(peers, func(i, j int) bool { return peers[i].ID < peers[j].ID })
		n.raft = raft.StartNode(rc, peers)
	}
	n.observeDiagnostics()
	n.workers.Add(7)
	go n.run()
	go n.readIndexLoop()
	go n.applyLoop()
	go n.snapshotCleanupLoop(cleanupOrphans)
	go n.diagnosticsLoop()
	go n.snapshotHandoffLoop()
	go func() {
		defer n.workers.Done()
		ticker := time.NewTicker(cfg.Tick)
		defer ticker.Stop()
		var lastDrainHandoff time.Time
		for {
			select {
			case now := <-ticker.C:
				n.raft.Tick()
				if n.draining.Load() && n.LeaderID() == n.cfg.ID && now.Sub(lastDrainHandoff) >= cfg.Tick*time.Duration(cfg.ElectionTicks) {
					lastDrainHandoff = now
					n.handoffDrainedLeadership()
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	return n, nil
}

func (n *Node) validateClusterProtocol(ctx context.Context) error {
	n.protocolMu.Lock()
	defer n.protocolMu.Unlock()
	if n.protocolValidated.Load() {
		return nil
	}
	minimum, err := n.disk.minimumProtocol()
	if err != nil {
		return err
	}
	// A durable command already records activation by a checked leader.
	// Requiring an offline voter again would defeat majority failover.
	if minimum < n.protocolVersion() {
		status := n.raft.Status()
		members := status.Config.Voters.IDs()
		if n.protocolVersion() >= 6 {
			// Protocol 6 enables a background writer on every eligible leader.
			// Each replica must run the protocol before it can take over.
			for id := range status.Progress {
				members[id] = struct{}{}
			}
		}
		for id := range members {
			if id == n.cfg.ID {
				continue
			}
			probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			peer, err := n.peerStatus(probeCtx, id)
			cancel()
			if err != nil || max(peer.Protocol, peer.MaxProtocol) < n.protocolVersion() {
				return fmt.Errorf("%w: upgrade every voter before activating protocol %d (peer %d: %v)", ErrUnavailable, n.protocolVersion(), id, err)
			}
			if n.protocolVersion() >= 6 && peer.Protocol < n.protocolVersion() {
				return fmt.Errorf("%w: configure every replica for protocol %d before activation (peer %d runs protocol %d)", ErrUnavailable, n.protocolVersion(), id, peer.Protocol)
			}
		}
	}
	n.protocolValidated.Store(true)
	return nil
}

func (n *Node) classifyProposalError(err error) error {
	if !errors.Is(err, raft.ErrProposalDropped) {
		return err
	}
	if availErr := n.available(true); availErr != nil {
		return availErr
	}
	status := n.raft.Status()
	if status.RaftState != raft.StateLeader || status.Lead != n.cfg.ID || status.LeadTransferee != 0 {
		return ErrNotLeader
	}
	return fmt.Errorf("%w: %v", ErrUnavailable, err)
}

var (
	randomIDPrefix [8]byte
	randomIDSeq    atomic.Uint64
)

func init() {
	if _, err := rand.Read(randomIDPrefix[:]); err != nil {
		panic(fmt.Sprintf("replication: failed to seed proposal ID prefix: %v", err))
	}
}

func randomID() (string, error) {
	var id [16]byte
	copy(id[:8], randomIDPrefix[:])
	binary.BigEndian.PutUint64(id[8:], randomIDSeq.Add(1))
	return hex.EncodeToString(id[:]), nil
}

func (n *Node) Propose(ctx context.Context, data []byte) ([]byte, error) {
	return n.submitProposal(ctx, data, false, false)
}

func (n *Node) ProposeJSON(ctx context.Context, data []byte) ([]byte, error) {
	return n.submitProposal(ctx, data, true, false)
}

// ProposeSnapshotCleanup admits reclamation and the recovery steps needed to
// reach it without accepting new writes while a snapshot is oversized.
func (n *Node) ProposeSnapshotCleanup(ctx context.Context, data []byte) ([]byte, error) {
	return n.submitProposal(ctx, data, true, true)
}

func (n *Node) submitProposal(ctx context.Context, data []byte, jsonPayload, cleanup bool) (response []byte, err error) {
	finish := n.metrics.Start("proposal")
	defer func() { finish(err) }()
	if err := n.beginProposal(ctx); err != nil {
		return nil, err
	}
	defer n.endProposal()
	return n.propose(ctx, data, jsonPayload, cleanup)
}

func (n *Node) propose(ctx context.Context, data []byte, jsonPayload, cleanup bool) ([]byte, error) {
	if err := n.available(true); err != nil {
		return nil, err
	}

	if n.snapshotFailed.Load() {
		n.mu.Lock()
		snapshotFailure := n.snapshotFailure
		n.mu.Unlock()
		if snapshotFailure != nil {
			if !errors.Is(snapshotFailure, ErrSnapshotTooLarge) {
				return nil, fmt.Errorf("%w: %v; resolve the snapshot error before resuming mutations", ErrUnavailable, snapshotFailure)
			}
			if !cleanup {
				return nil, fmt.Errorf("%w: %w; resolve the snapshot error before resuming mutations", ErrUnavailable, snapshotFailure)
			}
		}
	}
	if n.protocolVersion() > ProtocolVersion && !n.protocolValidated.Load() {
		if err := n.validateClusterProtocol(ctx); err != nil {
			return nil, err
		}
	}
	id, err := randomID()
	if err != nil {
		return nil, err
	}
	command := proposal{ID: id, Data: data, Protocol: n.protocolVersion()}
	if jsonPayload && command.Protocol >= JSONPayloadProtocol {
		command.Data, command.JSON = nil, json.RawMessage(data)
	}
	payload, err := json.Marshal(command)
	if err != nil {
		return nil, err
	}
	if len(payload) > MaxProposalBytes {
		return nil, fmt.Errorf("Raft proposal exceeds64MiB encoded budget")
	}
	bytes := int64(len(payload))
	if n.proposalBytes.Add(bytes) > 64<<20 {
		n.proposalBytes.Add(-bytes)
		return nil, fmt.Errorf("%w: pending proposals exceed 64 MiB", ErrUnavailable)
	}
	defer n.proposalBytes.Add(-bytes)
	ch := make(chan result, 1)
	n.mu.Lock()
	n.proposals[id] = ch
	leaderCtx := n.currentLeaderContextLocked()
	n.mu.Unlock()
	defer func() { n.mu.Lock(); delete(n.proposals, id); n.mu.Unlock() }()
	submitCtx, cancelSubmit := context.WithCancel(ctx)
	stopLeaderWatch := context.AfterFunc(leaderCtx, cancelSubmit)
	err = n.raft.Propose(submitCtx, payload)
	stopLeaderWatch()
	cancelSubmit()
	if err != nil {
		select {
		case result := <-ch:
			return result.data, result.err
		default:
		}
		if errors.Is(err, raft.ErrProposalDropped) {
			return nil, n.classifyProposalError(err)
		}
		if ctx.Err() != nil {
			return nil, fmt.Errorf("%w: %w", ErrOutcomeUnknown, ctx.Err())
		}
		if availErr := n.availableState(true, false); availErr != nil {
			return nil, fmt.Errorf("%w: %v", ErrOutcomeUnknown, availErr)
		}
		return nil, fmt.Errorf("%w: %w", ErrOutcomeUnknown, err)
	}
	return n.waitProposalResult(ctx, ch)
}

func (n *Node) currentLeaderContext() context.Context {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentLeaderContextLocked()
}

func (n *Node) currentLeaderContextLocked() context.Context {
	if n.leader.Load() != n.cfg.ID || n.draining.Load() || n.failure != nil || n.ctx.Err() != nil {
		if n.leaderCancel != nil {
			n.leaderCancel()
			n.leaderCancel = nil
			n.leaderCtx = nil
		}
		cancelled, cancel := context.WithCancel(n.ctx)
		cancel()
		return cancelled
	}
	if n.leaderCtx == nil {
		n.leaderCtx, n.leaderCancel = context.WithCancel(n.ctx)
	}
	return n.leaderCtx
}

func (n *Node) waitProposalResult(ctx context.Context, ch <-chan result) ([]byte, error) {
	for {
		select {
		case res := <-ch:
			return res.data, res.err
		default:
		}
		n.mu.Lock()
		changed := n.stateChanged
		n.mu.Unlock()
		if err := n.availableState(true, false); err != nil {
			select {
			case res := <-ch:
				return res.data, res.err
			default:
			}
			return nil, fmt.Errorf("%w: %v", ErrOutcomeUnknown, err)
		}
		select {
		case res := <-ch:
			return res.data, res.err
		case <-changed:
		case <-ctx.Done():
			select {
			case res := <-ch:
				return res.data, res.err
			default:
			}
			return nil, fmt.Errorf("%w: %w", ErrOutcomeUnknown, ctx.Err())
		case <-n.ctx.Done():
			select {
			case res := <-ch:
				return res.data, res.err
			default:
			}
			return nil, fmt.Errorf("%w: %w", ErrOutcomeUnknown, n.available(false))
		}
	}
}

func (n *Node) ReadBarrier(ctx context.Context) (err error) {
	finish := n.metrics.Start("read_barrier")
	defer func() { finish(err) }()
	index, err := n.readIndex(ctx)
	if err != nil {
		return err
	}
	if n.applied.Load() >= index {
		return n.availableState(true, false)
	}
	for {
		n.mu.Lock()
		changed := n.stateChanged
		appliedChanged := n.appliedChanged
		n.mu.Unlock()
		if n.applied.Load() >= index {
			return n.availableState(true, false)
		}
		select {
		case <-appliedChanged:
		case <-changed:
			if err := n.availableState(true, false); err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		case <-n.ctx.Done():
			return n.available(false)
		}
	}
}

// QuorumBarrier checks current leadership without waiting for application.
// It keeps the entry point available during maintenance; graph operations
// must still use ReadBarrier before accessing the state machine.
func (n *Node) QuorumBarrier(ctx context.Context) (err error) {
	finish := n.metrics.Start("quorum_barrier")
	defer func() { finish(err) }()
	if _, err := n.readIndex(ctx); err != nil {
		return err
	}
	return n.available(true)
}

func (n *Node) Healthy() error {
	return n.available(false)
}

func (n *Node) Peers() map[uint64]string {
	n.peerMu.RLock()
	defer n.peerMu.RUnlock()
	return maps.Clone(n.peers)
}

func (n *Node) available(leader bool) error {
	return n.availableState(leader, true)
}

func (n *Node) applicationBacklogBytes() int64 {
	backlog := n.committedEntryBytes.Load() - n.appliedEntryBytes.Load()
	if backlog < 0 {
		return 0
	}
	return backlog
}

func (n *Node) availableState(leader, checkBacklog bool) error {
	if n.failed.Load() {
		n.mu.Lock()
		failure := n.failure
		n.mu.Unlock()
		if failure != nil {
			return fmt.Errorf("%w: %v", ErrUnavailable, failure)
		}
	}
	if n.ctx.Err() != nil {
		return ErrUnavailable
	}
	// Request deadlines must not wait on Raft's synchronous status channel.
	// Application can advance between the two atomic progress observations.
	committed := n.committed.Load()
	lagLimit := n.applyLagLimit()
	backlogLimit := n.applyBacklogBytes()
	if leader && checkBacklog && (committed-min(committed, n.applied.Load()) > lagLimit || n.applicationBacklogBytes() > backlogLimit) {
		return fmt.Errorf("%w: application backlog exceeds %d entries or %d bytes", ErrUnavailable, lagLimit, backlogLimit)
	}
	if leader && (n.leader.Load() != n.cfg.ID || n.draining.Load()) {
		return ErrNotLeader
	}
	return nil
}

func (n *Node) fail(err error) {
	n.mu.Lock()
	if n.failure == nil {
		n.failure = err
		n.failed.Store(true)
	}
	n.signalStateChangedLocked()
	n.mu.Unlock()
	n.cancel()
}

func (n *Node) run() {
	defer n.workers.Done()
	defer n.raft.Stop()
	var pending applicationBatch
	accountedIndex := n.applied.Load()
	var lastTerm uint64
	if hs, _, err := n.disk.InitialState(); err == nil {
		lastTerm = hs.Term
	}
	for {
		var application chan applicationBatch
		var next applicationBatch
		if pending.last > 0 || !raft.IsEmptySnap(pending.snapshot) {
			application = n.application
			next = pending
		}
		select {
		case application <- next:
			pending = applicationBatch{}
		case <-n.ctx.Done():
			return
		case request := <-n.snapshotRequests:
			finish := n.metrics.Start("snapshot_persist")
			snapshot, err := n.disk.CreateSnapshot(request.index, &request.conf, request.data)
			if err == nil {
				// Retain a bounded trailing log window behind the snapshot so
				// slightly lagging followers catch up via MsgApp instead of
				// triggering repeated full-snapshot transfers.
				retainTail := n.retainLogTail()
				compactThrough := request.index
				if request.index > retainTail {
					compactThrough = request.index - retainTail
				}
				err = n.disk.saveSnapshot(snapshot, compactThrough)
			}
			observed := err
			if errors.Is(err, raft.ErrSnapOutOfDate) {
				observed = nil
				n.metrics.Event("snapshot_superseded")
			}
			finish(observed)
			if err == nil {
				n.observeSnapshot(snapshot)
				n.scheduleSnapshotCleanup(snapshot.Metadata.Index)
			}
			request.done <- err
			if errors.Is(err, raft.ErrSnapOutOfDate) {
				continue
			}
			if err != nil {
				n.fail(err)
				return
			}
		case ready := <-n.raft.Ready():
			var envelope *snapshotEnvelope
			if !raft.IsEmptySnap(ready.Snapshot) {
				decoded, err := decodeSnapshot(ready.Snapshot.Data)
				if err != nil {
					n.fail(err)
					return
				}
				envelope = &decoded
			}
			finish := n.metrics.Start("persist")
			err := n.disk.save(ready, envelope)
			finish(err)
			if err != nil {
				n.fail(err)
				return
			}
			if !raft.IsEmptyHardState(ready.HardState) {
				n.committed.Store(ready.HardState.Commit)
				if ready.HardState.Term != 0 && ready.HardState.Term != lastTerm {
					if lastTerm != 0 {
						n.cancelReadIndexForLeadershipLoss()
						n.signalChanged()
					}
					lastTerm = ready.HardState.Term
				}
			}
			if envelope != nil {
				if err := n.cacheRetired(envelope.Retired, ready.Snapshot.Metadata.Index); err != nil {
					n.fail(err)
					return
				}
				n.scheduleSnapshotCleanup(ready.Snapshot.Metadata.Index)
				n.snapshotIndex.Store(ready.Snapshot.Metadata.Index)
				n.snapshotBytes.Store(snapshotPayloadBytes(ready.Snapshot.Data, envelope))
				n.peerMu.Lock()
				for _, id := range envelope.Retired {
					n.stopPeerSenders(id)
				}
				for id, address := range envelope.Peers {
					n.peers[id] = address
				}
				n.peerMu.Unlock()
			}
			if ready.SoftState != nil {
				if n.leader.Swap(ready.SoftState.Lead) != ready.SoftState.Lead {
					n.leaderChanges.Add(1)
					if ready.SoftState.Lead != n.cfg.ID {
						n.cancelReadIndexForLeadershipLoss()
					}
				}
				n.signalChanged()
			}
			for _, state := range ready.ReadStates {
				if state.Index != 0 {
					n.completeReadIndex(string(state.RequestCtx), state.Index, nil)
				}
			}
			conf, confIndex := n.disk.confState()
			prevConfIndex := confIndex
			configurationChanged := false
			var membershipResults []membershipResult
			var peerChanges []pendingPeerChange
			pendingRetired := map[uint64]uint64{}
			for _, entry := range ready.CommittedEntries {
				switch entry.Type {
				case raftpb.EntryConfChange:
					if entry.Index <= confIndex {
						continue
					}
					var change raftpb.ConfChange
					if err := change.Unmarshal(entry.Data); err != nil {
						n.fail(err)
						return
					}
					conf = *n.raft.ApplyConfChange(change)
					confIndex = entry.Index
				case raftpb.EntryConfChangeV2:
					// Membership is durable independently of the graph checkpoint.
					// Replaying an older add/promote/remove against a later saved
					// configuration can resurrect a member or demote a voter.
					if entry.Index <= confIndex {
						continue
					}
					var change raftpb.ConfChangeV2
					if err := change.Unmarshal(entry.Data); err != nil {
						n.fail(err)
						return
					}
					var outcome membershipResult
					var peerChange *memberChange
					var err error
					conf, outcome, peerChange, err = n.applyMembership(change, conf, entry.Index, pendingRetired)
					if err != nil {
						n.fail(err)
						return
					}
					if outcome.err == nil {
						configurationChanged = true
						if minProto, err := n.disk.minimumProtocol(); err != nil || minProto < n.protocolVersion() {
							n.protocolValidated.Store(false)
						}
					}
					membershipResults = append(membershipResults, outcome)
					if peerChange != nil {
						peerChanges = append(peerChanges, pendingPeerChange{change: *peerChange, index: entry.Index})
					}
					confIndex = entry.Index
				}
			}
			if confIndex != prevConfIndex || len(peerChanges) > 0 {
				var fallbackPeers map[uint64]string
				if len(peerChanges) > 0 {
					n.peerMu.RLock()
					fallbackPeers = maps.Clone(n.peers)
					n.peerMu.RUnlock()
				}
				finish := n.metrics.Start("configuration_persist")
				err := n.disk.saveConfWithMembership(conf, confIndex, fallbackPeers, peerChanges)
				finish(err)
				if err != nil {
					n.fail(err)
					return
				}
				if len(peerChanges) > 0 {
					if err := n.applyPeerChangesInMemory(peerChanges); err != nil {
						n.fail(err)
						return
					}
				}
			}
			if len(ready.Messages) > 0 {
				n.send(ready.Messages)
			}
			if len(ready.CommittedEntries) > 0 || !raft.IsEmptySnap(ready.Snapshot) {
				// Only retain positions in the durable log. A slow application
				// cannot grow an in-memory queue or stop persisted Raft heartbeats.
				if !raft.IsEmptySnap(ready.Snapshot) {
					accountedIndex = max(accountedIndex, ready.Snapshot.Metadata.Index)
					pending = applicationBatch{
						snapshot:          ready.Snapshot,
						snapshotBaseBytes: n.committedEntryBytes.Load(),
					}
				}
				if len(ready.CommittedEntries) > 0 {
					var addedBytes int64
					for _, entry := range ready.CommittedEntries {
						if entry.Index > accountedIndex {
							addedBytes += int64(len(entry.Data))
							accountedIndex = entry.Index
						}
					}
					if addedBytes > 0 {
						n.committedEntryBytes.Add(addedBytes)
					}
					if pending.first == 0 {
						pending.first = ready.CommittedEntries[0].Index
					}
					pending.last = ready.CommittedEntries[len(ready.CommittedEntries)-1].Index
				}
				pending.conf = conf
				pending.confIndex = confIndex
				pending.configurationChanged = pending.configurationChanged || configurationChanged
			}
			n.raft.Advance()
			// A reply can trigger the next change immediately. Advance must
			// clear Raft's pending configuration before that proposal arrives.
			for _, outcome := range membershipResults {
				n.mu.Lock()
				ch := n.proposals[outcome.id]
				n.mu.Unlock()
				if ch != nil {
					ch <- result{err: outcome.err}
				}
			}
		}
	}
}

func (n *Node) applyLoop() {
	defer n.workers.Done()
	lastSnapshot, _ := n.disk.Snapshot()
	snapshotIndex := lastSnapshot.Metadata.Index
	var building chan snapshotBuild
	var probe *snapshotProbe
	finishProbe := func(err error) {
		if probe != nil && (err != nil || snapshotIndex >= probe.Index) {
			probe.done <- err
			probe = nil
		}
	}
	lastConf, persistedConfIndex := n.disk.confState()
	if len(lastConf.Voters) == 0 {
		lastConf = lastSnapshot.Metadata.ConfState
	}
	minSnapshotIndex := persistedConfIndex
	var configurationIndex uint64
	if persistedConfIndex > snapshotIndex {
		// Only dynamic membership changes (EntryConfChangeV2) require an
		// immediate post-change snapshot; initial bootstrap EntryConfChange
		// entries must still respect SnapshotEntries across restarts.
		if entries, err := n.disk.Entries(persistedConfIndex, persistedConfIndex+1, 1<<20); err == nil && len(entries) == 1 && entries[0].Type == raftpb.EntryConfChangeV2 {
			configurationIndex = persistedConfIndex
		}
	}
	retry := time.NewTicker(5 * time.Second)
	defer retry.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case request := <-n.snapshotProbes:
			if err := request.ctx.Err(); err != nil {
				request.done <- err
				continue
			}
			if err := n.validateSnapshotProbe(request); err != nil {
				request.done <- err
				continue
			}
			if probe != nil {
				if probe.ctx.Err() == nil {
					request.done <- ErrUnavailable
					continue
				}
				finishProbe(probe.ctx.Err())
			}
			probe = &request
			finishProbe(nil)
		case built := <-building:
			building = nil
			if built.request.index <= snapshotIndex {
				if built.err == nil {
					n.scheduleSnapshotCleanup(snapshotIndex)
				}
				finishProbe(nil)
				break
			}
			if built.err != nil {
				// Construction has not published a snapshot or compacted the log.
				// Keep the durable state, block mutations and retry preparation.
				// Persistence and restore errors still stop the node below.
				n.recordSnapshotFailure(built.err, built.request.index)
				finishProbe(built.err)
				continue
			}
			select {
			case n.snapshotRequests <- built.request:
			case <-n.ctx.Done():
				return
			}
			select {
			case err := <-built.request.done:
				if err != nil && !errors.Is(err, raft.ErrSnapOutOfDate) {
					n.fail(err)
					return
				}
				if err == nil {
					snapshotIndex = built.request.index
					n.recordSnapshotFailure(nil, 0)
				} else {
					if latest, snapErr := n.disk.Snapshot(); snapErr == nil && latest.Metadata.Index > snapshotIndex {
						snapshotIndex = latest.Metadata.Index
					}
					if latestConf, confIdx := n.disk.confState(); confIdx > minSnapshotIndex {
						minSnapshotIndex = confIdx
						if len(latestConf.Voters) > 0 {
							lastConf = latestConf
						}
					}
					if snapshotIndex >= built.request.index {
						n.scheduleSnapshotCleanup(snapshotIndex)
					}
				}
				finishProbe(nil)
			case <-n.ctx.Done():
				return
			}
		case <-retry.C:
			n.mu.Lock()
			failed := n.snapshotFailure != nil
			n.mu.Unlock()
			if applied := n.applied.Load(); failed && building == nil && applied > snapshotIndex && applied >= minSnapshotIndex {
				var err error
				building, err = n.startSnapshot(lastConf)
				if err != nil {
					n.recordSnapshotFailure(err, applied)
				}
			}
			continue
		case batch := <-n.application:
			if len(batch.conf.Voters) > 0 {
				lastConf = batch.conf
			}
			if batch.confIndex > minSnapshotIndex {
				minSnapshotIndex = batch.confIndex
			}
			if !raft.IsEmptySnap(batch.snapshot) {
				if batch.snapshot.Metadata.Index > n.applied.Load() {
					finish := n.metrics.Start("snapshot_restore")
					err := restoreSnapshot(n.ctx, n.machine, n.cfg.Dir, batch.snapshot)
					finish(err)
					if err != nil {
						n.fail(err)
						return
					}
					n.appliedEntryBytes.Store(batch.snapshotBaseBytes)
					n.progress(batch.snapshot.Metadata.Index)
					snapshotIndex = batch.snapshot.Metadata.Index
					if snapshotIndex > minSnapshotIndex {
						minSnapshotIndex = snapshotIndex
					}
					n.recordSnapshotFailure(nil, 0)
					finishProbe(nil)
				} else if batch.snapshotBaseBytes > n.appliedEntryBytes.Load() {
					n.appliedEntryBytes.Store(batch.snapshotBaseBytes)
				}
			}
			for first := max(batch.first, n.applied.Load()+1); first <= batch.last; {
				entries, err := n.disk.Entries(first, batch.last+1, 4<<20)
				if errors.Is(err, raft.ErrCompacted) {
					// A received snapshot superseded this range while applying it.
					// The run loop will deliver that snapshot next.
					break
				}
				if err != nil {
					n.fail(err)
					return
				}
				var loadedBytes int64
				for _, entry := range entries {
					loadedBytes += int64(len(entry.Data))
				}
				n.inMemoryApplyBytes.Add(loadedBytes)
				if err := n.applyEntries(entries); err != nil {
					n.fail(err)
					return
				}
				first = entries[len(entries)-1].Index + 1
			}
			if batch.configurationChanged {
				configurationIndex = batch.last
			}
		}
		// A configuration applied during a build still needs its own snapshot,
		// even when no further proposals arrive to reach SnapshotEntries.
		if probe != nil && probe.ctx.Err() != nil {
			finishProbe(probe.ctx.Err())
		}
		n.mu.Lock()
		snapshotFailed := n.snapshotFailure != nil
		n.mu.Unlock()
		applied := n.applied.Load()
		if building == nil && applied >= minSnapshotIndex && applied >= snapshotIndex &&
			(probe != nil || (!snapshotFailed && (applied-snapshotIndex >= n.cfg.SnapshotEntries || configurationIndex > snapshotIndex))) {
			var err error
			building, err = n.startSnapshot(lastConf)
			if err != nil {
				n.recordSnapshotFailure(err, applied)
				finishProbe(err)
			}
		}
	}
}

func (n *Node) progress(index uint64) {
	n.applied.Store(index)
	n.signalAppliedChanged()
}

func (n *Node) signalAppliedChanged() {
	n.mu.Lock()
	if n.appliedChanged != nil {
		close(n.appliedChanged)
		n.appliedChanged = make(chan struct{})
	}
	n.mu.Unlock()
}

func (n *Node) signalStateChangedLocked() {
	if n.leaderCancel != nil && (n.leader.Load() != n.cfg.ID || n.draining.Load() || n.failure != nil) {
		n.leaderCancel()
		n.leaderCancel = nil
		n.leaderCtx = nil
	}
	if n.stateChanged != nil {
		close(n.stateChanged)
		n.stateChanged = make(chan struct{})
	}
}

func (n *Node) signalChanged() {
	n.mu.Lock()
	n.signalStateChangedLocked()
	n.mu.Unlock()
}

func (n *Node) Close() error {
	n.cancel()
	n.workers.Wait()
	for _, sender := range n.senders {
		drainPackets(sender.queue)
	}
	for _, sender := range n.controlSenders {
		drainPackets(sender.queue)
	}
	n.client.CloseIdleConnections()
	return n.disk.Close()
}
