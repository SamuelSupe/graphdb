package raft

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
)

type StoreConfig struct {
	NodeID, DataDir, AuthToken, BackupPrefix string
	ClusterID                                string
	Peers                                    []Peer
	ClientTLSConfig                          *tls.Config
	Transport                                Transport
	HeartbeatInterval, ElectionMin           time.Duration
	ElectionMax, SweepInterval               time.Duration
	SnapshotInterval                         time.Duration
	SnapshotThreshold                        uint64
	SnapshotChunkBytes                       int
	SnapshotRetentionCount                   int
	MaxBatchEntries                          int
	MaxBatchBytes                            int
	MaxCommandBytes                          int
	MaxStreamSnapshotBytes                   int64
	WatchRingSize                            int
	WatchChannelBuffer                       int
	MaxSnapshotDecompressedBytes             int64
	DisableReadLease                         bool
	AllowFollowerWatch                       bool
	BackupStore                              engine.BlobBackupStore
	OnLeaderChange                           func(isLeader bool, term uint64)
}

type engineFSMAdapter struct{ eng *engine.Engine }

func (a engineFSMAdapter) Apply(data []byte, emitWatch bool) any {
	cmd, err := engine.DecodeFSMCommand(data)
	if err != nil {
		return engine.FSMResult{Err: err}
	}
	return a.eng.ApplyFSMCommand(cmd, emitWatch)
}
func (a engineFSMAdapter) ApplyBatch(cmds [][]byte, emitWatch bool) []any {
	res := a.eng.ApplyFSMBatch(cmds, emitWatch)
	out := make([]any, len(res))
	for i := range res {
		out[i] = res[i]
	}
	return out
}
func (a engineFSMAdapter) Snapshot() ([]byte, error) {
	raw, _, err := a.eng.SnapshotRaw(context.Background())
	return raw, err
}
func (a engineFSMAdapter) ValidateSnapshot(data []byte) error {
	_, err := engine.DecodeSnapshot(data)
	return err
}
func (a engineFSMAdapter) Restore(data []byte) error { return a.eng.RestoreSnapshot(data) }

type Store struct {
	cfg       StoreConfig
	eng       *engine.Engine
	node      *Node
	transport Transport
	bgCancel  context.CancelFunc
	bgDone    chan struct{}
}

func OpenStore(cfg StoreConfig) (*Store, error) {
	eng, err := engine.Open(engine.Config{
		Storage: engine.StorageMemory, DisableBackgroundLoop: true, DisableS3AutoLifecycle: true,
		BackupStore: cfg.BackupStore, BackupPrefix: cfg.BackupPrefix, SnapshotRetentionCount: cfg.SnapshotRetentionCount,
		WatchRingSize: cfg.WatchRingSize, WatchChannelBuffer: cfg.WatchChannelBuffer,
		MaxSnapshotDecompressedBytes: cfg.MaxSnapshotDecompressedBytes,
	})
	if err != nil {
		return nil, err
	}
	tr := cfg.Transport
	if tr == nil {
		tr = NewHTTPTransport(cfg.AuthToken, cfg.ClientTLSConfig, 3*time.Second)
	}
	var nodeRef atomic.Pointer[Node]
	node, err := NewNode(NodeConfig{
		ID: cfg.NodeID, Peers: cfg.Peers, DataDir: cfg.DataDir, Transport: tr,
		FSM: engineFSMAdapter{eng: eng}, HeartbeatInterval: cfg.HeartbeatInterval,
		ElectionMin: cfg.ElectionMin, ElectionMax: cfg.ElectionMax,
		SnapshotThreshold: cfg.SnapshotThreshold, SnapshotChunkBytes: cfg.SnapshotChunkBytes,
		MaxBatchEntries: cfg.MaxBatchEntries, MaxBatchBytes: cfg.MaxBatchBytes,
		MaxCommandBytes: cfg.MaxCommandBytes, MaxStreamSnapshotBytes: cfg.MaxStreamSnapshotBytes,
		DisableReadLease: cfg.DisableReadLease, AllowFollowerWatch: cfg.AllowFollowerWatch,
		OnLeaderChange: func(isLeader bool, term uint64) {
			if !isLeader {
				// Only close watchers if this node is still not leader (or term has not
				// moved on to a newer leadership term), preventing delayed async callbacks
				// from killing freshly attached watchers after re-election.
				closeWatchers := func() {
					if cfg.AllowFollowerWatch {
						eng.CloseLeaderOnlyWatchers()
					} else {
						eng.CloseAllWatchers()
					}
				}
				if cur := nodeRef.Load(); cur == nil {
					closeWatchers()
				} else {
					role, liveTerm, _, _, _, _ := cur.Status()
					if role != RoleLeader || liveTerm <= term {
						closeWatchers()
					}
				}
			}
			if cfg.OnLeaderChange != nil {
				cfg.OnLeaderChange(isLeader, term)
			}
		},
	})
	if err == nil {
		nodeRef.Store(node)
	}
	if err != nil {
		if closer, ok := tr.(interface{ Close() }); ok {
			closer.Close()
		}
		_ = eng.Close()
		return nil, err
	}
	bgCtx, cancel := context.WithCancel(context.Background())
	s := &Store{cfg: cfg, eng: eng, node: node, transport: tr, bgCancel: cancel, bgDone: make(chan struct{})}
	go s.leaderBackgroundLoop(bgCtx)
	return s, nil
}

func (s *Store) Node() *Node            { return s.node }
func (s *Store) Engine() *engine.Engine { return s.eng }
func (s *Store) ClusterMembers() []Peer { return s.node.Members() }
func (s *Store) AddLearner(ctx context.Context, id, endpoint string) error {
	return s.node.AddLearner(ctx, id, endpoint)
}
func (s *Store) PromoteVoter(ctx context.Context, id string) error {
	return s.node.PromoteVoter(ctx, id)
}
func (s *Store) RemoveNode(ctx context.Context, id string) error {
	return s.node.RemoveNode(ctx, id)
}
func (s *Store) HandlePreVote(r VoteRequest) VoteResponse     { return s.node.HandlePreVote(r) }
func (s *Store) HandleRequestVote(r VoteRequest) VoteResponse { return s.node.HandleRequestVote(r) }
func (s *Store) HandleAppendEntries(r AppendEntriesRequest) AppendEntriesResponse {
	return s.node.HandleAppendEntries(r)
}
func (s *Store) HandleInstallSnapshot(r InstallSnapshotRequest) InstallSnapshotResponse {
	return s.node.HandleInstallSnapshot(r)
}

func (s *Store) requireLeader() error {
	if !s.node.IsLeader() {
		return &coord.NotLeaderError{LeaderEndpoint: s.node.LeaderEndpoint()}
	}
	return nil
}

func (s *Store) proposeFSM(ctx context.Context, cmd engine.FSMCommand) (engine.FSMResult, error) {
	if cmd.ProposedAt.IsZero() {
		cmd.ProposedAt = time.Now().UTC()
	}
	raw, err := s.node.Propose(ctx, engine.EncodeFSMCommand(cmd))
	if err != nil {
		return engine.FSMResult{}, err
	}
	res, ok := raw.(engine.FSMResult)
	if !ok {
		return engine.FSMResult{}, fmt.Errorf("coord raft: unexpected FSM result %T", raw)
	}
	return res, res.Err
}

func (s *Store) Get(ctx context.Context, key string) (coord.Entry, error) {
	if err := s.node.ReadIndex(ctx); err != nil {
		return coord.Entry{}, err
	}
	return s.eng.Get(ctx, key)
}
func (s *Store) ListPrefix(ctx context.Context, prefix, after string, limit int) ([]coord.Entry, string, error) {
	if err := s.node.ReadIndex(ctx); err != nil {
		return nil, "", err
	}
	return s.eng.ListPrefix(ctx, prefix, after, limit)
}
func (s *Store) CompareAndSwap(ctx context.Context, key string, value []byte, ttl time.Duration, cond coord.CASCondition) (coord.Entry, error) {
	if key == "" {
		return coord.Entry{}, fmt.Errorf("coord: key must not be empty")
	}
	if cond.Ephemeral {
		if err := s.requireLeader(); err != nil {
			return coord.Entry{}, err
		}
		return s.eng.CompareAndSwap(ctx, key, value, ttl, cond)
	}
	res, err := s.proposeFSM(ctx, engine.FSMCommand{Op: engine.FSMOpCAS, Key: key, Value: value, TTL: ttl, Cond: cond})
	return res.Entry, err
}
func (s *Store) DeleteIf(ctx context.Context, key string, cond coord.CASCondition) error {
	_, _, err := s.DeleteIfWithRev(ctx, key, cond)
	return err
}
func (s *Store) DeleteIfWithRev(ctx context.Context, key string, cond coord.CASCondition) (bool, uint64, error) {
	if key == "" {
		return false, 0, coord.ErrNotFound
	}
	if cond.Ephemeral {
		if err := s.requireLeader(); err != nil {
			return false, 0, err
		}
		return s.eng.DeleteIfWithRev(ctx, key, cond)
	}
	res, err := s.proposeFSM(ctx, engine.FSMCommand{Op: engine.FSMOpDelete, Key: key, Cond: cond})
	return res.Deleted, res.Revision, err
}
func (s *Store) AcquireLease(ctx context.Context, ns, owner string, ttl time.Duration) (coord.Lease, error) {
	if ns == "" || owner == "" || ttl <= 0 {
		return coord.Lease{}, fmt.Errorf("coord: namespace, ownerID, and ttl > 0 are required")
	}
	tok, err := engine.NewLeaseToken()
	if err != nil {
		return coord.Lease{}, err
	}
	res, err := s.proposeFSM(ctx, engine.FSMCommand{Op: engine.FSMOpAcquireLease, Namespace: ns, OwnerID: owner, OwnerEndpoint: coord.LeaseOwnerEndpointFromContext(ctx), GeneratedToken: tok, TTL: ttl})
	return res.Lease, err
}
func (s *Store) RenewLease(ctx context.Context, ns, owner, tok string, epoch int64, ttl time.Duration) (coord.Lease, error) {
	if ns == "" || owner == "" || tok == "" || epoch <= 0 {
		return coord.Lease{}, coord.ErrLeaseFenced
	}
	if ttl <= 0 {
		return coord.Lease{}, fmt.Errorf("coord: lease ttl must be > 0")
	}
	res, err := s.proposeFSM(ctx, engine.FSMCommand{Op: engine.FSMOpRenewLease, Namespace: ns, OwnerID: owner, OwnerEndpoint: coord.LeaseOwnerEndpointFromContext(ctx), Token: tok, Epoch: epoch, TTL: ttl})
	return res.Lease, err
}
func (s *Store) ReleaseLease(ctx context.Context, ns, owner, tok string, epoch int64) error {
	if ns == "" || owner == "" || tok == "" || epoch <= 0 {
		return coord.ErrLeaseFenced
	}
	_, err := s.proposeFSM(ctx, engine.FSMCommand{Op: engine.FSMOpReleaseLease, Namespace: ns, OwnerID: owner, Token: tok, Epoch: epoch})
	return err
}
func (s *Store) EnsureMinEpoch(ctx context.Context, ns string, minEpoch int64) error {
	if ns == "" || minEpoch <= 0 {
		return nil
	}
	_, err := s.proposeFSM(ctx, engine.FSMCommand{Op: engine.FSMOpEnsureMinEpoch, Namespace: ns, Epoch: minEpoch})
	return err
}
func (s *Store) GetLease(ctx context.Context, ns string) (coord.Lease, error) {
	if err := s.node.ReadIndex(ctx); err != nil {
		return coord.Lease{}, err
	}
	return s.eng.GetLease(ctx, ns)
}
func (s *Store) ListLeases(ctx context.Context, prefix string) ([]coord.Lease, error) {
	if err := s.node.ReadIndex(ctx); err != nil {
		return nil, err
	}
	return s.eng.ListLeases(ctx, prefix)
}
func (s *Store) Watch(ctx context.Context, prefix string, since uint64) (<-chan coord.WatchEvent, error) {
	if s.cfg.AllowFollowerWatch && coord.AllowFollowerWatchFromContext(ctx) {
		if s.node.HasFreshLeader() {
			return s.eng.Watch(ctx, prefix, since)
		}
		return nil, &coord.NotLeaderError{LeaderEndpoint: s.node.LeaderEndpoint()}
	}
	if err := s.node.ReadIndex(ctx); err != nil {
		return nil, err
	}
	role, term, _, _, _, _ := s.node.Status()
	if role != RoleLeader {
		return nil, &coord.NotLeaderError{LeaderEndpoint: s.node.LeaderEndpoint()}
	}
	// Engine.Watch stops its cleanup goroutine on either cancellation or eviction.
	ch, err := s.eng.Watch(ctx, prefix, since)
	if err != nil {
		return nil, err
	}
	// Re-verify leadership after Watch registration to close the step-down race
	// without leaking the newly registered watcher goroutine.
	role2, term2, _, _, _, _ := s.node.Status()
	if role2 != RoleLeader || term2 != term {
		if s.cfg.AllowFollowerWatch {
			s.eng.CloseLeaderOnlyWatchers()
		} else {
			s.eng.CloseAllWatchers()
		}
		return nil, &coord.NotLeaderError{LeaderEndpoint: s.node.LeaderEndpoint()}
	}
	return ch, nil
}
func (s *Store) Snapshot(ctx context.Context) ([]byte, uint64, error) {
	if err := s.node.ReadIndex(ctx); err != nil {
		return nil, 0, err
	}
	return s.eng.Snapshot(ctx)
}
func (s *Store) Ready(ctx context.Context) error {
	return s.node.ReadIndex(ctx)
}

func (s *Store) Stats(ctx context.Context) (coord.Stats, error) {
	st, err := s.eng.Stats(ctx)
	if err != nil {
		return coord.Stats{}, err
	}
	role, _, _, _, _, _ := s.node.Status()
	st.StorageMode = "raft/" + role.String()
	st.ClusterID = s.cfg.ClusterID
	return st, nil
}

func (s *Store) leaderBackgroundLoop(ctx context.Context) {
	defer close(s.bgDone)
	sw := s.cfg.SweepInterval
	if sw <= 0 {
		sw = 5 * time.Second
	}
	sweepTicker := time.NewTicker(sw)
	defer sweepTicker.Stop()
	var backupCh <-chan time.Time
	if s.cfg.BackupStore != nil && s.cfg.SnapshotInterval > 0 {
		bt := time.NewTicker(s.cfg.SnapshotInterval)
		backupCh = bt.C
		defer bt.Stop()
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-sweepTicker.C:
			if !s.node.IsLeader() {
				continue
			}
			now := time.Now().UTC()
			s.eng.SweepEphemeral(now)
			for _, k := range s.eng.ExpiredKeys(now, 128) {
				if !s.node.IsLeader() || ctx.Err() != nil {
					break
				}
				pCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				_, _ = s.proposeFSM(pCtx, engine.FSMCommand{Op: engine.FSMOpDeleteExpired, Key: k, ProposedAt: now})
				cancel()
			}
		case <-backupCh:
			if s.node.IsLeader() {
				bCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
				_ = s.eng.BackupSnapshotToS3(bCtx)
				cancel()
			}
		}
	}
}

func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	if s.bgCancel != nil {
		s.bgCancel()
		<-s.bgDone
	}
	if s.cfg.BackupStore != nil && s.node.IsLeader() {
		bCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = s.eng.BackupSnapshotToS3(bCtx)
		cancel()
	}
	err := errors.Join(s.node.Close(), s.eng.Close())
	if closer, ok := s.transport.(interface{ Close() }); ok {
		closer.Close()
	}
	return err
}
