package replication

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/buildinfo"
)

// ProtocolVersion identifies command semantics and the base wire protocol.
// Snapshot format 2 is negotiated separately and requires format-2 binaries
// once enabled. Protocol-1 commands remain compatible with the format-1 bridge.
// A new command or an incompatible application change requires a new protocol.
const ProtocolVersion = 1
const MaxProtocolVersion = 15
const protocolHeader = "X-GraphDB-Raft-Protocol"
const raftMessageTypeHeader = "X-GraphDB-Raft-Message-Type"
const raftMessageTypeInlineSnap = "snap-inline-v1"

type PeerStatus struct {
	ID             uint64         `json:"node_id"`
	ClusterID      string         `json:"cluster_id"`
	LeaderID       uint64         `json:"leader_id"`
	Commit         uint64         `json:"commit_index"`
	Applied        uint64         `json:"applied_index"`
	Protocol       int            `json:"protocol_version"`
	Draining       bool           `json:"draining"`
	Ready          bool           `json:"ready"`
	Error          string         `json:"error,omitempty"`
	SnapshotIndex  uint64         `json:"snapshot_index,omitempty"`
	SnapshotError  string         `json:"snapshot_error,omitempty"`
	MaxProtocol    int            `json:"protocol_max,omitempty"`
	SnapshotFormat int            `json:"snapshot_format_max,omitempty"`
	Build          buildinfo.Info `json:"build"`
}

type UpgradeStatus struct {
	NodeID     uint64       `json:"node_id"`
	LeaderID   uint64       `json:"leader_id"`
	Protocol   int          `json:"protocol_version"`
	Safe       bool         `json:"safe_to_restart"`
	CatchingUp bool         `json:"catching_up"`
	Reason     string       `json:"reason,omitempty"`
	Members    []PeerStatus `json:"members"`
}

func (n *Node) protocolCompatible(raw string) bool {
	if raw == "" {
		return n.cfg.AllowLegacyProtocol
	}
	version, err := strconv.Atoi(raw)
	return err == nil && raw == strconv.Itoa(version) && version >= ProtocolVersion && version <= MaxProtocolVersion
}

func (n *Node) protocolVersion() int {
	if n.cfg.Protocol == 0 {
		return ProtocolVersion
	}
	return n.cfg.Protocol
}

func (n *Node) beginProposal(ctx context.Context) error {
	for {
		n.mu.Lock()
		if !n.handoff {
			n.activeProposals++
			n.mu.Unlock()
			return nil
		}
		changed := n.stateChanged
		n.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		case <-n.ctx.Done():
			return ErrUnavailable
		}
	}
}

func (n *Node) endProposal() {
	n.mu.Lock()
	n.activeProposals--
	if n.handoff && n.activeProposals == 0 {
		n.signalStateChangedLocked()
	}
	n.mu.Unlock()
}

func drainAndClose(body io.ReadCloser) {
	if body == nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(body, 4096))
	_ = body.Close()
}

func (n *Node) newPeerRequest(ctx context.Context, method, address, endpoint string, body io.Reader) (*http.Request, error) {
	request, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(address, "/")+endpoint, body)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Authorization", "Bearer "+n.cfg.Token)
	request.Header.Set("X-Raft-Cluster", n.cfg.ClusterID)
	return request, nil
}

func (n *Node) localPeerStatus() PeerStatus {
	n.mu.Lock()
	failure := n.failure
	snapshotFailure := n.snapshotFailure
	n.mu.Unlock()
	raftStatus := n.raft.Status()
	leader := n.leader.Load()
	draining := n.draining.Load()
	status := PeerStatus{
		ID:             n.cfg.ID,
		ClusterID:      n.cfg.ClusterID,
		LeaderID:       leader,
		Commit:         raftStatus.Commit,
		Applied:        n.applied.Load(),
		Protocol:       n.protocolVersion(),
		Draining:       draining,
		Ready:          failure == nil && n.ctx.Err() == nil && leader == n.cfg.ID && !draining,
		SnapshotIndex:  n.snapshotIndex.Load(),
		MaxProtocol:    MaxProtocolVersion,
		SnapshotFormat: 2,
		Build:          buildinfo.Current(),
	}
	if failure != nil {
		status.Error = failure.Error()
	}
	if snapshotFailure != nil {
		status.SnapshotError = snapshotFailure.Error()
	}
	return status
}

func (n *Node) beginHandoff(ctx context.Context) (func(), error) {
	n.mu.Lock()
	n.handoff = true
	n.mu.Unlock()
	release := func() {
		n.mu.Lock()
		n.handoff = false
		n.signalStateChangedLocked()
		n.mu.Unlock()
	}
	for {
		n.mu.Lock()
		active, changed := n.activeProposals, n.stateChanged
		n.mu.Unlock()
		if active == 0 {
			return release, nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			release()
			return nil, ctx.Err()
		case <-n.ctx.Done():
			release()
			return nil, ErrUnavailable
		}
	}
}

func (n *Node) peerStatus(ctx context.Context, id uint64) (PeerStatus, error) {
	n.peerMu.RLock()
	address := n.peers[id]
	n.peerMu.RUnlock()
	request, err := n.newPeerRequest(ctx, http.MethodGet, address, "/raft/status", nil)
	if err != nil {
		return PeerStatus{}, err
	}
	response, err := n.client.Do(request)
	if err != nil {
		return PeerStatus{}, err
	}
	defer drainAndClose(response.Body)
	var status PeerStatus
	if response.StatusCode != http.StatusOK || !n.protocolCompatible(response.Header.Get(protocolHeader)) {
		return status, fmt.Errorf("peer %d is unavailable or has an incompatible protocol", id)
	}
	err = json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&status)
	if err == nil && (status.ID != id || (status.ClusterID != "" && status.ClusterID != n.cfg.ClusterID) ||
		(max(status.Protocol, status.MaxProtocol) < n.protocolVersion() && !(status.Protocol == 0 && n.cfg.AllowLegacyProtocol && n.protocolVersion() == ProtocolVersion))) {
		err = fmt.Errorf("peer %d returned an incompatible identity or protocol", id)
	}
	return status, err
}

func (n *Node) UpgradeStatus(ctx context.Context) UpgradeStatus {
	report := UpgradeStatus{NodeID: n.cfg.ID, LeaderID: n.LeaderID(), Protocol: n.protocolVersion()}
	status := n.raft.Status()
	if len(status.Config.Voters[1]) != 0 || len(status.Config.Learners) != 0 || len(status.Config.LearnersNext) != 0 || status.Config.AutoLeave {
		report.Reason = "finish membership changes before upgrading"
		return report
	}
	ids := status.Config.Voters.IDs()
	if len(ids) < 3 {
		report.Reason = "rolling upgrades require at least three voting replicas"
		return report
	}
	if _, voter := ids[n.cfg.ID]; !voter {
		report.Reason = "this node is not a voting replica"
		return report
	}
	var ordered []uint64
	for id := range ids {
		ordered = append(ordered, id)
	}
	// Pin the leader's commit before sampling followers. Sampling the leader
	// last makes continuing writes move the catch-up target past earlier reads.
	slices.SortFunc(ordered, func(a, b uint64) int {
		if a != b {
			if a == report.LeaderID {
				return -1
			}
			if b == report.LeaderID {
				return 1
			}
		}
		return cmp.Compare(a, b)
	})
	for _, id := range ordered {
		var peer PeerStatus
		var err error
		if id == n.cfg.ID {
			peer = n.localPeerStatus()
		} else {
			probe, cancel := context.WithTimeout(ctx, 2*time.Second)
			peer, err = n.peerStatus(probe, id)
			cancel()
		}
		if err != nil {
			report.Reason = fmt.Sprintf("peer %d: %v", id, err)
			return report
		}
		if peer.Error != "" || peer.SnapshotError != "" || (peer.Draining && id != n.cfg.ID) {
			report.Reason = fmt.Sprintf("peer %d is failed or already draining", id)
			return report
		}
		report.Members = append(report.Members, peer)
	}
	slices.SortFunc(report.Members, func(a, b PeerStatus) int { return cmp.Compare(a.ID, b.ID) })
	var commit uint64
	for _, peer := range report.Members {
		if peer.ID == report.LeaderID && peer.Ready {
			commit = peer.Commit
		}
	}
	if commit == 0 {
		report.Reason = "no ready leader"
		return report
	}
	for _, peer := range report.Members {
		if peer.LeaderID != report.LeaderID || peer.Applied < commit {
			report.CatchingUp = true
			report.Reason = fmt.Sprintf("peer %d has not caught up to leader commit %d", peer.ID, commit)
			return report
		}
	}
	report.Safe = true
	return report
}

func (n *Node) replicationProbe(ctx context.Context) error {
	leader := n.LeaderID()
	if leader == n.cfg.ID {
		// Drain owns proposal admission here. A fresh no-op distinguishes live
		// replication from matching checkpoints left by a broken transport.
		_, err := n.propose(ctx, nil, false, false)
		return err
	}
	n.peerMu.RLock()
	address := n.peers[leader]
	n.peerMu.RUnlock()
	if leader == 0 || address == "" {
		return ErrNotLeader
	}
	request, err := n.newPeerRequest(ctx, http.MethodPost, address, "/raft/upgrade/barrier", nil)
	if err != nil {
		return err
	}
	response, err := n.client.Do(request)
	if err != nil {
		return err
	}
	defer drainAndClose(response.Body)
	if response.StatusCode != http.StatusNoContent || !n.protocolCompatible(response.Header.Get(protocolHeader)) {
		return fmt.Errorf("leader cannot confirm fresh upgrade replication (HTTP %d); transfer from an unversioned leader first", response.StatusCode)
	}
	return nil
}

// Drain keeps replication running. The caller removes this process only after
// success and must serialize upgrades across the group (including all hosts).
func (n *Node) Drain(ctx context.Context) (err error) {
	if !n.maintenanceMu.TryLock() {
		return fmt.Errorf("another local maintenance operation is running")
	}
	defer n.maintenanceMu.Unlock()
	wasDraining := n.draining.Load()
	releaseHandoff, err := n.beginHandoff(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			n.draining.Store(wasDraining)
		}
		releaseHandoff()
	}()
	if err := n.replicationProbe(ctx); err != nil {
		return err
	}
	report := n.UpgradeStatus(ctx)
	for report.CatchingUp {
		select {
		case <-time.After(50 * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		case <-n.ctx.Done():
			return ErrUnavailable
		}
		report = n.UpgradeStatus(ctx)
	}
	if !report.Safe {
		return fmt.Errorf("unsafe to drain: %s", report.Reason)
	}
	if report.LeaderID == n.cfg.ID || n.LeaderID() == n.cfg.ID {
		if err = n.ReadBarrier(ctx); err != nil {
			return err
		}
	}
	n.draining.Store(true)
	n.signalChanged()
	if report.LeaderID != n.cfg.ID && n.LeaderID() != n.cfg.ID {
		return nil
	}
	var target uint64
	for _, peer := range report.Members {
		if peer.ID != n.cfg.ID {
			target = peer.ID
			break
		}
	}
	return n.transferLeadership(ctx, target, true)
}

func (n *Node) transferLeadership(ctx context.Context, target uint64, allowAnyVoter bool) error {
	status := n.raft.Status()
	voters := status.Config.Voters.IDs()
	if _, voter := voters[target]; !voter || target == 0 {
		return fmt.Errorf("target is not a voter")
	}
	if allowAnyVoter && target == n.cfg.ID {
		return fmt.Errorf("target must be a different voting replica")
	}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	var lastTransfer time.Time
	retryInterval := max(200*time.Millisecond, n.cfg.Tick*time.Duration(max(n.cfg.ElectionTicks/2, 1)))
	for {
		current := n.LeaderID()
		_, currentVoter := voters[current]
		if current == target || (allowAnyVoter && currentVoter && current != n.cfg.ID) {
			var peer PeerStatus
			var err error
			if current == n.cfg.ID {
				peer = n.localPeerStatus()
			} else {
				probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				peer, err = n.peerStatus(probeCtx, current)
				cancel()
			}
			if err == nil && peer.Ready && peer.LeaderID == current && peer.Applied >= peer.Commit {
				return nil
			}
		} else if current != 0 && (current == n.cfg.ID || !allowAnyVoter) && time.Since(lastTransfer) >= retryInterval {
			// An upgraded follower can forward the transfer through Raft while an old binary still leads.
			n.raft.TransferLeadership(ctx, current, target)
			lastTransfer = time.Now()
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return ctx.Err()
		case <-n.ctx.Done():
			return ErrUnavailable
		}
	}
}

func (n *Node) Draining() bool { return n.draining.Load() }

func (n *Node) LeaderAddress(ctx context.Context) (string, error) {
	for {
		if err := n.available(false); err != nil {
			return "", err
		}
		n.mu.Lock()
		changed, handoff := n.stateChanged, n.handoff
		n.mu.Unlock()
		leader := n.LeaderID()
		if !handoff {
			n.peerMu.RLock()
			address := n.peers[leader]
			n.peerMu.RUnlock()
			if leader == 0 || leader == n.cfg.ID || address == "" {
				return "", ErrNotLeader
			}
			return address, nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return "", ctx.Err()
		case <-n.ctx.Done():
			return "", ErrUnavailable
		}
	}
}

func (n *Node) rollingHandlers(mux *http.ServeMux) {
	mux.HandleFunc("POST /raft/upgrade/barrier", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		if _, err := n.Propose(ctx, nil); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /raft/upgrade", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(n.UpgradeStatus(r.Context()))
	})
	mux.HandleFunc("POST /raft/drain", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		if err := n.Drain(ctx); err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /raft/resume", func(w http.ResponseWriter, r *http.Request) {
		if !n.maintenanceMu.TryLock() {
			http.Error(w, "maintenance is running", http.StatusConflict)
			return
		}
		defer n.maintenanceMu.Unlock()
		n.draining.Store(false)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /raft/transfer", func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Target uint64 `json:"target"`
		}
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&request) != nil {
			http.Error(w, "invalid leadership transfer", http.StatusBadRequest)
			return
		}
		if !n.maintenanceMu.TryLock() {
			http.Error(w, "another local maintenance operation is running", http.StatusConflict)
			return
		}
		defer n.maintenanceMu.Unlock()
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		releaseHandoff, err := n.beginHandoff(ctx)
		if err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		defer releaseHandoff()
		report := n.UpgradeStatus(ctx)
		if !report.Safe {
			http.Error(w, report.Reason, http.StatusConflict)
			return
		}
		if err := n.transferLeadership(ctx, request.Target, false); err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
}

// Drain does not suspend Raft ticks: followers need their election lease to
// expire so they can vote. If elected again, retain drain and hand off promptly.
func (n *Node) handoffDrainedLeadership() {
	if !n.maintenanceMu.TryLock() {
		return
	}
	n.workers.Add(1)
	go func() {
		defer n.workers.Done()
		defer n.maintenanceMu.Unlock()
		budget := n.cfg.Tick * time.Duration(n.cfg.ElectionTicks)
		ctx, cancel := context.WithTimeout(n.ctx, budget)
		defer cancel()
		status := n.raft.Status()
		voters := make([]uint64, 0, len(status.Config.Voters.IDs()))
		for id := range status.Config.Voters.IDs() {
			if id != n.cfg.ID && status.Progress[id].RecentActive {
				voters = append(voters, id)
			}
		}
		slices.Sort(voters)
		if len(voters) == 0 {
			return
		}
		perPeer := max(250*time.Millisecond, budget/time.Duration(len(voters)+1))
		for _, id := range voters {
			probeCtx, probeCancel := context.WithTimeout(ctx, perPeer)
			peer, err := n.peerStatus(probeCtx, id)
			probeCancel()
			// Ready is a leader-only flag; a healthy transfer target is still
			// a follower. Require it to have applied this leader's commit.
			if err == nil && peer.LeaderID == n.cfg.ID && peer.Applied >= status.Commit && !peer.Draining && peer.Error == "" && peer.SnapshotError == "" {
				_ = n.transferLeadership(ctx, id, true)
				return
			}
		}
	}()
}
