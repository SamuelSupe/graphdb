package raft

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	defaultSnapshotChunkBytes = 4 << 20   // 4 MiB chunks keep every InstallSnapshot RPC well under 64 MiB
	maxStreamSnapshotBytes    = 512 << 20 // 512 MiB cap on reassembled snapshot stream
)

type snapStreamStage struct {
	id         string
	term       uint64
	lastIdx    uint64
	lastTerm   uint64
	totalBytes int64
	received   int64
	filePath   string
	file       *os.File
	memBuf     []byte
}

func (st *snapStreamStage) cleanup() {
	if st == nil {
		return
	}
	if st.file != nil {
		_ = st.file.Close()
		st.file = nil
	}
	if st.filePath != "" {
		_ = os.Remove(st.filePath)
		st.filePath = ""
	}
	st.memBuf = nil
}

func sanitizeSnapshotID(id string) string {
	var b strings.Builder
	for i := 0; i < len(id) && i < 64; i++ {
		c := id[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			b.WriteByte(c)
		}
	}
	if b.Len() == 0 {
		return "snap"
	}
	return b.String()
}

func clonePeers(in []Peer) []Peer {
	if len(in) == 0 {
		return nil
	}
	out := make([]Peer, len(in))
	copy(out, in)
	slices.SortFunc(out, func(a, b Peer) int { return strings.Compare(a.ID, b.ID) })
	return out
}

func applyConfChangeToPeers(cur []Peer, cc ConfChange) ([]Peer, error) {
	byID := make(map[string]Peer, len(cur)+1)
	for _, p := range cur {
		byID[p.ID] = p
	}
	id := strings.TrimSpace(cc.Peer.ID)
	if id == "" {
		return nil, fmt.Errorf("%w: empty peer id", ErrInvalidConfChange)
	}
	switch cc.Op {
	case ConfAddLearner:
		ep, err := ValidatePeerEndpoint(cc.Peer.Endpoint)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidConfChange, err)
		}
		if _, exists := byID[id]; exists {
			return nil, fmt.Errorf("%w: peer %q already exists", ErrInvalidConfChange, id)
		}
		for _, existing := range byID {
			if existing.Endpoint == ep {
				return nil, fmt.Errorf("%w: endpoint %q already used by %q", ErrInvalidConfChange, ep, existing.ID)
			}
		}
		byID[id] = Peer{ID: id, Endpoint: ep, IsLearner: true}
	case ConfPromoteVoter:
		existing, ok := byID[id]
		if !ok {
			return nil, fmt.Errorf("%w: peer %q not found", ErrInvalidConfChange, id)
		}
		if !existing.IsLearner {
			return nil, fmt.Errorf("%w: peer %q is already a voter", ErrInvalidConfChange, id)
		}
		existing.IsLearner = false
		byID[id] = existing
	case ConfRemoveNode:
		existing, ok := byID[id]
		if !ok {
			return nil, fmt.Errorf("%w: peer %q not found", ErrInvalidConfChange, id)
		}
		if !existing.IsLearner {
			voters := 0
			for _, p := range byID {
				if !p.IsLearner {
					voters++
				}
			}
			if voters <= 1 {
				return nil, fmt.Errorf("%w: cannot remove the last voter %q", ErrInvalidConfChange, id)
			}
		}
		delete(byID, id)
	default:
		return nil, fmt.Errorf("%w: unknown op %d", ErrInvalidConfChange, cc.Op)
	}
	out := make([]Peer, 0, len(byID))
	for _, p := range byID {
		out = append(out, p)
	}
	slices.SortFunc(out, func(a, b Peer) int { return strings.Compare(a.ID, b.ID) })
	return out, nil
}

func (n *Node) snapshotChunkBytes() int {
	if n.cfg.SnapshotChunkBytes > 0 {
		return n.cfg.SnapshotChunkBytes
	}
	return defaultSnapshotChunkBytes
}

func (n *Node) Members() []Peer {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.allMembersLocked()
}

func (n *Node) allMembersLocked() []Peer {
	out := make([]Peer, 0, len(n.peerByID))
	for _, p := range n.peerByID {
		out = append(out, p)
	}
	slices.SortFunc(out, func(a, b Peer) int { return strings.Compare(a.ID, b.ID) })
	return out
}

func (n *Node) votersLocked() []Peer {
	return n.voters
}

func (n *Node) selfIsVoterLocked() bool {
	return n.selfIsVoter
}

func (n *Node) applyMembershipUpdateLocked(nextAll []Peer, spawnReplicators bool) {
	sorted := clonePeers(nextAll)
	prevByID := n.peerByID
	nextByID := make(map[string]Peer, len(sorted))
	others := make([]Peer, 0, len(sorted))
	voters := make([]Peer, 0, len(sorted))
	totalVoters := 0
	selfIsVoter := false
	for _, p := range sorted {
		nextByID[p.ID] = p
		if !p.IsLearner {
			totalVoters++
		}
		if p.ID == n.self.ID {
			n.self = p
			selfIsVoter = !p.IsLearner
		} else {
			others = append(others, p)
			if !p.IsLearner {
				voters = append(voters, p)
			}
		}
	}
	n.peerByID = nextByID
	n.peers = others
	n.voters = voters
	n.selfIsVoter = selfIsVoter
	if totalVoters <= 0 {
		n.quorum = 1
	} else {
		n.quorum = totalVoters/2 + 1
	}

	if n.peerWakeCh == nil {
		n.peerWakeCh = make(map[string]chan struct{}, len(others))
	}
	if n.peerStops == nil {
		n.peerStops = make(map[string]chan struct{}, len(others))
	}
	// Stop removed peers' replicators AND peers whose Endpoint changed (so re-added
	// peers with a new address get a fresh replicator goroutine targeting the new Endpoint).
	for id, stopCh := range n.peerStops {
		nextP, stillPresent := nextByID[id]
		prevP := prevByID[id]
		if !stillPresent || id == n.self.ID || (prevP.Endpoint != "" && prevP.Endpoint != nextP.Endpoint) {
			close(stopCh)
			delete(n.peerStops, id)
			delete(n.peerWakeCh, id)
			delete(n.nextIndex, id)
			delete(n.matchIndex, id)
			delete(n.lastPeerAck, id)
			delete(n.peerLeaseMono, id)
		}
	}
	// Add new peers' replicators.
	lastIdx, _ := n.storage.LastIndexAndTerm()
	now := time.Now()
	for _, p := range others {
		if _, exists := n.peerStops[p.ID]; exists {
			continue
		}
		wakeCh := make(chan struct{}, 1)
		stopCh := make(chan struct{})
		n.peerWakeCh[p.ID] = wakeCh
		n.peerStops[p.ID] = stopCh
		n.nextIndex[p.ID] = lastIdx + 1
		n.matchIndex[p.ID] = 0
		n.lastPeerAck[p.ID] = now
		n.peerLeaseMono[p.ID] = 0
		if spawnReplicators && !n.closed {
			n.wg.Add(1)
			go n.peerReplicator(p, wakeCh, stopCh)
		}
	}
}

func (n *Node) reconcileConfigFromStorageLocked() {
	snapPeers, confEntries := n.storage.ConfChangeEntries()
	base := n.cfg.Peers
	if len(snapPeers) > 0 {
		base = snapPeers
	}
	cur := clonePeers(base)
	var highestConf uint64
	for _, e := range confEntries {
		cc, err := decodeConfChange(e.Data)
		if err != nil {
			continue
		}
		if next, err := applyConfChangeToPeers(cur, cc); err == nil {
			cur = next
			if e.Index > highestConf {
				highestConf = e.Index
			}
		}
	}
	n.pendingConfIdx = highestConf
	n.applyMembershipUpdateLocked(cur, true)
}

func (n *Node) ProposeConfChange(ctx context.Context, cc ConfChange) error {
	_, err := n.proposeEntry(ctx, EntryConfChange, encodeConfChange(cc))
	return err
}

func (n *Node) AddLearner(ctx context.Context, id, endpoint string) error {
	return n.ProposeConfChange(ctx, ConfChange{Op: ConfAddLearner, Peer: Peer{ID: id, Endpoint: endpoint, IsLearner: true}})
}

func (n *Node) PromoteVoter(ctx context.Context, id string) error {
	return n.ProposeConfChange(ctx, ConfChange{Op: ConfPromoteVoter, Peer: Peer{ID: id}})
}

func (n *Node) RemoveNode(ctx context.Context, id string) error {
	return n.ProposeConfChange(ctx, ConfChange{Op: ConfRemoveNode, Peer: Peer{ID: id}})
}

// stageSnapshotChunk handles single-shot and multi-chunk InstallSnapshot transfers.
// Caller MUST hold n.applyMu (serializing all snapshot staging without holding n.mu
// across disk I/O).
func (n *Node) stageSnapshotChunk(req InstallSnapshotRequest) ([]byte, bool, error) {
	if req.SnapshotID == "" && !req.Done {
		return nil, false, fmt.Errorf("coord raft: incomplete snapshot chunk without snapshot_id")
	}
	// Single-shot (legacy or small snapshot): return bytes immediately.
	if req.SnapshotID == "" || (req.Offset == 0 && req.Done) {
		if n.snapStage != nil {
			n.snapStage.cleanup()
			n.snapStage = nil
		}
		if req.TotalBytes > 0 && int64(len(req.Data)) != req.TotalBytes {
			return nil, false, fmt.Errorf("coord raft: single-shot snapshot size mismatch got=%d want=%d", len(req.Data), req.TotalBytes)
		}
		return req.Data, true, nil
	}
	maxStreamBytes := n.maxStreamSnapshotBytes()
	if req.Offset < 0 || req.TotalBytes < 0 || req.TotalBytes > maxStreamBytes {
		return nil, false, fmt.Errorf("coord raft: invalid snapshot chunk bounds offset=%d total=%d", req.Offset, req.TotalBytes)
	}
	if req.Offset == 0 {
		if n.snapStage != nil {
			n.snapStage.cleanup()
			n.snapStage = nil
		}
		st := &snapStreamStage{
			id:         req.SnapshotID,
			term:       req.Term,
			lastIdx:    req.LastIncludedIndex,
			lastTerm:   req.LastIncludedTerm,
			totalBytes: req.TotalBytes,
		}
		if n.cfg.DataDir != "" {
			tmpPath := filepath.Join(n.cfg.DataDir, fmt.Sprintf("install-%s.tmp", sanitizeSnapshotID(req.SnapshotID)))
			f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
			if err != nil {
				return nil, false, err
			}
			st.filePath, st.file = tmpPath, f
		}
		n.snapStage = st
	}
	st := n.snapStage
	if st == nil || st.id != req.SnapshotID || st.term != req.Term ||
		st.lastIdx != req.LastIncludedIndex || st.lastTerm != req.LastIncludedTerm {
		return nil, false, fmt.Errorf("coord raft: out-of-order snapshot chunk")
	}
	// Idempotently acknowledge duplicate retransmitted chunks that are already staged.
	if req.Offset < st.received {
		if req.Offset+int64(len(req.Data)) <= st.received && !req.Done {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("coord raft: overlapping snapshot chunk offset=%d received=%d", req.Offset, st.received)
	}
	if req.Offset != st.received {
		return nil, false, fmt.Errorf("coord raft: out-of-order snapshot chunk offset=%d want=%d", req.Offset, st.received)
	}
	if st.received+int64(len(req.Data)) > maxStreamBytes {
		st.cleanup()
		n.snapStage = nil
		return nil, false, fmt.Errorf("coord raft: snapshot exceeds max size %d", maxStreamBytes)
	}
	if st.file != nil {
		if len(req.Data) > 0 {
			if _, err := st.file.Write(req.Data); err != nil {
				st.cleanup()
				n.snapStage = nil
				return nil, false, err
			}
		}
	} else {
		st.memBuf = append(st.memBuf, req.Data...)
	}
	st.received += int64(len(req.Data))
	if !req.Done {
		return nil, false, nil
	}
	if st.totalBytes > 0 && st.received != st.totalBytes {
		st.cleanup()
		n.snapStage = nil
		return nil, false, fmt.Errorf("coord raft: snapshot size mismatch got=%d want=%d", st.received, st.totalBytes)
	}
	var assembled []byte
	if st.file != nil {
		if err := st.file.Sync(); err != nil {
			st.cleanup()
			n.snapStage = nil
			return nil, false, err
		}
		if err := st.file.Close(); err != nil {
			st.file = nil
			st.cleanup()
			n.snapStage = nil
			return nil, false, err
		}
		st.file = nil
		data, err := os.ReadFile(st.filePath)
		st.cleanup()
		n.snapStage = nil
		if err != nil {
			return nil, false, err
		}
		assembled = data
	} else {
		assembled = st.memBuf
		n.snapStage = nil
	}
	return assembled, true, nil
}
