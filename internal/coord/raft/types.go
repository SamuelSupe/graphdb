package raft

import (
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

var (
	ErrConfChangeInProgress = errors.New("coord raft: another configuration change is already uncommitted")
	ErrInvalidConfChange    = errors.New("coord raft: invalid configuration change")
)

type Peer struct {
	ID        string `json:"id"`
	Endpoint  string `json:"endpoint"`
	IsLearner bool   `json:"is_learner,omitempty"`
}

func ValidatePeerEndpoint(ep string) (string, error) {
	ep = strings.TrimRight(strings.TrimSpace(ep), "/")
	u, err := url.Parse(ep)
	if err != nil {
		return "", fmt.Errorf("coord raft: invalid peer endpoint %q (must be clean http:// or https:// URL)", ep)
	}
	scheme := strings.ToLower(u.Scheme)
	if (scheme != "http" && scheme != "https") || u.Host == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("coord raft: invalid peer endpoint %q (must be clean http:// or https:// URL)", ep)
	}
	return scheme + "://" + strings.ToLower(u.Host), nil
}

func ParsePeers(raw string) ([]Peer, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	seenIDs := make(map[string]struct{})
	seenEPs := make(map[string]struct{})
	var peers []Peer
	for _, item := range strings.Split(raw, ",") {
		if item = strings.TrimSpace(item); item == "" {
			continue
		}
		id, rest, ok := strings.Cut(item, "=")
		id = strings.TrimSpace(id)
		ep, roleTag, hasTag := strings.Cut(strings.TrimSpace(rest), "|")
		isLearner := false
		if hasTag {
			switch strings.ToLower(strings.TrimSpace(roleTag)) {
			case "learner":
				isLearner = true
			case "voter", "":
			default:
				return nil, fmt.Errorf("coord raft: invalid peer role %q in %q (expected voter or learner)", roleTag, item)
			}
		}
		ep, err := ValidatePeerEndpoint(ep)
		if !ok || id == "" || err != nil {
			if err != nil {
				return nil, err
			}
			return nil, fmt.Errorf("coord raft: invalid peer %q (expected id=endpoint[|learner])", item)
		}
		if _, dup := seenIDs[id]; dup {
			return nil, fmt.Errorf("coord raft: duplicate peer id %q", id)
		}
		if _, dup := seenEPs[ep]; dup {
			return nil, fmt.Errorf("coord raft: duplicate peer endpoint %q", ep)
		}
		seenIDs[id], seenEPs[ep] = struct{}{}, struct{}{}
		peers = append(peers, Peer{ID: id, Endpoint: ep, IsLearner: isLearner})
	}
	if len(peers) == 0 {
		return nil, fmt.Errorf("coord raft: at least one peer is required")
	}
	voters := 0
	for _, p := range peers {
		if !p.IsLearner {
			voters++
		}
	}
	if voters == 0 {
		return nil, fmt.Errorf("coord raft: at least one voter peer is required")
	}
	return peers, nil
}

type Role uint8

const (
	RoleFollower Role = iota
	RoleCandidate
	RoleLeader
)

func (r Role) String() string {
	if int(r) < 3 {
		return [...]string{"follower", "candidate", "leader"}[r]
	}
	return "unknown"
}

type EntryKind uint8

const (
	EntryNoop EntryKind = iota
	EntryCommand
	EntryConfChange
)

type ConfChangeOp uint8

const (
	ConfAddLearner ConfChangeOp = iota + 1
	ConfPromoteVoter
	ConfRemoveNode
)

type ConfChange struct {
	Op   ConfChangeOp `json:"op"`
	Peer Peer         `json:"peer"`
}

func encodeConfChange(cc ConfChange) []byte {
	w := coord.BinWriter{B: make([]byte, 0, 16+len(cc.Peer.ID)+len(cc.Peer.Endpoint))}
	w.U8(uint8(cc.Op))
	w.Str(cc.Peer.ID)
	w.Str(cc.Peer.Endpoint)
	w.Bool(cc.Peer.IsLearner)
	return w.B
}

func decodeConfChange(b []byte) (ConfChange, error) {
	rd := coord.BinReader{B: b}
	cc := ConfChange{
		Op:   ConfChangeOp(rd.U8()),
		Peer: Peer{ID: rd.Str(), Endpoint: rd.Str(), IsLearner: rd.Bool()},
	}
	if rd.Err != nil {
		return ConfChange{}, rd.Err
	}
	return cc, nil
}

func writePeers(w *coord.BinWriter, peers []Peer) {
	w.U32(uint32(len(peers)))
	for _, p := range peers {
		w.Str(p.ID)
		w.Str(p.Endpoint)
		w.Bool(p.IsLearner)
	}
}

func readPeers(r *coord.BinReader) []Peer {
	n := uint64(r.U32())
	if r.Err != nil || n == 0 {
		return nil
	}
	if n > uint64(len(r.B)-r.Pos)/9 {
		r.Err = io.ErrUnexpectedEOF
		return nil
	}
	out := make([]Peer, 0, min(int(n), 256))
	for range n {
		out = append(out, Peer{ID: r.Str(), Endpoint: r.Str(), IsLearner: r.Bool()})
		if r.Err != nil {
			return nil
		}
	}
	return out
}

type LogEntry struct {
	Index, Term uint64
	Kind        EntryKind
	Data        []byte
}
type HardState struct {
	CurrentTerm uint64
	VotedFor    string
}
type SnapshotMeta struct {
	LastIncludedIndex, LastIncludedTerm uint64
	Peers                               []Peer
}
type VoteRequest struct {
	Term, LastLogIndex, LastLogTerm uint64
	CandidateID                     string
	PreVote                         bool
}
type VoteResponse struct {
	Term        uint64
	VoteGranted bool
}
type AppendEntriesRequest struct {
	Term, PrevLogIndex, PrevLogTerm, LeaderCommit uint64
	LeaderID, LeaderEndpoint                      string
	Entries                                       []LogEntry
}
type AppendEntriesResponse struct {
	Term, ConflictIndex, ConflictTerm uint64
	Success                           bool
}
type InstallSnapshotRequest struct {
	Term, LastIncludedIndex, LastIncludedTerm uint64
	LeaderID, LeaderEndpoint                  string
	Data                                      []byte
	SnapshotID                                string
	Offset                                    int64
	TotalBytes                                int64
	Done                                      bool
	Peers                                     []Peer
}
type InstallSnapshotResponse struct {
	Term    uint64
	Success bool
}

func writeEntries(w *coord.BinWriter, es []LogEntry) {
	w.U32(uint32(len(es)))
	for _, e := range es {
		w.U64(e.Index)
		w.U64(e.Term)
		w.U8(uint8(e.Kind))
		w.Bytes(e.Data)
	}
}
func readEntries(r *coord.BinReader) []LogEntry {
	n := uint64(r.U32())
	if r.Err != nil || n == 0 {
		return nil
	}
	// Each LogEntry requires at least 21 bytes (Index:8 + Term:8 + Kind:1 + DataLen:4).
	if n > uint64(len(r.B)-r.Pos)/21 {
		r.Err = io.ErrUnexpectedEOF
		return nil
	}
	out := make([]LogEntry, 0, min(int(n), 4096))
	for range n {
		out = append(out, LogEntry{Index: r.U64(), Term: r.U64(), Kind: EntryKind(r.U8()), Data: r.Bytes()})
		if r.Err != nil {
			return nil
		}
	}
	return out
}

func encodeVoteReq(r VoteRequest) []byte {
	w := coord.BinWriter{B: make([]byte, 0, 48+len(r.CandidateID))}
	w.U64(r.Term)
	w.Str(r.CandidateID)
	w.U64(r.LastLogIndex)
	w.U64(r.LastLogTerm)
	w.Bool(r.PreVote)
	return w.B
}
func decodeVoteReq(b []byte) (VoteRequest, error) {
	rd := coord.BinReader{B: b}
	return VoteRequest{Term: rd.U64(), CandidateID: rd.Str(), LastLogIndex: rd.U64(), LastLogTerm: rd.U64(), PreVote: rd.Bool()}, rd.Err
}
func encodeVoteResp(r VoteResponse) []byte {
	w := coord.BinWriter{B: make([]byte, 0, 9)}
	w.U64(r.Term)
	w.Bool(r.VoteGranted)
	return w.B
}
func decodeVoteResp(b []byte) (VoteResponse, error) {
	rd := coord.BinReader{B: b}
	return VoteResponse{Term: rd.U64(), VoteGranted: rd.Bool()}, rd.Err
}
func encodeAppendReq(r AppendEntriesRequest) []byte {
	est := 64 + len(r.LeaderID) + len(r.LeaderEndpoint)
	for _, e := range r.Entries {
		est += 21 + len(e.Data)
	}
	w := coord.BinWriter{B: make([]byte, 0, est)}
	w.U64(r.Term)
	w.Str(r.LeaderID)
	w.Str(r.LeaderEndpoint)
	w.U64(r.PrevLogIndex)
	w.U64(r.PrevLogTerm)
	w.U64(r.LeaderCommit)
	writeEntries(&w, r.Entries)
	return w.B
}
func decodeAppendReq(b []byte) (AppendEntriesRequest, error) {
	rd := coord.BinReader{B: b}
	req := AppendEntriesRequest{
		Term: rd.U64(), LeaderID: rd.Str(), LeaderEndpoint: rd.Str(),
		PrevLogIndex: rd.U64(), PrevLogTerm: rd.U64(), LeaderCommit: rd.U64(),
	}
	req.Entries = readEntries(&rd)
	return req, rd.Err
}
func encodeAppendResp(r AppendEntriesResponse) []byte {
	w := coord.BinWriter{B: make([]byte, 0, 25)}
	w.U64(r.Term)
	w.Bool(r.Success)
	w.U64(r.ConflictIndex)
	w.U64(r.ConflictTerm)
	return w.B
}
func decodeAppendResp(b []byte) (AppendEntriesResponse, error) {
	rd := coord.BinReader{B: b}
	return AppendEntriesResponse{Term: rd.U64(), Success: rd.Bool(), ConflictIndex: rd.U64(), ConflictTerm: rd.U64()}, rd.Err
}
func encodeSnapReq(r InstallSnapshotRequest) []byte {
	w := coord.BinWriter{B: make([]byte, 0, 96+len(r.Data))}
	w.U64(r.Term)
	w.Str(r.LeaderID)
	w.Str(r.LeaderEndpoint)
	w.U64(r.LastIncludedIndex)
	w.U64(r.LastIncludedTerm)
	w.Bytes(r.Data)
	if r.SnapshotID != "" || r.Offset > 0 || r.TotalBytes > 0 || len(r.Peers) > 0 {
		w.Str(r.SnapshotID)
		w.U64(uint64(r.Offset))
		w.U64(uint64(r.TotalBytes))
		w.Bool(r.Done)
		writePeers(&w, r.Peers)
	}
	return w.B
}
func decodeSnapReq(b []byte) (InstallSnapshotRequest, error) {
	rd := coord.BinReader{B: b}
	req := InstallSnapshotRequest{
		Term: rd.U64(), LeaderID: rd.Str(), LeaderEndpoint: rd.Str(),
		LastIncludedIndex: rd.U64(), LastIncludedTerm: rd.U64(), Data: rd.Bytes(),
	}
	if rd.Err != nil {
		return InstallSnapshotRequest{}, rd.Err
	}
	if rd.Pos < len(b) {
		req.SnapshotID = rd.Str()
		req.Offset = int64(rd.U64())
		req.TotalBytes = int64(rd.U64())
		req.Done = rd.Bool()
		if rd.Err == nil && rd.Pos < len(b) {
			req.Peers = readPeers(&rd)
		}
	} else {
		req.Done = true
		req.TotalBytes = int64(len(req.Data))
	}
	return req, rd.Err
}
func encodeSnapResp(r InstallSnapshotResponse) []byte {
	w := coord.BinWriter{B: make([]byte, 0, 9)}
	w.U64(r.Term)
	w.Bool(r.Success)
	return w.B
}
func decodeSnapResp(b []byte) (InstallSnapshotResponse, error) {
	rd := coord.BinReader{B: b}
	term := rd.U64()
	if rd.Err != nil {
		return InstallSnapshotResponse{}, rd.Err
	}
	if rd.Pos == len(b) {
		return InstallSnapshotResponse{Term: term, Success: true}, nil
	}
	return InstallSnapshotResponse{Term: term, Success: rd.Bool()}, rd.Err
}
