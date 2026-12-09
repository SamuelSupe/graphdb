package raft

import (
	"fmt"
	"io"
	"net/url"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

type Peer struct {
	ID, Endpoint string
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
		id, ep, ok := strings.Cut(item, "=")
		id, ep = strings.TrimSpace(id), strings.TrimRight(strings.TrimSpace(ep), "/")
		if !ok || id == "" || ep == "" {
			return nil, fmt.Errorf("coord raft: invalid peer %q (expected id=endpoint)", item)
		}
		u, err := url.Parse(ep)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return nil, fmt.Errorf("coord raft: invalid peer endpoint %q (must be clean http:// or https:// URL)", ep)
		}
		if _, dup := seenIDs[id]; dup {
			return nil, fmt.Errorf("coord raft: duplicate peer id %q", id)
		}
		if _, dup := seenEPs[ep]; dup {
			return nil, fmt.Errorf("coord raft: duplicate peer endpoint %q", ep)
		}
		seenIDs[id], seenEPs[ep] = struct{}{}, struct{}{}
		peers = append(peers, Peer{ID: id, Endpoint: ep})
	}
	if len(peers) == 0 {
		return nil, fmt.Errorf("coord raft: at least one peer is required")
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
)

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
	w := coord.BinWriter{B: make([]byte, 0, 64+len(r.Data))}
	w.U64(r.Term)
	w.Str(r.LeaderID)
	w.Str(r.LeaderEndpoint)
	w.U64(r.LastIncludedIndex)
	w.U64(r.LastIncludedTerm)
	w.Bytes(r.Data)
	return w.B
}
func decodeSnapReq(b []byte) (InstallSnapshotRequest, error) {
	rd := coord.BinReader{B: b}
	return InstallSnapshotRequest{
		Term: rd.U64(), LeaderID: rd.Str(), LeaderEndpoint: rd.Str(),
		LastIncludedIndex: rd.U64(), LastIncludedTerm: rd.U64(), Data: rd.Bytes(),
	}, rd.Err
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
