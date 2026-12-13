package raft

import (
	"context"
	"fmt"
	"testing"
)

type benchNopTransport struct{}

func (benchNopTransport) PreVote(context.Context, Peer, VoteRequest) (VoteResponse, error) {
	return VoteResponse{}, nil
}
func (benchNopTransport) RequestVote(context.Context, Peer, VoteRequest) (VoteResponse, error) {
	return VoteResponse{}, nil
}
func (benchNopTransport) AppendEntries(context.Context, Peer, AppendEntriesRequest) (AppendEntriesResponse, error) {
	return AppendEntriesResponse{}, nil
}
func (benchNopTransport) InstallSnapshot(context.Context, Peer, InstallSnapshotRequest) (InstallSnapshotResponse, error) {
	return InstallSnapshotResponse{}, nil
}

type benchNopFSM struct{}

func (benchNopFSM) Apply([]byte, bool) any    { return nil }
func (benchNopFSM) Snapshot() ([]byte, error) { return []byte("snap"), nil }
func (benchNopFSM) Restore([]byte) error      { return nil }

func BenchmarkArch_RaftHeartbeatAfterConfChange(b *testing.B) {
	peers := []Peer{
		{ID: "n1", Endpoint: "http://n1:9090"},
		{ID: "n2", Endpoint: "http://n2:9090"},
		{ID: "n3", Endpoint: "http://n3:9090"},
	}
	fsm := benchNopFSM{}
	node, err := NewNode(NodeConfig{
		ID:        "n2",
		Peers:     peers,
		Transport: benchNopTransport{},
		FSM:       fsm,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer node.Close()

	// Append 1 ConfChange + 500 regular log entries to simulate a live follower after cluster membership change.
	ccData := encodeConfChange(ConfChange{
		Op:   ConfAddLearner,
		Peer: Peer{ID: "n4", Endpoint: "http://n4:9090", IsLearner: true},
	})
	entries := make([]LogEntry, 501)
	entries[0] = LogEntry{Index: 1, Term: 1, Kind: EntryConfChange, Data: ccData}
	for i := 1; i < len(entries); i++ {
		entries[i] = LogEntry{Index: uint64(i + 1), Term: 1, Kind: EntryCommand, Data: []byte(fmt.Sprintf("k%d=v", i))}
	}
	resp := node.HandleAppendEntries(AppendEntriesRequest{
		Term:         1,
		LeaderID:     "n1",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries:      entries,
		LeaderCommit: 501,
	})
	if !resp.Success {
		b.Fatalf("seed AppendEntries failed: %+v", resp)
	}

	hb := AppendEntriesRequest{
		Term:         1,
		LeaderID:     "n1",
		PrevLogIndex: 501,
		PrevLogTerm:  1,
		LeaderCommit: 501,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r := node.HandleAppendEntries(hb)
		if !r.Success {
			b.Fatalf("heartbeat failed: %+v", r)
		}
	}
}
