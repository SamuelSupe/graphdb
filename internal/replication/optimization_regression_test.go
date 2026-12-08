package replication

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"

	"go.etcd.io/raft/v3/raftpb"
)

func TestEntryMinimumProtocolFastPathMatchesJSON(t *testing.T) {
	largeBody := bytes.Repeat([]byte("a"), 1<<20)
	cases := []struct {
		name string
		data []byte
		want uint64
	}{
		{
			name: "canonical_data_v12",
			data: mustMarshalProposal(t, proposal{ID: "abc123", Data: []byte("hello"), Protocol: 12}),
			want: 12,
		},
		{
			name: "canonical_json_v14_large",
			data: mustMarshalProposal(t, proposal{ID: "def456", JSON: json.RawMessage(`{"payload":"` + string(largeBody) + `"}`), Protocol: 14}),
			want: 14,
		},
		{
			name: "canonical_protocol_zero_omitted",
			data: mustMarshalProposal(t, proposal{ID: "zero", Data: []byte("x")}),
			want: 0,
		},
		{
			name: "non_canonical_only_protocol",
			data: []byte(`{"protocol":13}`),
			want: 13,
		},
		{
			name: "nested_protocol_inside_json_body",
			data: mustMarshalProposal(t, proposal{ID: "nested", JSON: json.RawMessage(`{"x":1,"protocol":99}`)}),
			want: 0,
		},
		{
			name: "invalid_json",
			data: []byte(`not-json`),
			want: 0,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := entryMinimumProtocol(raftpb.Entry{Type: raftpb.EntryNormal, Data: tc.data})
			if got != tc.want {
				t.Fatalf("entryMinimumProtocol() = %d, want %d", got, tc.want)
			}
		})
	}
}

func mustMarshalProposal(t *testing.T, p proposal) []byte {
	t.Helper()
	b, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestPruneSnapshotFilesAllOrphansWhenEmptySnapshot(t *testing.T) {
	dir := t.TempDir()
	snapsDir := filepath.Join(dir, "snapshots")
	if err := os.MkdirAll(snapsDir, 0o700); err != nil {
		t.Fatal(err)
	}
	orphan := filepath.Join(snapsDir, ".snapshot-crash-orphan")
	if err := os.WriteFile(orphan, []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := pruneSnapshotFiles(dir, raftpb.Snapshot{}, true); err != nil {
		t.Fatalf("pruneSnapshotFiles: %v", err)
	}
	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatalf("expected crash orphan snapshot file to be removed, stat err=%v", err)
	}
}

func TestSnapshotProbeHandlerReturns503OnShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	n := &Node{
		cfg:            Config{ID: 2, Protocol: MaxProtocolVersion},
		ctx:            ctx,
		snapshotProbes: make(chan snapshotProbe),
	}
	body, _ := json.Marshal(snapshotProbe{Index: 10, Leader: 1, Term: 2})
	req := httptest.NewRequest(http.MethodPost, "/raft/snapshot/probe", bytes.NewReader(body))
	req.Header.Set(protocolHeader, strconv.Itoa(MaxProtocolVersion))
	rec := httptest.NewRecorder()
	n.snapshotProbeHandler(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on shutdown, got %d", rec.Code)
	}
}

func TestEntryMinimumProtocolForFloorRejectsMalformedFloorBump(t *testing.T) {
	malformed := raftpb.Entry{
		Type: raftpb.EntryNormal,
		Data: []byte(`{"id":"abc","bad":"unterminated,\"protocol":999}`),
	}
	if got := entryMinimumProtocolForFloor(malformed, 12); got != 0 {
		t.Fatalf("malformed floor bump = %d, want 0", got)
	}
	malformedAt14 := raftpb.Entry{
		Type: raftpb.EntryNormal,
		Data: []byte(`{"id":"abc","bad":"unterminated,\"protocol":14}`),
	}
	if got := entryMinimumProtocolForFloor(malformedAt14, 12); got != 0 {
		t.Fatalf("malformed bump from 12 to 14 = %d, want 0", got)
	}
	validV14 := raftpb.Entry{
		Type: raftpb.EntryNormal,
		Data: mustMarshalProposal(t, proposal{ID: "p1", Data: []byte("ok"), Protocol: 14}),
	}
	if got := entryMinimumProtocolForFloor(validV14, 12); got != 14 {
		t.Fatalf("valid upgrade 12->14 = %d, want 14", got)
	}
	if got := entryMinimumProtocolForFloor(validV14, 14); got != 14 {
		t.Fatalf("steady-state v14 = %d, want 14", got)
	}
}

func TestApplicationBacklogBytesEnforces64MiBGuard(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	n := &Node{
		cfg: Config{ID: 1},
		ctx: ctx,
	}
	n.leader.Store(1)
	n.committedEntryBytes.Store(65 << 20)
	if got := n.applicationBacklogBytes(); got != 65<<20 {
		t.Fatalf("applicationBacklogBytes = %d, want %d", got, 65<<20)
	}
	if err := n.availableState(true, true); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable over 64 MiB backlog, got %v", err)
	}
	if err := n.availableState(true, false); err != nil {
		t.Fatalf("expected checkBacklog=false to pass, got %v", err)
	}
	n.appliedEntryBytes.Store(65 << 20)
	if got := n.applicationBacklogBytes(); got != 0 {
		t.Fatalf("applicationBacklogBytes after catchup = %d, want 0", got)
	}
	if err := n.availableState(true, true); err != nil {
		t.Fatalf("expected available after catchup, got %v", err)
	}
}

func TestRandomIDUniqueAndHex(t *testing.T) {
	seen := make(map[string]struct{}, 1000)
	for range 1000 {
		id, err := randomID()
		if err != nil {
			t.Fatalf("randomID: %v", err)
		}
		if len(id) != 32 {
			t.Fatalf("randomID len = %d, want 32", len(id))
		}
		if _, err := hex.DecodeString(id); err != nil {
			t.Fatalf("randomID invalid hex %q: %v", id, err)
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("duplicate randomID %q", id)
		}
		seen[id] = struct{}{}
	}
}

func TestSnapshotMetadataDirectParity(t *testing.T) {
	disk, _, err := openStorage(t.TempDir(), 1, "cluster-parity")
	if err != nil {
		t.Fatalf("openStorage: %v", err)
	}
	defer disk.Close()
	n := &Node{
		cfg:   Config{ID: 1, ClusterID: "cluster-parity"},
		disk:  disk,
		peers: map[uint64]string{1: "http://127.0.0.1:9001", 2: "http://127.0.0.1:9002"},
	}
	if err := n.installRetired([]uint64{4, 2}, 10); err != nil {
		t.Fatalf("installRetired: %v", err)
	}
	direct, err := n.snapshotMetadata(10)
	if err != nil {
		t.Fatalf("snapshotMetadata: %v", err)
	}
	raw, err := n.snapshotData(nil, 10)
	if err != nil {
		t.Fatalf("snapshotData: %v", err)
	}
	var unmarshaled snapshotEnvelope
	if err := json.Unmarshal(raw, &unmarshaled); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if !reflect.DeepEqual(direct, unmarshaled) {
		t.Fatalf("snapshotMetadata mismatch:\ndirect=%+v\nunmarshaled=%+v", direct, unmarshaled)
	}
}
