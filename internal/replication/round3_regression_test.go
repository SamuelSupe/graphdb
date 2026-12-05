package replication

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

type panicOnTransferRaft struct {
	drainedHandoffRaft
	transferred atomic.Int32
}

func (r *panicOnTransferRaft) TransferLeadership(_ context.Context, _, _ uint64) {
	r.transferred.Add(1)
}

func TestTransferLeadershipSucceedsWhenAlreadyAtTarget(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	node := &Node{
		cfg:          Config{ID: 1, ClusterID: "already-transferred", Tick: 10 * time.Millisecond, ElectionTicks: 10},
		ctx:          ctx,
		cancel:       cancel,
		stateChanged: make(chan struct{}),
		peers:        map[uint64]string{},
		client:       newTransportClient(),
	}
	fakeRaft := &panicOnTransferRaft{drainedHandoffRaft: drainedHandoffRaft{node: node}}
	node.raft = fakeRaft
	// Leadership already moved to target 2 before transferLeadership runs.
	node.leader.Store(2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(protocolHeader, "1")
		_ = json.NewEncoder(w).Encode(PeerStatus{ID: 2, ClusterID: "already-transferred", LeaderID: 2, Commit: 8, Applied: 8, Protocol: 1, Ready: true})
	}))
	defer server.Close()
	defer node.client.CloseIdleConnections()
	node.peers[2] = server.URL

	if err := node.transferLeadership(ctx, 2, false); err != nil {
		t.Fatalf("expected nil when leadership already moved to target 2, got %v", err)
	}
	if fakeRaft.transferred.Load() != 0 {
		t.Fatalf("expected TransferLeadership not to be called when leader != local ID, got %d calls", fakeRaft.transferred.Load())
	}
	// Drain must hand off leadership to a different voter.
	if err := node.transferLeadership(ctx, 0, false); err == nil {
		t.Fatal("expected error for target=0")
	}
	if err := node.transferLeadership(ctx, 1, true); err == nil {
		t.Fatal("expected error for draining to self")
	}
}

func TestTransferLeadershipFromTargetFollower(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	node := &Node{cfg: Config{ID: 1, Tick: 10 * time.Millisecond, ElectionTicks: 10}, ctx: ctx}
	node.raft = drainedHandoffRaft{node: node}
	node.leader.Store(2)
	node.applied.Store(8)
	if err := node.transferLeadership(ctx, 1, false); err != nil {
		t.Fatalf("transfer requested on the destination voter: %v", err)
	}
	if node.LeaderID() != 1 {
		t.Fatalf("leader after transfer = %d, want 1", node.LeaderID())
	}
}

func TestAvailableStateFailedFastFlag(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	n := &Node{
		cfg:          Config{ID: 1},
		ctx:          ctx,
		cancel:       cancel,
		stateChanged: make(chan struct{}),
	}
	n.leader.Store(1)
	if err := n.availableState(true, false); err != nil {
		t.Fatalf("expected healthy leader, got %v", err)
	}
	sentinel := errors.New("disk fault")
	n.fail(sentinel)
	if !n.failed.Load() {
		t.Fatal("expected failed atomic flag to be true")
	}
	err := n.availableState(true, false)
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable after fail, got %v", err)
	}
}
