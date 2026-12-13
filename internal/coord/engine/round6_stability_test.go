package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

// TestProp_Round6_EngineBatchOverlayWALWriteErrorPropagatedToStagedNonMutatingOps
// verifies P0-R6-3: when a group-commit batch contains a mutating request (e.g.
// CAS creating a key or EnsureMinEpoch raising epoch) followed by a non-mutating
// request evaluated against the speculative batchOverlay (e.g. MustNotExist CAS
// getting ErrKeyExists, or EnsureMinEpoch returning nil no-op), a WAL WriteBatch
// failure MUST propagate the I/O error to the staged non-mutating requests rather
// than letting them return phantom conflict/success results derived from rolled-back
// mutations.
func TestProp_Round6_EngineBatchOverlayWALWriteErrorPropagatedToStagedNonMutatingOps(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(Config{
		Storage:               StorageLocal,
		DataDir:               dir,
		DisableBackgroundLoop: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = eng.Close() }()

	// Close the underlying WAL file descriptor to force WriteBatch to fail deterministically!
	if eng.wal == nil || eng.wal.file == nil {
		t.Fatal("expected local engine with open WAL file")
	}
	if err := eng.wal.file.Close(); err != nil {
		t.Fatalf("close wal file: %v", err)
	}

	ctx := context.Background()
	// Enqueue 4 requests into a single commit batch while holding inboxMu so they
	// are guaranteed to be processed together in one batchOverlay!
	req1 := &commitReq{
		ctx:   ctx,
		kind:  cmdCAS,
		key:   "/kv/r6-batch",
		value: []byte("v1"),
		cond:  coord.CASCondition{MustNotExist: true},
	}
	req2 := &commitReq{
		ctx:   ctx,
		kind:  cmdCAS,
		key:   "/kv/r6-batch",
		value: []byte("v2"),
		cond:  coord.CASCondition{MustNotExist: true}, // Would see phantom ErrKeyExists against speculative overlay!
	}
	req3 := &commitReq{
		ctx:   ctx,
		kind:  cmdEnsureMinEpoch,
		ns:    "ns-r6",
		epoch: 5,
	}
	req4 := &commitReq{
		ctx:   ctx,
		kind:  cmdEnsureMinEpoch,
		ns:    "ns-r6",
		epoch: 5, // Would see phantom no-op success against speculative overlay!
	}

	eng.inboxMu.Lock()
	if eng.pendingBatch == nil {
		eng.pendingBatch = &commitBatch{done: make(chan struct{})}
	}
	b := eng.pendingBatch
	b.reqs = append(b.reqs, req1, req2, req3, req4)
	select {
	case eng.inboxCh <- struct{}{}:
	default:
	}
	eng.inboxMu.Unlock()

	<-b.done

	if req1.err == nil {
		t.Fatal("req1 (mutating CAS) succeeded despite failed WAL WriteBatch")
	}
	if req2.err == nil || errors.Is(req2.err, coord.ErrKeyExists) {
		t.Fatalf("req2 (staged non-mutating MustNotExist CAS) err=%v, want WAL I/O error (NOT phantom ErrKeyExists or nil)", req2.err)
	}
	if req3.err == nil {
		t.Fatal("req3 (mutating EnsureMinEpoch) succeeded despite failed WAL WriteBatch")
	}
	if req4.err == nil {
		t.Fatalf("req4 (staged non-mutating EnsureMinEpoch) returned nil success despite rolled-back req3!")
	}
}

// TestProp_Round6_EngineFollowerApplyClosesLiveWatchers verifies P1-R6-5:
// applying replicated mutations with emitWatch=false MUST close any remaining
// live watcher channels so watchers cannot miss committed revisions silently across
// leader step-down / follower replay.
func TestProp_Round6_EngineFollowerApplyClosesLiveWatchers(t *testing.T) {
	eng, err := Open(Config{Storage: StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = eng.Close() }()

	wCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, err := eng.Watch(wCtx, "/kv/", 0)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}

	// Simulate Raft follower applying a committed entry (emitWatch=false)
	// while a stale watcher is still registered on the engine.
	res := eng.ApplyFSMCommand(FSMCommand{
		Op:         FSMOpCAS,
		ProposedAt: time.Now().UTC(),
		Key:        "/kv/replicated",
		Value:      []byte("from-leader"),
	}, false)
	if res.Err != nil {
		t.Fatalf("ApplyFSMCommand: %v", res.Err)
	}

	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("expected watcher channel to be closed when follower applied with emitWatch=false, got an event")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("watcher remained open after follower apply (silent missed revision!)")
	}
}
