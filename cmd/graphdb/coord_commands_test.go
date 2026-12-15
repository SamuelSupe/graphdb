package main

import (
	"context"
	"math/rand/v2"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	coordrpc "github.com/SamuelSupe/graphdb/v3/internal/coord/rpc"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

func TestCoordCommandInspectAndValidation(t *testing.T) {
	ctx := context.Background()
	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory})
	if err != nil {
		t.Fatalf("engine.Open: %v", err)
	}
	defer eng.Close()

	if _, err := eng.AcquireLease(ctx, "prod/tenant:tenant-a", "writer-1", time.Minute); err != nil {
		t.Fatalf("AcquireLease: %v", err)
	}
	if _, err := eng.CompareAndSwap(ctx, "/kv/prod/tenants/tenant-a/manifest.parquet", []byte("m"), 0, coord.CASCondition{MustNotExist: true}); err != nil {
		t.Fatalf("CAS: %v", err)
	}

	srv, err := coordrpc.NewServer(coordrpc.ServerConfig{Store: eng, AuthToken: "cli-tok"})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	if err := runCoordCommand(ctx, []string{"inspect", "--endpoint", ts.URL, "--auth-token", "cli-tok", "--tenant", "tenant-a"}); err != nil {
		t.Fatalf("coord inspect failed: %v", err)
	}

	if err := runCoordCommand(ctx, []string{"unknown"}); err == nil || !strings.Contains(err.Error(), "unknown coord subcommand") {
		t.Fatalf("unknown subcommand err = %v", err)
	}
	t.Setenv("GRAPHDB_S3_BUCKET", "")
	t.Setenv("S3_BUCKET", "")
	if err := runCoordCommand(ctx, []string{"rebuild-from-s3", "--data-dir", t.TempDir()}); err == nil || !strings.Contains(err.Error(), "--s3-bucket") {
		t.Fatalf("rebuild-from-s3 without bucket err = %v", err)
	}
}

// TestProp_CoordRaftLeaderChangeCallbackOrderNeverLeaksOwnerGuard verifies Bug #25
// across 60 randomized rapid leader-flap bursts: regardless of goroutine scheduling
// order of async OnLeaderChange callbacks, once leadership ends the node NEVER retains
// an active CoordOwnerGuard.
func TestProp_CoordRaftLeaderChangeCallbackOrderNeverLeaksOwnerGuard(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x252525, 0x1EAD))
	for trial := range 60 {
		mem := storage.NewMemoryStore()
		var (
			mu       sync.Mutex
			guard    *storage.CoordOwnerGuard
			isLeader atomic.Bool
			wg       sync.WaitGroup
		)
		claim := func(ctx context.Context) (*storage.CoordOwnerGuard, error) {
			return storage.ClaimCoordOwner(ctx, storage.CoordOwnerConfig{
				Blobs: mem, Prefix: "flap", ClusterID: "raft-flap", InstanceID: "n1",
				Mode: "raft", TTL: time.Second, StartHeartbeat: true,
			})
		}
		flaps := 4 + rng.IntN(10)
		for i := range flaps {
			state := i%2 == 0
			isLeader.Store(state)
			wg.Add(1)
			go func() {
				defer wg.Done()
				syncRaftOwnerGuard(&mu, &guard, isLeader.Load, claim)
			}()
		}
		// Final authoritative state is always non-leader (stepped down).
		isLeader.Store(false)
		wg.Add(1)
		go func() {
			defer wg.Done()
			syncRaftOwnerGuard(&mu, &guard, isLeader.Load, claim)
		}()
		wg.Wait()
		// One final sync after all concurrent callbacks settle.
		syncRaftOwnerGuard(&mu, &guard, isLeader.Load, claim)

		mu.Lock()
		leaked := guard != nil
		mu.Unlock()
		if leaked {
			t.Fatalf("trial %d: Bug #25 regression: orphaned CoordOwnerGuard retained after Raft step-down!", trial)
		}
	}
}
