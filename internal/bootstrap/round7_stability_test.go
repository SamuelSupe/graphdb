package bootstrap

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/config"
	coordrpc "github.com/SamuelSupe/graphdb/v3/internal/coord/rpc"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

// TestProp_Round7_S3CASMultiWriterCloseDoesNotRetireSharedOwner verifies P0-R7-1:
// in multi-writer s3cas mode (ownerStopOnly=true), closing Writer A stops its local
// owner heartbeat WITHOUT writing Retired: true to the shared owner.json marker, so
// surviving Writer B's CoordOwnerGuard never triggers false conflict/shutdown.
func TestProp_Round7_S3CASMultiWriterCloseDoesNotRetireSharedOwner(t *testing.T) {
	ctx := context.Background()
	blobs := storage.NewMemoryStore()
	const prefix = "prod-r7"

	guardA, err := storage.ClaimCoordOwner(ctx, storage.CoordOwnerConfig{
		Blobs:          blobs,
		Prefix:         prefix,
		ClusterID:      storage.S3CASCoordClusterID,
		InstanceID:     "s3cas-writer-a",
		Mode:           "s3cas",
		StartHeartbeat: true,
	})
	if err != nil {
		t.Fatalf("ClaimCoordOwner A: %v", err)
	}

	var bConflicted atomic.Bool
	guardB, err := storage.ClaimCoordOwner(ctx, storage.CoordOwnerConfig{
		Blobs:          blobs,
		Prefix:         prefix,
		ClusterID:      storage.S3CASCoordClusterID,
		InstanceID:     "s3cas-writer-b",
		Mode:           "s3cas",
		TTL:            150 * time.Millisecond,
		StartHeartbeat: true,
		OnConflict: func(storage.CoordOwnerMarker) {
			bConflicted.Store(true)
		},
	})
	if err != nil {
		t.Fatalf("ClaimCoordOwner B: %v", err)
	}
	defer guardB.Stop()

	// Wrap guardA in StorageRuntime with ownerStopOnly=true (exact s3cas wiring).
	rtA := &StorageRuntime{
		Store:         storage.NewTenantStore(blobs, prefix),
		ownerGuard:    guardA,
		ownerStopOnly: true,
	}
	if err := rtA.Close(); err != nil {
		t.Fatalf("rtA.Close(): %v", err)
	}

	// Shared owner.json MUST remain Retired: false and Writer B MUST remain healthy.
	rawMarker, err := blobs.Get(ctx, storage.CoordOwnerMarkerKey(prefix))
	if err != nil {
		t.Fatalf("read owner.json after s3cas Writer A close: %v", err)
	}
	var marker storage.CoordOwnerMarker
	if err := json.Unmarshal(rawMarker, &marker); err != nil {
		t.Fatalf("decode owner.json: %v", err)
	}
	if marker.Retired {
		t.Fatalf("s3cas Writer A Close() set Retired=true on shared owner.json (marker=%+v), killing surviving writers!", marker)
	}
	// Let Writer B's heartbeat loop run several cycles and verify it remains active & unconflicted.
	time.Sleep(150 * time.Millisecond)
	if bConflicted.Load() || guardB.Conflicted() {
		t.Fatal("surviving s3cas Writer B fired OnConflict after Writer A closed")
	}
	// Also verify another cluster (embedded) is still rejected while Writer B is alive!
	if _, err := storage.ClaimCoordOwner(ctx, storage.CoordOwnerConfig{
		Blobs:      blobs,
		Prefix:     prefix,
		ClusterID:  "rogue-embedded-cluster",
		InstanceID: "emb-rogue",
		Mode:       "embedded",
	}); !errors.Is(err, storage.ErrCoordOwnerConflict) {
		t.Fatalf("expected ErrCoordOwnerConflict from surviving Writer B, got %v", err)
	}
}

// TestProp_Round7_RemoteCoordClusterIDPropagatesStatsError verifies P1-R7-3:
// when a remote coordinator's Stats RPC fails (e.g. unreachable/503), remoteCoordClusterID
// returns an error instead of silently fabricating a fake "remote-<hash>" ClusterID
// that would poison owner.json and conflict with the real coordinator cluster.
func TestProp_Round7_RemoteCoordClusterIDPropagatesStatsError(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "coordinator unavailable", http.StatusServiceUnavailable)
	}))
	defer ts.Close()

	cli, err := coordrpc.NewClient(coordrpc.ClientConfig{
		Endpoints: []string{ts.URL},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cli.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	id, err := remoteCoordClusterID(ctx, cli, "prod-r7", []string{ts.URL})
	if err == nil {
		t.Fatalf("remoteCoordClusterID succeeded with fabricated id=%q despite unavailable coordinator; want error", id)
	}
}

// TestProp_Round7_ReaderModeSetsReadOnlyAndBlocksLeaseAcquisition verifies P1-R7-6:
// NewStorageRuntime with Mode="reader" sets Store.ReadOnly=true so read-only
// pods cannot acquire writer leases or mutate tasks/index-tasks via read endpoints.
func TestProp_Round7_ReaderModeSetsReadOnlyAndBlocksLeaseAcquisition(t *testing.T) {
	ctx := context.Background()
	rt, err := NewStorageRuntime(ctx, config.Config{
		StoreKind:  "memory",
		Mode:       "reader",
		Prefix:     "prod-r7",
		InstanceID: "reader-pod-1",
		CoordMode:  "s3cas",
	})
	if err != nil {
		t.Fatalf("NewStorageRuntime reader: %v", err)
	}
	defer func() { _ = rt.Close() }()

	if !rt.Store.ReadOnly {
		t.Fatal("expected reader runtime Store.ReadOnly=true")
	}
	_, err = rt.Store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:ro", Kind: "host"}},
	}, storage.CommitOptions{})
	if !errors.Is(err, storage.ErrLeaseHeld) {
		t.Fatalf("reader Store.Commit err=%v, want ErrLeaseHeld", err)
	}
}
