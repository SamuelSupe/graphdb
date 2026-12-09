package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestCoordGCReclaimsManifestMetadataArchivesAndOrphanBlobs(t *testing.T) {
	ctx := context.Background()
	blobs := NewMemoryStore()
	eng, err := coordengine.Open(coordengine.Config{
		Storage:      coordengine.StorageMemory,
		BackupStore:  NewCoordBlobBackupAdapter(blobs),
		BackupPrefix: "gcprod",
	})
	if err != nil {
		t.Fatalf("Open coord engine: %v", err)
	}
	defer eng.Close()

	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{
		Blobs:              blobs,
		Coord:              eng,
		Prefix:             "gcprod",
		BlobThresholdBytes: 512, // low threshold to exercise spill blobs deterministically
	})
	if err != nil {
		t.Fatalf("NewCoordinatedObjectStore: %v", err)
	}
	defer cs.CloseArchive(ctx)
	store := NewTenantStore(cs, "gcprod")
	store.GCGracePeriod = 0
	if _, err := store.InitTenant(ctx, "tenant-a"); err != nil {
		t.Fatalf("InitTenant: %v", err)
	}

	// Commit 10 versions -> generates 10+ immutable manifest archives on S3.
	for i := 1; i <= 10; i++ {
		if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: fmt.Sprintf("e-%d", i), Kind: "Host"}},
		}, CommitOptions{}); err != nil {
			t.Fatalf("Commit %d: %v", i, err)
		}
	}
	// Write 8 metadata updates -> generates 8 metadata-snapshots on S3.
	metaKey := store.tenantMetadataKey("tenant-a")
	for i := 1; i <= 8; i++ {
		raw, err := marshalParquetTenantMetadata(ctx, TenantMetadata{
			TenantID:  "tenant-a",
			Status:    TenantStatusActive,
			UpdatedAt: time.Now().UTC().Add(time.Duration(i) * time.Second),
		})
		if err != nil {
			t.Fatalf("marshal metadata %d: %v", i, err)
		}
		if err := cs.Put(ctx, metaKey, raw); err != nil {
			t.Fatalf("Put metadata %d: %v", i, err)
		}
		if err := cs.FlushArchive(ctx); err != nil {
			t.Fatalf("FlushArchive metadata %d: %v", i, err)
		}
	}

	if err := cs.FlushArchive(ctx); err != nil {
		t.Fatalf("FlushArchive: %v", err)
	}
	manifestsPrefix := path.Join("gcprod", "tenants", "tenant-a", "manifests") + "/"
	metaSnapsPrefix := path.Join("gcprod", "tenants", "tenant-a", "metadata-snapshots") + "/"
	beforeManifests, _ := blobs.List(ctx, manifestsPrefix)
	beforeMetaSnaps, _ := blobs.List(ctx, metaSnapsPrefix)
	if len(beforeManifests) < 10 || len(beforeMetaSnaps) < 8 {
		t.Fatalf("expected >=10 manifest archives (%d) and >=8 metadata snapshots (%d)", len(beforeManifests), len(beforeMetaSnaps))
	}

	// Run GC keeping 3 newest archives of each type.
	rep, err := store.RunGC(ctx, "tenant-a", GCOptions{
		KeepSnapshots:     1,
		KeepCoordArchives: 3,
	})
	if err != nil {
		t.Fatalf("RunGC: %v", err)
	}
	if rep.DeletedCoordinatorManifests == 0 || rep.DeletedCoordinatorMetadataSnapshots == 0 {
		t.Fatalf("expected deleted coord archives, got manifests=%d metadata=%d", rep.DeletedCoordinatorManifests, rep.DeletedCoordinatorMetadataSnapshots)
	}
	afterManifests, _ := blobs.List(ctx, manifestsPrefix)
	afterMetaSnaps, _ := blobs.List(ctx, metaSnapsPrefix)
	if len(afterManifests) != 3 {
		t.Fatalf("remaining manifest archives = %d, want 3", len(afterManifests))
	}
	if len(afterMetaSnaps) != 3 {
		t.Fatalf("remaining metadata snapshots = %d, want 3", len(afterMetaSnaps))
	}

	// Disaster rebuild MUST still recover the exact latest version after archive GC!
	rebuildRep, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{
		Blobs: blobs, Prefix: "gcprod", DryRun: true, IgnoreCoordSnapshots: true,
	})
	if err != nil {
		t.Fatalf("RebuildCoordFromS3 after archive GC: %v", err)
	}
	if len(rebuildRep.Tenants) != 1 || rebuildRep.Tenants[0].Version < 10 {
		t.Fatalf("rebuild report after archive GC = %+v", rebuildRep)
	}

	// Exercise coord/blobs/ orphan GC with live + snapshot + orphan + recent protection.
	spillKey := path.Join("gcprod", "tenants", "tenant-a", "config", "big.json")
	v1Data := bytes.Repeat([]byte("A"), 1024)
	v2Data := bytes.Repeat([]byte("B"), 1024)
	v3Data := bytes.Repeat([]byte("C"), 1024)
	currentBlobKey := func() string {
		e, err := eng.Get(ctx, coordKVKey(spillKey))
		if err != nil {
			t.Fatalf("eng.Get spillKey: %v", err)
		}
		ptr, ok, err := decodeBlobPointer(e.Value)
		if err != nil || !ok {
			t.Fatalf("decodeBlobPointer: ok=%v err=%v", ok, err)
		}
		return ptr.BlobKey
	}
	if err := cs.Put(ctx, spillKey, v1Data); err != nil {
		t.Fatalf("spill v1 (orphan): %v", err)
	}
	v1BlobKey := currentBlobKey()
	if err := cs.Put(ctx, spillKey, v2Data); err != nil {
		t.Fatalf("spill v2 (snapshot-protected): %v", err)
	}
	v2BlobKey := currentBlobKey()
	// Back up coordinator snapshot while v2 is live -> v2 blob is protected by S3 snapshot!
	if err := eng.BackupSnapshotToS3(ctx); err != nil {
		t.Fatalf("BackupSnapshotToS3: %v", err)
	}
	// Now overwrite with v3 -> v3 is live, v2 is snapshot-protected, v1 is a pure orphan!
	if err := cs.Put(ctx, spillKey, v3Data); err != nil {
		t.Fatalf("spill v3 (live): %v", err)
	}
	v3BlobKey := currentBlobKey()

	// With a large minAge grace window, nothing should be deleted yet.
	deferredRep, err := store.CleanupCoordBlobs(ctx, time.Hour, false)
	if err != nil {
		t.Fatalf("CleanupCoordBlobs deferred: %v", err)
	}
	if deferredRep.Deleted != 0 || deferredRep.DeferredRecent == 0 {
		t.Fatalf("expected 0 deleted and >=1 deferred, got %+v", deferredRep)
	}

	// With minAge=0, pure orphans (including v1BlobKey) are deleted while v2 (snapshot) and v3 (live) survive!
	cleanRep, err := store.CleanupCoordBlobs(ctx, 0, false)
	if err != nil {
		t.Fatalf("CleanupCoordBlobs clean: %v", err)
	}
	if cleanRep.Deleted != deferredRep.DeferredRecent || cleanRep.Referenced < 2 {
		t.Fatalf("expected %d deleted and >=2 referenced (live + snapshot), got %+v", deferredRep.DeferredRecent, cleanRep)
	}
	if exists, err := objectExists(ctx, blobs, v1BlobKey); err != nil || exists {
		t.Fatalf("orphan blob %q still exists=%v err=%v", v1BlobKey, exists, err)
	}
	if exists, err := objectExists(ctx, blobs, v2BlobKey); err != nil || !exists {
		t.Fatalf("snapshot-protected blob %q was deleted! exists=%v err=%v", v2BlobKey, exists, err)
	}
	if exists, err := objectExists(ctx, blobs, v3BlobKey); err != nil || !exists {
		t.Fatalf("live blob %q was deleted! exists=%v err=%v", v3BlobKey, exists, err)
	}
	// Live value MUST still read cleanly.
	gotLive, err := cs.Get(ctx, spillKey)
	if err != nil || !bytes.Equal(gotLive, v3Data) {
		t.Fatalf("live spilled value corrupted: err=%v len=%d", err, len(gotLive))
	}
}

func TestCoordinatedReaderHeartbeatsNeverEvictReaderCacheWatch(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dir := t.TempDir()
	eng, err := coordengine.Open(coordengine.Config{
		Storage:       coordengine.StorageLocal,
		DataDir:       dir,
		SweepInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open local engine: %v", err)
	}
	defer eng.Close()

	blobs := NewMemoryStore()
	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{Blobs: blobs, Coord: eng, Prefix: "hb"})
	if err != nil {
		t.Fatalf("NewCoordinatedObjectStore: %v", err)
	}
	store := NewTenantStore(cs, "hb")
	if _, err := store.InitTenant(ctx, "tenant-a"); err != nil {
		t.Fatalf("InitTenant: %v", err)
	}

	cache := NewReaderCache(store, time.Hour)
	cache.Start(ctx)
	defer cache.Close()
	// Give watch subscription a moment to attach.
	time.Sleep(30 * time.Millisecond)

	stBefore, _ := eng.Stats(ctx)
	watchBefore := cache.WatchEventsReceived()

	// Publish 50 distinct reader heartbeats through TenantStore.PutReaderHeartbeat.
	for i := range 50 {
		if _, err := store.PutReaderHeartbeat(ctx, "tenant-a", ReaderHeartbeat{
			ReaderID:        fmt.Sprintf("reader-%03d", i),
			Status:          "fresh",
			Fresh:           true,
			Consistent:      true,
			ManifestVersion: 1,
			VisibleVersion:  1,
		}); err != nil {
			t.Fatalf("PutReaderHeartbeat %d: %v", i, err)
		}
	}

	stAfter, _ := eng.Stats(ctx)
	if stAfter.FsyncTotal != stBefore.FsyncTotal {
		t.Fatalf("reader heartbeats triggered WAL fsyncs! before=%d after=%d", stBefore.FsyncTotal, stAfter.FsyncTotal)
	}
	if gotWatch := cache.WatchEventsReceived(); gotWatch != watchBefore {
		t.Fatalf("reader heartbeats polluted ReaderCache Watch! before=%d after=%d", watchBefore, gotWatch)
	}
	listed, err := store.ListReaderHeartbeats(ctx, "tenant-a")
	if err != nil || len(listed) != 50 {
		t.Fatalf("ListReaderHeartbeats = %d, err=%v (want 50)", len(listed), err)
	}
}

func TestCoordOwnerGuardPreventsDualEmbeddedSplitBrain(t *testing.T) {
	ctx := context.Background()
	blobs := NewMemoryStore()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	dirA := t.TempDir()
	dirB := t.TempDir()
	idA, err := LoadOrCreateCoordClusterID(dirA)
	if err != nil {
		t.Fatalf("LoadOrCreateCoordClusterID A: %v", err)
	}
	// Reloading same dir MUST return identical persistent cluster ID.
	if idA2, err := LoadOrCreateCoordClusterID(dirA); err != nil || idA2 != idA {
		t.Fatalf("cluster ID not persistent: %q vs %q (err=%v)", idA, idA2, err)
	}
	idB, err := LoadOrCreateCoordClusterID(dirB)
	if err != nil || idB == idA {
		t.Fatalf("expected distinct cluster IDs, got A=%q B=%q err=%v", idA, idB, err)
	}

	// Node A claims ownership.
	guardA, err := ClaimCoordOwner(ctx, CoordOwnerConfig{
		Blobs: blobs, Prefix: "prod", ClusterID: idA, InstanceID: "node-a", Mode: "embedded", TTL: 60 * time.Second, Now: clock,
	})
	if err != nil {
		t.Fatalf("ClaimCoordOwner A: %v", err)
	}

	// Node B pointing at the SAME S3 prefix MUST be rejected!
	if _, err := ClaimCoordOwner(ctx, CoordOwnerConfig{
		Blobs: blobs, Prefix: "prod", ClusterID: idB, InstanceID: "node-b", Mode: "embedded", TTL: 60 * time.Second, Now: clock,
	}); !errors.Is(err, ErrCoordOwnerConflict) {
		t.Fatalf("dual embedded claim err=%v, want ErrCoordOwnerConflict", err)
	}

	// Same cluster A restarting with same DataDir MUST succeed immediately.
	guardA2, err := ClaimCoordOwner(ctx, CoordOwnerConfig{
		Blobs: blobs, Prefix: "prod", ClusterID: idA, InstanceID: "node-a", Mode: "embedded", TTL: 60 * time.Second, Now: clock,
	})
	if err != nil {
		t.Fatalf("same cluster restart failed: %v", err)
	}

	// Simultaneous cold-start overwrite detection on renewOnce.
	var conflictSeen atomic.Bool
	guardA2.onConflict = func(CoordOwnerMarker) { conflictSeen.Store(true) }
	_ = blobs.Put(ctx, CoordOwnerMarkerKey("prod"), []byte(fmt.Sprintf(
		`{"cluster_id":%q,"instance_id":"intruder","mode":"embedded","heartbeat_at":%q,"ttl_seconds":60}`,
		idB, now.Format(time.RFC3339Nano),
	)))
	guardA2.renewOnce(ctx)
	if !guardA2.Conflicted() || !conflictSeen.Load() {
		t.Fatal("expected renewOnce to detect concurrent owner overwrite")
	}

	// Restore A's ownership, then release cleanly -> Node B can take over immediately!
	_ = guardA.writeMarker(ctx, now, false)
	if err := guardA.Release(ctx); err != nil {
		t.Fatalf("Release A: %v", err)
	}
	guardB, err := ClaimCoordOwner(ctx, CoordOwnerConfig{
		Blobs: blobs, Prefix: "prod", ClusterID: idB, InstanceID: "node-b", Mode: "embedded", TTL: 60 * time.Second, Now: clock,
	})
	if err != nil {
		t.Fatalf("ClaimCoordOwner B after graceful release: %v", err)
	}
	_ = guardB.Release(ctx)
}

type countingCoordStore struct {
	coord.Store
	getCalls      atomic.Int64
	casCalls      atomic.Int64
	deleteCalls   atomic.Int64
	getLeaseCalls atomic.Int64
	acquireCalls  atomic.Int64
}

func (c *countingCoordStore) Get(ctx context.Context, key string) (coord.Entry, error) {
	c.getCalls.Add(1)
	return c.Store.Get(ctx, key)
}
func (c *countingCoordStore) CompareAndSwap(ctx context.Context, key string, value []byte, ttl time.Duration, cond coord.CASCondition) (coord.Entry, error) {
	c.casCalls.Add(1)
	return c.Store.CompareAndSwap(ctx, key, value, ttl, cond)
}
func (c *countingCoordStore) DeleteIf(ctx context.Context, key string, cond coord.CASCondition) error {
	c.deleteCalls.Add(1)
	return c.Store.DeleteIf(ctx, key, cond)
}
func (c *countingCoordStore) DeleteIfWithRev(ctx context.Context, key string, cond coord.CASCondition) (bool, uint64, error) {
	c.deleteCalls.Add(1)
	if vd, ok := c.Store.(coord.VersionedDeleter); ok {
		return vd.DeleteIfWithRev(ctx, key, cond)
	}
	err := c.Store.DeleteIf(ctx, key, cond)
	return err == nil, 0, err
}
func (c *countingCoordStore) GetLease(ctx context.Context, ns string) (coord.Lease, error) {
	c.getLeaseCalls.Add(1)
	return c.Store.GetLease(ctx, ns)
}
func (c *countingCoordStore) AcquireLease(ctx context.Context, ns, owner string, ttl time.Duration) (coord.Lease, error) {
	c.acquireCalls.Add(1)
	return c.Store.AcquireLease(ctx, ns, owner, ttl)
}

func TestPutTenantConditionalSkipsRedundantFenceRPCsInCoordMode(t *testing.T) {
	ctx := context.Background()
	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory})
	if err != nil {
		t.Fatalf("Open engine: %v", err)
	}
	defer eng.Close()

	spy := &countingCoordStore{Store: eng}
	blobs := NewMemoryStore()
	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{Blobs: blobs, Coord: spy, Prefix: "fast"})
	if err != nil {
		t.Fatalf("NewCoordinatedObjectStore: %v", err)
	}
	store := NewTenantStore(cs, "fast")
	store.InstanceID = "writer-1"
	if err := store.acquireWriterLease(ctx, "tenant-a"); err != nil {
		t.Fatalf("acquireWriterLease: %v", err)
	}
	boundCtx, err := store.rebindCurrentWriterFence(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("rebindCurrentWriterFence: %v", err)
	}

	ctrlKey := path.Join("fast", "tenants", "tenant-a", "config", "settings.json")

	// Reset counters before measuring a fenced create (IfNoneMatch) + fenced update (IfMatch) + fenced delete.
	spy.getCalls.Store(0)
	spy.getLeaseCalls.Store(0)
	spy.casCalls.Store(0)
	spy.deleteCalls.Store(0)

	meta1, err := store.putTenantConditional(boundCtx, "tenant-a", ctrlKey, []byte(`{"a":1}`), PutCondition{IfNoneMatch: true})
	if err != nil {
		t.Fatalf("fenced create: %v", err)
	}
	if spy.getLeaseCalls.Load() != 0 || spy.getCalls.Load() != 0 || spy.casCalls.Load() != 1 {
		t.Fatalf("create RPC counts: GetLease=%d Get=%d CAS=%d (want 0, 0, 1)",
			spy.getLeaseCalls.Load(), spy.getCalls.Load(), spy.casCalls.Load())
	}

	spy.getCalls.Store(0)
	spy.getLeaseCalls.Store(0)
	spy.casCalls.Store(0)
	if _, err := store.putTenantConditional(boundCtx, "tenant-a", ctrlKey, []byte(`{"a":2}`), PutCondition{IfMatch: meta1.ETag}); err != nil {
		t.Fatalf("fenced update: %v", err)
	}
	if spy.getLeaseCalls.Load() != 0 || spy.getCalls.Load() != 0 || spy.casCalls.Load() != 1 {
		t.Fatalf("update RPC counts: GetLease=%d Get=%d CAS=%d (want 0, 0, 1)",
			spy.getLeaseCalls.Load(), spy.getCalls.Load(), spy.casCalls.Load())
	}

	spy.getCalls.Store(0)
	spy.getLeaseCalls.Store(0)
	spy.deleteCalls.Store(0)
	if err := store.deleteTenantObject(boundCtx, "tenant-a", ctrlKey); err != nil {
		t.Fatalf("fenced delete: %v", err)
	}
	if spy.getLeaseCalls.Load() != 0 || spy.getCalls.Load() != 0 || spy.deleteCalls.Load() != 1 {
		t.Fatalf("delete RPC counts: GetLease=%d Get=%d DeleteIf=%d (want 0, 0, 1)",
			spy.getLeaseCalls.Load(), spy.getCalls.Load(), spy.deleteCalls.Load())
	}

	// Simulate takeover by writer-2 -> atomic RequireFence MUST still fence writer-1 with 1 single CAS!
	ns := coord.TenantLeaseNamespace("fast", "tenant-a")
	l1, _ := eng.GetLease(ctx, ns)
	if err := eng.ReleaseLease(ctx, ns, l1.OwnerID, l1.FenceToken, l1.FenceEpoch); err != nil {
		t.Fatalf("ReleaseLease: %v", err)
	}
	if _, err := eng.AcquireLease(ctx, ns, "writer-2", time.Minute); err != nil {
		t.Fatalf("AcquireLease writer-2: %v", err)
	}
	if _, err := store.putTenantConditional(boundCtx, "tenant-a", ctrlKey, []byte(`{"zombie":true}`), PutCondition{IfNoneMatch: true}); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("expected ErrLeaseHeld from atomic RequireFence, got %v", err)
	}
	// Stale cached lease must have been evicted upon ErrLeaseHeld.
	if _, _, ok := store.getCachedWriterLeaseAny("tenant-a"); ok {
		t.Fatal("expected stale cached writer lease to be evicted after atomic fence rejection")
	}
}
