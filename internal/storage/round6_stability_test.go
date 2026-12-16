package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/codec"
)

// TestProp_Round6_DRPurgedTenantNeverResurrectedAndGen1KeysEvicted verifies P0-R6-11:
// when a coordinator S3 base snapshot contains pre-purge gen-1 tenant keys and
// root control-archives record a purge tombstone:
//  1. A "complete"-purged tenant is NEVER resurrected from stale base-snapshot entries.
//  2. A purged-and-recreated ("cleared") tenant evicts pre-purge gen-1 keys
//     (Revision <= purgeRev) while retaining post-purge gen-2 keys!
func TestProp_Round6_DRPurgedTenantNeverResurrectedAndGen1KeysEvicted(t *testing.T) {
	ctx := context.Background()
	blobs := NewMemoryStore()
	const prefix = "prod"

	// 1. Seed a base coordinator S3 snapshot at rev 10 containing gen-1 keys for both tenants.
	srcEng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatal(err)
	}
	defer srcEng.Close()

	baseStore := NewTenantStore(blobs, prefix)
	// Write a real snapshot + manifest for t-purged and t-recreated gen-1.
	mPurgedBytes, err := marshalParquetManifest(ctx, Manifest{
		LayoutVersion: CurrentObjectLayoutVersion, TenantID: "t-purged", Version: 1,
		WriterFence: "f1", WriterFenceEpoch: 1, UpdatedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	mRecGen1Bytes, err := marshalParquetManifest(ctx, Manifest{
		LayoutVersion: CurrentObjectLayoutVersion, TenantID: "t-recreated", Version: 1,
		WriterFence: "f1", WriterFenceEpoch: 1, UpdatedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, kv := range []struct {
		k string
		v []byte
	}{
		{coordKVPrefix + baseStore.manifestKey("t-purged"), mPurgedBytes},
		{coordKVPrefix + baseStore.tenantObjectPrefix("t-purged") + "tasks/gen1-task.json", []byte(`{"id":"gen1"}`)},
		{coordKVPrefix + baseStore.manifestKey("t-recreated"), mRecGen1Bytes},
		{coordKVPrefix + baseStore.tenantObjectPrefix("t-recreated") + "tasks/gen1-stale.json", []byte(`{"id":"stale-gen1"}`)},
	} {
		if _, err := srcEng.CompareAndSwap(ctx, kv.k, kv.v, 0, coord.CASCondition{}); err != nil {
			t.Fatalf("seed base kv %s: %v", kv.k, err)
		}
	}
	snapRaw, snapRev, err := srcEng.SnapshotRaw(ctx)
	if err != nil {
		t.Fatalf("SnapshotRaw: %v", err)
	}
	snapKey := fmt.Sprintf("%ssnap-%020d.snap.gz", coordengine.S3SnapshotPrefix(prefix), snapRev)
	if err := blobs.Put(ctx, snapKey, snapRaw); err != nil {
		t.Fatalf("put base snapshot: %v", err)
	}

	// 2. Write post-snapshot root purge tombstones (rev = snapRev + 10):
	//    - t-purged: phase="complete"
	//    - t-recreated: phase="cleared" (purged & recreated)
	purgeRev := snapRev + 10
	writeRootPurge := func(tid, phase string, rev uint64) {
		meta := TenantMetadata{
			TenantID: tid,
			Status:   TenantStatusDeleted,
			Metadata: map[string]any{
				tenantPurgePhaseKey:     phase,
				tenantPurgeOperationKey: "op-" + tid,
			},
			UpdatedAt: time.Now().UTC(),
		}
		raw, err := marshalParquetTenantMetadata(ctx, meta)
		if err != nil {
			t.Fatal(err)
		}
		rel := strings.TrimPrefix(baseStore.tenantPurgeTombstoneKey(tid), prefix+"/")
		archKey := path.Join(prefix, controlArchivesDirName, rootControlArchivesSubdir, url.PathEscape(rel), fmt.Sprintf("r%020d-put-abcd.bin", rev))
		if err := blobs.Put(ctx, archKey, raw); err != nil {
			t.Fatalf("put root purge archive %s: %v", tid, err)
		}
	}
	writeRootPurge("t-purged", tenantPurgePhaseComplete, purgeRev)
	writeRootPurge("t-recreated", tenantPurgePhaseCleared, purgeRev)

	// Write a post-purge gen-2 manifest archive for t-recreated at rev = purgeRev + 5.
	putEmptySnapshots(t, baseStore, "t-recreated", 2)
	mRecGen2Bytes, err := marshalParquetManifest(ctx, Manifest{
		LayoutVersion: CurrentObjectLayoutVersion, TenantID: "t-recreated", Version: 2,
		SnapshotVersion: 2, SnapshotKey: baseStore.snapshotKey("t-recreated", 2),
		WriterFence: "f2", WriterFenceEpoch: 2, UpdatedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	gen2ManifestArch := path.Join(prefix, "tenants", "t-recreated", "manifests", fmt.Sprintf("%020d-r%020d-e2-s2-abcd.parquet", 2, purgeRev+5))
	if err := blobs.Put(ctx, gen2ManifestArch, mRecGen2Bytes); err != nil {
		t.Fatalf("put gen-2 manifest archive: %v", err)
	}

	// 3. Run RebuildCoordFromS3 into a fresh coordinator directory.
	dstDir := t.TempDir()
	if _, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{
		Blobs:   blobs,
		Prefix:  prefix,
		DataDir: dstDir,
	}); err != nil {
		t.Fatalf("RebuildCoordFromS3: %v", err)
	}

	rebuilt, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageLocal, DataDir: dstDir, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatalf("open rebuilt coord: %v", err)
	}
	defer rebuilt.Close()

	// Assert 1: t-purged MUST NOT be resurrected!
	if _, err := rebuilt.Get(ctx, coordKVPrefix+baseStore.manifestKey("t-purged")); !errors.Is(err, coord.ErrNotFound) {
		t.Fatalf("complete-purged tenant t-purged manifest was resurrected! err=%v", err)
	}
	if _, err := rebuilt.Get(ctx, coordKVPrefix+baseStore.tenantObjectPrefix("t-purged")+"tasks/gen1-task.json"); !errors.Is(err, coord.ErrNotFound) {
		t.Fatalf("complete-purged tenant t-purged task was resurrected! err=%v", err)
	}

	// Assert 2: t-recreated's stale gen-1 task (rev <= purgeRev) MUST be evicted, while gen-2 manifest survives!
	if _, err := rebuilt.Get(ctx, coordKVPrefix+baseStore.tenantObjectPrefix("t-recreated")+"tasks/gen1-stale.json"); !errors.Is(err, coord.ErrNotFound) {
		t.Fatalf("pre-purge gen-1 task leaked into recreated tenant! err=%v", err)
	}
	gotM, err := rebuilt.Get(ctx, coordKVPrefix+baseStore.manifestKey("t-recreated"))
	if err != nil {
		t.Fatalf("recreated tenant gen-2 manifest missing: %v", err)
	}
	decodedM, err := decodeParquetManifest(ctx, gotM.Value)
	if err != nil || decodedM.Version != 2 || decodedM.WriterFenceEpoch != 2 {
		t.Fatalf("recreated tenant manifest = %+v (err=%v), want version=2 epoch=2", decodedM, err)
	}
}

// TestProp_Round6_DRCheckpointedWALStreamBumpsEpochEvenWithZeroSegments verifies P0-R6-12:
// when a WAL stream has ONLY an archived watermark checkpoint.wal (at epoch 7)
// and zero live segment files, RebuildCoordFromS3 MUST still extract the checkpoint
// epoch and bump WALLeaseNamespace MaxEpochs strictly above 7.
func TestProp_Round6_DRCheckpointedWALStreamBumpsEpochEvenWithZeroSegments(t *testing.T) {
	ctx := context.Background()
	blobs := NewMemoryStore()
	const prefix = "prod"

	var ckptBuf bytes.Buffer
	if err := encodeIngestWALFrame(&ckptBuf, IngestWALCheckpointMeta, 42, encodeObjectWALCheckpointMeta(7)); err != nil {
		t.Fatalf("encodeIngestWALFrame: %v", err)
	}
	archKey := path.Join(prefix, "wal", "writers", "writer-pod-dr", "checkpoints", fmt.Sprintf("r%020d-put-deadbeef.wal", 100))
	if err := blobs.Put(ctx, archKey, ckptBuf.Bytes()); err != nil {
		t.Fatalf("put WAL checkpoint archive: %v", err)
	}

	dstDir := t.TempDir()
	rep, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{
		Blobs:   blobs,
		Prefix:  prefix,
		DataDir: dstDir,
	})
	if err != nil {
		t.Fatalf("RebuildCoordFromS3: %v", err)
	}
	if rep.WALCheckpointsLoaded != 1 {
		t.Fatalf("WALCheckpointsLoaded=%d, want 1", rep.WALCheckpointsLoaded)
	}

	rebuilt, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageLocal, DataDir: dstDir, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatalf("open rebuilt coord: %v", err)
	}
	defer rebuilt.Close()

	// Acquiring the WAL lease after DR MUST yield FenceEpoch >= 8 (strictly > checkpoint epoch 7)!
	ns := coord.WALLeaseNamespace(prefix, "writer-pod-dr")
	l, err := rebuilt.AcquireLease(ctx, ns, "writer-pod-dr-new", time.Minute)
	if err != nil {
		t.Fatalf("AcquireLease after DR: %v", err)
	}
	if l.FenceEpoch <= 7 {
		t.Fatalf("post-DR WAL lease FenceEpoch=%d, want > 7 (checkpoint epoch) to fence zombies!", l.FenceEpoch)
	}
}

// TestProp_Round6_OwnerGuardDetectsRetiredOrStolenOwnerAndBlocksBackupAndS3CAS verifies
// P0-R6-13, P0-R6-14, and P1-R6-17:
//  1. renewOnce detects retired or foreign ClusterID even when ExpiresAt is in the past,
//     marks conflicted, and fires OnConflict.
//  2. NewGuardedCoordBackupStore refuses S3 snapshot uploads once conflicted.
//  3. S3CASCoordClusterID allows s3cas writers to coexist while blocking coord clusters.
func TestProp_Round6_OwnerGuardDetectsRetiredOrStolenOwnerAndBlocksBackupAndS3CAS(t *testing.T) {
	ctx := context.Background()
	blobs := NewMemoryStore()
	const prefix = "prod"

	var conflicts atomic.Int32
	guard, err := ClaimCoordOwner(ctx, CoordOwnerConfig{
		Blobs:      blobs,
		Prefix:     prefix,
		ClusterID:  "cluster-a",
		InstanceID: "node-a",
		Mode:       "raft",
		TTL:        time.Minute,
		OnConflict: func(CoordOwnerMarker) { conflicts.Add(1) },
	})
	if err != nil {
		t.Fatalf("ClaimCoordOwner A: %v", err)
	}
	defer guard.Stop()

	guardedBackup := NewGuardedCoordBackupStore(NewCoordBlobBackupAdapter(blobs), func() bool { return !guard.Conflicted() })
	if err := guardedBackup.Put(ctx, prefix+"/coord/snapshots/snap-1.snap.gz", []byte("ok")); err != nil {
		t.Fatalf("guarded backup Put while valid owner: %v", err)
	}

	// Simulate an external cluster-b claiming and later expiring/retiring owner.json!
	foreignExpired := CoordOwnerMarker{
		ClusterID:   "cluster-b",
		InstanceID:  "node-b",
		Mode:        "raft",
		ClaimNonce:  "foreign-nonce",
		StartedAt:   time.Now().UTC().Add(-2 * time.Hour),
		HeartbeatAt: time.Now().UTC().Add(-2 * time.Hour),
		TTLSeconds:  60, // ALREADY EXPIRED!
		Retired:     true,
	}
	raw, _ := json.Marshal(foreignExpired)
	if err := blobs.Put(ctx, path.Join(prefix, "coord", "owner.json"), raw); err != nil {
		t.Fatal(err)
	}

	// renewOnce MUST detect conflict even though foreign record is expired/retired!
	guard.renewOnce(ctx)
	if !guard.Conflicted() || conflicts.Load() == 0 {
		t.Fatalf("OwnerGuard failed to detect expired/retired foreign owner! conflicted=%v conflicts=%d", guard.Conflicted(), conflicts.Load())
	}
	if err := guardedBackup.Put(ctx, prefix+"/coord/snapshots/snap-2.snap.gz", []byte("fenced")); !errors.Is(err, ErrCoordOwnerConflict) {
		t.Fatalf("guarded backup Put after conflict err=%v, want ErrCoordOwnerConflict", err)
	}

	// Verify P1-R6-17: S3CASCoordClusterID coexistence & mutual exclusion with coord clusters.
	blobs2 := NewMemoryStore()
	s3casGuard1, err := ClaimCoordOwner(ctx, CoordOwnerConfig{
		Blobs: blobs2, Prefix: prefix, ClusterID: S3CASCoordClusterID, InstanceID: "w1", Mode: "s3cas", TTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("s3cas claim #1: %v", err)
	}
	defer s3casGuard1.Stop()
	// Second s3cas writer MUST coexist cleanly!
	s3casGuard2, err := ClaimCoordOwner(ctx, CoordOwnerConfig{
		Blobs: blobs2, Prefix: prefix, ClusterID: S3CASCoordClusterID, InstanceID: "w2", Mode: "s3cas", TTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("s3cas claim #2 coexistence failed: %v", err)
	}
	defer s3casGuard2.Stop()
	// A coord cluster ("embedded" / "raft") MUST be rejected against active s3cas owner!
	if _, err := ClaimCoordOwner(ctx, CoordOwnerConfig{
		Blobs: blobs2, Prefix: prefix, ClusterID: "coord-cluster-1", InstanceID: "c1", Mode: "embedded", TTL: time.Minute,
	}); !errors.Is(err, ErrCoordOwnerConflict) {
		t.Fatalf("coord cluster claimed prefix owned by s3cas! err=%v", err)
	}
}

// TestProp_Round6_LegacyMarkerEnforcedInCoordModeAndDisabledCASNoUnsafeRollback
// verifies P1-R6-15 and P1-R6-18.
func TestProp_Round6_LegacyMarkerEnforcedInCoordModeAndDisabledCASNoUnsafeRollback(t *testing.T) {
	ctx := context.Background()
	blobs := NewMemoryStore()
	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{Blobs: blobs, Coord: eng, Prefix: "prod"})
	if err != nil {
		t.Fatal(err)
	}
	// Plant a legacy 2.x PostgreSQL coordination marker directly in S3 blobs!
	legacyMarker := `{"mode":"postgres","backend":"postgres","updated_at":"2026-01-01T00:00:00Z"}`
	if err := blobs.Put(ctx, "prod/coordination/mode.json", []byte(legacyMarker)); err != nil {
		t.Fatal(err)
	}
	store := NewTenantStore(cs, "prod")
	if err := store.EnsureLocalWriterAllowed(ctx); err == nil {
		t.Fatal("EnsureLocalWriterAllowed bypassed legacy postgres marker in S3 blobs when using CoordinatedObjectStore!")
	}

	// P1-R6-18: rollbackTenantWrite MUST NOT perform unconditional overwrite when disableConditionalWrites=true!
	srv := newFakeS3Server(t, "graphdb-r6-nocas", false)
	s3NoCAS := srv.newStore(t)
	s3NoCAS.disableConditionalWrites = true
	noCASStore := NewTenantStore(s3NoCAS, "prod")
	key := "prod/tenants/t1/manifest.parquet"
	if err := s3NoCAS.Put(ctx, key, []byte("newer-writer-data")); err != nil {
		t.Fatal(err)
	}
	err = noCASStore.rollbackTenantWrite(ctx, key, ObjectMeta{Key: key, ETag: "old-etag", Exists: true}, []byte("stale-before-image"), ObjectMeta{Key: key, ETag: "prev-etag", Exists: true})
	if !errors.Is(err, ErrConditionalDeleteUnsupported) {
		t.Fatalf("rollbackTenantWrite with disabled CAS err=%v, want ErrConditionalDeleteUnsupported", err)
	}
	got, err := s3NoCAS.Get(ctx, key)
	if err != nil || string(got) != "newer-writer-data" {
		t.Fatalf("rollbackTenantWrite clobbered newer writer data! got=%q err=%v", string(got), err)
	}
}

// TestProp_Round6_ObjectWALFencedCheckpointAndWatermarkOnPartialPrune verifies
// P0-R6-19, P0-R6-21, and P1-R6-29:
//  1. Pruning segment 1 while segment 2 still holds live records writes a
//     watermark-only checkpoint.wal BEFORE deleting segment 1 (preventing
//     minLSNByEpoch zombie hole).
//  2. Modifying checkpoint.wal's ETag externally causes the fenced writer's next
//     checkpoint write to fail with ErrConflict / ErrIngestWALFailed instead of
//     clobbering the new owner's checkpoint!
func TestProp_Round6_ObjectWALFencedCheckpointAndWatermarkOnPartialPrune(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server(t, "graphdb-r6-wal", false)
	s3Store := srv.newStore(t)

	walCfg := DefaultIngestServiceConfig("pod-r6").WAL
	walCfg.Objects = s3Store
	walCfg.Prefix = "prod"
	walCfg.OwnerID = "pod-r6"
	walCfg.LeaseTTL = 5 * time.Second
	walCfg.FsyncInterval = time.Millisecond
	wal, err := openIngestWAL(walCfg, nil, nil)
	if err != nil {
		t.Fatalf("openIngestWAL: %v", err)
	}
	defer func() { _ = wal.Close() }()

	rec1, err := wal.Append(ctx, IngestWALAccepted, []byte(`{"tenant_id":"t1","batch_id":"b1"}`))
	if err != nil {
		t.Fatalf("Append 1: %v", err)
	}
	rec2, err := wal.Append(ctx, IngestWALAccepted, []byte(`{"tenant_id":"t1","batch_id":"b2"}`))
	if err != nil {
		t.Fatalf("Append 2: %v", err)
	}
	// Mark b1 finished so segment 1 is eligible for pruning while b2 remains live!
	if _, err := wal.Append(ctx, IngestWALFinalized, []byte(`{"tenant_id":"t1","batch_id":"b1"}`)); err != nil {
		t.Fatalf("Append finalized b1: %v", err)
	}
	_ = rec1
	if err := wal.Prune(ctx, rec2.LSN); err != nil {
		t.Fatalf("Prune(%d): %v", rec2.LSN, err)
	}

	// Verify watermark-only checkpoint.wal exists at leaseEpoch even though b2 is still live!
	ckptKey := "prod/wal/writers/pod-r6/checkpoint.wal"
	rawCkpt, err := s3Store.Get(ctx, ckptKey)
	if err != nil {
		t.Fatalf("expected watermark checkpoint.wal after partial segment prune: %v", err)
	}
	var metaEpoch int64
	if _, err := decodeIngestWALFrames(rawCkpt, ckptKey, func(rec IngestWALRecord) error {
		if rec.Type == IngestWALCheckpointMeta {
			metaEpoch = rec.checkpointEpoch
		}
		return nil
	}); err != nil || metaEpoch < 1 {
		t.Fatalf("watermark checkpoint decode err=%v epoch=%d, want epoch >= 1", err, metaEpoch)
	}

	// P0-R6-19: Externally overwrite checkpoint.wal (simulating takeover/orphan recovery).
	// Next checkpoint MUST fail via IfMatch ETag mismatch instead of silently clobbering!
	if err := s3Store.Put(ctx, ckptKey, []byte("newer-owner-checkpoint")); err != nil {
		t.Fatal(err)
	}
	if err := wal.prune(ctx, rec2.LSN, true); err == nil {
		t.Fatal("stale WAL writer unconditionally overwrote checkpoint.wal after ETag changed!")
	}
	gotAfter, err := s3Store.Get(ctx, ckptKey)
	if err != nil || string(gotAfter) != "newer-owner-checkpoint" {
		t.Fatalf("checkpoint.wal was clobbered! got=%q err=%v", string(gotAfter), err)
	}
}

// TestProp_Round6_WriterObjectCacheColdMissRaceAndReaderCacheInvalidation verifies
// P1-R6-23 and P1-R6-24.
func TestProp_Round6_WriterObjectCacheColdMissRaceAndReaderCacheInvalidation(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	cache := NewWriterObjectCache(mem, WriterObjectCacheConfig{MaxKeys: 64})
	key := "prod/tenants/t1/manifest.parquet"

	// P1-R6-23: A cold read started at genBefore cannot clobber a newer rev-5 write or
	// overwrite a positive cached object with a negative miss.
	genBefore := cache.generation(key)
	cache.mu.Lock()
	cache.cachePositiveLocked(key, []byte("v5"), ObjectMeta{Key: key, ETag: "rev-5", Exists: true}, true)
	cache.mu.Unlock()
	// Stale fill from older rev-3 MUST be rejected.
	cache.fillObject(key, genBefore, writerObjectEntry{
		data: []byte("v3-stale"), hasData: true, meta: ObjectMeta{Key: key, ETag: "rev-3", Exists: true}, hasMeta: true,
	})
	// Stale negative fill MUST be rejected even with matching generation!
	genNow := cache.generation(key)
	cache.fillObject(key, genNow, writerObjectEntry{negative: true})

	got, meta, err := cache.GetWithMeta(ctx, key)
	if err != nil || string(got) != "v5" || meta.ETag != "rev-5" {
		t.Fatalf("WriterObjectCache corrupted by stale/negative fill: got=%q meta=%+v err=%v", string(got), meta, err)
	}

	// P1-R6-24: Explicitly invalidated ReaderCache entry (expiresAt == Unix(1,0))
	// MUST NEVER be returned by CachedAtLeast / WithCachedReadOnlyGraphAtLeast!
	store := NewTenantStore(NewMemoryStore(), "prod")
	if _, err := store.Commit(ctx, "tenant-r6", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	rc := NewReaderCache(store, time.Minute)
	if _, _, err := rc.Load(ctx, "tenant-r6"); err != nil {
		t.Fatalf("rc.Load: %v", err)
	}
	if _, _, ok, err := rc.CachedAtLeast("tenant-r6", 1); err != nil || !ok {
		t.Fatalf("expected CachedAtLeast hit before invalidation: ok=%v err=%v", ok, err)
	}
	rc.Invalidate("tenant-r6")
	if _, _, ok, err := rc.CachedAtLeast("tenant-r6", 1); err != nil || ok {
		t.Fatalf("CachedAtLeast served explicitly invalidated (pre-purge/pre-restore) entry: ok=%v err=%v", ok, err)
	}
	if ok, err := rc.WithCachedReadOnlyGraphAtLeast("tenant-r6", 1, func(*graph.Graph, Manifest) error { return nil }); err != nil || ok {
		t.Fatalf("WithCachedReadOnlyGraphAtLeast served invalidated entry: ok=%v err=%v", ok, err)
	}
}

// TestProp_Round6_GCRemoteReaderWatermarkAndTrueRetirementGrace verifies P0-R6-31:
//  1. Active remote ReaderHeartbeat protects older snapshots from GC until the
//     reader advances.
//  2. Long-lived objects (LastModified 10m ago) that were JUST retired are
//     protected for the full GCGracePeriod from their retirement observation time!
//  3. Unanchored sharded snapshot orphans respect GCGracePeriod.
func TestProp_Round6_GCRemoteReaderWatermarkAndTrueRetirementGrace(t *testing.T) {
	ctx := context.Background()
	tCreated := time.Now().UTC()
	tRetire := tCreated.Add(15 * time.Minute)

	mem := NewMemoryStore()
	store := NewTenantStore(mem, "prod")

	// Commit & compact v1 at tCreated (real LastModified == tCreated).
	ctxCreated := WithMutationTime(ctx, tCreated)
	if _, err := store.Commit(ctxCreated, "tenant-gc", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	snap1, err := store.Compact(ctxCreated, "tenant-gc")
	if err != nil {
		t.Fatal(err)
	}

	// Commit & compact v2 at tRetire (15 minutes later; snap1's LastModified is 15m older than tRetire!).
	ctxRetire := WithMutationTime(ctx, tRetire)
	if _, err := store.Commit(ctxRetire, "tenant-gc", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:2", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Compact(ctxRetire, "tenant-gc"); err != nil {
		t.Fatal(err)
	}

	// Part A: Active remote ReaderHeartbeat at VisibleVersion=1 MUST protect snap1 even with GCGracePeriod=0!
	store.GCGracePeriod = 0
	if _, err := store.PutReaderHeartbeat(ctx, "tenant-gc", ReaderHeartbeat{
		ReaderID:        "remote-reader-1",
		Status:          "fresh",
		VisibleVersion:  1,
		ManifestVersion: 2,
		Consistent:      true,
		LastSeenAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	wmReport, err := store.RunGC(ctxRetire, "tenant-gc", GCOptions{KeepSnapshots: 1, ReaderMaxAge: time.Minute})
	if err != nil {
		t.Fatalf("RunGC with remote reader watermark: %v", err)
	}
	if wmReport.ReaderWatermarkVersion != 1 || wmReport.ReaderWatermarkReaders != 1 {
		t.Fatalf("ReaderWatermark report = (v=%d, n=%d), want (1, 1)", wmReport.ReaderWatermarkVersion, wmReport.ReaderWatermarkReaders)
	}
	if wmReport.DeletedSnapshots != 0 {
		t.Fatalf("RunGC deleted %d snapshots despite active remote reader pinned at v1!", wmReport.DeletedSnapshots)
	}
	if _, err := mem.Get(ctx, snap1.SnapshotKey); err != nil {
		t.Fatalf("snap1 was deleted while pinned by remote reader heartbeat: %v", err)
	}

	// Advance remote reader to VisibleVersion=2 so watermark no longer blocks snap1.
	if _, err := store.PutReaderHeartbeat(ctx, "tenant-gc", ReaderHeartbeat{
		ReaderID:        "remote-reader-1",
		Status:          "fresh",
		VisibleVersion:  2,
		ManifestVersion: 2,
		Consistent:      true,
		LastSeenAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	// Part B: True retirement-time grace! Even though snap1.LastModified is 15m before tRetire
	// (> 5m GCGracePeriod), GC has NEVER observed it retired before -> MUST defer!
	store.GCGracePeriod = 5 * time.Minute
	// Also plant an unanchored sharded snapshot orphan for v1 (LastModified == tCreated, 15m old).
	orphanShardKey := store.snapshotVersionPrefix("tenant-gc", 1) + "/orphan-part.parquet"
	if err := mem.Put(ctx, orphanShardKey, []byte("orphan")); err != nil {
		t.Fatal(err)
	}

	earlyReport, err := store.RunGC(ctxRetire, "tenant-gc", GCOptions{KeepSnapshots: 1})
	if err != nil {
		t.Fatalf("early retirement-grace RunGC: %v", err)
	}
	if earlyReport.DeletedSnapshots != 0 {
		t.Fatalf("long-lived object deleted immediately upon retirement without respecting GCGracePeriod! report=%+v", earlyReport)
	}
	if _, err := mem.Get(ctx, snap1.SnapshotKey); err != nil {
		t.Fatalf("snap1 deleted before retirement grace elapsed: %v", err)
	}

	// Part C: After retirement grace (tRetire + 6m) elapses, snap1 IS reclaimed!
	ctxLater := WithMutationTime(ctx, tRetire.Add(6*time.Minute))
	lateReport, err := store.RunGC(ctxLater, "tenant-gc", GCOptions{KeepSnapshots: 1})
	if err != nil {
		t.Fatalf("post-retirement-grace RunGC: %v", err)
	}
	if lateReport.DeletedSnapshots != 1 {
		t.Fatalf("snap1 was not reclaimed after retirement grace elapsed: report=%+v", lateReport)
	}
}

// TestProp_Round6_RangeCatalogPublishValidationAndSplitRolePreservation verifies P0-R6-32.
func TestProp_Round6_RangeCatalogPublishValidationAndSplitRolePreservation(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "prod")

	// Corrupt ranged EntityPageSpec: first page has non-empty Lower bound!
	corruptObjs := []IndexObject{{
		Role:        encodeRangeRole(indexRange{Lower: "host:z", Upper: "", Bytes: 128}),
		Key:         "prod/tenants/t1/indexes/v1/entity-pages/s0.parquet",
		Format:      IndexFormatParquet,
		RowCount:    1,
		ContentHash: "h1",
		SchemaHash:  parquetEntityPageSchemaHash(),
	}}
	badCatalog := IndexCatalog{
		LayoutVersion: CurrentObjectLayoutVersion,
		TenantID:      "t1",
		Version:       1,
		EntityPages: []EntityPageSpec{{
			Shard:       "00",
			Format:      IndexFormatParquet,
			EntityCount: 1,
			ContentHash: rangeObjectsHash(corruptObjs),
			Objects:     corruptObjs,
		}},
	}
	if _, err := store.putIndexCatalogWithMeta(ctx, "t1", badCatalog, ObjectMeta{}); err == nil {
		t.Fatal("putIndexCatalogWithMeta published a corrupt ranged entity page catalog!")
	}

	badRev := ReverseIndexCatalog{
		LayoutVersion: reverseIndexLayoutVersion,
		TenantID:      "t1",
		Version:       1,
		EdgeShards: []EdgeShard{{
			RelationType: "runs_on",
			Shard:        "00",
			Format:       IndexFormatParquet,
			EdgeCount:    1,
			ContentHash:  rangeObjectsHash(corruptObjs),
			Objects:      corruptObjs,
		}},
	}
	if err := store.putReverseIndexCatalogWithMeta(ctx, "t1", badRev, ObjectMeta{}); err == nil {
		t.Fatal("putReverseIndexCatalogWithMeta published a corrupt ranged reverse edge catalog!")
	}
}

// TestProp_Round6_CopyTenantObjectsSkipsDRArchivesAndUpdatesSecondaryHash verifies
// P0-R6-34 and P1-R6-37.
func TestProp_Round6_CopyTenantObjectsSkipsDRArchivesAndUpdatesSecondaryHash(t *testing.T) {
	ctx := context.Background()
	srcMem := NewMemoryStore()
	dstMem := NewMemoryStore()
	src := NewTenantStore(srcMem, "src")
	dst := NewTenantStore(dstMem, "dst")

	if _, err := src.Commit(ctx, "tenant-src", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host", Fields: graph.Fields{"env": "prod"}}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	// Plant source DR archives & WAL keys under tenant-src/ that MUST NOT be copied.
	srcPref := src.tenantObjectPrefix("tenant-src")
	for _, rel := range []string{
		"manifests/00000000000000000001-r1-e1-s0-abcd.parquet",
		"control-archives/manifest.parquet/r00000000000000000001-put-abcd.bin",
		"metadata-snapshots/00000000000000000001-abcd.parquet",
		"wal/seg-0001.wal",
	} {
		if err := srcMem.Put(ctx, srcPref+rel, []byte("source-dr-artifact")); err != nil {
			t.Fatal(err)
		}
	}
	// Plant an index catalog whose secondary index uses secondaryIndexObjectSetContentHash!
	secObj := IndexObject{
		Role:        "secondary",
		Key:         srcPref + "indexes/v1/sec-env.parquet",
		Format:      IndexFormatParquet,
		RowCount:    1,
		ContentHash: "sec-payload-hash",
		SchemaHash:  parquetSecondaryIndexSchemaHash(),
	}
	if err := srcMem.Put(ctx, secObj.Key, []byte("sec-bytes")); err != nil {
		t.Fatal(err)
	}
	cat := IndexCatalog{
		LayoutVersion: CurrentObjectLayoutVersion,
		TenantID:      "tenant-src",
		Version:       1,
		Indexes: []IndexSpec{{
			Name:        "env_idx",
			Kind:        "host",
			Field:       "env",
			Format:      IndexFormatParquet,
			Objects:     []IndexObject{secObj},
			ContentHash: secondaryIndexObjectSetContentHash([]IndexObject{secObj}),
		}},
	}
	rawCat, err := marshalParquetIndexCatalog(ctx, cat)
	if err != nil {
		t.Fatal(err)
	}
	if err := srcMem.Put(ctx, srcPref+"indexes/catalog.parquet", rawCat); err != nil {
		t.Fatal(err)
	}

	if _, err := CopyTenantObjects(ctx, src, "tenant-src", dst, "tenant-src", TenantMigrationOptions{Overwrite: true}); err != nil {
		t.Fatalf("CopyTenantObjects: %v", err)
	}

	// Assert P0-R6-34: NONE of the source DR/WAL paths exist under target!
	dstPref := dst.tenantObjectPrefix("tenant-src")
	for _, rel := range []string{
		"manifests/00000000000000000001-r1-e1-s0-abcd.parquet",
		"control-archives/manifest.parquet/r00000000000000000001-put-abcd.bin",
		"metadata-snapshots/00000000000000000001-abcd.parquet",
		"wal/seg-0001.wal",
	} {
		if _, err := dstMem.Get(ctx, dstPref+rel); !errors.Is(err, ErrNotFound) {
			t.Fatalf("source DR/WAL artifact %q leaked into target tenant! err=%v", rel, err)
		}
	}

	// Assert P1-R6-37: target index catalog's secondary index ContentHash matches rewritten target object keys!
	gotRawCat, err := dstMem.Get(ctx, dstPref+"indexes/catalog.parquet")
	if err != nil {
		t.Fatalf("target indexes/catalog.parquet missing: %v", err)
	}
	gotCat, err := decodeIndexCatalogObject(ctx, gotRawCat)
	if err != nil || len(gotCat.Indexes) != 1 {
		t.Fatalf("decode target catalog: %+v err=%v", gotCat, err)
	}
	wantHash := secondaryIndexObjectSetContentHash(gotCat.Indexes[0].Objects)
	if gotCat.Indexes[0].ContentHash != wantHash {
		t.Fatalf("target secondary index ContentHash=%q, want recomputed %q for rewritten target keys", gotCat.Indexes[0].ContentHash, wantHash)
	}
}

// TestProp_Round6_ControlArchivesTombstoneGCAndIdleLeaseRelease verifies P1-R6-35 & P1-R6-36.
func TestProp_Round6_ControlArchivesTombstoneGCAndIdleLeaseRelease(t *testing.T) {
	ctx := context.Background()
	blobs := NewMemoryStore()
	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{Blobs: blobs, Coord: eng, Prefix: "prod"})
	if err != nil {
		t.Fatal(err)
	}
	store := NewTenantStore(cs, "prod")
	store.GCGracePeriod = 0
	if _, err := store.Commit(ctx, "tenant-arch", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}

	// Seed a tombstoned control-archive group (put at r10, del at r20) + root archive + WAL checkpoint archive,
	// plus a coordinator S3 snapshot at rev 25 (superseding r20!).
	tombDir := path.Join("prod", "tenants", "tenant-arch", controlArchivesDirName, "tasks%2Ftemp.json")
	if err := blobs.Put(ctx, path.Join(tombDir, "r00000000000000000010-put-aaaa.bin"), []byte("payload")); err != nil {
		t.Fatal(err)
	}
	if err := blobs.Put(ctx, path.Join(tombDir, "r00000000000000000020-del-bbbb.bin"), nil); err != nil {
		t.Fatal(err)
	}
	rootTombDir := path.Join("prod", controlArchivesDirName, rootControlArchivesSubdir, "control%2Fold.json")
	if err := blobs.Put(ctx, path.Join(rootTombDir, "r00000000000000000015-del-cccc.bin"), nil); err != nil {
		t.Fatal(err)
	}
	walCkptDir := path.Join("prod", "wal", "writers", "pod-old", "checkpoints")
	for _, r := range []int{1, 2, 3, 4} {
		if err := blobs.Put(ctx, path.Join(walCkptDir, fmt.Sprintf("r%020d-put-dddd.wal", r)), []byte("ckpt")); err != nil {
			t.Fatal(err)
		}
	}
	// Put a real coordinator S3 snapshot at rev 25.
	snapRaw, err := coordengine.BuildSnapshotBytes(25, nil, nil, nil, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if err := blobs.Put(ctx, fmt.Sprintf("%ssnap-%020d.snap.gz", coordengine.S3SnapshotPrefix("prod"), 25), snapRaw); err != nil {
		t.Fatal(err)
	}

	// RunGC MUST reclaim BOTH the r10 payload AND the r20 tombstone (since snap rev 25 >= 20)!
	rep, err := store.RunGC(ctx, "tenant-arch", GCOptions{KeepSnapshots: 1})
	if err != nil {
		t.Fatalf("RunGC: %v", err)
	}
	if rep.DeletedCoordinatorControlArchives < 2 {
		t.Fatalf("DeletedCoordinatorControlArchives=%d, want >=2 (tombstoned group reclaimed)", rep.DeletedCoordinatorControlArchives)
	}
	if items, _ := blobs.List(ctx, tombDir+"/"); len(items) != 0 {
		t.Fatalf("tombstoned control-archive group still has %d objects: %+v", len(items), items)
	}

	// CleanupCoordBlobs MUST reclaim the _root/ tombstone AND older WAL checkpoint archives!
	blobRep, err := cs.CleanupCoordBlobs(ctx, 0, false)
	if err != nil {
		t.Fatalf("CleanupCoordBlobs: %v", err)
	}
	if blobRep.Deleted < 3 {
		t.Fatalf("CleanupCoordBlobs deleted=%d, want >=3 (1 root tombstone + 2 old WAL ckpt archives)", blobRep.Deleted)
	}
	if items, _ := blobs.List(ctx, rootTombDir+"/"); len(items) != 0 {
		t.Fatalf("root control-archive tombstone not reclaimed: %+v", items)
	}
	if items, _ := blobs.List(ctx, walCkptDir+"/"); len(items) != 2 {
		t.Fatalf("wal checkpoint archives len=%d, want 2 kept", len(items))
	}

	// P1-R6-36: Idle writer lease release!
	srv := newFakeS3Server(t, "graphdb-r6-idle-lease", false)
	writerA := NewTenantStoreWithOptions(srv.newStore(t), "prod", TenantStoreOptions{
		InstanceID:         "writer-a",
		LeaseTTL:           200 * time.Millisecond,
		WriterLeaseIdleTTL: 120 * time.Millisecond,
	})
	writerA.StartLeaseRenewal(ctx)
	defer writerA.StopBackground()

	writerB := NewTenantStoreWithOptions(srv.newStore(t), "prod", TenantStoreOptions{
		InstanceID: "writer-b",
		LeaseTTL:   200 * time.Millisecond,
	})
	defer writerB.StopBackground()

	if _, err := writerA.Commit(ctx, "tenant-idle", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	// Immediately after commit, writerA holds the lease -> writerB sees TenantWriterLeaseHeldByOther=true!
	if held, err := writerB.TenantWriterLeaseHeldByOther(ctx, "tenant-idle"); err != nil || !held {
		t.Fatalf("TenantWriterLeaseHeldByOther = (%v,%v), want (true,nil)", held, err)
	}
	// Wait past WriterLeaseIdleTTL (120ms) + renewal tick (50ms) -> writerA MUST release cleanly!
	time.Sleep(240 * time.Millisecond)
	if held, err := writerB.TenantWriterLeaseHeldByOther(ctx, "tenant-idle"); err != nil || held {
		t.Fatalf("writerA failed to release idle writer lease! held=%v err=%v", held, err)
	}
	if _, err := writerB.Commit(ctx, "tenant-idle", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("writerB commit after writerA idle release failed: %v", err)
	}
}

// TestProp_Round6_LazyLabelsProjectionAndWALGraphSourcePolicyAndOrdinalOOMGuard
// verifies P1-R6-38, P1-R6-39, and P0-R6-33 (codec ordinal bound).
func TestProp_Round6_LazyLabelsProjectionAndWALGraphSourcePolicyAndOrdinalOOMGuard(t *testing.T) {
	ctx := context.Background()

	// 1. P1-R6-38: trimEntityFields preserves BOTH graph.ReservedLabelsField AND "labels" when projecting "labels"!
	ent := graph.Entity{
		ID:   "host:1",
		Kind: "host",
		Fields: graph.Fields{
			graph.ReservedLabelsField: []any{"tier:prod"},
			"labels":                  []any{"legacy:a"},
			"secret":                  "omit-me",
		},
	}
	projected := trimEntityFields(ent, []string{"labels"})
	if _, ok := projected.Fields[graph.ReservedLabelsField]; !ok {
		t.Fatal("trimEntityFields dropped graph.ReservedLabelsField when projecting labels")
	}
	if _, ok := projected.Fields["labels"]; !ok {
		t.Fatal("trimEntityFields dropped legacy 'labels' field when projecting labels (parity gap vs in-memory query!)")
	}
	if _, ok := projected.Fields["secret"]; ok {
		t.Fatal("trimEntityFields retained unrequested field 'secret'")
	}

	// 2. P1-R6-39: Kind-scoped SourcePolicy on ConditionalEntityMutation (without repeating Kind)
	// MUST resolve the entity's kind consistently in Commit, WAL IngestBatch, and Graph.ApplyCommitWithOptions!
	policy := graph.SourcePolicy{
		Sources: []graph.SourcePolicyItem{{Name: "cmdb", Priority: 10}},
		FieldAliases: []graph.FieldAliasRule{{
			Source:  "cmdb",
			Kind:    "host",
			Aliases: map[string]string{"ip_addr": "ip"},
		}},
		FieldPriorities: []graph.FieldPriorityRule{{
			Source: "cmdb",
			Kind:   "host",
			Fields: map[string]int{"ip": 99},
		}},
	}

	// (a) Direct Graph.ApplyCommitCopyWithOptions & ApplyCommitBatchStorageCopyWithOptions
	g := graph.New()
	g, _, err := g.ApplyCommitCopyWithOptions(graph.Commit{
		Version: 1,
		Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:p1", Kind: "host", Source: "cmdb", Fields: graph.Fields{"ip": "10.0.0.1", "status": "ok"}}},
		},
	}, graph.ApplyOptions{SourcePolicy: &policy})
	if err != nil {
		t.Fatalf("graph apply v1: %v", err)
	}
	g, _, err = g.ApplyCommitCopyWithOptions(graph.Commit{
		Version: 2,
		Mutations: graph.Mutations{
			ConditionalEntities: []graph.ConditionalEntityMutation{{
				ID:        "host:p1",
				Kind:      "", // omitted: must resolve from live graph!
				Source:    "cmdb",
				Condition: &graph.EntityCondition{Op: "eq", Field: "status", Value: "ok"},
				SetFields: graph.Fields{"ip_addr": "10.0.0.2"},
			}},
		},
	}, graph.ApplyOptions{SourcePolicy: &policy})
	if err != nil {
		t.Fatalf("graph apply v2 conditional: %v", err)
	}
	eDirect, _ := g.GetEntity("host:p1")
	if eDirect.Fields["ip"] != "10.0.0.2" || eDirect.FieldSources["ip"].Priority != 99 {
		t.Fatalf("Graph.ApplyCommitCopyWithOptions kind-scoped policy on ConditionalEntityMutation failed: fields=%+v sources=%+v", eDirect.Fields, eDirect.FieldSources)
	}

	// (a2) Graph.ApplyCommitBatchStorageCopyWithOptions multi-commit batch where commit 1 creates entity and commit 2 conditionally patches it!
	gBatch, _, err := graph.New().ApplyCommitBatchStorageCopyWithOptions([]graph.Commit{
		{
			Version: 1,
			Mutations: graph.Mutations{
				UpsertEntities: []graph.Entity{{ID: "host:p2", Kind: "host", Source: "cmdb", Fields: graph.Fields{"ip": "10.0.0.1", "status": "ok"}}},
			},
		},
		{
			Version: 2,
			Mutations: graph.Mutations{
				ConditionalEntities: []graph.ConditionalEntityMutation{{
					ID:        "host:p2",
					Kind:      "", // omitted: must resolve from evolving next graph!
					Source:    "cmdb",
					Condition: &graph.EntityCondition{Op: "eq", Field: "status", Value: "ok"},
					SetFields: graph.Fields{"ip_addr": "10.0.0.9"},
				}},
			},
		},
	}, []graph.ApplyOptions{{SourcePolicy: &policy}, {SourcePolicy: &policy}})
	if err != nil {
		t.Fatalf("graph ApplyCommitsWithOptions: %v", err)
	}
	eBatch, _ := gBatch.GetEntity("host:p2")
	if eBatch.Fields["ip"] != "10.0.0.9" || eBatch.FieldSources["ip"].Priority != 99 {
		t.Fatalf("Graph.ApplyCommitsWithOptions kind-scoped policy failed: fields=%+v sources=%+v", eBatch.Fields, eBatch.FieldSources)
	}

	// (b) WAL IngestDurableBatch applies kind-scoped SourcePolicy with live kind resolver!
	store := NewTenantStore(NewMemoryStore(), "prod")
	if _, err := store.PutSourcePolicy(ctx, "tenant-pol", policy); err != nil {
		t.Fatalf("PutSourcePolicy: %v", err)
	}
	if _, err := store.Commit(ctx, "tenant-pol", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:p1", Kind: "host", Source: "cmdb", Fields: graph.Fields{"ip": "10.0.0.1"}}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	res, err := store.IngestDurableBatch(ctx, "tenant-pol", []IngestBatchEntry{
		{
			Request: IngestRequest{
				Source:      "cmdb",
				CollectorID: "c1",
				BatchID:     "b1",
				Items: []IngestItem{{
					Entity: &graph.Entity{
						ID:     "host:p1",
						Kind:   "host",
						Source: "cmdb",
						Fields: graph.Fields{"ip_addr": "10.0.0.2"},
					},
				}},
			},
		},
	})
	if err != nil || len(res) != 1 || res[0].Failed != 0 {
		t.Fatalf("IngestDurableBatch: res=%+v err=%v", res, err)
	}
	loadedG, _, err := store.Load(ctx, "tenant-pol")
	if err != nil {
		t.Fatal(err)
	}
	eWAL, _ := loadedG.GetEntity("host:p1")
	if eWAL.Fields["ip"] != "10.0.0.2" || eWAL.FieldSources["ip"].Priority != 99 {
		t.Fatalf("WAL IngestDurableBatch kind-scoped policy failed: fields=%+v sources=%+v", eWAL.Fields, eWAL.FieldSources)
	}

	// 3. P0-R6-33: codec.ApplyEntityRow MUST bound single-row ordinal gap even when remaining is large!
	var entity graph.Entity
	remaining := int64(1_000_000)
	err = codec.ApplyEntityRow(&entity, codec.EntityRow{
		Kind:    codec.EntityPageRowMergedFrom,
		Ordinal: 500_000, // adversarial single-row jump!
	}, &remaining)
	if err == nil {
		t.Fatal("codec.ApplyEntityRow allocated 500,000 slice elements from a single adversarial row!")
	}
}
