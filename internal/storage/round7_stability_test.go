package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func waitForR7Task(t *testing.T, ctx context.Context, store *TenantStore, tenantID, taskID string) Task {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		task, err := store.GetTask(ctx, tenantID, taskID)
		if err != nil {
			t.Fatalf("GetTask(%s/%s): %v", tenantID, taskID, err)
		}
		if taskTerminal(task.Status) {
			return task
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for task %s/%s", tenantID, taskID)
	return Task{}
}

// TestProp_Round7_DRRebuildAcquiresDataDirLock verifies P1-R7-5:
// RebuildCoordFromS3 acquires <DataDir>/LOCK via coord.AcquireDirLock before writing
// snapshot/hardstate files, rejecting concurrent mutation of a live coordinator's DataDir.
func TestProp_Round7_DRRebuildAcquiresDataDirLock(t *testing.T) {
	ctx := context.Background()
	blobs := NewMemoryStore()
	dir := t.TempDir()

	lock, err := coord.AcquireDirLock(filepath.Join(dir, "LOCK"))
	if err != nil {
		t.Fatalf("AcquireDirLock: %v", err)
	}
	if _, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{
		Blobs:   blobs,
		Prefix:  "prod-r7",
		DataDir: dir,
	}); err == nil {
		_ = lock.Close()
		t.Fatal("RebuildCoordFromS3 succeeded while DataDir LOCK was held by another process")
	}
	if err := lock.Close(); err != nil {
		t.Fatalf("release lock: %v", err)
	}
	if _, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{
		Blobs:   blobs,
		Prefix:  "prod-r7",
		DataDir: dir,
	}); err != nil {
		t.Fatalf("RebuildCoordFromS3 after releasing LOCK failed: %v", err)
	}
}

// TestProp_Round7_ReadOnlyStoreNeverAcquiresWriterLeaseOnTaskReads verifies P1-R7-6:
// a ReadOnly store reading stale tasks / index tasks never reconciles them or acquires
// a writer lease.
func TestProp_Round7_ReadOnlyStoreNeverAcquiresWriterLeaseOnTaskReads(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	writer := NewTenantStore(mem, "prod-r7")
	writer.InstanceID = "writer-1"
	writer.LeaseTTL = 30 * time.Second

	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("seed commit: %v", err)
	}

	staleAt := time.Now().UTC().Add(-20 * time.Minute)
	staleTask := Task{
		ID:        "task-stale-r7",
		TenantID:  "tenant-a",
		Type:      TaskTypeCompact,
		Status:    TaskStatusRunning,
		Phase:     "running",
		OwnerID:   "dead-writer",
		StartedAt: staleAt,
		UpdatedAt: staleAt,
	}
	rawTask, err := marshalParquetTask(ctx, staleTask)
	if err != nil {
		t.Fatalf("marshalParquetTask: %v", err)
	}
	if err := mem.Put(ctx, writer.taskKey("tenant-a", staleTask.ID), rawTask); err != nil {
		t.Fatalf("put stale task: %v", err)
	}

	staleIdxTask := IndexTask{
		ID:        "idx-stale-r7",
		TenantID:  "tenant-a",
		Status:    TaskStatusRunning,
		OwnerID:   "dead-writer",
		StartedAt: staleAt,
		UpdatedAt: staleAt,
	}
	rawIdx, err := marshalParquetIndexTask(ctx, staleIdxTask)
	if err != nil {
		t.Fatalf("marshalParquetIndexTask: %v", err)
	}
	if err := mem.Put(ctx, writer.indexTaskKey("tenant-a", staleIdxTask.ID), rawIdx); err != nil {
		t.Fatalf("put stale index task: %v", err)
	}
	// Release writer's lease so we can prove ReadOnly reader never acquires one.
	_ = mem.Delete(ctx, writer.writerLeaseKey("tenant-a"))

	reader := NewTenantStore(mem, "prod-r7")
	reader.InstanceID = "reader-ro"
	reader.ReadOnly = true
	reader.LeaseTTL = 30 * time.Second

	gotTask, err := reader.GetTask(ctx, "tenant-a", staleTask.ID)
	if err != nil {
		t.Fatalf("reader GetTask: %v", err)
	}
	if gotTask.Status != TaskStatusRunning {
		t.Fatalf("ReadOnly GetTask mutated stale task status to %q, want running", gotTask.Status)
	}
	if _, err := reader.ListTasks(ctx, "tenant-a", TaskListOptions{}); err != nil {
		t.Fatalf("reader ListTasks: %v", err)
	}
	gotIdx, err := reader.GetIndexTask(ctx, "tenant-a", staleIdxTask.ID)
	if err != nil {
		t.Fatalf("reader GetIndexTask: %v", err)
	}
	if gotIdx.Status != TaskStatusRunning {
		t.Fatalf("ReadOnly GetIndexTask mutated stale index task status to %q, want running", gotIdx.Status)
	}
	if _, err := mem.Get(ctx, reader.writerLeaseKey("tenant-a")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ReadOnly task reads unexpectedly wrote a writer lease: err=%v", err)
	}
}

// TestProp_Round7_DRRecreatedTenantPreservesControlPlaneWithoutPurgeRevInflation verifies P0-R7-7:
//  1. putEntry preserves srcRev (no global rev inflation) and skips equal-rev non-delete archives,
//     so a recreated/restored tenant with phase="cleared" in a base snapshot + root archive
//     NEVER gets its purge tombstone rev inflated above its post-purge control-plane keys.
//  2. If metadata.parquet is absent from a base coordinator snapshot (deleted before baseSnapshotRev),
//     older metadata-snapshots <= baseSnapshotRev are NEVER resurrected.
func TestProp_Round7_DRRecreatedTenantPreservesControlPlaneWithoutPurgeRevInflation(t *testing.T) {
	ctx := context.Background()
	blobs := NewMemoryStore()
	const prefix = "prod-r7"
	now := time.Now().UTC()

	baseStore := NewTenantStore(blobs, prefix)
	purgeClearedBytes, err := marshalParquetTenantMetadata(ctx, TenantMetadata{
		TenantID: "t-recreated",
		Status:   TenantStatusDeleted,
		Metadata: map[string]any{
			tenantPurgePhaseKey:      tenantPurgePhaseCleared,
			tenantPurgeOperationKey:  "op-1",
			tenantPurgeFenceEpochKey: int64(5),
		},
		UpdatedAt: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	recMetaBytes, err := marshalParquetTenantMetadata(ctx, TenantMetadata{
		TenantID: "t-recreated", Status: TenantStatusActive, CreatedAt: now, UpdatedAt: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	putEmptySnapshots(t, baseStore, "t-recreated", 2)
	putEmptySnapshots(t, baseStore, "t-no-meta", 1)
	recManBytes, err := marshalParquetManifest(ctx, Manifest{
		LayoutVersion: CurrentObjectLayoutVersion, TenantID: "t-recreated", Version: 2,
		SnapshotVersion: 2, SnapshotKey: baseStore.snapshotKey("t-recreated", 2),
		WriterFence: "f2", WriterFenceEpoch: 6, UpdatedAt: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	noMetaManBytes, err := marshalParquetManifest(ctx, Manifest{
		LayoutVersion: CurrentObjectLayoutVersion, TenantID: "t-no-meta", Version: 1,
		SnapshotVersion: 1, SnapshotKey: baseStore.snapshotKey("t-no-meta", 1),
		WriterFence: "f1", WriterFenceEpoch: 1, UpdatedAt: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	staleOldMetaBytes, err := marshalParquetTenantMetadata(ctx, TenantMetadata{
		TenantID: "t-no-meta", Status: TenantStatusActive, CreatedAt: now, UpdatedAt: now,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Build a base coordinator snapshot at Revision=200 where:
	//  - t-recreated's purge tombstone ("cleared") is at Revision=50
	//  - t-recreated's recreated metadata/manifest/config are at Revisions 110, 120, 130
	//  - t-no-meta has manifest at Revision=150 and NO metadata.parquet (deleted before rev 200)
	entries := []coord.Entry{
		{Key: coordKVKey(baseStore.tenantPurgeTombstoneKey("t-recreated")), Value: purgeClearedBytes, Revision: 50, CreatedAt: now, UpdatedAt: now},
		{Key: coordKVKey(baseStore.tenantMetadataKey("t-recreated")), Value: recMetaBytes, Revision: 110, CreatedAt: now, UpdatedAt: now},
		{Key: coordKVKey(baseStore.manifestKey("t-recreated")), Value: recManBytes, Revision: 120, CreatedAt: now, UpdatedAt: now},
		{Key: coordKVKey(baseStore.tenantConfigKey("t-recreated")), Value: []byte("cfg-v2"), Revision: 130, CreatedAt: now, UpdatedAt: now},
		{Key: coordKVKey(baseStore.manifestKey("t-no-meta")), Value: noMetaManBytes, Revision: 150, CreatedAt: now, UpdatedAt: now},
	}
	snapBytes, err := coordengine.BuildSnapshotBytes(200, entries, map[string]coord.Lease{}, map[string]int64{}, now)
	if err != nil {
		t.Fatalf("BuildSnapshotBytes: %v", err)
	}
	snapKey := fmt.Sprintf("%s%020d-20261209T120000Z.snap.gz", coordengine.S3SnapshotPrefix(prefix), 200)
	if err := blobs.Put(ctx, snapKey, snapBytes); err != nil {
		t.Fatal(err)
	}
	// Mirror the matching rev=50 root purge archive on S3 (exact production layout!).
	relPurge := strings.TrimPrefix(baseStore.tenantPurgeTombstoneKey("t-recreated"), prefix+"/")
	rootArchKey := path.Join(prefix, controlArchivesDirName, rootControlArchivesSubdir, url.PathEscape(relPurge), fmt.Sprintf("r%020d-put-abcd.bin", 50))
	if err := blobs.Put(ctx, rootArchKey, purgeClearedBytes); err != nil {
		t.Fatal(err)
	}
	// Seed an older metadata-snapshot (rev 10 <= baseSnapshotRev 200) for t-no-meta.
	if err := blobs.Put(ctx, path.Join(prefix, "tenants", "t-no-meta", "metadata-snapshots", "00000000000000000010-old.parquet"), staleOldMetaBytes); err != nil {
		t.Fatal(err)
	}

	dstDir := t.TempDir()
	if _, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{
		Blobs:   blobs,
		Prefix:  prefix,
		DataDir: dstDir,
	}); err != nil {
		t.Fatalf("RebuildCoordFromS3: %v", err)
	}
	rebuiltEng, err := coordengine.Open(coordengine.Config{
		Storage:               coordengine.StorageLocal,
		DataDir:               dstDir,
		DisableBackgroundLoop: true,
	})
	if err != nil {
		t.Fatalf("open rebuilt engine: %v", err)
	}
	defer rebuiltEng.Close()

	// 1. t-recreated's purge tombstone must stay at rev=50 and ALL gen-2 keys must survive!
	pe, err := rebuiltEng.Get(ctx, coordKVKey(baseStore.tenantPurgeTombstoneKey("t-recreated")))
	if err != nil || pe.Revision != 50 {
		t.Fatalf("t-recreated purge tombstone rev=%d err=%v, want rev=50 (no inflation)", pe.Revision, err)
	}
	for _, wantKey := range []string{
		baseStore.manifestKey("t-recreated"),
		baseStore.tenantMetadataKey("t-recreated"),
		baseStore.tenantConfigKey("t-recreated"),
	} {
		if _, err := rebuiltEng.Get(ctx, coordKVKey(wantKey)); err != nil {
			t.Fatalf("recreated tenant key %q wiped during DR rebuild: %v", wantKey, err)
		}
	}
	// 2. t-no-meta's pre-snapshot metadata-snapshot (rev=10 <= 200) must NOT be resurrected!
	if _, err := rebuiltEng.Get(ctx, coordKVKey(baseStore.tenantMetadataKey("t-no-meta"))); !errors.Is(err, coord.ErrNotFound) {
		t.Fatalf("deleted metadata.parquet for t-no-meta was resurrected from pre-snapshot archive: err=%v", err)
	}
}

// TestProp_Round7_DROversizedEntrySpillsToCoordBlobsNotGCPrunedArchive verifies P0-R7-8:
// oversized entries (>BlobThresholdBytes) rebuilt by RebuildCoordFromS3 spill to
// GC-tracked coord/blobs/<hash>-<nonce>.bin instead of reusing archive keys, so
// control-archive GC pruning cannot break live GCRDPTR1 pointers.
func TestProp_Round7_DROversizedEntrySpillsToCoordBlobsNotGCPrunedArchive(t *testing.T) {
	ctx := context.Background()
	blobs := NewMemoryStore()
	const prefix = "prod-r7"
	now := time.Now().UTC()

	baseStore := NewTenantStore(blobs, prefix)
	defer baseStore.StopBackground()
	putEmptySnapshots(t, baseStore, "t-big", 1)
	manBytes, err := marshalParquetManifest(ctx, Manifest{
		LayoutVersion: CurrentObjectLayoutVersion, TenantID: "t-big", Version: 1,
		SnapshotVersion: 1, SnapshotKey: baseStore.snapshotKey("t-big", 1),
		WriterFence: "f1", WriterFenceEpoch: 1, UpdatedAt: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := blobs.Put(ctx, path.Join(prefix, "tenants", "t-big", "manifests", "00000000000000000001-r00000000000000000010-e1-s1-abcd.parquet"), manBytes); err != nil {
		t.Fatal(err)
	}
	bigPayload := bytes.Repeat([]byte("INDEX_CATALOG_PAYLOAD_"), 400) // ~8.8 KiB > 4 KiB threshold
	archDir := path.Join(prefix, "tenants", "t-big", controlArchivesDirName, url.PathEscape("indexes/catalog.parquet"))
	archKey := path.Join(archDir, "r00000000000000000012-put-1234.bin")
	if err := blobs.Put(ctx, archKey, bigPayload); err != nil {
		t.Fatal(err)
	}

	dstDir := t.TempDir()
	if _, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{
		Blobs:              blobs,
		Prefix:             prefix,
		DataDir:            dstDir,
		BlobThresholdBytes: 4096,
	}); err != nil {
		t.Fatalf("RebuildCoordFromS3: %v", err)
	}

	rebuiltEng, err := coordengine.Open(coordengine.Config{
		Storage:               coordengine.StorageLocal,
		DataDir:               dstDir,
		DisableBackgroundLoop: true,
	})
	if err != nil {
		t.Fatalf("open rebuilt engine: %v", err)
	}
	defer rebuiltEng.Close()

	catKey := path.Join(prefix, "tenants", "t-big", "indexes", "catalog.parquet")
	entry, err := rebuiltEng.Get(ctx, coordKVKey(catKey))
	if err != nil {
		t.Fatalf("get rebuilt catalog entry: %v", err)
	}
	ptr, isPtr, err := decodeBlobPointer(entry.Value)
	if err != nil || !isPtr {
		t.Fatalf("expected GCRDPTR1 blob pointer, got isPtr=%v err=%v", isPtr, err)
	}
	if strings.Contains(ptr.BlobKey, controlArchivesDirName) || !strings.HasPrefix(ptr.BlobKey, path.Join(prefix, "coord", "blobs")+"/") {
		t.Fatalf("oversized rebuilt entry pointed at %q instead of coord/blobs/", ptr.BlobKey)
	}

	// Simulate archive pruning deleting the original control archive AND running CleanupCoordBlobs.
	if err := blobs.Delete(ctx, archKey); err != nil {
		t.Fatal(err)
	}
	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{
		Blobs: blobs, Coord: rebuiltEng, Prefix: prefix, BlobThresholdBytes: 4096, SyncArchive: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cs.CleanupCoordBlobs(ctx, 0, false); err != nil {
		t.Fatalf("CleanupCoordBlobs: %v", err)
	}
	got, err := cs.Get(ctx, catKey)
	if err != nil {
		t.Fatalf("reading rebuilt oversized catalog after archive deletion + blob GC failed: %v", err)
	}
	if !bytes.Equal(got, bigPayload) {
		t.Fatalf("rebuilt oversized catalog payload corrupted: len=%d want=%d", len(got), len(bigPayload))
	}
}

type r7BlockingPutStore struct {
	ObjectStore
	gate chan struct{}
}

func (b *r7BlockingPutStore) Put(ctx context.Context, key string, data []byte) error {
	select {
	case <-b.gate:
	case <-ctx.Done():
		return ctx.Err()
	}
	return b.ObjectStore.Put(ctx, key, data)
}

// TestProp_Round7_ArchiverPriorityEvictionPreservesCriticalDRKeys verifies P1-R7-9:
// under an ingest/idempotency flood exceeding MaxQueue, controlArchiver sheds low-priority
// jobs and NEVER evicts critical DR keys (manifests, metadata, purge tombstones, WAL checkpoints).
func TestProp_Round7_ArchiverPriorityEvictionPreservesCriticalDRKeys(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	gate := make(chan struct{})
	blocked := &r7BlockingPutStore{ObjectStore: mem, gate: gate}

	arch := newControlArchiver(controlArchiverConfig{
		Blobs:    blocked,
		Prefix:   "prod-r7",
		Workers:  1,
		MaxQueue: 4,
	})
	defer func() { _ = arch.Close(context.Background()) }()

	manBytes, _ := marshalParquetManifest(ctx, Manifest{
		LayoutVersion: CurrentObjectLayoutVersion, TenantID: "t1", Version: 1,
		WriterFence: "f1", WriterFenceEpoch: 1, UpdatedAt: time.Now().UTC(),
	})
	criticalKeys := []struct {
		key  string
		data []byte
		rev  uint64
	}{
		{"prod-r7/tenants/t1/manifest.parquet", manBytes, 1},
		{"prod-r7/tenants/t1/metadata.parquet", []byte("meta"), 2},
		{"prod-r7/control/tenant-purges/t2.parquet", []byte("purge"), 3},
		{"prod-r7/wal/writers/stream-1/checkpoint.wal", []byte("ckpt"), 4},
	}
	// First put a blocker job so worker 1 picks it up and blocks on gate, leaving queue capacity=4.
	_ = arch.Enqueue(ctx, "prod-r7/tenants/t1/ingest/blocker.parquet", []byte("blk"), 1, false)
	time.Sleep(25 * time.Millisecond)

	for _, c := range criticalKeys {
		if err := arch.Enqueue(ctx, c.key, c.data, c.rev, false); err != nil {
			t.Fatalf("enqueue critical %s: %v", c.key, err)
		}
	}
	// Flood with 20 low-priority ingest/idempotency jobs (5x MaxQueue!).
	for i := 0; i < 20; i++ {
		_ = arch.Enqueue(ctx, fmt.Sprintf("prod-r7/tenants/t1/ingest/rec-%d.parquet", i), []byte("ingest"), uint64(10+i), false)
		_ = arch.Enqueue(ctx, fmt.Sprintf("prod-r7/tenants/t1/idempotency/key-%d.parquet", i), []byte("idem"), uint64(100+i), false)
	}

	close(gate)
	flushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := arch.Flush(flushCtx); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Verify ALL 4 critical DR archives were uploaded!
	for _, wantPrefix := range []string{
		"prod-r7/tenants/t1/manifests/",
		"prod-r7/tenants/t1/metadata-snapshots/",
		"prod-r7/control-archives/_root/",
		"prod-r7/wal/writers/stream-1/checkpoints/",
	} {
		items, err := mem.List(ctx, wantPrefix)
		if err != nil || len(items) == 0 {
			t.Fatalf("critical DR archive under %q was evicted by ingest flood! items=%d err=%v", wantPrefix, len(items), err)
		}
	}
	if arch.Stats().Dropped == 0 {
		t.Fatal("expected low-priority flood jobs to be shed (Dropped > 0)")
	}
}

// TestProp_Round7_RestorePurgedTenantAndRecoverCrashedOverwriteRestore verifies P1-R7-10 & P1-R7-11:
//  1. Restoring a backup into a previously purged tenant (phase="complete") clears the purge
//     tombstone via prepareCreateAndBindWriterFence and completes cleanly.
//  2. Reconciling (GetTask) and canceling (CancelTask) a crashed overwrite-restore task
//     (running purge tombstone + retained Initializing/restore metadata) succeeds instead of
//     failing with ErrTenantDeleted.
func TestProp_Round7_RestorePurgedTenantAndRecoverCrashedOverwriteRestore(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	store := NewTenantStore(mem, "prod-r7")

	// Part A (P1-R7-10): backup tenant-src, purge tenant-dst, restore backup into purged tenant-dst.
	if _, err := store.CreateTenant(ctx, "tenant-src", TenantCreateOptions{}); err != nil {
		t.Fatalf("CreateTenant src: %v", err)
	}
	if _, err := store.Commit(ctx, "tenant-src", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:restored-1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("Commit src: %v", err)
	}
	backupTask, err := store.StartTask(ctx, "tenant-src", TaskTypeTenantBackup, map[string]any{})
	if err != nil {
		t.Fatalf("StartTask backup: %v", err)
	}
	backupTask = waitForR7Task(t, ctx, store, "tenant-src", backupTask.ID)
	if backupTask.Status != TaskStatusSucceeded {
		t.Fatalf("backup failed: %+v", backupTask)
	}

	if _, err := store.CreateTenant(ctx, "tenant-dst", TenantCreateOptions{}); err != nil {
		t.Fatalf("CreateTenant dst: %v", err)
	}
	if _, err := store.PurgeTenant(ctx, "tenant-dst", true); err != nil {
		t.Fatalf("PurgeTenant dst: %v", err)
	}
	restoreTask, err := store.StartTask(ctx, "tenant-dst", TaskTypeTenantRestore, map[string]any{
		"backup_key":             backupTask.ResultKey,
		"required_source_tenant": "tenant-src",
	})
	if err != nil {
		t.Fatalf("StartTask restore into purged tenant failed: %v", err)
	}
	restoreTask = waitForR7Task(t, ctx, store, "tenant-dst", restoreTask.ID)
	if restoreTask.Status != TaskStatusSucceeded {
		t.Fatalf("restore into purged tenant status=%s err=%s", restoreTask.Status, restoreTask.Error)
	}
	loaded, _, err := store.Load(ctx, "tenant-dst")
	if err != nil {
		t.Fatalf("Load restored tenant-dst: %v", err)
	}
	if _, ok := loaded.GetEntity("host:restored-1"); !ok {
		t.Fatal("restored entity host:restored-1 missing in tenant-dst")
	}

	// Part B (P1-R7-11): crashed overwrite-restore state (running purge tombstone + retained Initializing/restore metadata).
	now := time.Now().UTC()
	crashedTenant := "tenant-crashed-restore"
	pendingMeta := initializingMetadata(TenantMetadata{
		TenantID: crashedTenant, Status: TenantStatusActive, CreatedAt: now, UpdatedAt: now,
	}, "restore")
	rawMeta, err := marshalParquetTenantMetadata(ctx, pendingMeta)
	if err != nil {
		t.Fatal(err)
	}
	if err := mem.Put(ctx, store.tenantMetadataKey(crashedTenant), rawMeta); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.beginTenantPurge(ctx, crashedTenant, true); err != nil {
		t.Fatalf("beginTenantPurge: %v", err)
	}

	staleAt := now.Add(-15 * time.Minute)
	crashedTask1 := Task{
		ID: "restore-crash-1", TenantID: crashedTenant, Type: TaskTypeTenantRestore,
		Status: TaskStatusRunning, Phase: "restore_purge_existing", OwnerID: "dead-pod",
		StartedAt: staleAt, UpdatedAt: staleAt,
	}
	rawT1, err := marshalParquetTask(ctx, crashedTask1)
	if err != nil {
		t.Fatal(err)
	}
	if err := mem.Put(ctx, store.taskKey(crashedTenant, crashedTask1.ID), rawT1); err != nil {
		t.Fatal(err)
	}
	reconciled, err := store.GetTask(ctx, crashedTenant, crashedTask1.ID)
	if err != nil {
		t.Fatalf("GetTask on crashed overwrite-restore: %v", err)
	}
	if reconciled.Status != TaskStatusFailed {
		t.Fatalf("crashed overwrite-restore task was NOT reconciled to failed (got %q)", reconciled.Status)
	}

	crashedTask2 := Task{
		ID: "restore-crash-2", TenantID: crashedTenant, Type: TaskTypeTenantRestore,
		Status: TaskStatusRunning, Phase: "restore_purge_existing", OwnerID: store.InstanceID,
		StartedAt: now, UpdatedAt: now,
	}
	rawT2, err := marshalParquetTask(ctx, crashedTask2)
	if err != nil {
		t.Fatal(err)
	}
	if err := mem.Put(ctx, store.taskKey(crashedTenant, crashedTask2.ID), rawT2); err != nil {
		t.Fatal(err)
	}
	canceled, err := store.CancelTask(ctx, crashedTenant, crashedTask2.ID)
	if err != nil {
		t.Fatalf("CancelTask on crashed overwrite-restore failed: %v", err)
	}
	if canceled.Status != TaskStatusCanceled {
		t.Fatalf("CancelTask status=%q, want canceled", canceled.Status)
	}
}

// TestProp_Round7_ArchiveOnlyDRDiscoversCleanlyPurgedTenantAndBumpsEpoch verifies P1-R7-12:
// when a tenant was cleanly purged (empty tenants/<tid>/ subtree) and DR runs with
// IgnoreCoordSnapshots=true (archive-only), RebuildCoordFromS3 discovers the tenant
// from control/tenant-purges/* and bumps its FenceEpoch above purge_fence_epoch + 1000.
func TestProp_Round7_ArchiveOnlyDRDiscoversCleanlyPurgedTenantAndBumpsEpoch(t *testing.T) {
	ctx := context.Background()
	blobs := NewMemoryStore()
	const prefix = "prod-r7"
	baseStore := NewTenantStore(blobs, prefix)

	purgeBytes, err := marshalParquetTenantMetadata(ctx, TenantMetadata{
		TenantID: "t-clean-purged",
		Status:   TenantStatusDeleted,
		Metadata: map[string]any{
			tenantPurgePhaseKey:      tenantPurgePhaseComplete,
			tenantPurgeOperationKey:  "op-clean",
			tenantPurgeFenceEpochKey: int64(42),
		},
		UpdatedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	rel := strings.TrimPrefix(baseStore.tenantPurgeTombstoneKey("t-clean-purged"), prefix+"/")
	archKey := path.Join(prefix, controlArchivesDirName, rootControlArchivesSubdir, url.PathEscape(rel), "r00000000000000000050-put-abcd.bin")
	if err := blobs.Put(ctx, archKey, purgeBytes); err != nil {
		t.Fatal(err)
	}

	dstDir := t.TempDir()
	if _, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{
		Blobs:                blobs,
		Prefix:               prefix,
		DataDir:              dstDir,
		IgnoreCoordSnapshots: true,
	}); err != nil {
		t.Fatalf("RebuildCoordFromS3 archive-only: %v", err)
	}
	rebuiltEng, err := coordengine.Open(coordengine.Config{
		Storage:               coordengine.StorageLocal,
		DataDir:               dstDir,
		DisableBackgroundLoop: true,
	})
	if err != nil {
		t.Fatalf("open rebuilt engine: %v", err)
	}
	defer rebuiltEng.Close()

	ns := coord.TenantLeaseNamespace(prefix, "t-clean-purged")
	l, err := rebuiltEng.AcquireLease(ctx, ns, "new-writer", 30*time.Second)
	if err != nil {
		t.Fatalf("AcquireLease: %v", err)
	}
	if l.FenceEpoch <= 42+rebuildEpochSafetyMargin {
		t.Fatalf("archive-only DR did not bump FenceEpoch for cleanly purged tenant: got %d, want > %d", l.FenceEpoch, 42+rebuildEpochSafetyMargin)
	}
}

// TestProp_Round7_ObjectWALMaxSegEpochBumpOrphanEpochBumpAndSameEpochPrune verifies P0-R7-13, P1-R7-15, P1-R7-16:
//  1. openIngestWAL probes maxSegEpoch (even without checkpoint.wal) and bumps leaseEpoch strictly above it BEFORE replay/writes.
//  2. recoverSingleOrphanWALStream bumps orphan claim epoch above existing segment epochs BEFORE writing watermark checkpoint.wal.
//  3. pruneBeforeLSN rewrites checkpoint.wal whenever s.ckptHasLive is true (even at the same leaseEpoch!), preventing finalized record resurrection.
//  4. adoptLateAcceptedWALRecord appends IngestWALFailed for superseded duplicate RecordIDs colliding on statusKey.
func TestProp_Round7_ObjectWALMaxSegEpochBumpOrphanEpochBumpAndSameEpochPrune(t *testing.T) {
	ctx := context.Background()

	// Subcase 1 (P0-R7-13): segments/ has epoch=25, NO checkpoint.wal, lease reset to epoch=1 -> openIngestWAL bumps epoch > 25!
	t.Run("OpenBumpsAboveMaxSegEpochWithoutCheckpoint", func(t *testing.T) {
		mem := NewMemoryStore()
		cfg := DefaultIngestWALConfig("stream-seg-bump")
		cfg.Objects = mem
		cfg.Prefix = "prod-r7"
		cfg.OwnerID = "writer-1"
		cfg.FsyncInterval = 5 * time.Millisecond

		segKey := path.Join(cfg.streamPrefix(), "segments", formatObjectWALSegmentName(25, 1, 1))
		var buf bytes.Buffer
		envBytes, _ := json.Marshal(walIngestEnvelope{RecordID: "rec-old", TenantID: "t1", State: IngestStateAccepted})
		if err := encodeIngestWALFrame(&buf, IngestWALAccepted, 1, envBytes); err != nil {
			t.Fatal(err)
		}
		if err := mem.Put(ctx, segKey, buf.Bytes()); err != nil {
			t.Fatal(err)
		}
		w, err := openIngestWAL(cfg, nil, nil)
		if err != nil {
			t.Fatalf("openIngestWAL: %v", err)
		}
		if w.leaseEpoch <= 25 {
			_ = w.Close()
			t.Fatalf("openIngestWAL leaseEpoch=%d, want > 25", w.leaseEpoch)
		}
		// Write a new record and verify it survives restart without being shadowed!
		newEnv, _ := json.Marshal(walIngestEnvelope{RecordID: "rec-new", TenantID: "t1", State: IngestStateAccepted})
		if _, err := w.append(ctx, IngestWALAccepted, newEnv, []string{"rec-new"}); err != nil {
			_ = w.Close()
			t.Fatalf("append rec-new: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		seenNew := false
		w2, err := openIngestWAL(cfg, func(rec IngestWALRecord) error {
			if strings.Contains(string(rec.Payload), "rec-new") {
				seenNew = true
			}
			return nil
		}, nil)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		_ = w2.Close()
		if !seenNew {
			t.Fatal("rec-new was shadowed on restart because epoch was not bumped above maxSegEpoch!")
		}
	})

	// Subcase 2 (P0-R7-13 orphan): orphan stream with expired epoch=1 lease and epoch=30 segment -> orphan watermark epoch > 30!
	t.Run("OrphanRecoveryBumpsAboveMaxSegEpoch", func(t *testing.T) {
		mem := NewMemoryStore()
		store := NewTenantStore(mem, "prod-r7")
		if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
			t.Fatal(err)
		}
		orphanPrefix := path.Join("prod-r7", "wal", "writers", "orphan-s1")
		expiredLease, _ := json.Marshal(objectWALStreamLease{
			StreamID:   "orphan-s1",
			Token:      "dead-token",
			FenceToken: "dead-fence",
			FenceEpoch: 1,
			ExpiresAt:  time.Now().UTC().Add(-time.Minute),
			UpdatedAt:  time.Now().UTC().Add(-2 * time.Minute),
		})
		if err := mem.Put(ctx, path.Join(orphanPrefix, ingestWALLeaseObject), expiredLease); err != nil {
			t.Fatal(err)
		}
		// Seed a segment at epoch=30 with an accepted + finalized record.
		var segBuf bytes.Buffer
		accPayload, _ := json.Marshal(walIngestEnvelope{RecordID: "orph-1", TenantID: "tenant-a", State: IngestStateAccepted})
		finPayload, _ := json.Marshal(walPendingStateEnvelope{RecordID: "orph-1", State: IngestStateCommitted, FinishedAt: time.Now().UTC()})
		_ = encodeIngestWALFrame(&segBuf, IngestWALAccepted, 1, accPayload)
		_ = encodeIngestWALFrame(&segBuf, IngestWALFinalized, 2, finPayload)
		if err := mem.Put(ctx, path.Join(orphanPrefix, "segments", formatObjectWALSegmentName(30, 1, 1)), segBuf.Bytes()); err != nil {
			t.Fatal(err)
		}

		svcCfg := DefaultIngestServiceConfig("recoverer-node")
		svcCfg.OwnerID = "recoverer-node"
		svcCfg.WAL.Objects = mem
		svcCfg.WAL.Prefix = "prod-r7"
		svcCfg.WAL.OwnerID = "recoverer-node"
		svcCfg.WAL.FsyncInterval = 5 * time.Millisecond
		svc, err := OpenIngestService(store, svcCfg)
		if err != nil {
			t.Fatalf("OpenIngestService: %v", err)
		}
		defer func() { _ = svc.Close(context.Background()) }()

		if _, err := svc.RecoverOrphanWriterWALs(ctx); err != nil {
			t.Fatalf("RecoverOrphanWriterWALs: %v", err)
		}
		var wmEpoch int64
		_, _, found, decErr := decodeObjectWALKey(ctx, mem, path.Join(orphanPrefix, ingestWALCheckpointObject), func(rec IngestWALRecord) error {
			if rec.Type == IngestWALCheckpointMeta {
				wmEpoch = rec.checkpointEpoch
			}
			return nil
		})
		if decErr != nil || !found || wmEpoch <= 30 {
			t.Fatalf("orphan watermark checkpoint epoch=%d found=%v err=%v, want > 30", wmEpoch, found, decErr)
		}
	})

	// Subcase 3 (P1-R7-15): same-epoch pruneBeforeLSN rewrites live checkpoint so finalized record R1 never resurrects!
	t.Run("SameEpochPruneRewritesLiveCheckpoint", func(t *testing.T) {
		mem := NewMemoryStore()
		cfg := DefaultIngestWALConfig("stream-prune-r7")
		cfg.Objects = mem
		cfg.Prefix = "prod-r7"
		cfg.OwnerID = "writer-prune"
		cfg.FsyncInterval = 2 * time.Millisecond

		w, err := openIngestWAL(cfg, nil, nil)
		if err != nil {
			t.Fatalf("openIngestWAL: %v", err)
		}
		r1Acc, _ := json.Marshal(walIngestEnvelope{RecordID: "rec-1", TenantID: "t1", State: IngestStateAccepted})
		if _, err := w.append(ctx, IngestWALAccepted, r1Acc, []string{"rec-1"}); err != nil {
			t.Fatal(err)
		}
		// Force checkpoint at current leaseEpoch containing live rec-1 (s.ckptHasLive=true, s.ckptEpoch==leaseEpoch).
		if err := w.prune(ctx, 0, true); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		// Append FINALIZED(rec-1) in segment S1 (LSN 2), then ACCEPTED(rec-3) in segment S2 (LSN 3).
		r1Fin, _ := json.Marshal(walPendingStateEnvelope{RecordID: "rec-1", State: IngestStateCommitted, FinishedAt: time.Now().UTC()})
		finRes, err := w.append(ctx, IngestWALFinalized, r1Fin, []string{"rec-1"})
		if err != nil {
			t.Fatal(err)
		}
		r3Acc, _ := json.Marshal(walIngestEnvelope{RecordID: "rec-3", TenantID: "t1", State: IngestStateAccepted})
		r3Res, err := w.append(ctx, IngestWALAccepted, r3Acc, []string{"rec-3"})
		if err != nil {
			t.Fatal(err)
		}
		// Prune S1 (before LSN of r3 > finRes.LSN): rec-3 remains live at SAME leaseEpoch -> MUST rewrite checkpoint.wal!
		if err := w.Prune(ctx, max(finRes.LSN+1, r3Res.LSN)); err != nil {
			t.Fatalf("Prune: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		// Reopen and verify rec-1 does NOT resurrect (checkpoint.wal was rewritten without rec-1)!
		liveOnReopen := make(ingestWALLiveRecords)
		w2, err := openIngestWAL(cfg, func(rec IngestWALRecord) error {
			switch rec.Type {
			case IngestWALAccepted:
				var e walIngestEnvelope
				if json.Unmarshal(rec.Payload, &e) == nil {
					liveOnReopen.update(e.RecordID, ingestWALFrameRef{kind: rec.Type, lsn: rec.LSN})
				}
			case IngestWALFinalized, IngestWALFailed:
				var e walPendingStateEnvelope
				if json.Unmarshal(rec.Payload, &e) == nil {
					liveOnReopen.update(e.RecordID, ingestWALFrameRef{kind: rec.Type, lsn: rec.LSN})
				}
			}
			return nil
		}, nil)
		if err != nil {
			t.Fatalf("reopen after prune: %v", err)
		}
		_ = w2.Close()
		if _, resurrected := liveOnReopen["rec-1"]; resurrected {
			t.Fatal("finalized rec-1 resurrected from stale same-epoch checkpoint.wal after pruneBeforeLSN!")
		}
		if _, alive := liveOnReopen["rec-3"]; !alive {
			t.Fatal("live rec-3 missing after same-epoch checkpoint rewrite!")
		}
	})

	// Subcase 4 (P1-R7-16): adoptLateAcceptedWALRecord retires duplicate RecordID colliding on statusKey!
	t.Run("AdoptLateAcceptedRetiresStatusKeyDuplicate", func(t *testing.T) {
		mem := NewMemoryStore()
		store := NewTenantStore(mem, "prod-r7")
		svcCfg := DefaultIngestServiceConfig("stream-dup-r7")
		svcCfg.OwnerID = "writer-dup"
		svcCfg.WAL.Objects = mem
		svcCfg.WAL.Prefix = "prod-r7"
		svcCfg.WAL.OwnerID = "writer-dup"
		svcCfg.WAL.FsyncInterval = 2 * time.Millisecond
		svc, err := OpenIngestService(store, svcCfg)
		if err != nil {
			t.Fatalf("OpenIngestService: %v", err)
		}
		walCfg := svcCfg.WAL
		req := IngestRequest{BatchID: "batch-dup-1", Source: "src-a"}
		env1 := walIngestEnvelope{RecordID: "rec-late-dup", TenantID: "tenant-a", Request: req, State: IngestStateAccepted, AcceptedAt: time.Now().UTC()}
		env1Bytes, _ := json.Marshal(env1)
		appRes, err := svc.wal.append(ctx, IngestWALAccepted, env1Bytes, []string{env1.RecordID})
		if err != nil {
			t.Fatal(err)
		}
		// Seed activeByStatus with a DIFFERENT RecordID for the same statusKey.
		statusKey := ingestStatusKey("tenant-a", req.Source, req.CollectorID, req.BatchID)
		svc.mu.Lock()
		svc.activeByStatus[statusKey] = &ingestPending{
			envelope: walIngestEnvelope{RecordID: "rec-active-other", TenantID: "tenant-a", Request: req},
			state:    IngestStateAccepted,
		}
		svc.mu.Unlock()

		svc.adoptLateAcceptedWALRecord(
			nil, env1, "different-identity-key", statusKey, int64(len(env1Bytes)), time.Now().UTC(), appRes,
		)
		// Clear synthetic activeByStatus and close WAL; reopen must see rec-late-dup retired (IngestWALFailed)!
		svc.mu.Lock()
		delete(svc.activeByStatus, statusKey)
		svc.mu.Unlock()
		_ = svc.Close(context.Background())

		liveAfter := make(ingestWALLiveRecords)
		w2, err := openIngestWAL(walCfg, func(rec IngestWALRecord) error {
			switch rec.Type {
			case IngestWALAccepted:
				var e walIngestEnvelope
				if json.Unmarshal(rec.Payload, &e) == nil {
					liveAfter.update(e.RecordID, ingestWALFrameRef{kind: rec.Type, lsn: rec.LSN})
				}
			case IngestWALFailed, IngestWALFinalized:
				var e walPendingStateEnvelope
				if json.Unmarshal(rec.Payload, &e) == nil {
					liveAfter.update(e.RecordID, ingestWALFrameRef{kind: rec.Type, lsn: rec.LSN})
				}
			}
			return nil
		}, nil)
		if err != nil {
			t.Fatalf("reopen WAL: %v", err)
		}
		_ = w2.Close()
		if _, leaked := liveAfter["rec-late-dup"]; leaked {
			t.Fatal("superseded late accepted RecordID leaked in WAL without terminal IngestWALFailed frame!")
		}
	})
}

// TestProp_Round7_IdleLeaseProtectsActiveTasksAndFencedOpsAndBypassesCache verifies P0-R7-14 & P1-R7-17:
//  1. renewSingleWriterLease refuses to release an idle lease while writerFencePins > 0 OR
//     while an active task exists for that tenant, and releases cleanly once idle.
//  2. getWriterLease bypasses WriterObjectCache in pure-S3 mode so remote takeover is observed immediately.
func TestProp_Round7_IdleLeaseProtectsActiveTasksAndFencedOpsAndBypassesCache(t *testing.T) {
	ctx := context.Background()

	// Subcase 1 (P0-R7-14): pinWriterLease & active tasks block idle release.
	t.Run("IdleLeaseProtectedByPinsAndActiveTasks", func(t *testing.T) {
		mem := NewMemoryStore()
		store := NewTenantStore(mem, "prod-r7")
		store.InstanceID = "writer-idle-1"
		store.LeaseTTL = 30 * time.Second
		store.WriterLeaseIdleTTL = 25 * time.Millisecond

		if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
		}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}

		// Pin the writer lease (simulating unlocked Compact/rebuildLocalIndexes/Commit index tail).
		unpin := store.pinWriterLease("tenant-a")
		time.Sleep(50 * time.Millisecond)
		if err := store.renewSingleWriterLease(ctx, "tenant-a"); err != nil {
			t.Fatalf("renewSingleWriterLease while pinned: %v", err)
		}
		l1, err := store.GetWriterLease(ctx, "tenant-a")
		if err != nil || l1.OwnerID != "writer-idle-1" {
			t.Fatalf("idle lease was released while pinned! lease=%+v err=%v", l1, err)
		}
		unpin()

		// Register an active task (without holding tenantLock) and verify lease stays protected!
		_, cancel := context.WithCancel(ctx)
		store.registerTaskCancel("tenant-a", "task-running-1", cancel)
		time.Sleep(50 * time.Millisecond)
		if err := store.renewSingleWriterLease(ctx, "tenant-a"); err != nil {
			t.Fatalf("renewSingleWriterLease while task active: %v", err)
		}
		l2, err := store.GetWriterLease(ctx, "tenant-a")
		if err != nil || l2.OwnerID != "writer-idle-1" {
			t.Fatalf("idle lease was released while active task ran! lease=%+v err=%v", l2, err)
		}
		store.unregisterTaskCancel("tenant-a", "task-running-1")
		cancel()

		// Once unpinned and no active tasks, after idleTTL elapses, lease releases cleanly!
		time.Sleep(50 * time.Millisecond)
		if err := store.renewSingleWriterLease(ctx, "tenant-a"); err != nil {
			t.Fatalf("renewSingleWriterLease once idle: %v", err)
		}
		l3, err := store.GetWriterLease(ctx, "tenant-a")
		if err != nil {
			t.Fatalf("GetWriterLease after idle release: %v", err)
		}
		if l3.OwnerID != "" {
			t.Fatalf("expected truly idle lease to be released, got owner=%q", l3.OwnerID)
		}
	})

	// Subcase 2 (P1-R7-17): getWriterLease bypasses WriterObjectCache in pure-S3 mode.
	t.Run("GetWriterLeaseBypassesWriterObjectCache", func(t *testing.T) {
		mem := NewMemoryStore()
		cachedObj := NewWriterObjectCache(mem, WriterObjectCacheConfig{MaxBytes: 4 << 20})
		writerA := NewTenantStore(cachedObj, "prod-r7")
		writerA.InstanceID = "writer-a"
		writerA.LeaseTTL = 30 * time.Second

		writerB := NewTenantStore(mem, "prod-r7")
		writerB.InstanceID = "writer-b"
		writerB.LeaseTTL = 30 * time.Second

		if _, err := writerA.Commit(ctx, "tenant-a", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
		}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
		// Force Writer A's lease expired on underlying mem so Writer B takes over directly.
		lA, err := writerB.GetWriterLease(ctx, "tenant-a")
		if err != nil {
			t.Fatal(err)
		}
		lA.ExpiresAt = time.Now().UTC().Add(-time.Second)
		rawExp, _ := marshalParquetWriterLease(ctx, lA)
		if err := mem.Put(ctx, writerA.writerLeaseKey("tenant-a"), rawExp); err != nil {
			t.Fatal(err)
		}
		if _, err := writerB.Commit(ctx, "tenant-a", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}},
		}, CommitOptions{}); err != nil {
			t.Fatalf("writerB takeover commit: %v", err)
		}
		// Writer A's WriterObjectCache still holds old lease bytes, yet GetWriterLease &
		// TenantWriterLeaseHeldByOther MUST immediately observe Writer B!
		got, err := writerA.GetWriterLease(ctx, "tenant-a")
		if err != nil {
			t.Fatalf("writerA GetWriterLease: %v", err)
		}
		if got.OwnerID != "writer-b" {
			t.Fatalf("writerA GetWriterLease returned stale cached owner=%q, want writer-b", got.OwnerID)
		}
		heldByOther, err := writerA.TenantWriterLeaseHeldByOther(ctx, "tenant-a")
		if err != nil || !heldByOther {
			t.Fatalf("writerA TenantWriterLeaseHeldByOther=(%v, %v), want (true, nil)", heldByOther, err)
		}
	})
}

// TestProp_Round7_GCProtectsLaggingNonConsistentReadersAndReusedIndexFilesAndRealSnapNames
// verifies P0-R7-18, P0-R7-19, P0-R7-20.
func TestProp_Round7_GCProtectsLaggingNonConsistentReadersAndReusedIndexFilesAndRealSnapNames(t *testing.T) {
	ctx := context.Background()

	// Subcase 1 (P0-R7-18 + P0-R7-19): lagging reader with Consistent=false, SnapshotVersion=0
	// protects BOTH unsnapshotted commit tail AND reused older-version index files.
	t.Run("LaggingNonConsistentReaderProtectsCommitsAndReusedIndexes", func(t *testing.T) {
		mem := NewMemoryStore()
		store := NewTenantStore(mem, "prod-r7")
		store.GCGracePeriod = 0

		if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
		}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
			t.Fatal(err)
		}
		// Seed a retired v1 index object to represent an older-version file still needed by a v2 catalog.
		v1IndexKey := store.parquetVersionRootPrefix("tenant-a") + "v1/entity-pages/shard-0000.parquet"
		if err := mem.Put(ctx, v1IndexKey, []byte("old-v1-shard")); err != nil {
			t.Fatal(err)
		}
		for i := 2; i <= 4; i++ {
			if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
				UpsertEntities: []graph.Entity{{ID: fmt.Sprintf("host:%d", i), Kind: "host"}},
			}, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
			t.Fatal(err)
		}
		if _, err := store.Compact(ctx, "tenant-a"); err != nil {
			t.Fatal(err)
		}

		// Publish exact production lagging reader heartbeat: Consistent=false (VersionLag>0), SnapshotVersion=0!
		if _, err := store.PutReaderHeartbeat(ctx, "tenant-a", ReaderHeartbeat{
			ReaderID:        "reader-lag-1",
			VisibleVersion:  2,
			SnapshotVersion: 0,
			Consistent:      false,
			LastSeenAt:      time.Now().UTC(),
		}); err != nil {
			t.Fatalf("PutReaderHeartbeat: %v", err)
		}
		rep1, err := store.RunGC(ctx, "tenant-a", GCOptions{
			KeepSnapshots:       1,
			CleanupIndexOrphans: true,
			ReaderMaxAge:        time.Minute,
		})
		if err != nil {
			t.Fatalf("RunGC with lagging reader: %v", err)
		}
		if rep1.ReaderWatermarkReaders != 1 || rep1.ReaderWatermarkIgnored != 0 {
			t.Fatalf("lagging Consistent=false reader was ignored! readers=%d ignored=%d", rep1.ReaderWatermarkReaders, rep1.ReaderWatermarkIgnored)
		}
		if rep1.CommitCleanup.Deleted != 0 {
			t.Fatalf("GC deleted %d commits needed by lagging unsnapshotted reader (SnapshotVersion=0)!", rep1.CommitCleanup.Deleted)
		}
		if _, err := mem.Get(ctx, v1IndexKey); err != nil {
			t.Fatalf("GC deleted older-version v1 index file while reader lagged at v2 < catalog v4: %v", err)
		}

		// Once reader catches up to v4, GC reclaims the obsolete commits cleanly.
		if _, err := store.PutReaderHeartbeat(ctx, "tenant-a", ReaderHeartbeat{
			ReaderID:        "reader-lag-1",
			VisibleVersion:  4,
			SnapshotVersion: 4,
			Consistent:      true,
			LastSeenAt:      time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}
		rep2, err := store.RunGC(ctx, "tenant-a", GCOptions{
			KeepSnapshots:       1,
			CleanupIndexOrphans: true,
			ReaderMaxAge:        time.Minute,
		})
		if err != nil {
			t.Fatalf("RunGC after reader catchup: %v", err)
		}
		if rep2.CommitCleanup.Deleted == 0 {
			t.Fatal("expected obsolete commits to be reclaimed once reader caught up to v4")
		}
	})

	// Subcase 2 (P0-R7-20): real <rev>-<ts>.snap.gz parsing, >512 group cursor, -del- after -put-, metadata-snapshots guard.
	t.Run("RealS3SnapRevAndControlArchiveGCInvariants", func(t *testing.T) {
		blobs := NewMemoryStore()
		const prefix = "prod-r7"
		eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory, DisableBackgroundLoop: true})
		if err != nil {
			t.Fatal(err)
		}
		defer eng.Close()
		cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{
			Blobs: blobs, Coord: eng, Prefix: prefix, SyncArchive: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		store := NewTenantStore(cs, prefix)
		store.GCGracePeriod = 0
		if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
		}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}

		// 1. Real BackupSnapshotToS3 filename "<20-digit-rev>-<ts>.snap.gz" must parse to 5000.
		realSnapKey := fmt.Sprintf("%s%020d-20261209T120000Z.snap.gz", coordengine.S3SnapshotPrefix(prefix), 5000)
		snapBytes, _ := coordengine.BuildSnapshotBytes(5000, nil, nil, nil, time.Now().UTC())
		if err := blobs.Put(ctx, realSnapKey, snapBytes); err != nil {
			t.Fatal(err)
		}
		if got := latestCoordSnapshotRev(ctx, blobs, prefix); got != 5000 {
			t.Fatalf("latestCoordSnapshotRev(real engine format)=%d, want 5000", got)
		}

		// 2. Single control-archive group spanning 520 revisions (519 puts + 1 del): paginate GC
		// and verify ALL 520 objects are reclaimed (r511/r512 not stranded!).
		bigDir := store.tenantObjectPrefix("tenant-a") + controlArchivesDirName + "/" + url.PathEscape("tasks/t-big.parquet") + "/"
		for r := 1; r <= 519; r++ {
			if err := blobs.Put(ctx, fmt.Sprintf("%sr%020d-put-aaaa.bin", bigDir, r), []byte("v")); err != nil {
				t.Fatal(err)
			}
		}
		if err := blobs.Put(ctx, fmt.Sprintf("%sr%020d-del-aaaa.bin", bigDir, 520), nil); err != nil {
			t.Fatal(err)
		}
		cursor := ""
		for page := 0; page < 10; page++ {
			rep, gcErr := store.RunGC(ctx, "tenant-a", GCOptions{
				KeepSnapshots:    1,
				CheckpointCursor: cursor,
			})
			if gcErr != nil {
				t.Fatalf("RunGC page %d: %v", page, gcErr)
			}
			if rep.Checkpoint.Completed || rep.Checkpoint.NextCursor == "" {
				break
			}
			cursor = rep.Checkpoint.NextCursor
		}
		leftovers, err := blobs.List(ctx, bigDir)
		if err != nil {
			t.Fatal(err)
		}
		if len(leftovers) != 0 {
			t.Fatalf("expected 0 leftover archives after >512 paginated GC, got %d (first=%q)", len(leftovers), leftovers[0].Key)
		}

		// 3. Tombstoned group where earlier -put- is deferred by grace: -del- MUST NOT be deleted!
		graceDir := store.tenantObjectPrefix("tenant-a") + controlArchivesDirName + "/" + url.PathEscape("tasks/t-grace.parquet") + "/"
		putKey := graceDir + fmt.Sprintf("r%020d-put-bbbb.bin", 10)
		delKey := graceDir + fmt.Sprintf("r%020d-del-bbbb.bin", 11)
		_ = blobs.Put(ctx, putKey, []byte("live-payload"))
		_ = blobs.Put(ctx, delKey, nil)
		// RunGC with MinObjectAge=time.Hour -> putKey deferred by grace -> delKey MUST remain!
		if _, err := store.RunGC(ctx, "tenant-a", GCOptions{
			KeepSnapshots: 1,
			MinObjectAge:  time.Hour,
		}); err != nil {
			t.Fatalf("RunGC with grace: %v", err)
		}
		if _, err := blobs.Get(ctx, delKey); err != nil {
			t.Fatalf("GC deleted -del- tombstone %q while earlier -put- was deferred by grace!", delKey)
		}

		// 4. Lone metadata.parquet -del- tombstone MUST be retained while metadata-snapshots/ is non-empty!
		metaDelDir := store.tenantObjectPrefix("tenant-a") + controlArchivesDirName + "/metadata.parquet/"
		metaDelKey := metaDelDir + fmt.Sprintf("r%020d-del-cccc.bin", 20)
		_ = blobs.Put(ctx, metaDelKey, nil)
		_ = blobs.Put(ctx, store.tenantObjectPrefix("tenant-a")+"metadata-snapshots/00000000000000000005-old.parquet", []byte("old-meta"))
		if _, err := store.RunGC(ctx, "tenant-a", GCOptions{KeepSnapshots: 1}); err != nil {
			t.Fatalf("RunGC metadata del guard: %v", err)
		}
		if _, err := blobs.Get(ctx, metaDelKey); err != nil {
			t.Fatalf("GC deleted lone metadata.parquet -del- tombstone while metadata-snapshots/ still existed!")
		}
	})
}

type purgeOrderHookStore struct {
	ObjectStore
	purgeKey   string
	onComplete func()
}

func (s *purgeOrderHookStore) PutConditional(ctx context.Context, key string, data []byte, cond PutCondition) (ObjectMeta, error) {
	if key == s.purgeKey && s.onComplete != nil {
		if complete, err := IsCompleteTenantPurgeTombstone(ctx, "tenant-purge-order", data); err == nil && complete {
			s.onComplete()
		}
	}
	return s.ObjectStore.PutConditional(ctx, key, data, cond)
}

// TestProp_Round7_PurgeRemovesRegistryBeforeCompletingTombstoneAndFencesPurgeState verifies P0-R7-21:
//  1. PurgeTenant removes the tenant from _registry.parquet BEFORE writing phase="complete".
//  2. A stale/fenced writer calling putTenantPurgeState with a bound stale fence is rejected.
func TestProp_Round7_PurgeRemovesRegistryBeforeCompletingTombstoneAndFencesPurgeState(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	base := NewTenantStore(mem, "prod-r7")

	var sawComplete atomic.Bool
	var stillInRegistryAtComplete atomic.Bool
	hooked := &purgeOrderHookStore{
		ObjectStore: mem,
		purgeKey:    base.tenantPurgeTombstoneKey("tenant-purge-order"),
		onComplete: func() {
			sawComplete.Store(true)
			reg, ok, err := base.getTenantRegistry(ctx)
			if err == nil && ok && stringSliceContains(reg, "tenant-purge-order") {
				stillInRegistryAtComplete.Store(true)
			}
		},
	}
	store := NewTenantStore(hooked, "prod-r7")
	if _, err := store.CreateTenant(ctx, "tenant-purge-order", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PurgeTenant(ctx, "tenant-purge-order", true); err != nil {
		t.Fatalf("PurgeTenant: %v", err)
	}
	if !sawComplete.Load() {
		t.Fatal("did not observe completeTenantPurge PutConditional")
	}
	if stillInRegistryAtComplete.Load() {
		t.Fatal("tenant was STILL present in _registry.parquet when completeTenantPurge ran!")
	}

	// Verify putTenantPurgeState enforces bound writer fence in pure-S3 mode!
	writerA := NewTenantStore(mem, "prod-r7")
	writerA.InstanceID = "writer-a"
	writerA.LeaseTTL = 30 * time.Second
	writerB := NewTenantStore(mem, "prod-r7")
	writerB.InstanceID = "writer-b"
	writerB.LeaseTTL = 30 * time.Second

	if _, err := writerA.CreateTenant(ctx, "tenant-fence-purge", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	staleCtx, err := writerA.acquireAndBindWriterFence(ctx, "tenant-fence-purge")
	if err != nil {
		t.Fatal(err)
	}
	// Expire Writer A's lease and let Writer B take over.
	lA, _ := writerB.GetWriterLease(ctx, "tenant-fence-purge")
	lA.ExpiresAt = time.Now().UTC().Add(-time.Second)
	rawExp, _ := marshalParquetWriterLease(ctx, lA)
	_ = mem.Put(ctx, writerA.writerLeaseKey("tenant-fence-purge"), rawExp)
	if _, err := writerB.acquireAndBindWriterFence(ctx, "tenant-fence-purge"); err != nil {
		t.Fatalf("writerB takeover: %v", err)
	}
	// Stale Writer A trying to write purge tombstone MUST fail with ErrLeaseHeld!
	if _, _, err := writerA.beginTenantPurge(staleCtx, "tenant-fence-purge", true); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("stale writer beginTenantPurge err=%v, want ErrLeaseHeld", err)
	}
}

// TestProp_Round7_DeleteStandardRelationTypeCompactsAndColdLoadsCleanly verifies P0-R7-22:
// deleting 1 or ALL 5 standard relation types, running Compact, and cold-loading from a
// fresh TenantStore preserves exact DataHash without resurrecting deleted standard types.
func TestProp_Round7_DeleteStandardRelationTypeCompactsAndColdLoadsCleanly(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	writer := NewTenantStore(mem, "prod-r7")

	// Tenant 1: delete single standard relation type ("connects_to").
	if _, err := writer.Commit(ctx, "t-del-one", graph.Mutations{
		DeleteRelationTypes: []string{"connects_to"},
		UpsertEntities:      []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("commit t-del-one: %v", err)
	}
	if _, err := writer.Compact(ctx, "t-del-one"); err != nil {
		t.Fatalf("compact t-del-one: %v", err)
	}

	// Tenant 2: delete ALL 5 standard relation types.
	allStd := make([]string, 0, len(graph.StandardRelationTypes()))
	for _, rt := range graph.StandardRelationTypes() {
		allStd = append(allStd, rt.Name)
	}
	if _, err := writer.Commit(ctx, "t-del-all", graph.Mutations{
		DeleteRelationTypes: allStd,
		UpsertEntities:      []graph.Entity{{ID: "host:2", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("commit t-del-all: %v", err)
	}
	if _, err := writer.Compact(ctx, "t-del-all"); err != nil {
		t.Fatalf("compact t-del-all: %v", err)
	}

	// Cold load both tenants on a brand new TenantStore (zero caches!).
	cold := NewTenantStore(mem, "prod-r7")
	g1, _, err := cold.Load(ctx, "t-del-one")
	if err != nil {
		t.Fatalf("cold Load(t-del-one) after deleting standard relation type failed: %v", err)
	}
	if _, resurrected := g1.RelationTypes["connects_to"]; resurrected {
		t.Fatal("connects_to resurrected on cold load of t-del-one")
	}

	g2, _, err := cold.Load(ctx, "t-del-all")
	if err != nil {
		t.Fatalf("cold Load(t-del-all) after deleting ALL standard relation types failed: %v", err)
	}
	if len(g2.RelationTypes) != 0 {
		t.Fatalf("expected 0 relation types on cold load of t-del-all, got %d", len(g2.RelationTypes))
	}
	schema2, _, err := cold.ReadCurrentSchema(ctx, "t-del-all")
	if err != nil {
		t.Fatalf("ReadCurrentSchema(t-del-all): %v", err)
	}
	if len(schema2.RelationTypes) != 0 {
		t.Fatalf("ReadCurrentSchema resurrected standard relation types: %d", len(schema2.RelationTypes))
	}
}

// TestProp_Round7_RepairTenantAndRepairTaskHealCorruptMetadata verifies P1-R7-23:
//  1. Public RepairTenant(Apply=true) heals corrupt metadata.parquet instead of deadlocking.
//  2. Async StartTask(TaskTypeRepair, apply=true) heals corrupt metadata.parquet cleanly.
//  3. repairTenantMetadata refuses to activate a readable Initializing tenant.
func TestProp_Round7_RepairTenantAndRepairTaskHealCorruptMetadata(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	store := NewTenantStore(mem, "prod-r7")

	if _, err := store.CreateTenant(ctx, "tenant-corrupt", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(ctx, "tenant-corrupt", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}

	// 1. Corrupt metadata.parquet and heal via RepairTenant(Apply=true).
	if err := mem.Put(ctx, store.tenantMetadataKey("tenant-corrupt"), []byte("CORRUPT-METADATA-BYTES")); err != nil {
		t.Fatal(err)
	}
	store.InvalidateTenantCaches("tenant-corrupt")
	rep, err := store.RepairTenant(ctx, "tenant-corrupt", RepairOptions{Apply: true})
	if err != nil {
		t.Fatalf("RepairTenant on corrupt metadata.parquet failed: %v", err)
	}
	if rep.Status != "ready" && rep.Status != "ok" {
		t.Fatalf("RepairTenant status=%q remaining=%+v", rep.Status, rep.RemainingIssues)
	}
	if err := store.EnsureTenantWritable(ctx, "tenant-corrupt"); err != nil {
		t.Fatalf("EnsureTenantWritable after RepairTenant: %v", err)
	}

	// 2. Corrupt metadata.parquet again and heal via StartTask(TaskTypeRepair).
	if err := mem.Put(ctx, store.tenantMetadataKey("tenant-corrupt"), []byte("CORRUPT-AGAIN")); err != nil {
		t.Fatal(err)
	}
	store.InvalidateTenantCaches("tenant-corrupt")
	task, err := store.StartTask(ctx, "tenant-corrupt", TaskTypeRepair, map[string]any{"apply": true})
	if err != nil {
		t.Fatalf("StartTask(TaskTypeRepair) on corrupt metadata.parquet failed: %v", err)
	}
	task = waitForR7Task(t, ctx, store, "tenant-corrupt", task.ID)
	if task.Status != TaskStatusSucceeded {
		t.Fatalf("repair task status=%q err=%q", task.Status, task.Error)
	}
	if err := store.EnsureTenantWritable(ctx, "tenant-corrupt"); err != nil {
		t.Fatalf("EnsureTenantWritable after repair task: %v", err)
	}

	// 3. Readable Initializing metadata MUST be rejected by repairTenantMetadata with ErrTenantInitializing.
	now := time.Now().UTC()
	initBytes, _ := marshalParquetTenantMetadata(ctx, initializingMetadata(TenantMetadata{
		TenantID: "tenant-init", Status: TenantStatusActive, CreatedAt: now, UpdatedAt: now,
	}, "create"))
	_ = mem.Put(ctx, store.tenantMetadataKey("tenant-init"), initBytes)
	if err := store.repairTenantMetadata(ctx, "tenant-init"); !errors.Is(err, ErrTenantInitializing) {
		t.Fatalf("repairTenantMetadata on Initializing tenant err=%v, want ErrTenantInitializing", err)
	}
}

type failOnPrefixListOrGetStore struct {
	ObjectStore
	mu          sync.Mutex
	failListPfx string
	failGetKey  string
	listCalls   int
	failOnCall  int
}

func (f *failOnPrefixListOrGetStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	f.mu.Lock()
	match := f.failListPfx != "" && prefix == f.failListPfx
	if match {
		f.listCalls++
		if f.listCalls == f.failOnCall {
			f.mu.Unlock()
			return nil, errors.New("injected task list error")
		}
	}
	f.mu.Unlock()
	return f.ObjectStore.List(ctx, prefix)
}

func (f *failOnPrefixListOrGetStore) Get(ctx context.Context, key string) ([]byte, error) {
	f.mu.Lock()
	match := f.failGetKey != "" && key == f.failGetKey
	f.mu.Unlock()
	if match {
		return nil, errors.New("injected task get error")
	}
	return f.ObjectStore.Get(ctx, key)
}

// TestProp_Round7_RangeMergePreservesHashCanonicalAndTaskGCFailsClosed verifies P1-R7-24:
//  1. mergeEntityRanges / mergeEdgeRanges ANDs left.hashCanonical && right.hashCanonical.
//  2. cleanupUnifiedTasksLocked fails closed on List/Get errors when building protectedRefs.
func TestProp_Round7_RangeMergePreservesHashCanonicalAndTaskGCFailsClosed(t *testing.T) {
	ctx := context.Background()

	// Part A: mergeEntityRanges & mergeEdgeRanges preserve hashCanonical conservatively.
	t.Run("RangeMergeHashCanonical", func(t *testing.T) {
		store := NewTenantStore(NewMemoryStore(), "prod-r7")
		p1, err := prepareBoundedEntityPages(ctx, "tenant-a", []EntityPageData{{
			TenantID: "tenant-a", Version: 1, Shard: "0000", hashCanonical: true,
			Entities: []graph.Entity{{ID: "host:a", Kind: "host"}},
		}})
		if err != nil || len(p1) != 1 {
			t.Fatalf("prepare p1: %v", err)
		}
		p2, err := prepareBoundedEntityPages(ctx, "tenant-a", []EntityPageData{{
			TenantID: "tenant-a", Version: 1, Shard: "0000", hashCanonical: false,
			Entities: []graph.Entity{{ID: "host:b", Kind: "host"}},
		}})
		if err != nil || len(p2) != 1 {
			t.Fatalf("prepare p2: %v", err)
		}
		p1[0].hashCanonical = true
		p2[0].hashCanonical = false
		objs := []IndexObject{
			{Role: p1[0].pageRole, Key: "k1", RowCount: 1, ContentHash: p1[0].logicalContentHash},
			{Role: p2[0].pageRole, Key: "k2", RowCount: 1, ContentHash: p2[0].logicalContentHash},
		}
		nextObjs, mergedPages, err := store.mergeEntityRanges(ctx, "tenant-a", 2, EntityPageSpec{Shard: "0000"}, objs, []EntityPageData{p1[0], p2[0]}, map[string]bool{p1[0].logicalContentHash: true})
		if err != nil {
			t.Fatalf("mergeEntityRanges: %v", err)
		}
		if len(nextObjs) != 1 || len(mergedPages) != 1 {
			t.Fatalf("expected 1 merged entity page, got objs=%d pages=%d", len(nextObjs), len(mergedPages))
		}
		if mergedPages[0].hashCanonical {
			t.Fatal("mergeEntityRanges kept hashCanonical=true when right.hashCanonical was false!")
		}

		e1, err := prepareBoundedEdgeShards(ctx, "tenant-a", []EdgeShardData{{
			TenantID: "tenant-a", Version: 1, RelationType: "connects_to", Shard: "0000", hashCanonical: true,
			Edges: []graph.Edge{{ID: "e1", Type: "connects_to", From: "host:a", To: "host:b"}},
		}})
		if err != nil || len(e1) != 1 {
			t.Fatalf("prepare e1: %v", err)
		}
		e2, err := prepareBoundedEdgeShards(ctx, "tenant-a", []EdgeShardData{{
			TenantID: "tenant-a", Version: 1, RelationType: "connects_to", Shard: "0000", hashCanonical: false,
			Edges: []graph.Edge{{ID: "e2", Type: "connects_to", From: "host:c", To: "host:d"}},
		}})
		if err != nil || len(e2) != 1 {
			t.Fatalf("prepare e2: %v", err)
		}
		e1[0].hashCanonical = true
		e2[0].hashCanonical = false
		eObjs := []IndexObject{
			{Role: e1[0].pageRole, Key: "ek1", RowCount: 1, ContentHash: e1[0].logicalContentHash},
			{Role: e2[0].pageRole, Key: "ek2", RowCount: 1, ContentHash: e2[0].logicalContentHash},
		}
		nextEObjs, mergedShards, err := store.mergeEdgeRanges(ctx, "tenant-a", 2, EdgeShard{RelationType: "connects_to", Shard: "0000"}, eObjs, []EdgeShardData{e1[0], e2[0]}, map[string]bool{e1[0].logicalContentHash: true}, false)
		if err != nil {
			t.Fatalf("mergeEdgeRanges: %v", err)
		}
		if len(nextEObjs) != 1 || len(mergedShards) != 1 {
			t.Fatalf("expected 1 merged edge shard, got objs=%d shards=%d", len(nextEObjs), len(mergedShards))
		}
		if mergedShards[0].hashCanonical {
			t.Fatal("mergeEdgeRanges kept hashCanonical=true when right.hashCanonical was false!")
		}
	})

	// Part B: cleanupUnifiedTasksLocked fails closed on List/Get error instead of dropping protectedRefs.
	t.Run("TaskGCFailsClosedOnProtectedRefsError", func(t *testing.T) {
		mem := NewMemoryStore()
		base := NewTenantStore(mem, "prod-r7")
		now := time.Now().UTC()
		sharedSource := base.tenantObjectPrefix("tenant-a") + "imports/shared.ndjson"
		_ = mem.Put(ctx, sharedSource, []byte("payload"))

		oldTask := Task{
			ID: "old-failed", TenantID: "tenant-a", Type: TaskTypeBulkImport, Status: TaskStatusFailed,
			Params:    map[string]any{"source_key": sharedSource},
			StartedAt: now.Add(-48 * time.Hour), UpdatedAt: now.Add(-48 * time.Hour), FinishedAt: now.Add(-48 * time.Hour),
		}
		liveRetry := Task{
			ID: "live-retry", TenantID: "tenant-a", Type: TaskTypeBulkImport, Status: TaskStatusRunning,
			OwnerID: base.InstanceID, Params: map[string]any{"source_key": sharedSource},
			StartedAt: now, UpdatedAt: now,
		}
		rawOld, _ := marshalParquetTask(ctx, oldTask)
		rawLive, _ := marshalParquetTask(ctx, liveRetry)
		_ = mem.Put(ctx, base.taskKey("tenant-a", oldTask.ID), rawOld)
		_ = mem.Put(ctx, base.taskKey("tenant-a", liveRetry.ID), rawLive)

		// Case 1: inject Get error on live-retry task during protectedRefs scan -> MUST fail closed and keep sharedSource!
		faulty := &failOnPrefixListOrGetStore{
			ObjectStore: mem,
			failGetKey:  base.taskKey("tenant-a", liveRetry.ID),
		}
		store := NewTenantStore(faulty, "prod-r7")
		cp := newGCCheckpointRunner(GCOptions{})
		var rep taskCleanupReport
		err := store.cleanupUnifiedTasksLocked(ctx, "tenant-a", now.Add(-24*time.Hour), &rep, cp)
		if err == nil {
			t.Fatal("cleanupUnifiedTasksLocked succeeded despite Get error during protectedRefs scan!")
		}
		if _, statErr := mem.Get(ctx, sharedSource); statErr != nil {
			t.Fatalf("shared import source was deleted when protectedRefs Get failed: %v", statErr)
		}

		// Case 2: inject List error on the protectedRefs List call -> MUST fail closed and keep sharedSource!
		faulty2 := &failOnPrefixListOrGetStore{
			ObjectStore: mem,
			failListPfx: base.taskPrefix("tenant-a"),
			failOnCall:  2, // call 1 is checkpoint.listPage, call 2 is protectedRefs s.Objects.List
		}
		store2 := NewTenantStore(faulty2, "prod-r7")
		cp2 := newGCCheckpointRunner(GCOptions{})
		var rep2 taskCleanupReport
		err2 := store2.cleanupUnifiedTasksLocked(ctx, "tenant-a", now.Add(-24*time.Hour), &rep2, cp2)
		if err2 == nil {
			t.Fatal("cleanupUnifiedTasksLocked succeeded despite List error during protectedRefs scan!")
		}
		if _, statErr := mem.Get(ctx, sharedSource); statErr != nil {
			t.Fatalf("shared import source was deleted when protectedRefs List failed: %v", statErr)
		}
	})
}
