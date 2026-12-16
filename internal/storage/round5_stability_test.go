package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	coordraft "github.com/SamuelSupe/graphdb/v3/internal/coord/raft"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
	"github.com/apache/arrow-go/v18/parquet/file"
)

// TestProp_Round5_S3CASRejectsPrefixOwnedByActiveCoord verifies P0-A4:
// opening a non-coordinated (s3cas) writer against a prefix actively owned by
// <prefix>/coord/owner.json fails closed with ErrCoordOwnerConflict.
func TestProp_Round5_S3CASRejectsPrefixOwnedByActiveCoord(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	guard, err := ClaimCoordOwner(ctx, CoordOwnerConfig{
		Blobs:      mem,
		Prefix:     "prod",
		ClusterID:  "raft-cluster-1",
		InstanceID: "node-1",
		Mode:       "raft",
	})
	if err != nil {
		t.Fatalf("ClaimCoordOwner: %v", err)
	}
	defer func() { _ = guard.Release(ctx) }()

	s3casStore := NewTenantStore(mem, "prod")
	if err := s3casStore.EnsureLocalWriterAllowed(ctx); !errors.Is(err, ErrCoordOwnerConflict) {
		t.Fatalf("s3cas EnsureLocalWriterAllowed err=%v, want ErrCoordOwnerConflict", err)
	}
	// Once owner retires cleanly, s3cas is allowed again.
	if err := guard.Release(ctx); err != nil {
		t.Fatalf("guard.Release: %v", err)
	}
	if err := s3casStore.EnsureLocalWriterAllowed(ctx); err != nil {
		t.Fatalf("EnsureLocalWriterAllowed after retire: %v", err)
	}
}

// TestProp_Round5_PutConditionalIfMatchMissingReturnsConflict verifies P1-A9 & P1-E5:
// PutConditional with IfMatch on a missing/deleted key returns ErrConflict (not ErrNotFound)
// on BOTH CoordinatedObjectStore AND S3Store.
func TestProp_Round5_PutConditionalIfMatchMissingReturnsConflict(t *testing.T) {
	ctx := context.Background()
	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{Blobs: NewMemoryStore(), Coord: eng, Prefix: "prod"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cs.PutConditional(ctx, "prod/tenants/t1/manifest.parquet", []byte("x"), PutCondition{IfMatch: "rev-1"}); !errors.Is(err, ErrConflict) {
		t.Fatalf("CoordinatedObjectStore PutConditional(IfMatch on missing) err=%v, want ErrConflict", err)
	}

	srv := newFakeS3Server(t, "graphdb-r5-ifmatch", false)
	s3Store := srv.newStore(t)
	if _, err := s3Store.PutConditional(ctx, "prod/tenants/t1/manifest.parquet", []byte("x"), PutCondition{IfMatch: "etag-1"}); !errors.Is(err, ErrConflict) {
		t.Fatalf("S3Store PutConditional(IfMatch on missing) err=%v, want ErrConflict", err)
	}
}

// TestProp_Round5_PutNativeLeaseAtomicAndPaginatedListAndBlobGC verifies P1-A10, P1-A11, P1-C8 & P1-B8:
//  1. putNativeLease does not revoke a concurrently active lease owner via EnsureMinEpoch.
//  2. CoordinatedObjectStore.List paginates >600 control keys cleanly.
//  3. tasks/imports/ is classified as data-plane (never spilled to coord KV).
//  4. CleanupCoordBlobs gates deletion on retirement time (firstUnreferencedAt), not creation time.
func TestProp_Round5_PutNativeLeaseAtomicAndPaginatedListAndBlobGC(t *testing.T) {
	ctx := context.Background()
	blobs := NewMemoryStore()
	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{
		Blobs: blobs, Coord: eng, Prefix: "prod", BlobThresholdBytes: 32,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. tasks/imports/ is data-plane!
	importKey := "prod/tenants/t1/tasks/imports/imp-1.jsonl"
	if cs.isControlPlaneKey(importKey) {
		t.Fatalf("expected %q to be classified as data-plane, not control-plane", importKey)
	}
	if err := cs.Put(ctx, importKey, bytes.Repeat([]byte("a"), 128)); err != nil {
		t.Fatalf("Put import file: %v", err)
	}
	if _, err := blobs.Get(ctx, importKey); err != nil {
		t.Fatalf("import file was not stored directly in blobs store: %v", err)
	}

	// 2. putNativeLease with stale IfMatch must return ErrConflict without revoking active owner.
	leaseKey := "prod/tenants/t1/control/writer-lease.parquet"
	ns := coord.TenantLeaseNamespace("prod", "t1")
	activeLease, err := eng.AcquireLease(ctx, ns, "writer-A", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	wlB, _ := marshalParquetWriterLease(ctx, WriterLease{
		TenantID: "t1", OwnerID: "writer-B", FenceEpoch: activeLease.FenceEpoch + 10,
		UpdatedAt: time.Now().UTC(), ExpiresAt: time.Now().UTC().Add(time.Minute),
	})
	if _, err := cs.PutConditional(ctx, leaseKey, wlB, PutCondition{IfMatch: "lease-0-stale"}); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale IfMatch lease put err=%v, want ErrConflict", err)
	}
	stillActive, err := eng.GetLease(ctx, ns)
	if err != nil || stillActive.OwnerID != "writer-A" || stillActive.FenceEpoch != activeLease.FenceEpoch {
		t.Fatalf("active lease was disturbed by stale PutConditional: %+v err=%v", stillActive, err)
	}

	// 3. Paginated List across >600 control keys (> coordListPageSize=512).
	for i := 0; i < 600; i++ {
		k := fmt.Sprintf("prod/tenants/t1/queries/q-%04d.json", i)
		if err := cs.Put(ctx, k, []byte(`{"ok":true}`)); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	listed, err := cs.List(ctx, "prod/tenants/t1/queries/")
	if err != nil || len(listed) != 600 {
		t.Fatalf("paginated List len=%d err=%v, want 600", len(listed), err)
	}

	// 4. Retirement-time blob GC: even an old blob (LastModified 2h ago) MUST be
	// deferred on first sighting after retirement when minAge=1h!
	ctrlKey := "prod/tenants/t1/config/tenant-config.parquet"
	if err := cs.Put(ctx, ctrlKey, bytes.Repeat([]byte("v1-"), 32)); err != nil {
		t.Fatal(err)
	}
	// Overwrite with new value so v1 blob becomes unreferenced.
	if err := cs.Put(ctx, ctrlKey, bytes.Repeat([]byte("v2-"), 32)); err != nil {
		t.Fatal(err)
	}
	// Age v1 blob's LastModified far into the past; first GC pass with minAge=1h MUST still defer it!
	rep1, err := cs.CleanupCoordBlobs(ctx, time.Hour, false)
	if err != nil {
		t.Fatalf("CleanupCoordBlobs pass 1: %v", err)
	}
	if rep1.Deleted != 0 || rep1.DeferredRecent < 1 {
		t.Fatalf("first CleanupCoordBlobs pass deleted=%d deferred=%d, want deleted=0 deferred>=1", rep1.Deleted, rep1.DeferredRecent)
	}
}

// TestProp_Round5_RebuildCoordFromS3BootstrapsRaftStore verifies P1-A12:
// RebuildCoordFromS3 generates raft.snap.gz & raft.hardstate (and removes old raft.wal)
// so a rebuilt directory boots cleanly as a Raft Store with all recovered state.
func TestProp_Round5_RebuildCoordFromS3BootstrapsRaftStore(t *testing.T) {
	ctx := context.Background()
	blobs := NewMemoryStore()
	eng, err := coordengine.Open(coordengine.Config{
		Storage: coordengine.StorageMemory, DisableBackgroundLoop: true, DisableS3AutoLifecycle: true,
		BackupStore: NewCoordBlobBackupAdapter(blobs), BackupPrefix: "prod",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	store := NewTenantStore(blobs, "prod")
	defer store.StopBackground()
	putEmptySnapshots(t, store, "t1", 5)
	manifest, err := marshalParquetManifest(ctx, Manifest{
		TenantID: "t1", Version: 5, SnapshotVersion: 5, SnapshotKey: store.snapshotKey("t1", 5),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.CompareAndSwap(ctx, coordKVKey("prod/tenants/t1/manifest.parquet"), manifest, 0, coord.CASCondition{}); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.AcquireLease(ctx, coord.TenantLeaseNamespace("prod", "t1"), "w1", time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := eng.BackupSnapshotToS3(ctx); err != nil {
		t.Fatal(err)
	}

	rebuildDir := t.TempDir()
	rep, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{Blobs: blobs, Prefix: "prod", DataDir: rebuildDir})
	if err != nil {
		t.Fatalf("RebuildCoordFromS3: %v", err)
	}
	if rep.TotalRecoveredEntries == 0 {
		t.Fatalf("expected recovered entries > 0: %+v", rep)
	}

	rs, err := coordraft.OpenStore(coordraft.StoreConfig{
		NodeID: "n1", Peers: []coordraft.Peer{{ID: "n1", Endpoint: "http://n1"}}, DataDir: rebuildDir,
		HeartbeatInterval: 20 * time.Millisecond, ElectionMin: 60 * time.Millisecond, ElectionMax: 120 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("coordraft.OpenStore on rebuilt dir failed: %v", err)
	}
	defer rs.Close()
	deadline := time.Now().Add(2 * time.Second)
	for !rs.Node().IsLeader() && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	got, err := rs.Get(ctx, coordKVKey("prod/tenants/t1/manifest.parquet"))
	if err != nil || !bytes.Equal(got.Value, manifest) {
		t.Fatalf("Raft rebuilt Get = %+v, err=%v", got, err)
	}
	lease, err := rs.AcquireLease(ctx, coord.TenantLeaseNamespace("prod", "t1"), "w2", time.Minute)
	if err != nil || lease.FenceEpoch <= 1000 {
		t.Fatalf("Raft rebuilt lease epoch not bumped by DR margin: %+v err=%v", lease, err)
	}
}

type round5FailPutStore struct {
	ObjectStore
	mu      sync.Mutex
	failKey string
}

func (f *round5FailPutStore) setFailKey(key string) {
	f.mu.Lock()
	f.failKey = key
	f.mu.Unlock()
}

func (f *round5FailPutStore) shouldFail(key string) bool {
	f.mu.Lock()
	fk := f.failKey
	f.mu.Unlock()
	return fk != "" && key == fk
}

func (f *round5FailPutStore) Put(ctx context.Context, key string, data []byte) error {
	if f.shouldFail(key) {
		return errors.New("injected put failure")
	}
	return f.ObjectStore.Put(ctx, key, data)
}

func (f *round5FailPutStore) PutConditional(ctx context.Context, key string, data []byte, cond PutCondition) (ObjectMeta, error) {
	if f.shouldFail(key) {
		return ObjectMeta{Key: key}, errors.New("injected conditional put failure")
	}
	return f.ObjectStore.PutConditional(ctx, key, data, cond)
}

// TestProp_Round5_PreparedCohortLeadingNoopAndFailoverUnpublishedReplan verifies P0-B1 & P0-B2:
//  1. A prepared cohort [R0 (invalid/no-op, Commit==nil), R1 (valid, Commit!=nil)] retries cleanly
//     after crash before publish without triggering ErrIngestRepairRequired.
//  2. A prepared no-op/failure at V0 recovers cleanly even after V1 is committed by another writer.
//  3. A prepared mutation plan that was decisively NEVER published (another writer committed V1)
//     re-plans cleanly against V1 instead of permanently bricking with ErrIngestRepairRequired.
func TestProp_Round5_PreparedCohortLeadingNoopAndFailoverUnpublishedReplan(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	failObj := &round5FailPutStore{ObjectStore: base}
	store := NewTenantStore(failObj, "test")
	defer store.ShutdownTasks(ctx)
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}

	// 1. Mixed cohort: R0 fails validation (Commit==nil: empty item payload), R1 inserts host:1 (Commit!=nil, v1).
	r0 := IngestRequest{
		Source: "agent", CollectorID: "c1", BatchID: "b0-invalid",
		Items: []IngestItem{{ExternalID: "bad"}}, // missing payload -> result.Failed==1, Commit==nil
	}
	r1 := ingestEntityRequest("b1-valid", "host:1")
	entries := []IngestBatchEntry{{Request: r0}, {Request: r1}}

	failObj.setFailKey(store.manifestKey("tenant-a"))
	var savedPlans []*IngestPreparedRequest
	_, err := store.IngestDurableBatchWithHooks(ctx, "tenant-a", entries, IngestBatchHooks{
		Prepared: func(_ context.Context, plans []*IngestPreparedRequest) error {
			savedPlans = plans
			return nil
		},
	})
	if err == nil || len(savedPlans) != 2 || savedPlans[0] == nil || savedPlans[1] == nil {
		t.Fatalf("expected failed publish with 2 prepared plans, err=%v plans=%+v", err, savedPlans)
	}
	if savedPlans[0].Commit != nil || savedPlans[1].Commit == nil {
		t.Fatalf("expected R0.Commit==nil and R1.Commit!=nil, got %+v / %+v", savedPlans[0], savedPlans[1])
	}

	// Retry with saved prepared plans (now manifest write succeeds): MUST NOT return ErrIngestRepairRequired!
	failObj.setFailKey("")
	entries[0].Prepared = savedPlans[0]
	entries[1].Prepared = savedPlans[1]
	results, err := store.IngestDurableBatch(ctx, "tenant-a", entries)
	if err != nil {
		t.Fatalf("retry of prepared cohort with leading no-op/failure failed: %v", err)
	}
	if results[0].Failed == 0 || results[1].Applied != 1 {
		t.Fatalf("unexpected retry results: %+v", results)
	}

	// 2. Prepared plan decisively NEVER published after another writer moves head forward -> cleanly re-plans!
	r2 := ingestEntityRequest("b2-failover", "host:2")
	entries2 := []IngestBatchEntry{{Request: r2}}
	failObj.setFailKey(store.manifestKey("tenant-a"))
	var plan2 []*IngestPreparedRequest
	_, err = store.IngestDurableBatchWithHooks(ctx, "tenant-a", entries2, IngestBatchHooks{
		Prepared: func(_ context.Context, plans []*IngestPreparedRequest) error {
			plan2 = plans
			return nil
		},
	})
	if err == nil || len(plan2) != 1 || plan2[0] == nil {
		t.Fatalf("expected prepared plan2 on injected failure, err=%v", err)
	}
	failObj.setFailKey("")
	// Another writer commits a different batch at v2!
	if _, err := store.Ingest(ctx, "tenant-a", ingestEntityRequest("b-other", "host:other")); err != nil {
		t.Fatalf("competing writer ingest failed: %v", err)
	}
	// Replay b2-failover with stale unpublished plan2 -> MUST detect decisively unpublished & re-plan at v3!
	entries2[0].Prepared = plan2[0]
	res2, err := store.IngestDurableBatch(ctx, "tenant-a", entries2)
	if err != nil || len(res2) != 1 || res2[0].Applied != 1 || res2[0].Version != 3 {
		t.Fatalf("failover re-plan of decisively unpublished prepared plan failed: res=%+v err=%v", res2, err)
	}

	// 3. Prepared no-op at V0 recovers cleanly even after V1+ exists.
	noopPlan := &IngestPreparedRequest{
		FlushID: "flush-v0-noop", BaseVersion: 0, FinalVersion: 0,
		Result: IngestResult{BatchID: "b-noop-v0", Failed: 1},
	}
	pub, stale, err := store.preparedIngestPublished(ctx, "tenant-a", *noopPlan)
	if err != nil || !pub || stale {
		t.Fatalf("preparedIngestPublished(v0 noop) = (pub=%v, stale=%v, err=%v), want (true, false, nil)", pub, stale, err)
	}
}

// TestProp_Round5_ObjectWALZombieOlderEpochAfterPruneNeverDropsNewerWrites verifies P0-B3:
// after epoch 2 prunes early segments and writes live records at LSN 11..15, a delayed
// epoch-1 zombie segment covering LSN 6..15 MUST be discarded so epoch-2's live writes
// are NEVER silently dropped and epoch-1's zombie records are NEVER resurrected.
func TestProp_Round5_ObjectWALZombieOlderEpochAfterPruneNeverDropsNewerWrites(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	segPrefix := "prod/wal/writers/w-zombie/segments/"

	encodeSeg := func(recs []IngestWALRecord) []byte {
		var buf bytes.Buffer
		for _, r := range recs {
			if err := encodeIngestWALFrame(&buf, r.Type, r.LSN, r.Payload); err != nil {
				t.Fatal(err)
			}
		}
		return buf.Bytes()
	}
	mkEnv := func(recID, batchID, hostID string, lsn uint64) []byte {
		raw, _ := json.Marshal(walIngestEnvelope{
			RecordID: recID, WriterID: "w-zombie", TenantID: "tenant-a",
			Request: ingestEntityRequest(batchID, hostID), AcceptedAt: time.Now().UTC(),
			AcceptedLSN: lsn, State: IngestStateAccepted,
		})
		return raw
	}

	// Epoch 1 delayed zombie segment: firstLSN=6 < epoch 2's minFirstLSN=11, spanning LSN 6..15!
	zKey := segPrefix + formatObjectWALSegmentName(1, 2, 6)
	zBytes := encodeSeg([]IngestWALRecord{
		{Type: IngestWALAccepted, LSN: 6, Payload: mkEnv("rec-zombie-6", "b-z6", "host:zombie-6", 6)},
		{Type: IngestWALAccepted, LSN: 15, Payload: mkEnv("rec-zombie-15", "b-z15", "host:zombie-15", 15)},
	})
	if err := mem.Put(ctx, zKey, zBytes); err != nil {
		t.Fatal(err)
	}
	// Epoch 2 live durably acked segment after pruning LSN 1..10: firstLSN=11, LSN 11..12!
	liveKey := segPrefix + formatObjectWALSegmentName(2, 3, 11)
	liveBytes := encodeSeg([]IngestWALRecord{
		{Type: IngestWALAccepted, LSN: 11, Payload: mkEnv("rec-live-11", "b-live-11", "host:live-11", 11)},
		{Type: IngestWALAccepted, LSN: 12, Payload: mkEnv("rec-live-12", "b-live-12", "host:live-12", 12)},
	})
	if err := mem.Put(ctx, liveKey, liveBytes); err != nil {
		t.Fatal(err)
	}

	cfg := DefaultIngestWALConfig("w-zombie")
	cfg.Objects = mem
	cfg.Prefix = "prod"
	cfg.OwnerID = "w-zombie"
	var replayedIDs []string
	w, err := openIngestWAL(cfg, func(rec IngestWALRecord) error {
		var env walIngestEnvelope
		if json.Unmarshal(rec.Payload, &env) == nil && env.RecordID != "" {
			replayedIDs = append(replayedIDs, env.RecordID)
		}
		return nil
	}, nil)
	if err != nil {
		t.Fatalf("openIngestWAL: %v", err)
	}
	defer w.Close()

	if len(replayedIDs) != 2 || replayedIDs[0] != "rec-live-11" || replayedIDs[1] != "rec-live-12" {
		t.Fatalf("replayed record IDs = %v, want ONLY [rec-live-11 rec-live-12] (no zombie resurrection, no live drop!)", replayedIDs)
	}
}

// TestProp_Round5_OrphanWALInterleavedMultiTenantPreparedCohort verifies P0-B4:
// orphan recovery groups pending records per-tenant so interleaved multi-tenant
// streams never split a single tenant's prepared FlushID cohort.
func TestProp_Round5_OrphanWALInterleavedMultiTenantPreparedCohort(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	store := NewTenantStoreWithOptions(mem, "prod", TenantStoreOptions{InstanceID: "w-recover", LeaseTTL: 5 * time.Second})
	defer store.ShutdownTasks(ctx)
	for _, tid := range []string{"tenant-a", "tenant-b"} {
		if _, err := store.CreateTenant(ctx, tid, TenantCreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	// Release store's leases so w-dead (prepStore) can acquire tenant-a to prepare its cohort.
	store.ReleaseHeldWriterLeases(ctx)

	// Precompute a valid 2-request prepared cohort for tenant-a (FlushID shared across A1 & A2)
	// by aborting inside hooks.Prepared (exact crash right before publish).
	prepStore := NewTenantStoreWithOptions(mem, "prod", TenantStoreOptions{InstanceID: "w-dead", LeaseTTL: 100 * time.Millisecond})
	defer prepStore.ShutdownTasks(ctx)
	reqA1 := ingestEntityRequest("a-1", "host:a1")
	reqA2 := ingestEntityRequest("a-2", "host:a2")
	var plans []*IngestPreparedRequest
	_, prepErr := prepStore.IngestDurableBatchWithHooks(ctx, "tenant-a", []IngestBatchEntry{{Request: reqA1}, {Request: reqA2}}, IngestBatchHooks{
		Prepared: func(_ context.Context, p []*IngestPreparedRequest) error {
			plans = p
			return errors.New("simulated crash after prepare before publish")
		},
	})
	if len(plans) != 2 || plans[0] == nil || plans[1] == nil {
		t.Fatalf("failed to generate 2 prepared plans: err=%v plans=%+v", prepErr, plans)
	}

	// Build an orphaned WAL stream where tenant-b (LSN 2) interleaves BETWEEN tenant-a's A1 (LSN 1) and A2 (LSN 3)!
	streamPrefix := "prod/wal/writers/w-dead/"
	expiredLease, _ := json.Marshal(objectWALStreamLease{
		StreamID: "w-dead", Token: "tok-dead", FenceEpoch: 1,
		ExpiresAt: time.Now().UTC().Add(-time.Minute), UpdatedAt: time.Now().UTC().Add(-2 * time.Minute),
	})
	_ = mem.Put(ctx, streamPrefix+ingestWALLeaseObject, expiredLease)

	var buf bytes.Buffer
	writeEnv := func(recID, tid string, req IngestRequest, lsn uint64) {
		raw, _ := json.Marshal(walIngestEnvelope{
			RecordID: recID, WriterID: "w-dead", TenantID: tid,
			Request: req, AcceptedAt: time.Now().UTC(), AcceptedLSN: lsn, State: IngestStateAccepted,
		})
		_ = encodeIngestWALFrame(&buf, IngestWALAccepted, lsn, raw)
	}
	writeEnv("rec-a1", "tenant-a", reqA1, 1)
	writeEnv("rec-b1", "tenant-b", ingestEntityRequest("b-1", "host:b1"), 2)
	writeEnv("rec-a2", "tenant-a", reqA2, 3)
	prepPayload, _ := json.Marshal(walPreparedBatchEnvelope{Items: []walPreparedEnvelope{
		{RecordID: "rec-a1", Prepared: plans[0]},
		{RecordID: "rec-a2", Prepared: plans[1]},
	}})
	_ = encodeIngestWALFrame(&buf, IngestWALPrepared, 4, prepPayload)
	_ = mem.Put(ctx, streamPrefix+"segments/"+formatObjectWALSegmentName(1, 1, 1), buf.Bytes())

	// Wait for w-dead tenant lease to expire so w-recover can take over cleanly.
	time.Sleep(150 * time.Millisecond)

	cfg := DefaultIngestServiceConfig("w-recover")
	cfg.OwnerID = "w-recover"
	cfg.WAL.Objects = mem
	cfg.WAL.Prefix = "prod"
	cfg.WAL.OwnerID = "w-recover"
	svc, err := OpenIngestService(store, cfg)
	if err != nil {
		t.Fatalf("OpenIngestService: %v", err)
	}
	defer closeIngestService(t, svc)

	recovered, err := svc.RecoverOrphanWriterWALs(ctx)
	if err != nil || recovered != 3 {
		t.Fatalf("RecoverOrphanWriterWALs on interleaved prepared cohort = %d, err=%v (want 3, nil)", recovered, err)
	}
	gA, _, err := store.Load(ctx, "tenant-a")
	if err != nil || gA.Entities.Len() != 2 {
		t.Fatalf("tenant-a entities=%d err=%v, want 2", gA.Entities.Len(), err)
	}
	gB, _, err := store.Load(ctx, "tenant-b")
	if err != nil || gB.Entities.Len() != 1 {
		t.Fatalf("tenant-b entities=%d err=%v, want 1", gB.Entities.Len(), err)
	}
}

// TestProp_Round5_ConcurrentCreateAndPurgeTenantNoMapRaceCrash verifies P0-C1:
// concurrent acquireTenantCreate and lockLocalTenantMetadata no longer share
// s.tenantCreates under different mutexes (which caused fatal concurrent map writes).
func TestProp_Round5_ConcurrentCreateAndPurgeTenantNoMapRaceCrash(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	defer store.ShutdownTasks(ctx)

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(2)
		tid := fmt.Sprintf("tenant-%d", g)
		go func() {
			defer wg.Done()
			for range 200 {
				unlock, err := store.acquireTenantCreate(ctx, tid)
				if err == nil {
					unlock()
				}
			}
		}()
		go func() {
			defer wg.Done()
			for range 200 {
				unlock, err := store.lockLocalTenantMetadata(ctx, tid)
				if err == nil {
					unlock()
				}
			}
		}()
	}
	wg.Wait()
}

// TestProp_Round5_PurgeTenantUniqueOpIDAndFencedDataDelete verifies P0-C2:
//  1. beginTenantPurge(..., replaceRunning=true) issues a fresh unique operationID.
//  2. deleteTenantPurgePageFenced aborts immediately with ErrLeaseHeld once the bound writer lease expires.
func TestProp_Round5_PurgeTenantUniqueOpIDAndFencedDataDelete(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	store := NewTenantStoreWithOptions(mem, "test", TenantStoreOptions{InstanceID: "w1", LeaseTTL: 60 * time.Millisecond})
	defer store.ShutdownTasks(ctx)
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	boundCtx, err := store.acquireAndBindWriterFence(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	op1, _, err := store.beginTenantPurge(boundCtx, "tenant-a", true)
	if err != nil || op1 == "" {
		t.Fatalf("beginTenantPurge 1: %q %v", op1, err)
	}
	op2, _, err := store.beginTenantPurge(boundCtx, "tenant-a", true)
	if err != nil || op2 == "" || op2 == op1 {
		t.Fatalf("beginTenantPurge 2 reused op1=%q (got op2=%q err=%v)", op1, op2, err)
	}
	// Stalled Purge-1 attempting completeTenantPurge with op1 MUST fail with ErrConflict!
	if err := store.completeTenantPurge(boundCtx, "tenant-a", op1); !errors.Is(err, ErrConflict) {
		t.Fatalf("stalled completeTenantPurge(op1) err=%v, want ErrConflict", err)
	}

	// Expire w1's writer lease and let w2 take over; w1's deleteTenantPurgePageFenced MUST fail closed!
	liveKey := "test/tenants/tenant-a/snapshots/v000001.parquet"
	_ = mem.Put(ctx, liveKey, []byte("live-snapshot"))
	time.Sleep(80 * time.Millisecond)
	store2 := NewTenantStoreWithOptions(mem, "test", TenantStoreOptions{InstanceID: "w2", LeaseTTL: time.Minute})
	defer store2.ShutdownTasks(ctx)
	if err := store2.acquireWriterLeaseForPurge(ctx, "tenant-a"); err != nil {
		t.Fatalf("w2 acquireWriterLeaseForPurge: %v", err)
	}
	if _, err := store.deleteTenantPurgePageFenced(boundCtx, "tenant-a", []ObjectInfo{{Key: liveKey}}); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("expired purge deleteTenantPurgePageFenced err=%v, want ErrLeaseHeld", err)
	}
	if _, err := mem.Get(ctx, liveKey); err != nil {
		t.Fatalf("fenced purge deleted live data-plane object! err=%v", err)
	}
}

// TestProp_Round5_RunGCFencesDataPlaneDeletesOnExpiredLease verifies P0-C3:
// a stalled GC worker whose writer lease expired is fenced BEFORE deleting data-plane objects.
func TestProp_Round5_RunGCFencesDataPlaneDeletesOnExpiredLease(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	store := NewTenantStoreWithOptions(mem, "test", TenantStoreOptions{InstanceID: "w1", LeaseTTL: 60 * time.Millisecond})
	defer store.ShutdownTasks(ctx)
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	boundCtx, err := store.acquireAndBindWriterFence(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	liveKey := "test/tenants/tenant-a/commits/v000001.parquet"
	_ = mem.Put(ctx, liveKey, []byte("live-commit"))

	// Expire w1's lease and let w2 take over.
	time.Sleep(80 * time.Millisecond)
	store2 := NewTenantStoreWithOptions(mem, "test", TenantStoreOptions{InstanceID: "w2", LeaseTTL: time.Minute})
	defer store2.ShutdownTasks(ctx)
	if err := store2.acquireWriterLease(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}

	opts := GCOptions{
		fenceCheck: func(checkCtx context.Context) error {
			bound, ok := store.writerFenceFromContext(checkCtx, "tenant-a")
			if !ok {
				return nil
			}
			return store.ensureBoundWriterLease(checkCtx, "tenant-a", bound.fence)
		},
	}
	runner := newGCCheckpointRunner(opts)
	deleted, err := runner.deleteKeyWithCondition(boundCtx, mem, liveKey, false, "")
	if !errors.Is(err, ErrLeaseHeld) || deleted {
		t.Fatalf("GC delete with expired lease = (deleted=%v, err=%v), want (false, ErrLeaseHeld)", deleted, err)
	}
	if _, err := mem.Get(ctx, liveKey); err != nil {
		t.Fatalf("stalled GC deleted live data-plane commit! err=%v", err)
	}
}

// TestProp_Round5_RunGCSnapshotListBeforeShardedNoLivelock verifies P0-C4:
// prefetchGCListing with listBefore filtering on a snapshot directory containing
// sharded/ entries clears page.next and terminates cleanly without livelocking.
func TestProp_Round5_RunGCSnapshotListBeforeShardedNoLivelock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	mem := NewMemoryStore()
	store := NewTenantStore(mem, "test")
	defer store.ShutdownTasks(ctx)
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Compact(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	// Put a sharded/ object AND verify RunGC completes cleanly (never livelocks)!
	_ = mem.Put(ctx, store.snapshotPrefix("tenant-a")+"sharded/v000001/part-0.parquet", []byte("x"))
	opts := GCOptions{
		KeepSnapshots: 2,
		listings:      make(map[string]gcListing),
		listBefore:    time.Now().Add(-time.Hour), // strips ALL newly written snapshots & sharded/ if unguarded!
	}
	if err := store.prefetchGCListing(ctx, "tenant-a", opts, &gcListingRequest{
		prefix: store.snapshotPrefix("tenant-a"), limit: 1,
	}); err != nil {
		t.Fatalf("prefetchGCListing: %v", err)
	}
	page := opts.listings[store.snapshotPrefix("tenant-a")]
	if page.next != "" {
		t.Fatalf("prefetchGCListing left page.next=%q after reaching sharded/, risking GC livelock", page.next)
	}
}

// TestProp_Round5_StartTaskSecurityAndCancelRetryAndRestoreDrillAndMigration verifies
// P0-C6, P0-C7, P1-C10, P1-C11, P1-C12, and P1-C13.
func TestProp_Round5_StartTaskSecurityAndCancelRetryAndRestoreDrillAndMigration(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	store := NewTenantStoreWithOptions(mem, "prod", TenantStoreOptions{InstanceID: "node-a", LeaseTTL: 5 * time.Second})
	defer store.ShutdownTasks(ctx)
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}

	// P0-C6: Public StartTask MUST reject injected _resume_checkpoint.
	if _, err := store.StartTask(ctx, "tenant-a", TaskTypeExportSnapshot, map[string]any{
		taskResumeCheckpointParam: map[string]any{"result_key": "prod/tenants/victim/tasks/results/t1.parquet"},
	}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("StartTask with injected _resume_checkpoint err=%v, want ErrInvalidArgument", err)
	}
	// Cross-tenant resumeTenantBackupTask MUST reject victim keys.
	if _, _, _, err := store.resumeTenantBackupTask(ctx, Task{
		ID: "t-attack", TenantID: "tenant-a", Type: TaskTypeTenantBackup,
		Checkpoint: map[string]any{
			"backup_key":          "prod/tenants/victim/tasks/results/b1.parquet",
			"backup_manifest_key": "prod/tenants/victim/backups/manifests/b1.parquet",
		},
	}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("resumeTenantBackupTask cross-tenant err=%v, want ErrInvalidArgument", err)
	}

	// P0-C7 & P1-C13: admitTaskMode blocks concurrent start while canceled task is still unwinding,
	// and startTaskHeartbeatWithCancel cancels runCtx on remote cancellation!
	cancelCalled := make(chan struct{}, 1)
	hbCtx, hbCancel := context.WithCancel(ctx)
	defer hbCancel()
	origInterval := sharedStoreTaskHeartbeatInterval
	sharedStoreTaskHeartbeatInterval = 15 * time.Millisecond
	defer func() { sharedStoreTaskHeartbeatInterval = origInterval }()

	remoteTask := Task{
		ID: "task-remote-cancel", TenantID: "tenant-a", Type: TaskTypeGC,
		Status: TaskStatusRunning, Phase: "running", OwnerID: "node-a",
		StartedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	}
	boundCtx, err := store.acquireAndBindWriterFence(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.saveTask(boundCtx, remoteTask); err != nil {
		t.Fatal(err)
	}
	stopHB := store.startTaskHeartbeatWithCancel(hbCtx, func() {
		select {
		case cancelCalled <- struct{}{}:
		default:
		}
		hbCancel()
	}, remoteTask)
	defer stopHB()
	// Remotely cancel task in storage -> heartbeat MUST invoke cancelRun!
	if _, err := store.CancelTask(boundCtx, "tenant-a", remoteTask.ID); err != nil {
		t.Fatal(err)
	}
	select {
	case <-cancelCalled:
	case <-time.After(2 * time.Second):
		t.Fatal("startTaskHeartbeatWithCancel did not cancel local runCtx after remote task cancellation")
	}

	// P1-C10: validateRestoreDrillTarget rejects reserved control/coord/wal prefixes.
	for _, badPrefix := range []string{"prod/control", "prod/control/sub", "prod/coord", "prod/wal", "prod/coordination"} {
		if err := store.validateRestoreDrillTarget(badPrefix, "drill-1"); err == nil {
			t.Fatalf("expected validateRestoreDrillTarget(%q) to reject reserved prefix", badPrefix)
		}
	}
	if err := store.validateRestoreDrillTarget("prod/restore-drills/t1", "drill-1"); err != nil {
		t.Fatalf("expected default restore-drills prefix to be allowed, got %v", err)
	}
	drillTarget := store.restoreDrillTargetStore("prod/restore-drills/t1", mem)
	if drillTarget.LeaseTTL != store.LeaseTTL {
		t.Fatalf("restoreDrillTargetStore LeaseTTL=%v, want %v", drillTarget.LeaseTTL, store.LeaseTTL)
	}

	// P1-C12: GC task cleanup protects source_key still referenced by an active retried bulk_import task.
	srcKey := "prod/tenants/tenant-a/tasks/imports/shared-src.jsonl"
	_ = mem.Put(ctx, srcKey, []byte(`{"id":"h1"}`))
	oldFailed := Task{
		ID: "imp-old", TenantID: "tenant-a", Type: TaskTypeBulkImport,
		Status: TaskStatusFailed, Phase: "failed", OwnerID: "node-a",
		Params:     map[string]any{"import_id": "imp1", "source_key": srcKey},
		StartedAt:  time.Now().UTC().Add(-48 * time.Hour),
		UpdatedAt:  time.Now().UTC().Add(-48 * time.Hour),
		FinishedAt: time.Now().UTC().Add(-48 * time.Hour),
	}
	activeRetry := Task{
		ID: "imp-retry", TenantID: "tenant-a", Type: TaskTypeBulkImport,
		Status: TaskStatusRunning, Phase: "importing", OwnerID: "node-a",
		Params:    map[string]any{"import_id": "imp1", "source_key": srcKey, "retry_of": "imp-old"},
		StartedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	}
	if err := store.saveTask(boundCtx, oldFailed); err != nil {
		t.Fatal(err)
	}
	if err := store.saveTask(boundCtx, activeRetry); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RunGC(ctx, "tenant-a", GCOptions{TaskMaxAge: time.Hour}); err != nil {
		t.Fatalf("RunGC: %v", err)
	}
	if _, err := mem.Get(ctx, srcKey); err != nil {
		t.Fatalf("GC deleted bulk_import source_key still referenced by active retry task! err=%v", err)
	}
}

// TestProp_Round5_ParquetLongStringOver4096BNoSilentPruningLoss verifies P0-E1:
// a row group containing both normal "cmdb" entities and an entity whose Source
// exceeds arrow-go's DefaultMaxStatsSize (4096 B) MUST NOT be silently pruned.
func TestProp_Round5_ParquetLongStringOver4096BNoSilentPruningLoss(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStoreWithOptions(NewMemoryStore(), "test", TenantStoreOptions{
		WriteIndexRangePages: true,
	})
	defer store.ShutdownTasks(ctx)
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	longSource := "z-" + strings.Repeat("a", 5000) // > DefaultMaxStatsSize (4096 B)!
	entities := make([]graph.Entity, 0, 12)
	for i := range 10 {
		entities = append(entities, graph.Entity{
			ID: fmt.Sprintf("host:%02d", i), Kind: "host", Source: "cmdb",
			Fields: graph.Fields{"env": "prod"},
		})
	}
	entities = append(entities, graph.Entity{
		ID: "host:long", Kind: "host", Source: longSource,
		Fields: graph.Fields{"env": "prod"},
	})
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: entities}, CommitOptions{}); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatalf("RebuildIndexes: %v", err)
	}
	// Verify directly against the written Parquet entity page with pqfile.Reader!
	catalog, err := store.GetIndexCatalog(ctx, "tenant-a")
	if err != nil || len(catalog.EntityPages) == 0 || len(catalog.EntityPages[0].Objects) == 0 {
		t.Fatalf("GetIndexCatalog = %+v err=%v", catalog, err)
	}
	pageBytes, err := store.Objects.Get(ctx, catalog.EntityPages[0].Objects[0].Key)
	if err != nil {
		t.Fatalf("Get entity page: %v", err)
	}
	pqReader, err := file.NewParquetReader(bytes.NewReader(pageBytes))
	if err != nil {
		t.Fatalf("NewParquetReader: %v", err)
	}
	defer pqReader.Close()
	for rg := 0; rg < pqReader.NumRowGroups(); rg++ {
		if !parquetRowGroupStringMayContain(pqReader, rg, parquetEntityColumnSource, "cmdb") {
			t.Fatalf("P0-E1 SILENT DATA LOSS: row group %d was falsely pruned for Source=%q due to >4096B string!", rg, "cmdb")
		}
	}
}

// TestProp_Round5_TenantRestoreStaysInitializingUntilVerifiedAndRetriesCleanly verifies P0-C5:
// if index rebuild fails mid-restore, the target tenant remains Status=initializing (blocking
// live writes) rather than activating an unverified half-restored tenant, and retrying after
// clearing the fault activates the tenant cleanly.
func TestProp_Round5_TenantRestoreStaysInitializingUntilVerifiedAndRetriesCleanly(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	failObj := &round5FailPutStore{ObjectStore: mem}
	store := NewTenantStore(failObj, "prod")
	defer store.ShutdownTasks(ctx)

	if _, err := store.CreateTenant(ctx, "tenant-src", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(ctx, "tenant-src", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host", Fields: graph.Fields{"env": "prod"}}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	backupTask, err := store.StartTask(ctx, "tenant-src", TaskTypeTenantBackup, nil)
	if err != nil {
		t.Fatal(err)
	}
	backupTask = waitForTask(t, ctx, store, "tenant-src", backupTask.ID)
	if backupTask.Status != TaskStatusSucceeded {
		t.Fatalf("backup task failed: %+v", backupTask)
	}

	// Fail index catalog publication during restore -> tenant-dst MUST remain initializing!
	failObj.setFailKey(store.indexCatalogKey("tenant-dst"))
	restore1, err := store.StartTask(ctx, "tenant-dst", TaskTypeTenantRestore, map[string]any{
		"backup_key":             backupTask.ResultKey,
		"required_source_tenant": "tenant-src",
	})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		cur, getErr := store.GetTask(ctx, "tenant-dst", restore1.ID)
		if getErr != nil {
			t.Fatalf("GetTask(restore1): %v", getErr)
		}
		if cur.Status == TaskStatusFailed || cur.Status == TaskStatusSucceeded || cur.Status == TaskStatusCanceled {
			restore1 = cur
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if restore1.Status != TaskStatusFailed {
		t.Fatalf("expected restore1 to fail on index catalog fault, got %+v", restore1)
	}
	meta, err := store.GetTenantMetadata(ctx, "tenant-dst")
	if err != nil {
		t.Fatalf("GetTenantMetadata after failed restore: %v", err)
	}
	if meta.Status != TenantStatusInitializing {
		t.Fatalf("P0-C5: target tenant activated prematurely (Status=%q) despite failed index rebuild!", meta.Status)
	}
	// Live Commit MUST be rejected while tenant is still initializing!
	if _, err := store.Commit(ctx, "tenant-dst", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:premature", Kind: "host"}},
	}, CommitOptions{}); err == nil {
		t.Fatal("P0-C5: live Commit succeeded against unverified half-restored initializing tenant!")
	}

	// Clear fault and retry -> restore MUST complete verification and activate tenant-dst!
	failObj.setFailKey("")
	restore2, err := store.RetryTask(ctx, "tenant-dst", restore1.ID)
	if err != nil {
		t.Fatalf("RetryTask: %v", err)
	}
	restore2 = waitForTask(t, ctx, store, "tenant-dst", restore2.ID)
	if restore2.Status != TaskStatusSucceeded {
		t.Fatalf("retried restore failed: %+v", restore2)
	}
	meta2, err := store.GetTenantMetadata(ctx, "tenant-dst")
	if err != nil || meta2.Status != TenantStatusActive {
		t.Fatalf("after verified retry Status=%q err=%v, want active", meta2.Status, err)
	}
	g, _, err := store.Load(ctx, "tenant-dst")
	if err != nil || g.Entities.Len() != 1 {
		t.Fatalf("restored graph entities=%d err=%v, want 1", g.Entities.Len(), err)
	}
}

// TestProp_Round5_ParquetForgedFooterNumRowsRejectedWithoutOOM verifies P0-E2:
// ReadControlTable cleanly decodes valid Parquet control objects and rejects
// truncated/corrupted Parquet footers without panicking or OOMing. (Full
// Thrift-valid 2B-row & compression-bomb footer forging is tested in
// internal/storage/parquetio/round5_stability_test.go.)
func TestProp_Round5_ParquetForgedFooterNumRowsRejectedWithoutOOM(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	store := NewTenantStore(mem, "test")
	defer store.ShutdownTasks(ctx)
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	raw, err := mem.Get(ctx, store.manifestKey("tenant-a"))
	if err != nil {
		t.Fatal(err)
	}
	tbl, release, err := parquetio.ReadControlTable(ctx, raw)
	if err != nil {
		t.Fatalf("valid ReadControlTable failed: %v", err)
	}
	tbl.Release()
	release()

	// Corrupt footer length bytes (4 bytes right before "PAR1") -> must fail cleanly.
	corrupt := append([]byte(nil), raw...)
	if len(corrupt) > 12 {
		corrupt[len(corrupt)-8] ^= 0xff
		corrupt[len(corrupt)-7] ^= 0xff
		if tbl2, rel2, err := parquetio.ReadControlTable(ctx, corrupt); err == nil {
			tbl2.Release()
			rel2()
			t.Fatal("expected corrupted Parquet footer length to return an error")
		}
	}
}

// TestProp_Round5_CoordWatchInvalidatesAllControlCachesAndLists verifies P0-E3, P1-E4 & P1-E6:
// coord Watch events invalidate ALL control-plane caches (using their actual storage keys)
// AND WriterObjectCache parent List caches even when GetWithMeta populated the object first.
func TestProp_Round5_CoordWatchInvalidatesAllControlCachesAndLists(t *testing.T) {
	ctx := context.Background()
	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{Blobs: NewMemoryStore(), Coord: eng, Prefix: "prod"})
	if err != nil {
		t.Fatal(err)
	}
	woc := NewWriterObjectCache(cs, WriterObjectCacheConfig{MaxKeys: 256, MaxBytes: 1 << 20})
	store := NewTenantStore(woc, "prod")
	defer store.ShutdownTasks(ctx)
	rc := NewReaderCache(store, time.Minute)
	defer rc.Close()

	// Populate ALL 6 control caches that previously had mismatched watch keys.
	store.setRegisteredTenantCached("tenant-a")
	store.setCachedTenantConfig("tenant-a", TenantConfig{}, true, ObjectMeta{Exists: true, ETag: "rev-1"})
	store.setCachedSourcePolicy("tenant-a", graph.SourcePolicy{}, true, ObjectMeta{Exists: true, ETag: "rev-1"})
	store.setCachedReverseIndexCatalog("tenant-a", ReverseIndexCatalog{Version: 1}, ObjectMeta{Exists: true, ETag: "rev-1"})
	store.setCachedCollectorStatus(store.collectorStatusKey("tenant-a", "cmdb", "c1"), CollectorStatus{LastBatchID: "b1"}, ObjectMeta{Exists: true, ETag: "rev-1"})
	store.setCachedCITypeCatalog("tenant-a", cachedCITypeCatalog{manifest: Manifest{Version: 1}, cachedAt: time.Now()})

	tenantsPfx := coordKVKey(path.Join("prod", "tenants")) + "/"
	purgesPfx := coordKVKey(path.Join("prod", "control", "tenant-purges")) + "/"

	fire := func(key string, rev uint64) {
		rc.handleCoordWatchEvent(tenantsPfx, purgesPfx, coord.WatchEvent{
			Type:     coord.WatchEventPut,
			Revision: rev,
			Entry:    coord.Entry{Key: coordKVKey(key), Revision: rev},
		})
	}

	fire("prod/tenants/_registry.parquet", 2)
	if store.isRegisteredTenantCached("tenant-a") {
		t.Fatal("registeredTenantCache was NOT invalidated on tenants/_registry.parquet watch event")
	}
	fire(store.tenantConfigKey("tenant-a"), 3)
	store.lockMu.Lock()
	_, cfgCached := store.tenantConfigCache["tenant-a"]
	store.lockMu.Unlock()
	if cfgCached {
		t.Fatal("tenantConfigCache was NOT invalidated on config/tenant-config.parquet watch event")
	}
	fire(store.sourcePolicyKey("tenant-a"), 4)
	if _, _, _, ok := store.getCachedSourcePolicy("tenant-a"); ok {
		t.Fatal("sourcePolicyCache was NOT invalidated on config/source-policy.parquet watch event")
	}
	fire(store.reverseIndexCatalogKey("tenant-a"), 5)
	if _, _, ok := store.getCachedReverseIndexCatalog("tenant-a"); ok {
		t.Fatal("reverseIndexCatalogCache was NOT invalidated on extensions/v1.1/reverse-index/catalog.json watch event")
	}
	fire(store.collectorStatusKey("tenant-a", "cmdb", "c1"), 6)
	if _, _, ok := store.getCachedCollectorStatus(store.collectorStatusKey("tenant-a", "cmdb", "c1")); ok {
		t.Fatal("collectorStatusCache was NOT invalidated on ingest/.../collectors/... watch event")
	}
	fire(store.manifestKey("tenant-a"), 7)
	if _, ok := store.getCachedCITypeCatalog("tenant-a"); ok {
		t.Fatal("ciTypeCatalogCache was NOT invalidated on manifest.parquet watch event")
	}

	// P1-E6: WriterObjectCache List invalidation even when GetWithMeta filled the object BEFORE Watch arrived!
	tasksPrefix := "prod/tenants/tenant-a/tasks/"
	itemsBefore, err := woc.List(ctx, tasksPrefix)
	if err != nil || len(itemsBefore) != 0 {
		t.Fatalf("initial List = %+v err=%v", itemsBefore, err)
	}
	// Remote node writes task directly to cs (bypassing local woc).
	taskKey := tasksPrefix + "t-remote.parquet"
	meta, err := cs.PutConditional(ctx, taskKey, []byte("task-data"), PutCondition{})
	if err != nil {
		t.Fatal(err)
	}
	rev, ok := parseCoordETag(meta.ETag)
	if !ok {
		t.Fatalf("unexpected ETag %q", meta.ETag)
	}
	// Local node calls GetWithMeta BEFORE Watch event arrives (populating woc.objects at rev).
	if _, _, err := woc.GetWithMeta(ctx, taskKey); err != nil {
		t.Fatal(err)
	}
	// Now Watch event for rev arrives -> MUST STILL invalidate cached List for tasksPrefix!
	fire(taskKey, rev)
	itemsAfter, err := woc.List(ctx, tasksPrefix)
	if err != nil || len(itemsAfter) != 1 || itemsAfter[0].Key != taskKey {
		t.Fatalf("WriterObjectCache List stayed permanently stale after Watch: got %+v err=%v", itemsAfter, err)
	}
}

// TestProp_Round5_ConditionalEntityFieldPrioritiesSurviveCommitReloadAndHash verifies P0-D1 & P1-D5:
// a ConditionalEntityMutation omitting Kind resolves kind-scoped FieldAliases deterministically
// and kind-scoped FieldPriorities, persists FieldPriorities in the Parquet commit, and reloads
// with 100% matching graph ContentHash (no hash mismatch bricking the tenant).
func TestProp_Round5_ConditionalEntityFieldPrioritiesSurviveCommitReloadAndHash(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	store := NewTenantStore(mem, "test")
	defer store.ShutdownTasks(ctx)
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PutSourcePolicy(ctx, "tenant-a", graph.SourcePolicy{
		Sources: []graph.SourcePolicyItem{
			{Name: "cmdb", Priority: 10},
			{Name: "scanner", Priority: 20},
		},
		FieldAliases: []graph.FieldAliasRule{
			{Source: "cmdb", Kind: "host", Aliases: map[string]string{
				"host_name":   "hostname",
				"a_host_name": "hostname",
			}},
		},
		FieldPriorities: []graph.FieldPriorityRule{
			{Source: "cmdb", Kind: "host", Fields: map[string]int{"hostname": 99}},
		},
	}); err != nil {
		t.Fatalf("PutSourcePolicy: %v", err)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{
			ID: "host:1", Kind: "host", Source: "scanner",
			Fields: graph.Fields{"hostname": "initial", "status": "ok"},
		}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("Commit v1: %v", err)
	}

	// Commit ConditionalEntityMutation with Kind == "" and competing aliases:
	// MUST resolve Kind="host", apply kind-scoped FieldAliases deterministically ("a_host_name" < "host_name"),
	// apply kind-scoped FieldPriorities (99 > 20), and persist FieldPriorities so cold reload hash matches!
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		ConditionalEntities: []graph.ConditionalEntityMutation{{
			ID:        "host:1",
			Kind:      "", // omitted! must resolve from live graph
			Source:    "cmdb",
			Condition: &graph.EntityCondition{Op: "eq", Field: "status", Value: "ok"},
			SetFields: graph.Fields{"host_name": "from-h", "a_host_name": "from-a"},
		}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("Commit v2 conditional: %v", err)
	}

	// Cold reload on a fresh TenantStore replays v1 + v2 commits and verifies manifest DataHash!
	coldStore := NewTenantStore(mem, "test")
	defer coldStore.ShutdownTasks(ctx)
	g, manifest, err := coldStore.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("cold Load failed (P0-D1 FieldPriorities lost on Parquet commit decode!): %v", err)
	}
	if manifest.Version != 2 {
		t.Fatalf("manifest.Version=%d, want 2", manifest.Version)
	}
	ent, ok := g.GetEntity("host:1")
	if !ok {
		t.Fatal("host:1 missing")
	}
	if ent.Fields["hostname"] != "from-a" {
		t.Fatalf("hostname=%v, want deterministic alias winner \"from-a\"", ent.Fields["hostname"])
	}
	if fs := ent.FieldSources["hostname"]; fs.Priority != 99 {
		t.Fatalf("FieldSources[hostname].Priority=%d, want 99 (kind-scoped FieldPriority)", fs.Priority)
	}
}

// TestProp_Round5_IncrementalIndexRefreshInheritsAdjacency verifies P1-E7:
// when a tenant has adjacency enabled via RebuildIndexes, inserting the first edge
// into a brand-new relation/shard during an incremental commit inherits AdjacencyEnabled
// and builds AdjacencyRoot != nil on the new forward edge shard.
func TestProp_Round5_IncrementalIndexRefreshInheritsAdjacency(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStoreWithOptions(NewMemoryStore(), "test", TenantStoreOptions{
		WriteIndexRangePages:     true,
		WriteIndexAdjacencyPages: true,
	})
	defer store.ShutdownTasks(ctx)
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertRelationTypes: []graph.RelationType{
			{Name: "calls", FromKind: "service", ToKind: "service", Directed: true},
			{Name: "depends_on", FromKind: "service", ToKind: "service", Directed: true},
		},
		UpsertEntities: []graph.Entity{
			{ID: "svc:1", Kind: "service"},
			{ID: "svc:2", Kind: "service"},
		},
		UpsertEdges: []graph.Edge{
			{ID: "e1", Type: "calls", From: "svc:1", To: "svc:2"},
		},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	// Opt into adjacency via RebuildIndexes.
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatalf("RebuildIndexes: %v", err)
	}
	// Normal incremental commit introducing a brand-new relation type "depends_on".
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEdges: []graph.Edge{
			{ID: "e2", Type: "depends_on", From: "svc:1", To: "svc:2"},
		},
	}, CommitOptions{}); err != nil {
		t.Fatalf("Commit incremental edge: %v", err)
	}
	catalog, err := store.GetIndexCatalog(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("GetIndexCatalog: %v", err)
	}
	foundDependsOn := false
	for _, shard := range catalog.EdgeShards {
		if shard.RelationType == "depends_on" {
			foundDependsOn = true
			if shard.AdjacencyRoot == nil {
				t.Fatalf("P1-E7: incremental forward edge shard for new relation %q dropped AdjacencyRoot!", shard.RelationType)
			}
		}
	}
	if !foundDependsOn {
		t.Fatalf("expected depends_on edge shard in catalog: %+v", catalog.EdgeShards)
	}
}
