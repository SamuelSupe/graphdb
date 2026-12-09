package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

// TestProp_S3TruncatedBodyAndNoSuchBucketAndDisableCASDelete verifies P0-C1:
//  1. readS3Body rejects truncated HTTP streams (n < Content-Length) with ErrObjectStoreUnavailable.
//  2. HTTP 404 NoSuchBucket translates to ErrObjectStoreUnavailable (NOT ErrNotFound).
//  3. S3Store.DeleteConditional with DisableConditionalWrites=true and IfMatch returns ErrConditionalDeleteUnsupported.
func TestProp_S3TruncatedBodyAndNoSuchBucketAndDisableCASDelete(t *testing.T) {
	ctx := context.Background()

	// 1. Mid-stream truncated body (claims 1024 bytes, only sends 100 bytes then EOF).
	if _, err := readS3Body(ctx, bytes.NewReader(make([]byte, 100)), 1024, "tenants/t1/manifest.parquet"); !errors.Is(err, ErrObjectStoreUnavailable) {
		t.Fatalf("truncated readS3Body err = %v, want ErrObjectStoreUnavailable", err)
	}

	// 2. Fake S3 server returning 404 NoSuchBucket XML.
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchBucket</Code><Message>The specified bucket does not exist</Message></Error>`))
	}))
	defer ts.Close()

	s3s, err := NewS3Store(ctx, S3Config{
		Bucket: "missing-bucket", Endpoint: ts.URL, Region: "us-east-1",
		AccessKeyID: "k", SecretAccessKey: "s", PathStyle: true,
	})
	if err != nil {
		t.Fatalf("NewS3Store: %v", err)
	}
	if _, err := s3s.Get(ctx, "k"); !errors.Is(err, ErrObjectStoreUnavailable) || errors.Is(err, ErrNotFound) {
		t.Fatalf("NoSuchBucket Get err = %v, want ErrObjectStoreUnavailable (not ErrNotFound)", err)
	}

	// 3. DisableConditionalWrites=true + IfMatch MUST return ErrConditionalDeleteUnsupported.
	s3NoCAS, err := NewS3Store(ctx, S3Config{
		Bucket: "b", Endpoint: ts.URL, Region: "us-east-1",
		AccessKeyID: "k", SecretAccessKey: "s", PathStyle: true, DisableConditionalWrites: true,
	})
	if err != nil {
		t.Fatalf("NewS3Store no-CAS: %v", err)
	}
	if err := s3NoCAS.DeleteConditional(ctx, "p/k", PutCondition{IfMatch: "etag-1"}); !errors.Is(err, ErrConditionalDeleteUnsupported) {
		t.Fatalf("DisableConditionalWrites DeleteConditional err = %v, want ErrConditionalDeleteUnsupported", err)
	}
}

type failingGetStore struct {
	ObjectStore
	failGet atomic.Bool
}

func (f *failingGetStore) Get(ctx context.Context, key string) ([]byte, error) {
	if f.failGet.Load() {
		return nil, fmt.Errorf("%w: injected S3 503", ErrObjectStoreUnavailable)
	}
	return f.ObjectStore.Get(ctx, key)
}

// TestProp_CoordOwnerGuardInstanceIsolationAndTransientErrorSafety verifies P0-C2:
//  1. Old Raft leader calling Stop() or Release() after a new Raft leader (same ClusterID,
//     different InstanceID) takes ownership NEVER retires the new leader's active S3 owner marker.
//  2. Transient S3 Get error during renewOnce() or Release() NEVER clobbers another active cluster's marker.
func TestProp_CoordOwnerGuardInstanceIsolationAndTransientErrorSafety(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	flaky := &failingGetStore{ObjectStore: mem}

	g1, err := ClaimCoordOwner(ctx, CoordOwnerConfig{
		Blobs: flaky, Prefix: "p", ClusterID: "raft-p", InstanceID: "node-1", Mode: "raft", TTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("node-1 claim: %v", err)
	}
	// Raft failover: node-2 wins election and claims same ClusterID with InstanceID="node-2".
	g2, err := ClaimCoordOwner(ctx, CoordOwnerConfig{
		Blobs: flaky, Prefix: "p", ClusterID: "raft-p", InstanceID: "node-2", Mode: "raft", TTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("node-2 claim: %v", err)
	}
	// Old leader node-1 stops & releases -> MUST NOT retire node-2's active marker!
	if err := g1.Release(ctx); err != nil {
		t.Fatalf("node-1 Release: %v", err)
	}
	m, active, err := ActiveCoordOwner(ctx, mem, "p")
	if err != nil || !active || m.InstanceID != "node-2" || m.Retired {
		t.Fatalf("old Raft leader retired new leader's S3 owner marker! active=%v marker=%+v err=%v", active, m, err)
	}

	// Simulate transient S3 Get failure while another cluster owns prefix -> renewOnce & Release MUST NOT clobber!
	flaky.failGet.Store(true)
	g2.renewOnce(ctx)
	if err := g2.Release(ctx); err == nil {
		t.Fatalf("expected Release to return error on transient S3 Get failure rather than blindly overwriting")
	}
	flaky.failGet.Store(false)
	m2, active2, err := ActiveCoordOwner(ctx, mem, "p")
	if err != nil || !active2 || m2.Retired {
		t.Fatalf("marker corrupted during transient Get failure: active=%v marker=%+v err=%v", active2, m2, err)
	}
	if err := g2.Release(ctx); err != nil {
		t.Fatalf("clean node-2 Release: %v", err)
	}
}

// TestProp_CoordinatedStoreAtomicDeleteRevRootFencingAndPurgeRecreate verifies P0-C3:
//  1. DeleteConditional uses atomic DeleteIfWithRev (never poisons with UnixNano ~1.79e18).
//  2. Root control-plane keys (control/tenant-purges/*, control/tenant-generations/*) enforce RequireFence.
//  3. PurgeTenant -> CreateTenant in 3.0 CoordinatedObjectStore mode succeeds with zero residual control-archives bricking.
//  4. WriterObjectCache.OpenReader preserves ObjectETag() on cache hit.
func TestProp_CoordinatedStoreAtomicDeleteRevRootFencingAndPurgeRecreate(t *testing.T) {
	ctx := context.Background()
	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatalf("engine.Open: %v", err)
	}
	defer eng.Close()
	blobs := NewMemoryStore()
	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{Blobs: blobs, Coord: eng, Prefix: "p", SyncArchive: true})
	if err != nil {
		t.Fatalf("NewCoordinatedObjectStore: %v", err)
	}
	defer cs.CloseArchive(ctx)

	// 1. Atomic DeleteIfWithRev: delete rev MUST be small coordinator revision (<< 1e12), never UnixNano (~1.79e18)!
	ctrlKey := "p/tenants/t1/config/test.json"
	meta, err := cs.PutConditional(ctx, ctrlKey, []byte(`{"a":1}`), PutCondition{IfNoneMatch: true})
	if err != nil {
		t.Fatalf("PutConditional: %v", err)
	}
	if err := cs.DeleteConditional(ctx, ctrlKey, PutCondition{IfMatch: meta.ETag}); err != nil {
		t.Fatalf("DeleteConditional: %v", err)
	}
	archItems, _ := blobs.List(ctx, "p/tenants/t1/control-archives/")
	for _, item := range archItems {
		if _, rev, _, ok := parseControlArchiveEntry(item.Key[len("p/tenants/t1/control-archives/"):]); ok && rev > 1_000_000 {
			t.Fatalf("DeleteConditional archived poisoned UnixNano-like revision %d in %q!", rev, item.Key)
		}
	}

	// 2. Root control-plane fencing: stale writer fence on control/tenant-generations/t1.json MUST be rejected!
	ns := coord.TenantLeaseNamespace("p", "t1")
	l1, err := eng.AcquireLease(ctx, ns, "w1", time.Minute)
	if err != nil {
		t.Fatalf("AcquireLease w1: %v", err)
	}
	if err := eng.ReleaseLease(ctx, ns, l1.OwnerID, l1.FenceToken, l1.FenceEpoch); err != nil {
		t.Fatalf("ReleaseLease w1: %v", err)
	}
	if _, err := eng.AcquireLease(ctx, ns, "w2", time.Minute); err != nil {
		t.Fatalf("AcquireLease w2: %v", err)
	}
	staleCtx := coord.WithFenceCheck(ctx, coord.FenceCheck{
		Namespace: ns, OwnerID: l1.OwnerID, FenceToken: l1.FenceToken, FenceEpoch: l1.FenceEpoch,
	})
	if _, err := cs.PutConditional(staleCtx, "p/control/tenant-generations/t1.json", []byte(`{"gen":2}`), PutCondition{}); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("stale writer bypassed fencing on root control/tenant-generations key! err=%v want ErrLeaseHeld", err)
	}

	// 3. PurgeTenant -> CreateTenant in 3.0 CoordinatedObjectStore mode MUST NOT brick on residual control-archives!
	ts := NewTenantStore(cs, "p")
	ts.InstanceID = "writer-purge"
	if _, err := ts.Commit(ctx, "t-cycle", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("initial Commit: %v", err)
	}
	if _, err := ts.PurgeTenant(ctx, "t-cycle", true); err != nil {
		t.Fatalf("PurgeTenant: %v", err)
	}
	// Recreate the purged tenant immediately!
	if _, err := ts.CreateTenant(ctx, "t-cycle", TenantCreateOptions{}); err != nil {
		t.Fatalf("CreateTenant after PurgeTenant bricked on residual control-archives: %v", err)
	}

	// 4. WriterObjectCache.OpenReader MUST preserve ObjectETag() on cache hit!
	wc := NewWriterObjectCache(cs, WriterObjectCacheConfig{MaxKeys: 64, MaxBytes: 1 << 20})
	rcKey := "p/tenants/t-cycle/ingest/batches/r1.json"
	writtenMeta, err := wc.PutConditional(ctx, rcKey, []byte(`{"ok":true}`), PutCondition{IfNoneMatch: true})
	if err != nil {
		t.Fatalf("wc.PutConditional: %v", err)
	}
	rdr, err := wc.OpenReader(ctx, rcKey)
	if err != nil {
		t.Fatalf("wc.OpenReader: %v", err)
	}
	defer rdr.Close()
	etagProvider, ok := rdr.(interface{ ObjectETag() string })
	if !ok {
		t.Fatalf("OpenReader %T does not expose ObjectETag()", rdr)
	}
	if gotETag := etagProvider.ObjectETag(); gotETag != writtenMeta.ETag || gotETag == "" {
		t.Fatalf("WriterObjectCache.OpenReader dropped ETag: got %q want %q", gotETag, writtenMeta.ETag)
	}
}

// TestProp_CoordArchiverSteadyStateBoundFlushAfterCloseAndRootDR verifies P0-C4:
//  1. Steady-state archival keeps latestRev strictly bounded even under continuous ingest.
//  2. Flush() after timed-out Close() returns immediately without deadlock.
//  3. Root control/* keys survive DR RebuildCoordFromS3, and RebuildCoordFromS3 never rolls back
//     a newer base-snapshot manifest with an older lagging S3 archive.
func TestProp_CoordArchiverSteadyStateBoundFlushAfterCloseAndRootDR(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	arch := newControlArchiver(controlArchiverConfig{
		Blobs: mem, Prefix: "p", Workers: 2, MaxQueue: 32,
		InitialRetry: 5 * time.Millisecond, MaxRetry: 20 * time.Millisecond,
	})
	for i := range 200 {
		key := fmt.Sprintf("p/tenants/t1/ingest/batches/b-%04d.json", i)
		_ = arch.Enqueue(ctx, key, []byte("x"), uint64(i+1), false)
	}
	if err := arch.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	arch.mu.Lock()
	revLen := len(arch.latestRev)
	arch.mu.Unlock()
	if revLen > 0 {
		t.Fatalf("latestRev leaked %d entries after completion (want 0)", revLen)
	}
	_ = arch.Close(ctx)

	// Flush after timed-out Close on blocked S3 MUST NOT deadlock!
	blockCh := make(chan struct{})
	blk := &blockingPutStore{ObjectStore: NewMemoryStore(), blockCh: blockCh}
	arch2 := newControlArchiver(controlArchiverConfig{
		Blobs: blk, Prefix: "p", Workers: 1, MaxQueue: 8,
		InitialRetry: 5 * time.Millisecond, MaxRetry: 20 * time.Millisecond,
	})
	_ = arch2.Enqueue(ctx, "p/control/tenant-generations/t1.json", []byte(`{"gen":7}`), 1, false)
	shortCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	_ = arch2.Close(shortCtx)
	cancel()
	close(blockCh)
	// Post-Close Flush with context.Background() MUST return immediately (not deadlock!).
	done := make(chan error, 1)
	go func() { done <- arch2.Flush(context.Background()) }()
	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("Flush() deadlocked after timed-out Close()!")
	}

	// Root control archive + base snapshot newer-manifest preservation on RebuildCoordFromS3!
	eng, _ := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory, DisableBackgroundLoop: true})
	defer eng.Close()
	drBlobs := NewMemoryStore()
	cs, _ := NewCoordinatedObjectStore(CoordinatedStoreConfig{Blobs: drBlobs, Coord: eng, Prefix: "dr", SyncArchive: true})
	defer cs.CloseArchive(ctx)
	ts := NewTenantStore(cs, "dr")
	ts.InstanceID = "w-dr"
	if _, err := ts.Commit(ctx, "t1", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "h:1", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatalf("commit v1: %v", err)
	}
	if _, err := cs.PutConditional(ctx, "dr/control/tenant-generations/t1.json", []byte(`{"generation":42}`), PutCondition{}); err != nil {
		t.Fatalf("put root control key: %v", err)
	}
	// Now commit v2 with SyncArchive disabled on a second handle (simulating lagging async archiver),
	// while coordinator S3 snapshot HAS v2!
	csNoArch, _ := NewCoordinatedObjectStore(CoordinatedStoreConfig{Blobs: drBlobs, Coord: eng, Prefix: "dr"})
	ts2 := NewTenantStore(csNoArch, "dr")
	ts2.InstanceID = "w-dr"
	if _, err := ts2.Commit(ctx, "t1", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "h:2", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatalf("commit v2: %v", err)
	}
	_ = csNoArch.CloseArchive(ctx)
	// Delete v2 manifest archive if it landed so S3 manifests/ only has v1, while S3 coord snapshot has v2!
	mItems, _ := drBlobs.List(ctx, "dr/tenants/t1/manifests/")
	for _, mi := range mItems {
		if raw, err := drBlobs.Get(ctx, mi.Key); err == nil {
			if m, err := decodeParquetManifest(ctx, raw); err == nil && m.Version >= 2 {
				_ = drBlobs.Delete(ctx, mi.Key)
			}
		}
	}
	snapBytes, snapRev, err := eng.Snapshot(ctx)
	if err != nil {
		t.Fatalf("eng.Snapshot: %v", err)
	}
	_ = drBlobs.Put(ctx, coordengine.S3SnapshotPrefix("dr")+fmt.Sprintf("%020d-20260601T120000Z.snap.gz", snapRev), snapBytes)

	dir := t.TempDir()
	rep, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{Blobs: drBlobs, Prefix: "dr", DataDir: dir})
	if err != nil {
		t.Fatalf("RebuildCoordFromS3: %v", err)
	}
	if len(rep.Tenants) != 1 || rep.Tenants[0].Version < 2 {
		t.Fatalf("RebuildCoordFromS3 rolled back base-snapshot v2 manifest to older archive! report=%+v", rep)
	}
	rebuiltEng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageLocal, DataDir: dir, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatalf("open rebuilt: %v", err)
	}
	defer rebuiltEng.Close()
	gotRoot, err := rebuiltEng.Get(ctx, coordKVKey("dr/control/tenant-generations/t1.json"))
	if err != nil || string(gotRoot.Value) != `{"generation":42}` {
		t.Fatalf("root control archive lost on DR rebuild: got=%q err=%v", string(gotRoot.Value), err)
	}
}

type blockingPutStore struct {
	ObjectStore
	blockCh chan struct{}
}

func (b *blockingPutStore) Put(ctx context.Context, key string, data []byte) error {
	select {
	case <-b.blockCh:
		return b.ObjectStore.Put(ctx, key, data)
	case <-ctx.Done():
		return ctx.Err()
	}
}

type delayedSegPutStore struct {
	ObjectStore
	delay     time.Duration
	onSegPut  func()
	triggered atomic.Bool
}

func (d *delayedSegPutStore) UnwrapObjectStore() ObjectStore { return d.ObjectStore }

func (d *delayedSegPutStore) PutConditional(ctx context.Context, key string, data []byte, cond PutCondition) (ObjectMeta, error) {
	if d.delay > 0 && path.Ext(key) == ingestWALFileExtension && d.triggered.CompareAndSwap(false, true) {
		if d.onSegPut != nil {
			d.onSegPut()
		}
		time.Sleep(d.delay)
	}
	return d.ObjectStore.PutConditional(ctx, key, data, cond)
}

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

// TestProp_IngestWALPostPUTFencingCloseNoDeadlockAndIOErrorClass verifies P0-C5:
//  1. A slow segment PutConditional whose WAL lease expires/is taken over mid-PUT MUST NOT
//     acknowledge Durable=true (post-PUT fencing verification catches the takeover!).
//  2. Concurrent Append + Prune racing with Close() NEVER deadlocks under -race.
//  3. decodeIngestWALReader preserves transient non-EOF I/O errors instead of wrapping them as ErrIngestWALCorrupt.
func TestProp_IngestWALPostPUTFencingCloseNoDeadlockAndIOErrorClass(t *testing.T) {
	ctx := context.Background()

	// 1. Post-PUT fencing verification on slow segment upload after lease takeover!
	mem := NewMemoryStore()
	eng, _ := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory, DisableBackgroundLoop: true})
	defer eng.Close()
	cs, _ := NewCoordinatedObjectStore(CoordinatedStoreConfig{Blobs: mem, Coord: eng, Prefix: "p"})
	defer cs.CloseArchive(ctx)

	var takeoverErr error
	slow := &delayedSegPutStore{
		ObjectStore: cs,
		delay:       120 * time.Millisecond,
		onSegPut: func() {
			// Fence Writer 1's epoch and take over as Writer 2 while Writer 1's segment PUT is in flight!
			ns := coord.WALLeaseNamespace("p", "w-slow")
			if err := eng.EnsureMinEpoch(ctx, ns, 10); err != nil {
				takeoverErr = err
				return
			}
			if _, err := eng.AcquireLease(ctx, ns, "writer-2", time.Minute); err != nil {
				takeoverErr = err
			}
		},
	}
	slowCfg := DefaultIngestWALConfig("w-slow")
	slowCfg.Objects = slow
	slowCfg.Prefix = "p"
	slowCfg.OwnerID = "w-slow"
	slowCfg.LeaseTTL = 100 * time.Millisecond
	slowCfg.FsyncInterval = time.Millisecond
	w, err := openIngestWAL(slowCfg, nil, nil)
	if err != nil {
		t.Fatalf("openIngestWAL: %v", err)
	}
	defer w.Close()

	res, err := w.Append(ctx, IngestWALAccepted, []byte(`{"record_id":"r1"}`))
	if takeoverErr != nil {
		t.Fatalf("simulated writer-2 takeover failed: %v", takeoverErr)
	}
	if err == nil || res.Durable {
		t.Fatalf("POST-PUT ZOMBIE ACK VIOLATION: slow segment PUT after lease takeover returned Durable=%v err=%v!", res.Durable, err)
	}

	// 2. Concurrent Append + Prune racing with Close() across 20 trials -> ZERO deadlocks!
	for trial := range 20 {
		m := NewMemoryStore()
		rCfg := DefaultIngestWALConfig(fmt.Sprintf("s-%d", trial))
		rCfg.Objects = m
		rCfg.Prefix = "race"
		rCfg.OwnerID = fmt.Sprintf("s-%d", trial)
		rCfg.LeaseTTL = 5 * time.Second
		rCfg.FsyncInterval = time.Millisecond
		wal, err := openIngestWAL(rCfg, nil, nil)
		if err != nil {
			t.Fatalf("trial %d open: %v", trial, err)
		}
		var wg sync.WaitGroup
		for g := range 4 {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := range 10 {
					_, _ = wal.Append(context.Background(), IngestWALAccepted, []byte(fmt.Sprintf(`{"record_id":"r-%d-%d"}`, id, i)))
					_ = wal.Prune(context.Background(), uint64(i+1))
				}
			}(g)
		}
		time.Sleep(2 * time.Millisecond)
		_ = wal.Close()
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatalf("trial %d: deadlock between Append/Prune and Close()!", trial)
		}
	}

	// 3. unwrapWriterObjectCache prevents stale WriterObjectCache List() from hiding newly crashed orphan streams.
	baseMem := NewMemoryStore()
	cached := NewWriterObjectCache(baseMem, WriterObjectCacheConfig{MaxKeys: 128, MaxBytes: 1 << 20})
	// Prime cached List("p/wal/writers/") as empty!
	if _, err := cached.List(ctx, "p/wal/writers/"); err != nil {
		t.Fatalf("prime cache list: %v", err)
	}
	// Another writer joins directly on baseMem and creates a lease -> cached.List still returns empty,
	// while unwrapWriterObjectCache(cached).List MUST see the new writer immediately!
	_ = baseMem.Put(ctx, "p/wal/writers/orphan-99/lease.json", []byte(`{"stream_id":"orphan-99"}`))
	if staleItems, _ := cached.List(ctx, "p/wal/writers/"); len(staleItems) != 0 {
		t.Fatalf("expected stale cache to still be empty for test validity")
	}
	if liveItems, err := unwrapWriterObjectCache(cached).List(ctx, "p/wal/writers/"); err != nil || len(liveItems) != 1 {
		t.Fatalf("unwrapWriterObjectCache missed live orphan stream: items=%v err=%v", liveItems, err)
	}

	// 4. Transient I/O error MUST NOT be misclassified as ErrIngestWALCorrupt!
	transient := fmt.Errorf("%w: S3 503", ErrObjectStoreUnavailable)
	_, _, err = decodeIngestWALReader(errReader{err: transient}, "seg.wal", func(IngestWALRecord) error { return nil })
	if !errors.Is(err, ErrObjectStoreUnavailable) || errors.Is(err, ErrIngestWALCorrupt) {
		t.Fatalf("transient I/O error misclassified: got %v, want ErrObjectStoreUnavailable (not ErrIngestWALCorrupt)", err)
	}
	// Genuine EOF mid-header still returns ErrIngestWALCorrupt!
	_, _, err = decodeIngestWALReader(io.LimitReader(bytes.NewReader([]byte("GI")), 2), "seg.wal", func(IngestWALRecord) error { return nil })
	if !errors.Is(err, ErrIngestWALCorrupt) {
		t.Fatalf("truncated header err=%v, want ErrIngestWALCorrupt", err)
	}
}
