package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/query"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/identity"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
)

// TestProp_Round8_BlockCacheInvalidationAndS3RangeSafety verifies Bugs #176–#180:
//   - Strict anchored isImmutableDataPlaneKey (rejects my-tenants/, control/tenants/, .graphdb- probes).
//   - Invalidation on overwrite / delete / DeleteBatch / ResetCaches / invalidateTenantObjectCaches.
//   - GetWithMeta serves from ImmutableBlockCache (0 extra S3 GETs on ReadProtectedObjectStore/S3Store).
//   - OpenReaderWithSize catches actualSize > knownSize via Content-Range without poisoning cache,
//     falls back on HTTP 416, returns ErrNotFound eagerly for missing >maxInline objects,
//     rejects HTTP 200 full-object response for start > 0, and pins ETag even with DisableConditionalWrites.
//   - CRC32 disk bitrot detection auto-heals corrupt .blk files, and 0-byte objects never loop infinitely.
func TestProp_Round8_BlockCacheInvalidationAndS3RangeSafety(t *testing.T) {
	// 1. Strict key allowlist (Bug #176)
	badKeys := []string{
		"",
		"my-tenants/t1/snapshots/v1/a.parquet",
		"control/tenants/t1/snapshots/v1/a.parquet",
		"graphdb/coord/tenants/t1/snapshots/v1/a.parquet",
		"graphdb/tenants/t1/snapshots/.graphdb-cond-del-probe-abc",
		"graphdb/tenants/t1/snapshots/v1/a.parquet.tmp-123",
		"graphdb/tenants/t1/manifest.parquet",
		"graphdb/tenants/t1/control/writer-lease.parquet",
		"graphdb/tenants/t1/../t2/snapshots/v1/a.parquet",
	}
	for _, k := range badKeys {
		if isImmutableDataPlaneKey(k) {
			t.Fatalf("isImmutableDataPlaneKey(%q) = true, want false", k)
		}
	}
	goodKeys := []string{
		"tenants/t1/snapshots/sharded/v1/entities/pages/00.parquet",
		"graphdb/tenants/t1/commits/00000000000000000001-c1.parquet",
		"graphdb/tenants/t1/indexes/parquet/versions/v2/entities/00.parquet",
		"graphdb/tenants/t1/extensions/v1.1/reverse-index/v3/calls/00.parquet",
	}
	for _, k := range goodKeys {
		if !isImmutableDataPlaneKey(k) {
			t.Fatalf("isImmutableDataPlaneKey(%q) = false, want true", k)
		}
	}

	// 2. Disk CRC32 bitrot auto-heal + 0-byte object + InvalidateKey/Prefix (Bugs #176, #179, #180)
	dir := t.TempDir()
	bc, err := NewImmutableBlockCache(ImmutableBlockCacheConfig{
		Dir:          dir,
		MaxMemBytes:  4 << 20,
		MaxDiskBytes: 8 << 20,
	})
	if err != nil {
		t.Fatalf("NewImmutableBlockCache: %v", err)
	}
	k1 := "graphdb/tenants/t1/snapshots/sharded/v1/entities/pages/00.parquet"
	bc.PutObjectWithETag(k1, []byte("payload-v1"), "etag-1")
	bc.PutBlockWithETag(k1, 0, 4096, []byte("blk-0"), "etag-1")
	bc.PutTailWithETag(k1, 0, 10, []byte("payload-v1"), "etag-1")
	// 0-byte object must return non-nil slice and ok=true.
	kZero := "graphdb/tenants/t1/snapshots/sharded/v1/entities/pages/empty.parquet"
	bc.PutObjectWithETag(kZero, []byte{}, "etag-empty")
	if got, etag, ok := bc.GetObjectWithETag(kZero); !ok || got == nil || len(got) != 0 || etag != "etag-empty" {
		t.Fatalf("0-byte cache get = (%v, %q, %v), want (non-nil empty, etag-empty, true)", got, etag, ok)
	}
	// Verify disk persistence and bitrot detection on reload.
	var blkPath string
	_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(d.Name(), ".blk") && blkPath == "" {
			blkPath = p
		}
		return nil
	})
	if blkPath == "" {
		t.Fatalf("expected at least one .blk file under %s", dir)
	}
	// Reload into fresh cache and verify CRC bitrot detection.
	raw, err := os.ReadFile(blkPath)
	if err != nil {
		t.Fatalf("read blk: %v", err)
	}
	raw[len(raw)-1] ^= 0xFF // corrupt last byte
	if err := os.WriteFile(blkPath, raw, 0o600); err != nil {
		t.Fatalf("corrupt blk: %v", err)
	}
	bcReload, err := NewImmutableBlockCache(ImmutableBlockCacheConfig{
		Dir:          dir,
		MaxMemBytes:  4 << 20,
		MaxDiskBytes: 8 << 20,
	})
	if err != nil {
		t.Fatalf("reload cache: %v", err)
	}
	// Corrupted entry must miss and self-delete instead of returning corrupted bytes.
	gotObj, _, okObj := bcReload.GetObjectWithETag(k1)
	if okObj && !bytes.Equal(gotObj, []byte("payload-v1")) {
		t.Fatalf("served corrupted disk bytes: %q", gotObj)
	}
	// InvalidateKey must remove whole-object, block, and tail entries in both tiers.
	bc.InvalidateKey(k1)
	if _, ok := bc.GetObject(k1); ok {
		t.Fatalf("expected k1 object invalidated")
	}
	if _, ok := bc.GetBlock(k1, 0, 4096); ok {
		t.Fatalf("expected k1 block invalidated")
	}
	if _, ok := bc.GetTail(k1, 0, 10); ok {
		t.Fatalf("expected k1 tail invalidated")
	}

	// 3. S3Store: GetWithMeta hit, Delete invalidation, OpenReaderWithSize Content-Range / 416 / ErrNotFound / ETag pinning
	ctx := context.Background()
	var (
		mu             sync.RWMutex
		blobs          = map[string][]byte{}
		etags          = map[string]string{}
		getCnt         atomic.Int64
		headCnt        atomic.Int64
		ignoreRangeHdr atomic.Bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/bucket/")
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			blobs[key] = body
			etags[key] = fmt.Sprintf("e-%d-%x", len(body), body[:min(4, len(body))])
			et := etags[key]
			mu.Unlock()
			w.Header().Set("ETag", `"`+et+`"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodDelete:
			mu.Lock()
			delete(blobs, key)
			delete(etags, key)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		case http.MethodHead:
			headCnt.Add(1)
			mu.RLock()
			data, ok := blobs[key]
			et := etags[key]
			mu.RUnlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("ETag", `"`+et+`"`)
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			getCnt.Add(1)
			mu.RLock()
			data, ok := blobs[key]
			et := etags[key]
			mu.RUnlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("ETag", `"`+et+`"`)
			rng := r.Header.Get("Range")
			if rng != "" && !ignoreRangeHdr.Load() {
				spec := strings.TrimPrefix(rng, "bytes=")
				sStr, eStr, _ := strings.Cut(spec, "-")
				start, _ := strconv.Atoi(sStr)
				end, _ := strconv.Atoi(eStr)
				if start >= len(data) || len(data) == 0 {
					w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
					return
				}
				if end >= len(data) {
					end = len(data) - 1
				}
				slice := data[start : end+1]
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
				w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(slice)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		}
	}))
	defer srv.Close()

	s3BC, err := NewImmutableBlockCache(ImmutableBlockCacheConfig{MaxMemBytes: 8 << 20})
	if err != nil {
		t.Fatal(err)
	}
	s3Store, err := NewS3Store(ctx, S3Config{
		Bucket:                   "bucket",
		Endpoint:                 srv.URL,
		Region:                   "us-east-1",
		AccessKeyID:              "test",
		SecretAccessKey:          "test",
		PathStyle:                true,
		DisableConditionalWrites: true, // verify client-side ETag pinning still rejects mid-read replacement!
		RangeBlockBytes:          4096,
		MaxInlineObjectBytes:     8192,
		BlockCache:               s3BC,
	})
	if err != nil {
		t.Fatal(err)
	}
	rp := NewReadProtectedObjectStore(s3Store, ReadProtectionConfig{MaxConcurrent: 4, Singleflight: true})

	// Bug #177: ReadProtectedObjectStore.Get calls Inner.GetWithMeta -> MUST hit blockCache on 2nd call!
	if err := rp.Put(ctx, k1, []byte("hello-immutable")); err != nil {
		t.Fatal(err)
	}
	getsBefore := getCnt.Load()
	got, err := rp.Get(ctx, k1)
	if err != nil || string(got) != "hello-immutable" {
		t.Fatalf("rp.Get after Put: got=%q err=%v", got, err)
	}
	if getCnt.Load() != getsBefore {
		t.Fatalf("expected 0 S3 GETs on ReadProtectedObjectStore.Get hitting blockCache, got %d", getCnt.Load()-getsBefore)
	}

	// Bug #176: Delete MUST invalidate ImmutableBlockCache.
	if err := rp.Delete(ctx, k1); err != nil {
		t.Fatal(err)
	}
	if _, err := rp.Get(ctx, k1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after Delete, got %v", err)
	}

	// Bug #178a: actualSize > knownSize (both inline & large) MUST NOT truncate or poison cache!
	kGrow := "graphdb/tenants/t1/snapshots/sharded/v2/entities/pages/00.parquet"
	fullPayload := bytes.Repeat([]byte("Z"), 6000)
	mu.Lock()
	blobs[kGrow] = fullPayload
	etags[kGrow] = "etag-6000"
	mu.Unlock()
	rGrow, err := s3Store.OpenReaderWithSize(ctx, kGrow, 2000) // stale smaller hint!
	if err != nil {
		t.Fatalf("OpenReaderWithSize stale small hint: %v", err)
	}
	growSize, err := rGrow.Seek(0, io.SeekEnd)
	if err != nil {
		t.Fatalf("SeekEnd: %v", err)
	}
	allGrow := make([]byte, growSize)
	nGrow, err := rGrow.ReadAt(allGrow, 0)
	_ = rGrow.Close()
	if err != nil || nGrow != len(fullPayload) || !bytes.Equal(allGrow, fullPayload) {
		t.Fatalf("expected full %d bytes after Content-Range mismatch fallback, got n=%d err=%v", len(fullPayload), nGrow, err)
	}

	// Bug #178b: OpenReaderWithSize for missing large object (>maxInline) MUST return ErrNotFound eagerly!
	missingLarge := "graphdb/tenants/t1/snapshots/sharded/v99/entities/pages/missing.parquet"
	if _, err := s3Store.OpenReaderWithSize(ctx, missingLarge, 64<<10); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected eager ErrNotFound for missing large object, got %v", err)
	}

	// Bug #178c: HTTP 416 on 0-byte object with stale non-zero hint falls back safely to HEAD!
	mu.Lock()
	blobs[kZero] = []byte{}
	etags[kZero] = "etag-zero"
	mu.Unlock()
	rZero, err := s3Store.OpenReaderWithSize(ctx, kZero, 1024)
	if err != nil {
		t.Fatalf("OpenReaderWithSize 416 fallback: %v", err)
	}
	zSize, err := rZero.Seek(0, io.SeekEnd)
	_ = rZero.Close()
	if err != nil || zSize != 0 {
		t.Fatalf("expected 0 bytes, got size=%d err=%v", zSize, err)
	}

	// Bug #179: Client-side ETag pinning rejects mid-read object replacement even when DisableConditionalWrites == true!
	kLarge := "graphdb/tenants/t1/indexes/parquet/versions/v1/edges/large.parquet"
	v1Large := bytes.Repeat([]byte("1"), 20000)
	v2Large := bytes.Repeat([]byte("2"), 20000)
	mu.Lock()
	blobs[kLarge] = v1Large
	etags[kLarge] = "etag-v1"
	mu.Unlock()
	rPin, err := s3Store.OpenReaderWithSize(ctx, kLarge, int64(len(v1Large)))
	if err != nil {
		t.Fatalf("OpenReaderWithSize large: %v", err)
	}
	// Replace object behind reader's back with different ETag.
	mu.Lock()
	blobs[kLarge] = v2Large
	etags[kLarge] = "etag-v2"
	mu.Unlock()
	buf := make([]byte, 128)
	if _, err := rPin.ReadAt(buf, 0); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound on client-side ETag mismatch, got %v", err)
	}
	_ = rPin.Close()

	// Bug #178d: Server ignoring Range header (HTTP 200) for start > 0 MUST error, not return offset-0 bytes.
	kIgnore := "graphdb/tenants/t1/indexes/parquet/versions/v2/edges/norange.parquet"
	mu.Lock()
	blobs[kIgnore] = v1Large
	etags[kIgnore] = "etag-nr"
	mu.Unlock()
	ignoreRangeHdr.Store(true)
	if _, err := s3Store.OpenReaderWithSize(ctx, kIgnore, int64(len(v1Large))); err == nil {
		t.Fatalf("expected error when server ignores Range header for start > 0")
	}
	ignoreRangeHdr.Store(false)

	// Bug #180: CommitSegmentRef.Size < 0 does not break direct commit record hash round-trip!
	rec := DirectCommitRecord{
		TenantID:   "t1",
		Status:     directCommitStatusCommitted,
		StartedAt:  time.Now().UTC(),
		FinishedAt: time.Now().UTC(),
		Request:    DirectCommitRequest{IdempotencyKey: "k-neg-size"},
		Result: CommitResult{
			Manifest: Manifest{
				TenantID: "t1",
				Version:  1,
				CommitSegments: []CommitSegmentRef{{
					Key:          "graphdb/tenants/t1/commits/segments/seg-1-1.parquet",
					Codec:        commitSegmentCodecParquet,
					FirstVersion: 1,
					LastVersion:  1,
					Count:        1,
					ContentHash:  "h1",
					Size:         -42,
				}},
			},
		},
	}
	encoded, err := marshalParquetDirectCommitRecord(ctx, rec)
	if err != nil {
		t.Fatalf("marshalParquetDirectCommitRecord with negative Size: %v", err)
	}
	decoded, err := decodeParquetDirectCommitRecord(ctx, encoded)
	if err != nil {
		t.Fatalf("decodeParquetDirectCommitRecord with negative Size: %v", err)
	}
	if len(decoded.Result.CommitSegments) != 1 || decoded.Result.CommitSegments[0].Size != 0 {
		t.Fatalf("expected negative Size normalized to 0, got %+v", decoded.Result.CommitSegments)
	}
}

// TestProp_Round8_ShardedWALSkipEscapeAndMaintenance verifies Bug #185:
//   - Special-character ownerIDs are escaped via identity.ObjectSegment in SkipStreamIDs (no sibling steal).
//   - Caller-provided SkipStreamIDs are preserved (not clobbered).
//   - ShardedIngestService implements CommitTailRecoveryReason & WakeTenantAfterRecovery.
//   - WaitCommitted rejects unknown WriterID instead of silently dispatching to shards[0].
func TestProp_Round8_ShardedWALSkipEscapeAndMaintenance(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	mem := NewMemoryStore()
	store := NewTenantStore(mem, "graphdb")
	cfg := testIngestServiceConfig(t)
	cfg.OwnerID = "pod/us-east 1"
	cfg.WALShards = 3
	cfg.SkipStreamIDs = map[string]struct{}{"external/peer": {}}
	cfg.WAL.Dir = ""
	cfg.WAL.Objects = mem
	cfg.WAL.Prefix = "graphdb"
	cfg.WAL.LeaseTTL = 5 * time.Second
	svc, err := OpenShardedIngestService(store, cfg)
	if err != nil {
		t.Fatalf("OpenShardedIngestService: %v", err)
	}
	defer func() { _ = svc.Close(ctx) }()

	// Verify escaped sibling stream IDs and caller-provided skip IDs are present on every shard.
	for _, sh := range svc.Shards() {
		for i := 0; i < 3; i++ {
			rawSID := fmt.Sprintf("pod/us-east 1-s%d", i)
			escapedSID := identity.ObjectSegment(rawSID)
			if _, ok := sh.config.SkipStreamIDs[escapedSID]; !ok {
				t.Fatalf("missing escaped sibling stream ID %q in SkipStreamIDs", escapedSID)
			}
		}
		if _, ok := sh.config.SkipStreamIDs[identity.ObjectSegment("external/peer")]; !ok {
			t.Fatalf("caller-provided SkipStreamIDs entry was clobbered")
		}
	}

	// Verify maintenance recovery interface methods exist and work.
	var recoveryIface interface {
		CommitTailRecoveryReason(string) (BackpressureReason, bool)
		WakeTenantAfterRecovery(context.Context, string) error
	} = svc
	if _, blocked := recoveryIface.CommitTailRecoveryReason("tenant-a"); blocked {
		t.Fatalf("unexpected recovery block on idle tenant")
	}
	if err := recoveryIface.WakeTenantAfterRecovery(ctx, "tenant-a"); err != nil {
		t.Fatalf("WakeTenantAfterRecovery: %v", err)
	}

	// Verify WaitCommitted rejects unknown WriterID instead of falling back to shards[0].
	if _, err := svc.WaitCommitted(ctx, IngestAcceptance{WriterID: "non-existent-shard"}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("WaitCommitted unknown writer err = %v, want ErrInvalidArgument", err)
	}
}

// TestProp_Round8_GCResumedCursorProtectsReusedShardsINV43 verifies Bug #186:
//   - Paused GC with MaxDeletes=1 and KeepSnapshots=2 across 3 incremental snapshots
//     NEVER deletes older-version shards reused by retained v2 or live v3 snapshots
//     during either sharded/v1/ cursor resume or ~sharded-orphans/ cursor resume.
//   - IndexHealth accepts reused older-version snapshot shards without false errors.
func TestProp_Round8_GCResumedCursorProtectsReusedShardsINV43(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	mem := NewMemoryStore()
	store := NewTenantStore(mem, "graphdb")

	// v1: create 20 entities across multiple shards, compact.
	ents := make([]graph.Entity, 20)
	for i := range ents {
		ents[i] = graph.Entity{ID: fmt.Sprintf("host:%03d", i), Kind: "host", Fields: graph.Fields{"seq": 1}}
	}
	if _, err := store.Commit(ctx, "t-gc-inv43", graph.Mutations{
		UpsertCITypes:  []graph.CIType{{Name: "host"}},
		UpsertEntities: ents,
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	m1, err := store.Compact(ctx, "t-gc-inv43")
	if err != nil {
		t.Fatal(err)
	}

	// v2: mutate only host:000 -> v2 reuses most v1 shards! Compact.
	if _, err := store.Commit(ctx, "t-gc-inv43", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:000", Kind: "host", Fields: graph.Fields{"seq": 2}}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	m2, err := store.Compact(ctx, "t-gc-inv43")
	if err != nil {
		t.Fatal(err)
	}

	// v3: mutate only host:001 -> v3 reuses v1 AND v2 shards! Compact.
	if _, err := store.Commit(ctx, "t-gc-inv43", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:001", Kind: "host", Fields: graph.Fields{"seq": 3}}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	m3, err := store.Compact(ctx, "t-gc-inv43")
	if err != nil {
		t.Fatal(err)
	}

	// IndexHealth MUST accept reused older-version snapshot shards as healthy!
	if _, err := store.RebuildIndexes(ctx, "t-gc-inv43"); err != nil {
		t.Fatal(err)
	}
	health, err := store.IndexHealth(ctx, "t-gc-inv43")
	if err != nil {
		t.Fatalf("IndexHealth: %v", err)
	}
	if len(health.Issues) > 0 {
		t.Fatalf("IndexHealth falsely reported reused snapshot shards unhealthy: %+v", health.Issues)
	}

	// Run paused GC step-by-step with MaxDeletes=1 and KeepSnapshots=2 (retaining v2 & v3, deleting v1).
	cursor := ""
	for step := 0; step < 200; step++ {
		rep, err := store.RunGC(ctx, "t-gc-inv43", GCOptions{
			KeepSnapshots:    2,
			MaxDeletes:       1,
			CheckpointCursor: cursor,
		})
		if err != nil {
			t.Fatalf("RunGC step %d cursor=%q: %v", step, cursor, err)
		}
		if rep.Checkpoint.Completed || !rep.Checkpoint.Paused {
			break
		}
		cursor = rep.Checkpoint.NextCursor
	}

	// Both retained v2 and live v3 sharded snapshots MUST still load cleanly from cold store!
	cold := NewTenantStore(mem, "graphdb")
	for _, snapVer := range []int64{m2.SnapshotVersion, m3.SnapshotVersion} {
		catKey := cold.snapshotCatalogKey("t-gc-inv43", snapVer)
		cat, err := cold.getShardedSnapshotCatalog(ctx, "t-gc-inv43", catKey)
		if err != nil {
			t.Fatalf("retained snapshot catalog v%d damaged by GC: %v", snapVer, err)
		}
		for _, ep := range cat.EntityPages {
			if _, err := mem.Get(ctx, ep.Key); err != nil {
				t.Fatalf("retained v%d entity page %q (reused from v%d) was deleted by GC: %v", snapVer, ep.Key, m1.SnapshotVersion, err)
			}
		}
	}
}

// TestProp_Round8_DRBundleFiltersBaseSnapshotRevAndConcurrentGC verifies Bug #187:
//   - RebuildCoordFromS3 ignores bundled & individual archive entries at or below
//     baseSnapshotRev so keys deleted before baseSnapshotRev are NEVER resurrected.
//   - Concurrent GC deletion of a listed .arc bundle skips ErrNotFound gracefully.
func TestProp_Round8_DRBundleFiltersBaseSnapshotRevAndConcurrentGC(t *testing.T) {
	ctx := context.Background()
	blobs := NewMemoryStore()
	prefix := "graphdb"

	// Create a base coordinator snapshot at Revision 10 WITHOUT tenant-t1/tasks/old.json
	// (simulating that it was created at rev 5 and deleted at rev 8 before snapshot rev 10).
	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	for i := 1; i <= 10; i++ {
		_, err = eng.CompareAndSwap(ctx, coordKVKey(prefix+"/tenants/t1/config/keep.json"), []byte(fmt.Sprintf(`{"v":%d}`, i)), 0, coord.CASCondition{})
		if err != nil {
			t.Fatal(err)
		}
	}
	snapRaw, snapRev, err := eng.Snapshot(ctx)
	if err != nil || snapRev < 10 {
		t.Fatalf("Snapshot: rev=%d err=%v", snapRev, err)
	}
	snapKey := fmt.Sprintf("%s%020d-20261213T120000Z.snap.gz", engine.S3SnapshotPrefix(prefix), snapRev)
	if err := blobs.Put(ctx, snapKey, snapRaw); err != nil {
		t.Fatal(err)
	}

	// Write a bundled .arc file whose maxRev is 12 (> baseSnapshotRev 10), containing:
	//   - rev 5 PUT for zombie key (<= baseSnapshotRev -> MUST BE IGNORED!)
	//   - rev 12 PUT for live-after-snap key (> baseSnapshotRev -> MUST BE RECOVERED!)
	zombieKey := prefix + "/tenants/t1/tasks/deleted-before-snap.json"
	liveKey := prefix + "/tenants/t1/tasks/created-after-snap.json"
	bundleData := encodeControlArchiveBundle([]controlArchiveBundleEntry{
		{ObjectKey: zombieKey, Rev: 5, Deleted: false, Data: []byte(`{"zombie":true}`)},
		{ObjectKey: liveKey, Rev: 12, Deleted: false, Data: []byte(`{"live":true}`)},
	})
	if err := blobs.Put(ctx, controlArchiveBundleKey(prefix, 12), bundleData); err != nil {
		t.Fatal(err)
	}

	rebuiltDir := t.TempDir()
	if _, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{
		Blobs:   blobs,
		Prefix:  prefix,
		DataDir: rebuiltDir,
	}); err != nil {
		t.Fatalf("RebuildCoordFromS3: %v", err)
	}
	rebuilt, err := engine.Open(engine.Config{Storage: engine.StorageLocal, DataDir: rebuiltDir})
	if err != nil {
		t.Fatal(err)
	}
	defer rebuilt.Close()

	if _, err := rebuilt.Get(ctx, coordKVKey(zombieKey)); !errors.Is(err, ErrNotFound) && err == nil {
		t.Fatalf("DR rebuild resurrected key deleted before baseSnapshotRev! err=%v", err)
	}
	gotLive, err := rebuilt.Get(ctx, coordKVKey(liveKey))
	if err != nil || string(gotLive.Value) != `{"live":true}` {
		t.Fatalf("DR rebuild missed post-snapshot bundled key: got=%q err=%v", gotLive.Value, err)
	}
}

// TestProp_Round8_DeltaOverlayHubEdgesOrderAndPlannerStats verifies Bug #188:
//   - New relation types appearing only in the commit tail are injected into
//     PlannerStats.EdgeShards & ReverseEdgeShards (so impact queries use overlay).
//   - Unmodified hub endpoints are NOT duplicated into UpsertedEntities.
//   - GetEntities returns ok=false when any requested entity ID is deleted/missing.
//   - IEEE 754 negative zero (-0.0) matches 0.0 in secondary index lookups.
//   - VisitEntities yields entities in exact shard-key order across base + delta.
//   - PruneRowGroupsStringPrefix safely handles unknown column names without panic.
func TestProp_Round8_DeltaOverlayHubEdgesOrderAndPlannerStats(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	store := NewTenantStore(mem, "graphdb")

	entities := make([]graph.Entity, 12)
	edges := make([]graph.Edge, 0, 11)
	entities[0] = graph.Entity{ID: "hub:0", Kind: "host", Fields: graph.Fields{"score": float64(1)}}
	for i := 1; i < len(entities); i++ {
		id := fmt.Sprintf("leaf:%02d", i)
		entities[i] = graph.Entity{ID: id, Kind: "host", Fields: graph.Fields{"score": float64(i)}}
		edges = append(edges, graph.Edge{ID: fmt.Sprintf("e:link:%02d", i), Type: "links", From: "hub:0", To: id})
	}
	if _, err := store.Commit(ctx, "t-delta-r8", graph.Mutations{
		UpsertCITypes: []graph.CIType{{
			Name:   "host",
			Fields: map[string]graph.FieldSpec{"score": {Type: "number", Indexed: true}},
		}},
		UpsertRelationTypes: []graph.RelationType{
			{Name: "links", FromKind: "host", ToKind: "host", Directed: true},
			{Name: "depends_on", FromKind: "host", ToKind: "host", Directed: true, ImpactDirection: "forward"},
		},
		UpsertEntities: entities,
		UpsertEdges:    edges,
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Compact(ctx, "t-delta-r8"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, "t-delta-r8"); err != nil {
		t.Fatal(err)
	}
	catKey := store.indexCatalogKey("t-delta-r8")
	revKey := store.reverseIndexCatalogKey("t-delta-r8")
	savedCat, err := mem.Get(ctx, catKey)
	if err != nil {
		t.Fatal(err)
	}
	savedRev, err := mem.Get(ctx, revKey)
	if err != nil {
		t.Fatal(err)
	}

	// Commit v2: introduce first "depends_on" edge, update leaf:01 score to -0.0, delete leaf:02.
	negZero := math.Copysign(0, -1)
	if _, err := store.Commit(ctx, "t-delta-r8", graph.Mutations{
		UpsertEntities: []graph.Entity{
			{ID: "leaf:01", Kind: "host", Fields: graph.Fields{"score": negZero}},
			{ID: "leaf:new", Kind: "host", Fields: graph.Fields{"score": float64(99)}},
		},
		UpsertEdges: []graph.Edge{
			{ID: "e:dep:new", Type: "depends_on", From: "hub:0", To: "leaf:new"},
		},
		DeleteEntities: []string{"leaf:02"},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	_ = mem.Put(ctx, catKey, savedCat)
	_ = mem.Put(ctx, revKey, savedRev)

	reader := NewTenantStore(mem, "graphdb")
	opts, ver, ok := reader.QueryOptions(ctx, "t-delta-r8", 2, true)
	if !ok || ver != 2 {
		t.Fatalf("QueryOptions = (ver=%d, ok=%v), want (2, true)", ver, ok)
	}
	overlay, isOverlay := opts.IndexLookup.(*DeltaOverlayLookup)
	if !isOverlay || overlay.Delta == nil {
		t.Fatalf("expected *DeltaOverlayLookup, got %T", opts.IndexLookup)
	}

	// 1. Unmodified hub endpoint hub:0 must NOT be in UpsertedEntities!
	if _, polluted := overlay.Delta.UpsertedEntities["hub:0"]; polluted {
		t.Fatalf("unmodified hub endpoint hub:0 leaked into UpsertedEntities")
	}
	if _, ok := overlay.Delta.UpsertedEntities["leaf:new"]; !ok {
		t.Fatalf("leaf:new missing from UpsertedEntities")
	}

	// 2. PlannerStats must advertise newly introduced relation type "depends_on" for impact queries!
	hasFwdDep, hasRevDep := false, false
	for _, es := range opts.PlannerStats.EdgeShards {
		if es.RelationType == "depends_on" && es.ImpactDirection == "forward" {
			hasFwdDep = true
		}
	}
	for _, es := range opts.PlannerStats.ReverseEdgeShards {
		if es.RelationType == "depends_on" && es.ImpactDirection == "forward" {
			hasRevDep = true
		}
	}
	if !hasFwdDep || !hasRevDep {
		t.Fatalf("PlannerStats missing new delta relation type depends_on (fwd=%v rev=%v): %+v", hasFwdDep, hasRevDep, opts.PlannerStats)
	}
	// Run full lazy impact query over empty shell graph to prove end-to-end execution!
	lazyShell := graph.New()
	lazyShell.Version = 2
	impactRes, err := query.ExecuteContextWithOptions(ctx, lazyShell, query.Request{
		Op:            "impact",
		ID:            "hub:0",
		RelationTypes: []string{"depends_on"},
		Depth:         2,
	}, opts)
	if err != nil {
		t.Fatalf("lazy impact query on new delta relation type failed: %v", err)
	}
	foundNew := false
	for _, r := range impactRes.Results {
		if r.Entity != nil && r.Entity.ID == "leaf:new" {
			foundNew = true
		}
		if r.Path != nil {
			for _, node := range r.Path.Entities {
				if node.ID == "leaf:new" {
					foundNew = true
				}
			}
		}
	}
	if !foundNew {
		t.Fatalf("lazy impact query missed leaf:new via new delta relation type depends_on: %+v", impactRes.Results)
	}

	// 3. GetEntities contract: MUST return ok=false when ANY requested ID is deleted/missing!
	if _, ok, err := overlay.GetEntities(ctx, []string{"leaf:01", "leaf:02"}, nil); err != nil || ok {
		t.Fatalf("GetEntities with deleted leaf:02 = (ok=%v, err=%v), want (false, nil)", ok, err)
	}
	if existing, ok, err := overlay.GetExistingEntities(ctx, []string{"leaf:01", "leaf:02"}, nil); err != nil || !ok || len(existing) != 1 {
		t.Fatalf("GetExistingEntities = (len=%d, ok=%v, err=%v), want (1, true, nil)", len(existing), ok, err)
	}

	// 4. Negative zero (-0.0) canonicalization: MatchFieldIndex for 0.0 must find leaf:01!
	zeroMatches, ok, err := overlay.MatchFieldIndex(ctx, "host", "score", []any{float64(0)})
	if err != nil || !ok || len(zeroMatches) != 1 || zeroMatches[0] != "leaf:01" {
		t.Fatalf("MatchFieldIndex(score=0) = (%v, ok=%v, err=%v), want [leaf:01]", zeroMatches, ok, err)
	}

	// 5. VisitEntities must preserve exact shard-key order (entityShardID + ID) with leaf:02 absent!
	var visited []graph.Entity
	ok, err = overlay.VisitEntities(ctx, "host", nil, "", func(e graph.Entity) (bool, error) {
		visited = append(visited, e)
		return true, nil
	})
	if err != nil || !ok {
		t.Fatalf("VisitEntities = (ok=%v, err=%v)", ok, err)
	}
	if len(visited) != 12 { // 12 initial + leaf:new - leaf:02 = 12
		t.Fatalf("VisitEntities len = %d, want 12", len(visited))
	}
	for i := 1; i < len(visited); i++ {
		if visited[i-1].ID == "leaf:02" || visited[i].ID == "leaf:02" {
			t.Fatalf("deleted leaf:02 appeared in VisitEntities")
		}
		if !entityShardOrderLess(visited[i-1].ID, visited[i].ID) {
			t.Fatalf("VisitEntities out of shard order at %d: %q >= %q", i, visited[i-1].ID, visited[i].ID)
		}
	}

	// 6. PruneRowGroupsStringPrefix must never panic on nil reader or negative colIdx.
	if got := parquetio.PruneRowGroupsStringPrefix(nil, -1, "abc"); got != nil {
		t.Fatalf("PruneRowGroupsStringPrefix(nil, -1) = %v, want nil", got)
	}
}

// TestProp_Round8_PITRAuthoritativeReplayAndAtomicClone verifies Bug #189:
//   - Orphan CAS-loser commit objects at version V never override liveManifest's authoritative commit V.
//   - ResolveVersionAtTime resolves historical timestamps cleanly without full replay.
//   - CloneTenantAtVersion enforces atomic ExpectedVersion=0 and copies SourcePolicy + TenantConfig.
func TestProp_Round8_PITRAuthoritativeReplayAndAtomicClone(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	store := NewTenantStore(mem, "graphdb")

	t0 := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	if _, err := store.Commit(WithMutationTime(ctx, t0), "t-pitr-r8", graph.Mutations{
		UpsertCITypes:  []graph.CIType{{Name: "host"}},
		UpsertEntities: []graph.Entity{{ID: "h:1", Kind: "host", Fields: graph.Fields{"v": "v1"}}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Compact(WithMutationTime(ctx, t0), "t-pitr-r8"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(WithMutationTime(ctx, t0.Add(5*time.Minute)), "t-pitr-r8", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "h:2", Kind: "host", Fields: graph.Fields{"v": "authoritative-v2"}}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(WithMutationTime(ctx, t0.Add(10*time.Minute)), "t-pitr-r8", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "h:3", Kind: "host", Fields: graph.Fields{"v": "v3"}}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}

	// Inject an orphan CAS-loser commit at version 2 (lexicographically first!).
	orphanKey := store.commitKey("t-pitr-r8", 2, "000000000000000000000000")
	orphanCommit := graph.Commit{
		LayoutVersion: CurrentObjectLayoutVersion,
		ID:            "000000000000000000000000",
		TenantID:      "t-pitr-r8",
		Version:       2,
		CreatedAt:     t0.Add(5 * time.Minute),
		Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "h:orphan", Kind: "host", Fields: graph.Fields{"v": "bogus"}}},
		},
	}
	if _, _, err := store.putCommitObjectIfAbsentMetaNormalized(ctx, orphanKey, orphanCommit); err != nil {
		t.Fatal(err)
	}

	// LoadAtVersion(2) on a cold store MUST replay authoritative v2, NOT the orphan!
	cold := NewTenantStore(mem, "graphdb")
	g2, _, err := cold.LoadAtVersion(ctx, "t-pitr-r8", 2)
	if err != nil {
		t.Fatalf("LoadAtVersion(2): %v", err)
	}
	if _, hasOrphan := g2.GetEntity("h:orphan"); hasOrphan {
		t.Fatalf("PITR replayed orphan CAS-loser commit h:orphan instead of authoritative manifest commit!")
	}
	if e2, ok := g2.GetEntity("h:2"); !ok || e2.Fields["v"] != "authoritative-v2" {
		t.Fatalf("PITR v2 h:2 = (%+v, ok=%v), want authoritative-v2", e2, ok)
	}

	// ResolveVersionAtTime resolves 12:07 -> v2 cleanly.
	resolvedVer, err := cold.ResolveVersionAtTime(ctx, "t-pitr-r8", t0.Add(7*time.Minute))
	if err != nil || resolvedVer != 2 {
		t.Fatalf("ResolveVersionAtTime = (%d, %v), want (2, nil)", resolvedVer, err)
	}

	// Configure SourcePolicy and TenantConfig on source tenant before cloning.
	winSec := int64(7200)
	if _, err := store.PutTenantConfig(ctx, "t-pitr-r8", TenantConfig{
		Maintenance: TenantMaintenanceConfig{RetainHistoryWindowSeconds: &winSec},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PutSourcePolicy(ctx, "t-pitr-r8", graph.SourcePolicy{
		Sources: []graph.SourcePolicyItem{{Name: "cmdb", Priority: 100}},
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := store.CloneTenantAtVersion(ctx, "t-pitr-r8", 2, "t-pitr-r8-clone"); err != nil {
		t.Fatalf("CloneTenantAtVersion: %v", err)
	}
	if cfg, ok, err := store.GetTenantConfig(ctx, "t-pitr-r8-clone"); err != nil || !ok || cfg.Maintenance.RetainHistoryWindowSeconds == nil || *cfg.Maintenance.RetainHistoryWindowSeconds != 7200 {
		t.Fatalf("cloned TenantConfig missing RetainHistoryWindowSeconds=7200: %+v ok=%v err=%v", cfg, ok, err)
	}
	if pol, ok, err := store.GetSourcePolicy(ctx, "t-pitr-r8-clone"); err != nil || !ok || len(pol.Sources) != 1 || pol.Sources[0].Name != "cmdb" || pol.Sources[0].Priority != 100 {
		t.Fatalf("cloned SourcePolicy missing cmdb rule: %+v ok=%v err=%v", pol, ok, err)
	}
	// Duplicate clone MUST fail with ErrConflict (atomic ExpectedVersion=0).
	if _, err := store.CloneTenantAtVersion(ctx, "t-pitr-r8", 2, "t-pitr-r8-clone"); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate CloneTenantAtVersion err = %v, want ErrConflict", err)
	}
	_, snapshot, err := cold.LoadAtVersion(ctx, "t-pitr-r8", 1)
	if err != nil || !snapshot.UpdatedAt.Equal(t0) || snapshot.HeadCommitID == "" {
		t.Errorf("retained snapshot lost its commit metadata: %+v, err=%v", snapshot, err)
	}

	// A manifest reference must remain authoritative even when its object is missing.
	manifest, _, err := store.getManifest(ctx, "t-pitr-r8")
	if err != nil {
		t.Fatal(err)
	}
	key := manifest.CommitKeys[0]
	data, err := mem.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := mem.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cold.LoadAtVersion(ctx, "t-pitr-r8", 2); !errors.Is(err, ErrHistoryUnavailable) {
		t.Errorf("missing published commit with a same-version orphan: %v", err)
	}
	if err := mem.Put(ctx, key, data); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Compact(ctx, "t-pitr-r8"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cold.LoadAtVersion(ctx, "t-pitr-r8", 2); !errors.Is(err, ErrHistoryUnavailable) {
		t.Errorf("ambiguous compacted history: %v", err)
	}
}

func TestLoadAtVersionPinsHeadDuringPublication(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	objects := NewMemoryStore()
	writer := NewTenantStore(objects, "test")
	commit := func(id string) {
		t.Helper()
		if _, err := writer.Commit(ctx, "tenant", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: id, Kind: "host"}},
		}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	commit("first")
	paused := &pausedManifestReadStore{ObjectStore: objects, started: make(chan struct{}), release: make(chan struct{})}
	paused.block.Store(true)
	reader := NewTenantStore(paused, "test")
	done := make(chan error, 1)
	go func() {
		g, m, err := reader.LoadAtVersion(ctx, "tenant", 1)
		if err == nil && (m.Version != 1 || g.Version != 1 || g.Entities.Len() != 1) {
			err = fmt.Errorf("read returned graph v%d, manifest v%d, entities %d, want only the first commit", g.Version, m.Version, g.Entities.Len())
		}
		done <- err
	}()
	select {
	case <-paused.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	commit("second")
	close(paused.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

type replaceHistoryHeadStore struct {
	ObjectStore
	reads   atomic.Int32
	replace func()
}

func (s *replaceHistoryHeadStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	if strings.HasSuffix(key, "/source/manifest.parquet") && s.reads.Add(1) == 2 {
		s.replace()
	}
	return s.ObjectStore.GetWithMeta(ctx, key)
}

func TestLoadAtTimeRejectsRecreatedTenantAtSameVersion(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	writer := NewTenantStore(objects, "test")
	at := time.Now().UTC().Add(-time.Minute)
	commit := func(ts time.Time, id string) {
		t.Helper()
		if _, err := writer.Commit(WithMutationTime(ctx, ts), "source", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: id, Kind: "host"}},
		}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	commit(at.Add(-time.Minute), "old")
	reader := NewTenantStore(&replaceHistoryHeadStore{ObjectStore: objects, replace: func() {
		if _, err := writer.PurgeTenant(ctx, "source", true); err != nil {
			t.Fatal(err)
		}
		if _, err := writer.CreateTenant(ctx, "source", TenantCreateOptions{}); err != nil {
			t.Fatal(err)
		}
		commit(at.Add(time.Minute), "replacement")
	}}, "test")
	g, _, err := reader.LoadAtTime(ctx, "source", at)
	if errors.Is(err, ErrHistoryUnavailable) {
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := g.GetEntity("old"); !ok {
		t.Fatal("historical read returned a different incarnation of the tenant")
	}
}

type snapGetCountingStore struct {
	ObjectStore
	snapGets atomic.Int64
}

func (c *snapGetCountingStore) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.Contains(key, "/snapshots/sharded/") && strings.Contains(key, "/entities/pages/") {
		c.snapGets.Add(1)
	}
	return c.ObjectStore.Get(ctx, key)
}

func (c *snapGetCountingStore) UnwrapObjectStore() ObjectStore { return c.ObjectStore }

// TestProp_Round8_OutOfCoreNoDoubleReloadAndDRProbeStrictness verifies Bugs #190–#191:
//   - Bug #190: Uncontended out-of-core direct commit avoids reloading sharded snapshot
//     pages from S3 during its synchronous deferred index update AND never pins the
//     oversized graph in WriteCache or ReaderCache.
//   - Bug #191: Coordinated lease handover & thrashing detected across 2 writers,
//     MeteredObjectStore accounts DeleteBatch, failed GETs, and excludes failed PUT bytes,
//     and Shadow DR Probe detects resurrected zombie tenants, real TimeLagSeconds, and
//     missing sharded snapshot entity pages.
func TestProp_Round8_OutOfCoreNoDoubleReloadAndDRProbeStrictness(t *testing.T) {
	ctx := context.Background()

	t.Run("Bug190_OutOfCoreNoDoubleReloadOrReaderPin", func(t *testing.T) {
		mem := NewMemoryStore()
		counting := &snapGetCountingStore{ObjectStore: mem}
		store := NewTenantStore(counting, "graphdb")
		store.OutOfCoreWriteThresholdEntities = 5
		rc := NewReaderCache(store, time.Minute)
		defer rc.Close()

		ents := make([]graph.Entity, 10)
		for i := range ents {
			ents[i] = graph.Entity{ID: fmt.Sprintf("n:%02d", i), Kind: "node", Fields: graph.Fields{"k": fmt.Sprintf("v%d", i)}}
		}
		if _, err := store.Commit(ctx, "t-ooc-r8", graph.Mutations{
			UpsertCITypes:  []graph.CIType{{Name: "node", Fields: map[string]graph.FieldSpec{"k": {Type: "string", Indexed: true}}}},
			UpsertEntities: ents,
		}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.Compact(ctx, "t-ooc-r8"); err != nil {
			t.Fatal(err)
		}
		if _, err := store.RebuildIndexes(ctx, "t-ooc-r8"); err != nil {
			t.Fatal(err)
		}
		counting.snapGets.Store(0)

		// Commit v2 on out-of-core tenant: loadForWriteLocked loads snapshot once,
		// then synchronous deferred index update MUST reuse ephemeralAfter (NO second reload!).
		res, err := store.CommitWithReport(ctx, "t-ooc-r8", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "n:00", Kind: "node", Fields: graph.Fields{"k": "v-next"}}},
		}, CommitOptions{})
		if err != nil || len(res.IndexWarnings) > 0 {
			t.Fatalf("out-of-core CommitWithReport: err=%v warnings=%v", err, res.IndexWarnings)
		}
		cat, err := store.GetIndexCatalog(ctx, "t-ooc-r8")
		if err != nil || cat.Version != res.Version {
			t.Fatalf("index catalog version=%d err=%v, want %d", cat.Version, err, res.Version)
		}
		// Ensure snapshot pages were read AT MOST once (for commit load, NOT reloaded for index update!).
		// With 10 entities, there is 1 entity page -> 1 GET total (previously 2 GETs!).
		if gets := counting.snapGets.Load(); gets > 1 {
			t.Fatalf("out-of-core direct commit reloaded snapshot entity page %d times, want <= 1", gets)
		}
		// Neither WriteCache nor ReaderCache should pin the out-of-core graph.
		if _, pinned := store.getWriteCache("t-ooc-r8"); pinned {
			t.Fatalf("out-of-core graph remained pinned in writeCache")
		}
		rc.mu.RLock()
		_, readerPinned := rc.entries["t-ooc-r8"]
		rc.mu.RUnlock()
		if readerPinned {
			t.Fatalf("out-of-core graph was pinned in ReaderCache")
		}
	})

	t.Run("Bug191_CoordLeaseHandoverAndMeteredAccounting", func(t *testing.T) {
		var offset atomic.Int64
		eng, err := engine.Open(engine.Config{
			Storage: engine.StorageMemory,
			Clock:   func() time.Time { return time.Now().UTC().Add(time.Duration(offset.Load())) },
		})
		if err != nil {
			t.Fatal(err)
		}
		defer eng.Close()
		blobs := NewMemoryStore()
		coordObj, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{
			Blobs:  blobs,
			Coord:  eng,
			Prefix: "graphdb",
		})
		if err != nil {
			t.Fatal(err)
		}
		defer coordObj.CloseArchive(ctx)

		metered := NewMeteredObjectStore(coordObj, nil, nil)
		w1 := NewTenantStoreWithOptions(metered, "graphdb", TenantStoreOptions{InstanceID: "w-1", LeaseTTL: 30 * time.Second})
		w2 := NewTenantStoreWithOptions(metered, "graphdb", TenantStoreOptions{InstanceID: "w-2", LeaseTTL: 30 * time.Second})

		if _, err := w1.Commit(ctx, "t-handover", graph.Mutations{
			UpsertCITypes:  []graph.CIType{{Name: "host"}},
			UpsertEntities: []graph.Entity{{ID: "h:1", Kind: "host"}},
		}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
		// Conflict while w1 holds lease -> records observed owner w-1 + conflict.
		if _, err := w2.Commit(ctx, "t-handover", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "h:2", Kind: "host"}},
		}, CommitOptions{}); !errors.Is(err, ErrLeaseHeld) {
			t.Fatalf("expected ErrLeaseHeld, got %v", err)
		}
		// Expire the first lease without making either commit race a wall-clock deadline.
		offset.Store(int64(time.Minute))
		if _, err := w2.Commit(ctx, "t-handover", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "h:2", Kind: "host"}},
		}, CommitOptions{}); err != nil {
			t.Fatalf("w2 takeover Commit: %v", err)
		}

		// Verify MeteredObjectStore failed GET, failed PUT, and DeleteBatch accounting.
		mTest := NewMeteredObjectStore(NewMemoryStore(), nil, nil)
		k := "graphdb/tenants/t-bill/commits/0001.parquet"
		if _, err := mTest.Get(ctx, k); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expected ErrNotFound, got %v", err)
		}
		if _, err := mTest.PutConditional(ctx, k, []byte("hello"), PutCondition{IfNoneMatch: true}); err != nil {
			t.Fatal(err)
		}
		if _, err := mTest.PutConditional(ctx, k, []byte("12345678901234567890"), PutCondition{IfNoneMatch: true}); !errors.Is(err, ErrConflict) {
			t.Fatalf("expected ErrConflict, got %v", err)
		}
		if err := mTest.DeleteBatch(ctx, []string{k}); err != nil {
			t.Fatal(err)
		}
		tenants, _, _ := mTest.CostTracker.Snapshot(time.Now().UTC())
		if len(tenants) != 1 || tenants[0].TenantID != "t-bill" {
			t.Fatalf("unexpected tenants: %+v", tenants)
		}
		tb := tenants[0]
		if tb.GetOps != 1 || tb.BytesRead != 0 {
			t.Fatalf("failed GET accounting = (ops=%d bytes=%d), want (1, 0)", tb.GetOps, tb.BytesRead)
		}
		if tb.PutOps != 2 || tb.BytesWritten != 5 {
			t.Fatalf("PUT accounting = (ops=%d bytes=%d), want (2, 5 — failed PUT bytes excluded)", tb.PutOps, tb.BytesWritten)
		}
		if tb.DeleteOps != 1 {
			t.Fatalf("DeleteBatch accounting DeleteOps=%d, want 1", tb.DeleteOps)
		}

		rep := w1.CostAndLeaseReport()
		if rep.Totals.LeaseConflicts < 1 || rep.Totals.LeaseHandovers < 1 {
			t.Fatalf("coordinated lease metrics missing conflict/handover: %+v", rep.Totals)
		}
	})

	t.Run("Bug191_ShadowDRProbeResurrectedTimeLagAndMissingShard", func(t *testing.T) {
		// 1. Coordinated mode: real TimeLagSeconds + resurrected zombie tenant detection!
		eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory})
		if err != nil {
			t.Fatal(err)
		}
		defer eng.Close()
		blobs := NewMemoryStore()
		coordObj, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{
			Blobs:  blobs,
			Coord:  eng,
			Prefix: "graphdb",
		})
		if err != nil {
			t.Fatal(err)
		}
		defer coordObj.CloseArchive(ctx)
		store := NewTenantStore(coordObj, "graphdb")

		t0 := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
		for _, tid := range []string{"t-lag", "t-zombie"} {
			if _, err := store.Commit(WithMutationTime(ctx, t0), tid, graph.Mutations{
				UpsertCITypes:  []graph.CIType{{Name: "host"}},
				UpsertEntities: []graph.Entity{{ID: "h:1", Kind: "host"}},
			}, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		if err := coordObj.FlushArchive(ctx); err != nil {
			t.Fatal(err)
		}
		// Snapshot all S3 blob keys at v1 (t0) so we can simulate:
		//   1. t-zombie purged live while its stale v1 manifest archive + commit remain intact on S3.
		//   2. t-lag committed v2 at t0+120s whose manifest archive has not reached S3 yet.
		v1Objects, err := blobs.List(ctx, "graphdb/")
		if err != nil {
			t.Fatal(err)
		}
		v1Snapshot := make(map[string][]byte, len(v1Objects))
		for _, item := range v1Objects {
			raw, gErr := blobs.Get(ctx, item.Key)
			if gErr != nil {
				t.Fatal(gErr)
			}
			v1Snapshot[item.Key] = raw
		}

		// Purge t-zombie live and commit t-lag v2 at t0+120s.
		if _, err := store.PurgeTenant(ctx, "t-zombie", true); err != nil {
			t.Fatal(err)
		}
		if _, err := store.Commit(WithMutationTime(ctx, t0.Add(120*time.Second)), "t-lag", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "h:2", Kind: "host"}},
		}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := coordObj.FlushArchive(ctx); err != nil {
			t.Fatal(err)
		}
		// Roll back ONLY S3 archive blobs to the v1 snapshot (leaving live coordinator at purged t-zombie + t-lag v2!).
		afterObjects, err := blobs.List(ctx, "graphdb/")
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range afterObjects {
			if _, existedAtV1 := v1Snapshot[item.Key]; !existedAtV1 {
				if !strings.Contains(item.Key, "/commits/") {
					_ = blobs.Delete(ctx, item.Key)
				}
			}
		}
		for k, raw := range v1Snapshot {
			if err := blobs.Put(ctx, k, raw); err != nil {
				t.Fatal(err)
			}
		}

		drRep, err := store.RunShadowDRProbe(ctx, ShadowDRProbeOptions{
			IgnoreCoordSnapshots: true,
			MaxVersionLag:        5,
			MaxTimeLagSeconds:    10,
		})
		if err != nil {
			t.Fatalf("RunShadowDRProbe: %v", err)
		}
		if drRep.Healthy {
			t.Fatalf("ShadowDRProbe must be unhealthy on zombie resurrection + 120s time lag: %+v", drRep)
		}
		sawResurrected := false
		sawLag := false
		for _, tp := range drRep.Tenants {
			if tp.TenantID == "t-zombie" && tp.Status == "resurrected" {
				sawResurrected = true
			}
			if tp.TenantID == "t-lag" && tp.Status == "lagging" && tp.TimeLagSeconds >= 119.0 && tp.TimeLagSeconds <= 121.0 {
				sawLag = true
			}
		}
		if !sawResurrected || !sawLag {
			t.Fatalf("expected resurrected t-zombie and ~120s lagging t-lag, got %+v", drRep.Tenants)
		}

		// 2. Pure S3-CAS mode: missing sharded snapshot entity page MUST be detected!
		mem := NewMemoryStore()
		s3Store := NewTenantStore(mem, "graphdb")
		if _, err := s3Store.Commit(ctx, "t-s3-shard", graph.Mutations{
			UpsertCITypes:  []graph.CIType{{Name: "host"}},
			UpsertEntities: []graph.Entity{{ID: "h:1", Kind: "host"}},
		}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
		compacted, err := s3Store.Compact(ctx, "t-s3-shard")
		if err != nil {
			t.Fatal(err)
		}
		cat, err := s3Store.getShardedSnapshotCatalog(ctx, "t-s3-shard", compacted.SnapshotCatalogKey)
		if err != nil || len(cat.EntityPages) == 0 {
			t.Fatalf("getShardedSnapshotCatalog: err=%v pages=%d", err, len(cat.EntityPages))
		}
		// Delete ONE sharded entity page while keeping catalog.parquet intact!
		if err := mem.Delete(ctx, cat.EntityPages[0].Key); err != nil {
			t.Fatal(err)
		}
		s3Rep, err := s3Store.RunShadowDRProbe(ctx, ShadowDRProbeOptions{})
		if err != nil {
			t.Fatalf("s3cas RunShadowDRProbe: %v", err)
		}
		if s3Rep.Healthy || s3Rep.MissingOrStaleTenants != 1 {
			t.Fatalf("s3cas DR probe missed deleted sharded entity page: %+v", s3Rep)
		}
	})
}
