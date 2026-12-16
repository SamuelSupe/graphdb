package storage

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestArch_P0_1_InlineSizeEliminatesS3HeadAndSharesBlockCache(t *testing.T) {
	ctx := context.Background()

	var (
		mu       sync.RWMutex
		blobs    = map[string][]byte{}
		headCnt  atomic.Int64
		getCnt   atomic.Int64
		rangeCnt atomic.Int64
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/bucket/")
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			blobs[key] = body
			mu.Unlock()
			w.Header().Set("ETag", `"etag-`+strconv.Itoa(len(body))+`"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodHead:
			headCnt.Add(1)
			mu.RLock()
			data, ok := blobs[key]
			mu.RUnlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.Header().Set("ETag", `"etag-`+strconv.Itoa(len(data))+`"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			mu.RLock()
			data, ok := blobs[key]
			mu.RUnlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("ETag", `"etag-`+strconv.Itoa(len(data))+`"`)
			if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
				rangeCnt.Add(1)
				spec := strings.TrimPrefix(rng, "bytes=")
				startStr, endStr, _ := strings.Cut(spec, "-")
				start, _ := strconv.Atoi(startStr)
				end, _ := strconv.Atoi(endStr)
				if end >= len(data) {
					end = len(data) - 1
				}
				slice := data[start : end+1]
				w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(slice)
				return
			}
			getCnt.Add(1)
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	cacheDir := t.TempDir()
	cache, err := NewImmutableBlockCache(ImmutableBlockCacheConfig{
		Dir:          cacheDir,
		MaxMemBytes:  4 << 20,
		MaxDiskBytes: 16 << 20,
	})
	if err != nil {
		t.Fatalf("NewImmutableBlockCache: %v", err)
	}

	s3Store, err := NewS3Store(ctx, S3Config{
		Bucket:               "bucket",
		Endpoint:             srv.URL,
		Region:               "us-east-1",
		AccessKeyID:          "test",
		SecretAccessKey:      "test",
		PathStyle:            true,
		RangeBlockBytes:      64 << 10,
		MaxInlineObjectBytes: 32 << 10,
		BlockCache:           cache,
	})
	if err != nil {
		t.Fatalf("NewS3Store: %v", err)
	}

	// 1. Inline immutable object with known size -> 0 HEADs, 1 Range GET, cached on 2nd open.
	smallKey := "graphdb/tenants/t1/snapshots/v1/entity-00.parquet"
	smallData := bytes.Repeat([]byte("A"), 8192)
	mu.Lock()
	blobs[smallKey] = smallData
	mu.Unlock()

	r1, err := s3Store.OpenReader(withObjectSizeHint(ctx, smallKey, int64(len(smallData))), smallKey)
	if err != nil {
		t.Fatalf("OpenReader small with size hint: %v", err)
	}
	got1 := make([]byte, len(smallData))
	_, err = r1.ReadAt(got1, 0)
	_ = r1.Close()
	if err != nil || !bytes.Equal(got1, smallData) {
		t.Fatalf("small read mismatch: err=%v len=%d", err, len(got1))
	}
	if headCnt.Load() != 0 {
		t.Fatalf("expected 0 HEADs with inline size hint, got %d", headCnt.Load())
	}
	if rangeCnt.Load() != 1 {
		t.Fatalf("expected 1 Range GET on cold small read, got %d", rangeCnt.Load())
	}

	// Second open hits ImmutableBlockCache memory tier -> 0 HEADs, 0 extra GETs.
	r2, err := s3Store.OpenReader(withObjectSizeHint(ctx, smallKey, int64(len(smallData))), smallKey)
	if err != nil {
		t.Fatalf("OpenReader small cached: %v", err)
	}
	got2 := make([]byte, len(smallData))
	_, _ = r2.ReadAt(got2, 0)
	_ = r2.Close()
	if !bytes.Equal(got2, smallData) {
		t.Fatalf("cached small read mismatch")
	}
	if headCnt.Load() != 0 || rangeCnt.Load() != 1 || getCnt.Load() != 0 {
		t.Fatalf("expected zero S3 calls on cache hit, got head=%d range=%d get=%d", headCnt.Load(), rangeCnt.Load(), getCnt.Load())
	}

	// 2. Large immutable object (> MaxInlineObjectBytes) -> 0 HEADs, Range tail + block cached across fresh readers & cold-mem disk tier!
	largeKey := "graphdb/tenants/t1/indexes/parquet/versions/v1/edges.parquet"
	largeData := make([]byte, 192<<10)
	for i := range largeData {
		largeData[i] = byte(i % 251)
	}
	mu.Lock()
	blobs[largeKey] = largeData
	mu.Unlock()

	lr1, err := s3Store.OpenReaderWithSize(ctx, largeKey, int64(len(largeData)))
	if err != nil {
		t.Fatalf("OpenReaderWithSize large: %v", err)
	}
	tailBuf := make([]byte, 1024)
	if _, err := lr1.ReadAt(tailBuf, int64(len(largeData)-1024)); err != nil {
		t.Fatalf("ReadAt tail: %v", err)
	}
	if !bytes.Equal(tailBuf, largeData[len(largeData)-1024:]) {
		t.Fatalf("tail bytes mismatch")
	}
	headBuf := make([]byte, 4096)
	if _, err := lr1.ReadAt(headBuf, 0); err != nil {
		t.Fatalf("ReadAt head: %v", err)
	}
	if !bytes.Equal(headBuf, largeData[:4096]) {
		t.Fatalf("head bytes mismatch")
	}
	_ = lr1.Close()
	if headCnt.Load() != 0 {
		t.Fatalf("expected 0 HEADs on large ranged open with size, got %d", headCnt.Load())
	}
	rangesAfterFirst := rangeCnt.Load()

	// Create a brand new cache instance pointing to the same NVMe/disk dir (empty RAM) to verify disk tier hit!
	diskOnlyCache, err := NewImmutableBlockCache(ImmutableBlockCacheConfig{
		Dir:          cacheDir,
		MaxMemBytes:  4 << 20,
		MaxDiskBytes: 16 << 20,
	})
	if err != nil {
		t.Fatalf("NewImmutableBlockCache reload: %v", err)
	}
	s3Store2, err := NewS3Store(ctx, S3Config{
		Bucket:               "bucket",
		Endpoint:             srv.URL,
		Region:               "us-east-1",
		AccessKeyID:          "test",
		SecretAccessKey:      "test",
		PathStyle:            true,
		RangeBlockBytes:      64 << 10,
		MaxInlineObjectBytes: 32 << 10,
		BlockCache:           diskOnlyCache,
	})
	if err != nil {
		t.Fatalf("NewS3Store2: %v", err)
	}
	lr2, err := s3Store2.OpenReaderWithSize(ctx, largeKey, int64(len(largeData)))
	if err != nil {
		t.Fatalf("OpenReaderWithSize disk hit: %v", err)
	}
	tailBuf2 := make([]byte, 1024)
	headBuf2 := make([]byte, 4096)
	if _, err := lr2.ReadAt(tailBuf2, int64(len(largeData)-1024)); err != nil {
		t.Fatalf("ReadAt tail disk hit: %v", err)
	}
	if _, err := lr2.ReadAt(headBuf2, 0); err != nil {
		t.Fatalf("ReadAt head disk hit: %v", err)
	}
	_ = lr2.Close()
	if !bytes.Equal(tailBuf2, tailBuf) || !bytes.Equal(headBuf2, headBuf) {
		t.Fatalf("disk tier returned mismatched bytes")
	}
	if rangeCnt.Load() != rangesAfterFirst || headCnt.Load() != 0 {
		t.Fatalf("expected disk tier hit with 0 extra S3 calls, got range=%d (was %d) head=%d", rangeCnt.Load(), rangesAfterFirst, headCnt.Load())
	}
	st := diskOnlyCache.Stats()
	if st.DiskHits < 2 {
		t.Fatalf("expected >= 2 disk hits, got %+v", st)
	}

	// A reader opened before a purge may finish its pinned read. It
	// cannot repopulate a removed range or discard unrelated objects.
	late, err := s3Store.OpenReaderWithSize(ctx, largeKey, int64(len(largeData)))
	if err != nil {
		t.Fatal(err)
	}
	cache.InvalidateKey(largeKey)
	defer late.Close()
	if _, err := late.ReadAt(headBuf, 64<<10); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(headBuf, largeData[64<<10:64<<10+len(headBuf)]) {
		t.Fatal("mismatched middle block")
	}
	reopened, err := NewImmutableBlockCache(ImmutableBlockCacheConfig{Dir: cacheDir, MaxDiskBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	for name, tier := range map[string]*ImmutableBlockCache{"live": cache, "reopened": reopened} {
		for _, idx := range []int64{0, 1} {
			if _, ok := tier.GetBlock(largeKey, idx, 64<<10); ok {
				t.Errorf("%s served invalidated block %d", name, idx)
			}
		}
		if _, ok := tier.GetTail(largeKey, 128<<10, 192<<10); ok {
			t.Errorf("%s served invalidated tail", name)
		}
		if b, ok := tier.GetObject(smallKey); !ok || !bytes.Equal(b, smallData) {
			t.Errorf("%s lost unrelated object", name)
		}
	}

	// 3. Mutable control-plane keys MUST NEVER be cached by ImmutableBlockCache.
	ctrlKey := "graphdb/tenants/t1/control/manifest.parquet"
	cache.PutObject(ctrlKey, []byte("v1"))
	if _, ok := cache.GetObject(ctrlKey); ok {
		t.Fatalf("mutable control-plane key %q must never be cached in ImmutableBlockCache", ctrlKey)
	}
}

func TestImmutableBlockCacheMemoryBudget(t *testing.T) {
	const budget = 256 << 10
	const prefix = "p/tenants/t/commits/"
	cfg := ImmutableBlockCacheConfig{Dir: t.TempDir(), MaxMemBytes: budget, MaxItemBytes: budget / 4}
	cache, err := NewImmutableBlockCache(cfg)
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("a"), budget/4)
	keys := make([]string, 32)
	var writes sync.WaitGroup
	for i := range keys {
		key := fmt.Sprintf("%s%d.parquet", prefix, i)
		keys[i] = key
		writes.Go(func() { cache.PutObject(key, payload) })
	}
	writes.Wait()
	if st := cache.Stats(); st.MemBytes > budget || st.MemEntries == 0 {
		t.Fatalf("memory budget %d after concurrent writes: %+v", budget, st)
	}

	// A cold restart with a smaller memory budget can still read all disk entries.
	cfg.MaxMemBytes = int64(len(payload))
	cold, err := NewImmutableBlockCache(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range keys {
		if got, ok := cold.GetObject(key); !ok || !bytes.Equal(got, payload) {
			t.Fatalf("failed to reload %q", key)
		}
	}
	if st := cold.Stats(); st.MemBytes != cfg.MaxMemBytes || st.MemEntries != 1 {
		t.Fatalf("expected one full-size item after disk promotion: %+v", st)
	}
	cold.InvalidatePrefix(prefix)
	if st := cold.Stats(); st.MemBytes != 0 || st.MemEntries != 0 || st.DiskEntries != 0 {
		t.Fatalf("cache still retains invalidated data: %+v", st)
	}
}

func TestArch_P0_1_InlineSizeRoundTripManifestSnapshotAndIndexCatalog(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "graphdb")
	now := time.Now().UTC().Truncate(time.Microsecond)

	// 1. Manifest CommitSegmentRef.Size round-trip
	m := Manifest{
		LayoutVersion: CurrentObjectLayoutVersion,
		TenantID:      "t1",
		Version:       3,
		HeadCommitID:  "c3",
		UpdatedAt:     now,
		CommitSegments: []CommitSegmentRef{{
			Key:          "graphdb/tenants/t1/commits/segments/seg-1-3.parquet",
			Codec:        commitSegmentCodecParquet,
			FirstVersion: 1,
			LastVersion:  3,
			Count:        3,
			ContentHash:  "abc123",
			Size:         4096,
		}},
	}
	rawM, err := marshalParquetManifest(ctx, m)
	if err != nil {
		t.Fatalf("marshalParquetManifest: %v", err)
	}
	decM, err := decodeParquetManifest(ctx, rawM)
	if err != nil {
		t.Fatalf("decodeParquetManifest: %v", err)
	}
	if len(decM.CommitSegments) != 1 || decM.CommitSegments[0].Size != 4096 {
		t.Fatalf("decoded CommitSegmentRef.Size = %+v, want 4096", decM.CommitSegments)
	}

	// 2. End-to-end ShardedSnapshotCatalog + IndexCatalog populate inline Size > 0
	if _, err := store.Commit(ctx, "t1", graph.Mutations{
		UpsertCITypes:       []graph.CIType{{Name: "service", Fields: map[string]graph.FieldSpec{"env": {Type: "string", Indexed: true}}}},
		UpsertRelationTypes: []graph.RelationType{{Name: "calls", FromKind: "service", ToKind: "service"}},
		UpsertEntities: []graph.Entity{
			{ID: "svc-1", Kind: "service", Fields: map[string]any{"env": "prod"}},
			{ID: "svc-2", Kind: "service", Fields: map[string]any{"env": "prod"}},
		},
		UpsertEdges: []graph.Edge{{ID: "e-1", Type: "calls", From: "svc-1", To: "svc-2"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if _, err := store.Compact(ctx, "t1"); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	snapCat, _, err := store.CurrentShardedSnapshotCatalog(ctx, "t1")
	if err != nil {
		t.Fatalf("CurrentShardedSnapshotCatalog: %v", err)
	}
	if len(snapCat.EntityPages) == 0 || snapCat.EntityPages[0].Size <= 0 {
		t.Fatalf("expected SnapshotEntityPageSpec.Size > 0, got %+v", snapCat.EntityPages)
	}
	if len(snapCat.EdgeShards) == 0 || snapCat.EdgeShards[0].Size <= 0 {
		t.Fatalf("expected SnapshotEdgeShardSpec.Size > 0, got %+v", snapCat.EdgeShards)
	}

	idxCat, err := store.RebuildIndexes(ctx, "t1")
	if err != nil {
		t.Fatalf("RebuildIndexes: %v", err)
	}
	if len(idxCat.EntityPages) == 0 || len(idxCat.EntityPages[0].Objects) == 0 || idxCat.EntityPages[0].Objects[0].Size <= 0 {
		t.Fatalf("expected IndexCatalog EntityPage Object Size > 0, got %+v", idxCat.EntityPages)
	}
	// Reload from storage to confirm Parquet persistence of object_size column.
	reloadedCat, err := store.GetIndexCatalog(ctx, "t1")
	if err != nil {
		t.Fatalf("GetIndexCatalog: %v", err)
	}
	if len(reloadedCat.EntityPages) == 0 || len(reloadedCat.EntityPages[0].Objects) == 0 || reloadedCat.EntityPages[0].Objects[0].Size <= 0 {
		t.Fatalf("reloaded IndexCatalog EntityPage Object Size = %+v, want > 0", reloadedCat.EntityPages)
	}
}

func TestImmutableBlockCacheLateReadAfterInvalidation(t *testing.T) {
	const prefix = "p/tenants/t/indexes/parquet/versions/v3/"
	const key = prefix + "entities/packs/00.parquet"
	for _, op := range []string{"repair", "prefix"} {
		t.Run(op, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			objects := &pausedCatalogResponse{MemoryStore: NewMemoryStore(), key: key, read: make(chan struct{}), release: make(chan struct{})}
			cfg := ImmutableBlockCacheConfig{MaxMemBytes: 1 << 20, Dir: t.TempDir()}
			cache, err := NewImmutableBlockCache(cfg)
			if err != nil {
				t.Fatal(err)
			}
			origin, err := objects.PutConditional(ctx, key, []byte("first"), PutCondition{IfNoneMatch: true})
			if err != nil {
				t.Fatal(err)
			}
			store := NewImmutableCacheObjectStore(objects, cache)
			objects.armed.Store(true)
			done := make(chan error, 1)
			go func() { _, _, err := store.GetWithMeta(ctx, key); done <- err }()
			select {
			case <-objects.read:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if op == "repair" {
				_, err = store.PutConditional(ctx, key, []byte("second"), PutCondition{IfMatch: origin.ETag})
			} else {
				err = objects.Put(ctx, key, []byte("second"))
				cache.InvalidatePrefix(prefix)
			}
			close(objects.release)
			if err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			cold, err := NewImmutableBlockCache(cfg)
			if err != nil {
				t.Fatal(err)
			}
			for tier, bc := range map[string]*ImmutableBlockCache{"memory": cache, "reopened": cold} {
				if d, ok := bc.GetObject(key); ok && string(d) != "second" {
					t.Errorf("%s served old bytes after %s", tier, op)
				}
			}
			got, _, err := store.GetWithMeta(ctx, key)
			if err != nil || string(got) != "second" {
				t.Errorf("next read = %q, %v", got, err)
			}
		})
	}
}

func TestImmutableBlockCacheUntaggedReplacement(t *testing.T) {
	const key = "p/tenants/t/indexes/parquet/versions/v3/entities/packs/00.parquet"
	cfg := ImmutableBlockCacheConfig{MaxMemBytes: 1 << 20, Dir: t.TempDir()}
	cache, err := NewImmutableBlockCache(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cache.PutObjectWithETag(key, []byte("old"), "initial")
	cache.PutObject(key, []byte("new"))
	cold, err := NewImmutableBlockCache(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for tier, bc := range map[string]*ImmutableBlockCache{"memory": cache, "reopened": cold} {
		if got, etag, ok := bc.GetObjectWithETag(key); !ok || string(got) != "new" || etag != "" {
			t.Errorf("%s returned %q with ETag %q, hit=%v", tier, got, etag, ok)
		}
	}
}

func TestS3StoreAmbiguousRepairUsesOrigin(t *testing.T) {
	ctx := t.Context()
	const key = "p/tenants/t/indexes/parquet/versions/v3/entities/packs/00.parquet"
	origin := newFakeS3Server(t, "bucket", false)
	cache, err := NewImmutableBlockCache(ImmutableBlockCacheConfig{MaxMemBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	store := origin.newStore(t, func(c *S3Config) { c.BlockCache = cache })
	old, err := store.PutConditional(ctx, key, []byte("old"), PutCondition{IfNoneMatch: true})
	if err != nil {
		t.Fatal(err)
	}
	// A stale local copy happens to match the proposed repair. S3 rejects
	// the write, so the caller must not be told that the ETag advanced.
	cache.PutObjectWithETag(key, []byte("replacement"), "cached")
	origin.failPutPrefix.Store(key)
	if meta, err := store.PutConditional(ctx, key, []byte("replacement"), PutCondition{IfMatch: old.ETag}); err == nil {
		t.Fatalf("failed repair reported success with ETag %q", meta.ETag)
	}
	got, meta, err := store.GetWithMeta(ctx, key)
	if err != nil || string(got) != "old" || meta.ETag != old.ETag {
		t.Fatalf("post-repair GET returned %q, %q, %v", got, meta.ETag, err)
	}
}
