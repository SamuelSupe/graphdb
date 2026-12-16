package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type gcReceiptReadProbe struct {
	ObjectStore
	key         string
	opens, gets atomic.Int64
	bytes       atomic.Int64
	openErr     error
	wrap        func(fileReader) fileReader
}

func (s *gcReceiptReadProbe) UnwrapObjectStore() ObjectStore { return s.ObjectStore }
func (s *gcReceiptReadProbe) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	if key == s.key {
		s.gets.Add(1)
	}
	return s.ObjectStore.GetWithMeta(ctx, key)
}
func (s *gcReceiptReadProbe) OpenReader(ctx context.Context, key string) (fileReader, error) {
	if key == s.key {
		s.opens.Add(1)
		if s.openErr != nil {
			return nil, s.openErr
		}
	}
	r, err := openFileReader(ctx, s.ObjectStore, key)
	if err != nil {
		return nil, err
	}
	if key != s.key {
		return r, nil
	}
	r = &gcReceiptReadCounter{fileReader: r, bytes: &s.bytes}
	if s.wrap != nil {
		r = s.wrap(r)
	}
	return r, nil
}

type gcReceiptReadCounter struct {
	fileReader
	bytes *atomic.Int64
}

func (r *gcReceiptReadCounter) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.fileReader.ReadAt(p, off)
	r.bytes.Add(int64(n))
	return n, err
}

type gcReceiptReadFault struct {
	fileReader
	failure error
	footer  bool
	cancel  context.CancelFunc
}

func (r *gcReceiptReadFault) ReadAt(p []byte, off int64) (int, error) {
	if (r.footer && off > 0) || (!r.footer && off == 0 && len(p) > 4) {
		if r.cancel != nil {
			r.cancel()
		}
		return 0, r.failure
	}
	return r.fileReader.ReadAt(p, off)
}

func newGCReceiptReadFixture(t testing.TB) (*TenantStore, *MemoryStore, *gcReceiptReadProbe, *WriterObjectCache) {
	t.Helper()
	files := NewMemoryStore()
	cache := NewWriterObjectCache(files, WriterObjectCacheConfig{MaxBytes: 8 << 20, MaxKeys: 100})
	probe := &gcReceiptReadProbe{ObjectStore: cache}
	store := NewTenantStore(probe, "test")
	return store, files, probe, cache
}

func readGCReceiptForTest(store *TenantStore, ctx context.Context, key string, cutoff time.Time, enabled bool) (gcIngestReceiptRead, error) {
	return store.readIngestReceiptForGC(ctx, "tenant-a", ObjectInfo{Key: key}, cutoff, GCOptions{UseReceiptHints: enabled}, newGCCheckpointRunner(GCOptions{}))
}

func TestLocalReceiptReaderRetainsWithoutPayloadCacheAndRechecksTTL(t *testing.T) {
	store, files, probe, cache := newGCReceiptReadFixture(t)
	ctx := context.Background()
	now := time.Now().UTC()
	record := receiptGCFixture("retained", now.Add(-2*time.Hour))
	key := store.ingestBatchKey("tenant-a", record.Request.Source, record.Request.CollectorID, record.Request.BatchID)
	probe.key = key
	data := retentionReceiptFixture(t, record, "current")
	if err := files.Put(ctx, key, data); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		read, err := readGCReceiptForTest(store, ctx, key, now.Add(-36*time.Hour), true)
		if err != nil || !read.retained || read.invalid {
			t.Fatalf("pass %d: %+v %v", i, read, err)
		}
	}
	if probe.opens.Load() != 1 || probe.gets.Load() != 0 {
		t.Fatalf("hint hit performed IO: opens=%d gets=%d", probe.opens.Load(), probe.gets.Load())
	}
	if probe.bytes.Load() >= int64(len(data)) {
		t.Fatalf("retention read entire payload: read=%d size=%d", probe.bytes.Load(), len(data))
	}
	cache.mu.Lock()
	_, filled := cache.objects[key]
	cache.mu.Unlock()
	if filled {
		t.Fatal("retained receipt polluted normal writer payload cache")
	}

	// A shorter policy must bypass the previous keep hint immediately.
	read, err := readGCReceiptForTest(store, ctx, key, now.Add(-time.Hour), true)
	if err != nil || read.retained || read.invalid || read.meta.ETag != sha256Hex(data) || read.record.Request.BatchID != record.Request.BatchID {
		t.Fatalf("shortened TTL did not fully validate original bytes: %+v %v", read, err)
	}
	if probe.opens.Load() != 2 || probe.gets.Load() != 0 {
		t.Fatalf("unexpected read path: opens=%d gets=%d", probe.opens.Load(), probe.gets.Load())
	}
	cache.mu.Lock()
	_, filled = cache.objects[key]
	cache.mu.Unlock()
	if filled {
		t.Fatal("expired receipt polluted normal writer payload cache")
	}
	if !store.expiredSuccessfulIngestReceipt("tenant-a", key, read.record, now.Add(-time.Hour)) {
		t.Fatal("valid expired receipt no longer eligible")
	}
}

func TestLocalReceiptReaderRetainsCompletionBoundary(t *testing.T) {
	store, files, probe, _ := newGCReceiptReadFixture(t)
	ctx := context.Background()
	finished := time.Now().UTC().Add(-time.Hour)
	record := receiptGCFixture("boundary", finished)
	key := store.ingestBatchKey("tenant-a", "agent", "collector-a", "boundary")
	probe.key = key
	if err := files.Put(ctx, key, retentionReceiptFixture(t, record, "current")); err != nil {
		t.Fatal(err)
	}
	for _, cutoff := range []time.Time{finished.Add(-time.Second), finished} {
		read, err := readGCReceiptForTest(store, ctx, key, cutoff, true)
		if err != nil || !read.retained {
			t.Fatalf("boundary must be retained: %+v %v", read, err)
		}
	}
	read, err := readGCReceiptForTest(store, ctx, key, finished.Add(time.Nanosecond), true)
	if err != nil || read.retained || read.invalid {
		t.Fatalf("expired boundary did not decode: %+v %v", read, err)
	}
}

// Legacy row-only hints retain safely but are not treated as a timestamp proof
// that can survive later scans without re-reading the object.
func TestLocalReceiptReaderDoesNotCacheUnknownCompletionHint(t *testing.T) {
	for _, mode := range []string{"no-statistics", "mixed-footer", "unfinished"} {
		t.Run(mode, func(t *testing.T) {
			store, files, probe, _ := newGCReceiptReadFixture(t)
			ctx := context.Background()
			now := time.Now().UTC()
			record := receiptGCFixture(mode, now)
			fixtureMode := mode
			if mode == "unfinished" {
				record.FinishedAt = time.Time{}
				fixtureMode = "current"
			}
			key := store.ingestBatchKey("tenant-a", "agent", "collector-a", mode)
			probe.key = key
			if err := files.Put(ctx, key, retentionReceiptFixture(t, record, fixtureMode)); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 2; i++ {
				read, err := readGCReceiptForTest(store, ctx, key, now.Add(-time.Hour), true)
				if err != nil || !read.retained || read.invalid {
					t.Fatalf("pass %d: %+v %v", i, read, err)
				}
			}
			if probe.opens.Load() != 2 {
				t.Fatalf("unknown timestamp cached: opens=%d", probe.opens.Load())
			}
			store.ingestReceiptHints.mu.Lock()
			cached := len(store.ingestReceiptHints.entries)
			store.ingestReceiptHints.mu.Unlock()
			if cached != 0 {
				t.Fatalf("unknown timestamp left %d hints", cached)
			}
		})
	}
}

func TestLocalReceiptGCReaderPreservesValidationAndWAL(t *testing.T) {
	for _, mode := range []string{"current", "no-statistics", "metadata-later", "mixed-footer", "bad-hash", "foreign-tenant", "failed", "failure-details", "unfinished", "active-wal", "corrupt-header", "corrupt-footer"} {
		t.Run(mode, func(t *testing.T) {
			store, files, probe, _ := newGCReceiptReadFixture(t)
			ctx := context.Background()
			record := receiptGCFixture(mode, time.Now().UTC().Add(-2*time.Hour))
			putReceiptGCCollectorStatus(t, store, record)
			switch mode {
			case "foreign-tenant":
				record.TenantID = "tenant-b"
			case "failed":
				record.Result.Failed = 1
			case "failure-details":
				record.Result.Failures = []IngestFailure{{Index: 0, Error: "failed"}}
			case "unfinished":
				record.FinishedAt = time.Time{}
			case "active-wal":
				store.setIngestReceiptGCGuard(func(string, IngestRequest) bool { return true })
			case "corrupt-header":
				// A recent footer would take the retain shortcut unless the
				// file header is checked before trusting its timestamp.
				record.FinishedAt = time.Now().UTC()
				record.StartedAt = record.FinishedAt.Add(-time.Second)
			}
			fixtureMode := "current"
			if mode == "no-statistics" || mode == "metadata-later" || mode == "mixed-footer" || mode == "bad-hash" {
				fixtureMode = mode
			}
			data := retentionReceiptFixture(t, record, fixtureMode)
			if mode == "corrupt-header" {
				copy(data[:4], "FAIL")
			}
			if mode == "corrupt-footer" {
				copy(data[len(data)-4:], "FAIL")
			}
			key := store.ingestBatchKey("tenant-a", "agent", "collector-a", mode)
			probe.key = key
			if err := files.Put(ctx, key, data); err != nil {
				t.Fatal(err)
			}
			report, err := store.RunGC(ctx, "tenant-a", GCOptions{UseReceiptHints: true, IngestReceiptMaxAge: time.Hour})
			if err != nil {
				t.Fatal(err)
			}
			wantDeleted := mode == "current" || mode == "no-statistics" || mode == "metadata-later" || mode == "mixed-footer"
			_, getErr := files.Get(ctx, key)
			if wantDeleted && (report.DeletedIngestReceipts != 1 || !errors.Is(getErr, ErrNotFound)) ||
				!wantDeleted && (report.DeletedIngestReceipts != 0 || getErr != nil) {
				t.Fatalf("safety changed: mode=%s report=%+v get=%v", mode, report, getErr)
			}
			if probe.opens.Load() < 1 || probe.gets.Load() != 0 {
				t.Fatalf("optimization not exercised: opens=%d gets=%d", probe.opens.Load(), probe.gets.Load())
			}
		})
	}
}

type localReceiptReplaceStore struct {
	*gcReceiptReadProbe
	replacement []byte
	replaced    bool
	condition   PutCondition
}

func (s *localReceiptReplaceStore) DeleteConditional(ctx context.Context, key string, condition PutCondition) error {
	if key == s.key && !s.replaced {
		s.replaced, s.condition = true, condition
		if err := s.ObjectStore.Put(ctx, key, s.replacement); err != nil {
			return err
		}
	}
	return s.ObjectStore.DeleteConditional(ctx, key, condition)
}

func TestLocalReceiptGCReaderProtectsConcurrentReplacement(t *testing.T) {
	_, files, probe, _ := newGCReceiptReadFixture(t)
	ctx := context.Background()
	old := receiptGCFixture("replace", time.Now().UTC().Add(-2*time.Hour))
	fresh := receiptGCFixture("replace", time.Now().UTC())
	objects := &localReceiptReplaceStore{gcReceiptReadProbe: probe, replacement: retentionReceiptFixture(t, fresh, "current")}
	store := NewTenantStore(objects, "test")
	key := store.ingestBatchKey("tenant-a", "agent", "collector-a", "replace")
	probe.key = key
	putReceiptGCCollectorStatus(t, store, old)
	oldData := retentionReceiptFixture(t, old, "current")
	if err := files.Put(ctx, key, oldData); err != nil {
		t.Fatal(err)
	}
	report, err := store.RunGC(ctx, "tenant-a", GCOptions{UseReceiptHints: true, IngestReceiptMaxAge: time.Hour})
	if err != nil || report.DeletedIngestReceipts != 0 || !objects.replaced || objects.condition.IfMatch != sha256Hex(oldData) {
		t.Fatalf("conditional race failed: report=%+v condition=%+v err=%v", report, objects.condition, err)
	}
	data, err := files.Get(ctx, key)
	if err != nil || sha256Hex(data) != sha256Hex(objects.replacement) {
		t.Fatalf("replacement lost: %v", err)
	}
}

type gcReceiptBeforeRead struct {
	fileReader
	once   sync.Once
	action func() error
	err    error
}

func (r *gcReceiptBeforeRead) ReadAt(p []byte, off int64) (int, error) {
	r.once.Do(func() { r.err = r.action() })
	if r.err != nil {
		return 0, r.err
	}
	return r.fileReader.ReadAt(p, off)
}

func TestLocalReceiptReaderRejectsHintFromReplacedOpenFile(t *testing.T) {
	store, files, probe, _ := newGCReceiptReadFixture(t)
	ctx := context.Background()
	now := time.Now().UTC()
	old := receiptGCFixture("replacement-during-read", now)
	replacement := receiptGCFixture(old.Request.BatchID, now.Add(-2*time.Hour))
	replacement.Result.Version = 7
	key := store.ingestBatchKey("tenant-a", "agent", "collector-a", old.Request.BatchID)
	probe.key = key
	if err := files.Put(ctx, key, retentionReceiptFixture(t, old, "current")); err != nil {
		t.Fatal(err)
	}
	replacementData := retentionReceiptFixture(t, replacement, "current")
	var changed atomic.Bool
	probe.wrap = func(source fileReader) fileReader {
		return &gcReceiptBeforeRead{fileReader: source, action: func() error {
			if changed.CompareAndSwap(false, true) {
				// OpenReader already pinned the old snapshot. Replacing its key
				// invalidates the lease before that old reader returns its footer.
				if err := files.Put(ctx, key, replacementData); err != nil {
					return err
				}
				store.localFileChanged(key)
				return nil
			}
			return nil
		}}
	}
	read, err := readGCReceiptForTest(store, ctx, key, now.Add(-time.Hour), true)
	if err != nil || !read.retained || !changed.Load() {
		t.Fatalf("old immutable fd not exercised: %+v %v", read, err)
	}
	store.ingestReceiptHints.mu.Lock()
	cached := len(store.ingestReceiptHints.entries)
	store.ingestReceiptHints.mu.Unlock()
	if cached != 0 {
		t.Fatalf("stale read refilled %d hints after replacement", cached)
	}
	read, err = readGCReceiptForTest(store, ctx, key, now.Add(-time.Hour), true)
	if err != nil || read.retained || read.invalid || read.record.Result.Version != 7 || !read.record.FinishedAt.Equal(replacement.FinishedAt) || read.meta.ETag != sha256Hex(replacementData) {
		t.Fatalf("next scan failed to read replacement: %+v %v", read, err)
	}
	if probe.opens.Load() != 2 {
		t.Fatalf("next scan used stale hint: opens=%d", probe.opens.Load())
	}
}

func TestReceiptReaderHintsModeBoundary(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	probe := &gcReceiptReadProbe{ObjectStore: objects}
	store := NewTenantStore(probe, "test")
	record := receiptGCFixture("manual", time.Now().UTC())
	key := store.ingestBatchKey("tenant-a", "agent", "collector-a", "manual")
	probe.key = key
	if err := objects.Put(ctx, key, retentionReceiptFixture(t, record, "current")); err != nil {
		t.Fatal(err)
	}
	read, err := readGCReceiptForTest(store, ctx, key, time.Now().UTC().Add(-time.Hour), false)
	if err != nil || !read.retained || probe.opens.Load() != 0 || probe.gets.Load() != 1 {
		t.Fatalf("manual mode used hints: %+v opens=%d gets=%d err=%v", read, probe.opens.Load(), probe.gets.Load(), err)
	}
}

func TestLocalReceiptReaderErrorsAndCancellation(t *testing.T) {
	readErr := errors.New("receipt disk read failed")
	for _, mode := range []string{"open", "footer", "payload", "canceled", "cancel-footer", "missing"} {
		t.Run(mode, func(t *testing.T) {
			store, files, probe, _ := newGCReceiptReadFixture(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			record := receiptGCFixture(mode, time.Now().UTC().Add(-2*time.Hour))
			key := store.ingestBatchKey("tenant-a", "agent", "collector-a", mode)
			probe.key = key
			if mode != "missing" {
				if err := files.Put(ctx, key, retentionReceiptFixture(t, record, "current")); err != nil {
					t.Fatal(err)
				}
			}
			wantErr := readErr
			switch mode {
			case "open":
				probe.openErr = readErr
			case "footer", "payload", "cancel-footer":
				probe.wrap = func(r fileReader) fileReader {
					fault := &gcReceiptReadFault{fileReader: r, failure: readErr, footer: mode != "payload"}
					if mode == "cancel-footer" {
						fault.cancel, fault.failure = cancel, context.Canceled
					}
					return fault
				}
				if mode == "cancel-footer" {
					wantErr = context.Canceled
				}
			case "canceled":
				cancel()
				wantErr = context.Canceled
			case "missing":
				wantErr = ErrNotFound
			}
			_, err := readGCReceiptForTest(store, ctx, key, time.Now().UTC().Add(-time.Hour), true)
			if !errors.Is(err, wantErr) {
				t.Fatalf("error swallowed: got=%v want=%v", err, wantErr)
			}
			store.ingestReceiptHints.mu.Lock()
			cached := len(store.ingestReceiptHints.entries)
			store.ingestReceiptHints.mu.Unlock()
			if cached != 0 {
				t.Fatalf("failed read left %d hint entries", cached)
			}
		})
	}
}

func BenchmarkGCReceiptReader(b *testing.B) {
	for _, age := range []string{"retained", "expired"} {
		for _, path := range []string{"baseline", "cold", "warm"} {
			if age == "expired" && path == "warm" {
				continue
			}
			b.Run(fmt.Sprintf("%s/%s", age, path), func(b *testing.B) {
				store, files, probe, _ := newGCReceiptReadFixture(b)
				ctx := context.Background()
				now := time.Now().UTC()
				finished := now.Add(-time.Minute)
				if age == "expired" {
					finished = now.Add(-2 * time.Hour)
				}
				record := receiptGCFixture("benchmark", finished)
				for i := 0; i < 100; i++ {
					item := ingestEntityRequest("benchmark", fmt.Sprintf("host:benchmark-%d", i)).Items[0]
					record.Request.Items = append(record.Request.Items, item)
				}
				key := store.ingestBatchKey("tenant-a", "agent", "collector-a", "benchmark")
				probe.key = key
				if err := files.Put(ctx, key, retentionReceiptFixture(b, record, "current")); err != nil {
					b.Fatal(err)
				}
				// Avoid timing file writes or fixture serialization.
				if path == "warm" {
					if _, err := readGCReceiptForTest(store, ctx, key, now.Add(-time.Hour), true); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if path == "cold" {
						store.ingestReceiptHints.invalidate(key)
					}
					read, err := readGCReceiptForTest(store, ctx, key, now.Add(-time.Hour), path != "baseline")
					if err != nil || read.invalid || read.retained != (age == "retained") {
						b.Fatalf("read=%+v err=%v", read, err)
					}
				}
			})
		}
	}
}

var _ io.ReaderAt = (*gcReceiptReadCounter)(nil)

func TestS3ReceiptCleanupUsesPublishedETagAfterPayloadEviction(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	store, files, probe, cache := newGCReceiptReadFixture(t)
	store.s3IngestOptimizations = true
	if _, err := store.InitTenant(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	record := receiptGCFixture("published", time.Now().UTC().Add(-time.Minute))
	key := store.ingestBatchKey(tenant, record.Request.Source, record.Request.CollectorID, record.Request.BatchID)
	probe.key = key
	putReceiptGCCollectorStatus(t, store, record)
	if err := store.saveIngestBatch(ctx, tenant, record); err != nil {
		t.Fatal(err)
	}
	cache.ClearPrefix(key)
	options := GCOptions{IngestReceiptMaxAge: time.Hour, SkipSnapshotCleanup: true}
	report, err := store.RunMaintenanceGC(ctx, tenant, options)
	if err != nil || report.DeletedIngestReceipts != 0 || probe.opens.Load()+probe.gets.Load() != 0 {
		t.Fatalf("fresh published object required additional reads: %+v opens=%d gets=%d err=%v", report, probe.opens.Load(), probe.gets.Load(), err)
	}
	// Bypass the writer cache. An unrelated replacement must not inherit
	// the newer completion timestamp of the original receipt.
	old := record
	old.FinishedAt = record.FinishedAt.Add(-2 * time.Hour)
	old.StartedAt = old.FinishedAt.Add(-time.Second)
	if err := files.Put(ctx, key, retentionReceiptFixture(t, old, "current")); err != nil {
		t.Fatal(err)
	}
	report, err = store.RunMaintenanceGC(ctx, tenant, options)
	if err != nil || report.DeletedIngestReceipts != 1 || probe.opens.Load() != 1 {
		t.Fatalf("changed ETag did not force validation: %+v opens=%d err=%v", report, probe.opens.Load(), err)
	}
}
