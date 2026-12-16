package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func receiptBufferPoolUsage(p *gcReceiptBufferPool) (owned, blocks int) {
	return p.poolBudget().snapshot()
}

func waitGCReceiptBufferBudget(t *testing.T, p *gcReceiptBufferPool, wantBytes int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		// sync.Pool can retain a victim generation across one GC. Cleanups run
		// asynchronously; do not assume that either GC completion runs them.
		runtime.GC()
		if owned, _ := receiptBufferPoolUsage(p); owned == wantBytes {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	owned, blocks := receiptBufferPoolUsage(p)
	t.Fatalf("GC did not release pool accounting: bytes=%d blocks=%d want=%d", owned, blocks, wantBytes)
}

func TestGCReceiptBufferPoolBoundsBorrowedAndIdle(t *testing.T) {
	p := &gcReceiptBufferPool{maxBytes: 12 << 10, maxBlock: 8 << 10}
	a := p.acquire(4097)
	b := p.acquire(100)
	c := p.acquire(4097) // Both existing blocks are borrowed; do not wait.
	if a.pool == nil || b.pool == nil || c.pool != nil || cap(c.data) != 4097 {
		t.Fatal("pool exhaustion did not use exact-size unpooled fallback")
	}
	if owned, blocks := receiptBufferPoolUsage(p); owned != 12<<10 || blocks != 2 {
		t.Fatalf("borrowed capacity not charged: owned=%d blocks=%d", owned, blocks)
	}
	large := p.acquire(8193)
	if large.pool != nil || cap(large.data) != 8193 {
		t.Fatal("oversized block was retained or rounded up")
	}
	a.release()
	a.release() // Clearing the lease prevents accidental double release.
	b.release()
	c.release()
	large.release()
	if owned, blocks := receiptBufferPoolUsage(p); owned > 12<<10 || blocks > 2 {
		t.Fatalf("unexpected retained capacity: owned=%d blocks=%d", owned, blocks)
	}
	again := p.acquire(8192)
	if len(again.data) != 8192 || cap(again.data) != 8192 {
		t.Fatal("size class changed requested size")
	}
	again.release()
	// A nil/disabled pool is the baseline and must not retain even tiny reads.
	for _, disabled := range []*gcReceiptBufferPool{nil, {}} {
		lease := disabled.acquire(17)
		if len(lease.data) != 17 || cap(lease.data) != 17 || lease.pool != nil {
			t.Fatal("disabled pool changed allocation semantics")
		}
		lease.release()
	}
	waitGCReceiptBufferBudget(t, p, 0)
}

func TestGCReceiptBufferPoolEvictsOnlyIdleOtherClasses(t *testing.T) {
	p := &gcReceiptBufferPool{maxBytes: 8 << 10, maxBlock: 8 << 10}
	a, b := p.acquire(1), p.acquire(2)
	b.data[0] = 0xa5
	a.release()
	large := p.acquire(8192)
	if large.pool != nil || b.data[0] != 0xa5 {
		t.Fatal("pool evicted a borrowed block to fit a larger class")
	}
	large.release()
	// A GC must reclaim idle/race-discarded objects without uncharging b.
	waitGCReceiptBufferBudget(t, p, 4096)
	if b.data[0] != 0xa5 {
		t.Fatal("GC invalidated a borrowed buffer")
	}
	b.release()
	waitGCReceiptBufferBudget(t, p, 0)
	large = p.acquire(8192)
	if large.pool == nil {
		t.Fatal("GC-discarded classes permanently stranded the budget")
	}
	large.release()
	waitGCReceiptBufferBudget(t, p, 0)
}

func TestGCReceiptBufferPoolExplicitDiscardAccounting(t *testing.T) {
	p := &gcReceiptBufferPool{maxBytes: 4096, maxBlock: 4096}
	lease := p.acquire(10)
	block := lease.block
	// Equivalent to an idle block taken by Get for eviction. Stop + release
	// must not let a later cleanup release the new block's quota again.
	block.discard()
	lease = gcReceiptBufferLease{}
	if owned, blocks := receiptBufferPoolUsage(p); owned != 0 || blocks != 0 {
		t.Fatalf("discard did not release quota: %d %d", owned, blocks)
	}
	next := p.acquire(10)
	runtime.GC()
	runtime.GC()
	if owned, blocks := receiptBufferPoolUsage(p); owned != 4096 || blocks != 1 {
		t.Fatalf("stopped cleanup changed another lease's quota: %d %d", owned, blocks)
	}
	runtime.KeepAlive(block)
	next.release()
	waitGCReceiptBufferBudget(t, p, 0)
}

func TestGCReceiptBufferPoolConcurrentBorrow(t *testing.T) {
	p := &gcReceiptBufferPool{maxBytes: 32 << 10, maxBlock: 8 << 10}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 8 {
			runtime.GC()
		}
	}()
	for worker := range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 100 {
				lease := p.acquire(100 + (i%3)*4096)
				for j := range lease.data {
					lease.data[j] = byte(worker)
				}
				for _, v := range lease.data {
					if v != byte(worker) {
						t.Error("simultaneous borrowers shared a block")
						break
					}
				}
				lease.release()
			}
		}()
	}
	wg.Wait()
	owned, blocks := receiptBufferPoolUsage(p)
	if owned > p.maxBytes || blocks > p.maxBytes/4096 {
		t.Fatalf("concurrent leases bypassed capacity: owned=%d blocks=%d", owned, blocks)
	}
	waitGCReceiptBufferBudget(t, p, 0)
}

// Capture the actual full-read destination rather than expecting sync.Pool.Get
// to return a previous object. The latter is not guaranteed, even without GC
// (the race detector intentionally discards some Put calls).
type gcReceiptCaptureReader struct {
	fileReader
	full *[]byte
}

func (r *gcReceiptCaptureReader) ReadAt(p []byte, off int64) (int, error) {
	if off == 0 && len(p) > 4 {
		*r.full = p
	}
	return r.fileReader.ReadAt(p, off)
}

func readGCReceiptWithPool(store *TenantStore, ctx context.Context, key string, cutoff time.Time, p *gcReceiptBufferPool) (gcIngestReceiptRead, error) {
	return store.readIngestReceiptForGCWithBuffers(ctx, "tenant-a", ObjectInfo{Key: key}, cutoff, GCOptions{UseReceiptHints: true}, newGCCheckpointRunner(GCOptions{}), p)
}

func TestGCReceiptBufferReadSurvivesOverwriteAfterRelease(t *testing.T) {
	// Statistics-free legacy receipts take the unknown-header full decode path.
	for _, mode := range []string{"current", "no-statistics", "metadata-later", "failure-details"} {
		t.Run(mode, func(t *testing.T) {
			store, files, probe, _ := newGCReceiptReadFixture(t)
			ctx := context.Background()
			now := time.Now().UTC()
			record := receiptGCFixture("borrowed-"+mode, now.Add(-2*time.Hour))
			record.Request.IdempotencyKey = "idempotency-distinct"
			record.Request.Cursor = "cursor-distinct"
			entity := record.Request.Items[0].Entity
			entity.Fields = graph.Fields{"name": "persistent-string", "nested": map[string]any{"values": []any{"one", "two", true, 2.5}}}
			entity.Identity = map[string]any{"resource": "identity-distinct"}
			entity.Sources = []graph.EntitySource{{Source: "source-distinct", ExternalID: "external-distinct"}}
			entity.FieldSources = map[string]graph.FieldSource{"name": {Source: "field-source-distinct", Priority: 3}}
			record.Result.Conflicts = []IngestConflict{{Field: "name", ExistingID: "old-id", IncomingID: "new-id",
				ExistingValue: map[string]any{"value": "old-value"}, IncomingValue: []any{"new-value", 3.5}, Message: "conflict-details"}}
			for i := range 100 {
				record.Request.Items = append(record.Request.Items, ingestEntityRequest(record.Request.BatchID, fmt.Sprintf("host:extra-%d", i)).Items[0])
			}
			fixtureMode := mode
			if mode == "failure-details" {
				fixtureMode = "current"
				record.Result.Failed = 1
				record.Result.Failures = []IngestFailure{{Index: 0, ExternalID: "failed-external", Error: "failed-message"}}
			}
			data := retentionReceiptFixture(t, record, fixtureMode)
			want, err := decodeParquetIngestRecord(ctx, data)
			if err != nil {
				t.Fatal(err)
			}
			key := store.ingestBatchKey("tenant-a", "agent", "collector-a", record.Request.BatchID)
			probe.key = key
			if err := files.Put(ctx, key, data); err != nil {
				t.Fatal(err)
			}
			var raw []byte
			probe.wrap = func(r fileReader) fileReader { return &gcReceiptCaptureReader{fileReader: r, full: &raw} }
			p := &gcReceiptBufferPool{maxBytes: 1 << 20, maxBlock: 1 << 20}
			got, err := readGCReceiptWithPool(store, ctx, key, now.Add(-time.Hour), p)
			if err != nil || got.invalid || got.retained || got.meta.ETag != sha256Hex(data) || !reflect.DeepEqual(got.record, want) {
				t.Fatalf("full read mismatch: err=%v invalid=%v retained=%v equal=%v", err, got.invalid, got.retained, reflect.DeepEqual(got.record, want))
			}
			if len(raw) != len(data) {
				t.Fatal("did not capture complete receipt byte buffer")
			}
			for i := range raw[:cap(raw)] {
				raw[:cap(raw)][i] = 0xa5
			}
			if !reflect.DeepEqual(got.record, want) || got.meta.ETag != sha256Hex(data) {
				t.Fatal("returned receipt/ETag aliases released raw Parquet scratch")
			}
			raw = nil
			second, err := readGCReceiptWithPool(store, ctx, key, now.Add(-time.Hour), p)
			if err != nil || second.invalid || !reflect.DeepEqual(second.record, want) || !reflect.DeepEqual(got.record, want) {
				t.Fatalf("reuse after overwrite changed a receipt: %v", err)
			}
		})
	}
}

func TestGCReceiptBufferReadReturnsOnFailure(t *testing.T) {
	for _, mode := range []string{"payload-io", "payload-cancel", "short-read", "bad-hash"} {
		t.Run(mode, func(t *testing.T) {
			store, files, probe, _ := newGCReceiptReadFixture(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			now := time.Now().UTC()
			record := receiptGCFixture(mode, now.Add(-2*time.Hour))
			fixtureMode := "current"
			if mode == "bad-hash" {
				fixtureMode = "bad-hash"
			}
			data := retentionReceiptFixture(t, record, fixtureMode)
			key := store.ingestBatchKey("tenant-a", "agent", "collector-a", mode)
			probe.key = key
			if err := files.Put(ctx, key, data); err != nil {
				t.Fatal(err)
			}
			wantErr := errors.New("payload read failed")
			if mode == "payload-cancel" {
				wantErr = context.Canceled
			} else if mode == "short-read" {
				wantErr = io.EOF
			}
			if mode != "bad-hash" {
				probe.wrap = func(r fileReader) fileReader {
					fault := &gcReceiptReadFault{fileReader: r, failure: wantErr}
					if mode == "payload-cancel" {
						fault.cancel = cancel
					}
					return fault
				}
			}
			p := &gcReceiptBufferPool{maxBytes: 1 << 20, maxBlock: 1 << 20}
			got, err := readGCReceiptWithPool(store, ctx, key, now.Add(-time.Hour), p)
			if mode == "bad-hash" {
				if err != nil || !got.invalid {
					t.Fatalf("corrupt receipt lost conservative retention: got=%+v err=%v", got, err)
				}
			} else if !errors.Is(err, wantErr) {
				t.Fatalf("read error lost: got=%v want=%v", err, wantErr)
			}
			if owned, _ := receiptBufferPoolUsage(p); owned > p.maxBytes {
				t.Fatalf("failure exceeded capacity: %d", owned)
			}
			waitGCReceiptBufferBudget(t, p, 0)
		})
	}
}

func TestGCReceiptBufferConcurrentFullReads(t *testing.T) {
	store, files, _, _ := newGCReceiptReadFixture(t)
	ctx := context.Background()
	now := time.Now().UTC()
	type fixture struct {
		key, etag string
		record    IngestBatchRecord
	}
	var fixtures []fixture
	maxSize := 0
	for i := range 8 {
		record := receiptGCFixture(fmt.Sprintf("concurrent-%d", i), now.Add(-2*time.Hour))
		data := retentionReceiptFixture(t, record, "current")
		want, err := decodeParquetIngestRecord(ctx, data)
		if err != nil {
			t.Fatal(err)
		}
		key := store.ingestBatchKey("tenant-a", "agent", "collector-a", record.Request.BatchID)
		if err := files.Put(ctx, key, data); err != nil {
			t.Fatal(err)
		}
		fixtures = append(fixtures, fixture{key: key, etag: sha256Hex(data), record: want})
		maxSize = max(maxSize, len(data))
	}
	capacity := 4096
	for capacity < maxSize {
		capacity *= 2
	}
	p := &gcReceiptBufferPool{maxBytes: 2 * capacity, maxBlock: capacity}
	var wg sync.WaitGroup
	for _, f := range fixtures {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 4 {
				got, err := readGCReceiptWithPool(store, ctx, f.key, now.Add(-time.Hour), p)
				if err != nil || got.invalid || got.retained || got.meta.ETag != f.etag || !reflect.DeepEqual(got.record, f.record) {
					t.Errorf("concurrent decode mismatch: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if owned, _ := receiptBufferPoolUsage(p); owned > p.maxBytes {
		t.Fatalf("concurrent decode exceeded capacity: %d", owned)
	}
	waitGCReceiptBufferBudget(t, p, 0)
}

func TestGCReceiptBufferRetainedHintsDoNotBorrow(t *testing.T) {
	store, files, _, _ := newGCReceiptReadFixture(t)
	ctx := context.Background()
	now := time.Now().UTC()
	record := receiptGCFixture("retained-no-buffer", now)
	key := store.ingestBatchKey("tenant-a", "agent", "collector-a", record.Request.BatchID)
	if err := files.Put(ctx, key, retentionReceiptFixture(t, record, "current")); err != nil {
		t.Fatal(err)
	}
	p := &gcReceiptBufferPool{maxBytes: 1 << 20, maxBlock: 1 << 20}
	for range 2 { // First footer hint and subsequent in-memory hint hit.
		got, err := readGCReceiptWithPool(store, ctx, key, now.Add(-time.Hour), p)
		if err != nil || !got.retained || got.invalid {
			t.Fatalf("retention changed: %+v %v", got, err)
		}
	}
	if owned, blocks := receiptBufferPoolUsage(p); owned != 0 || blocks != 0 {
		t.Fatalf("retained hints borrowed payload scratch: %d %d", owned, blocks)
	}
}

func BenchmarkGCReceiptByteBufferPool(b *testing.B) {
	for _, mode := range []string{"current", "no-statistics"} {
		for _, enabled := range []bool{false, true} {
			b.Run(fmt.Sprintf("%s/pooled=%t", mode, enabled), func(b *testing.B) {
				store, files, probe, _ := newGCReceiptReadFixture(b)
				ctx := context.Background()
				now := time.Now().UTC()
				record := receiptGCFixture("buffer-benchmark", now.Add(-2*time.Hour))
				for i := range 100 {
					record.Request.Items = append(record.Request.Items, ingestEntityRequest("buffer-benchmark", fmt.Sprintf("host:benchmark-%d", i)).Items[0])
				}
				data := retentionReceiptFixture(b, record, mode)
				key := store.ingestBatchKey("tenant-a", "agent", "collector-a", record.Request.BatchID)
				probe.key = key
				if err := files.Put(ctx, key, data); err != nil {
					b.Fatal(err)
				}
				var p *gcReceiptBufferPool
				if enabled {
					p = &gcReceiptBufferPool{maxBytes: gcReceiptBufferPoolMaxBytes, maxBlock: gcReceiptBufferPoolMaxBlock}
				}
				if _, err := readGCReceiptWithPool(store, ctx, key, now.Add(-time.Hour), p); err != nil {
					b.Fatal(err)
				}
				b.SetBytes(int64(len(data)))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					got, err := readGCReceiptWithPool(store, ctx, key, now.Add(-time.Hour), p)
					if err != nil || got.invalid || got.retained || got.record.Request.BatchID != record.Request.BatchID {
						b.Fatalf("full read failed: %v", err)
					}
				}
			})
		}
	}
}
