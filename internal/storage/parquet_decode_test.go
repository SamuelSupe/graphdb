package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"github.com/SamuelSupe/graphdb/v2/internal/storage/parquetio"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
)

func TestParquetDecodeAdmissionHonorsContext(t *testing.T) {
	ConfigureParquetDecodeMaxConcurrent(1)
	t.Cleanup(func() { ConfigureParquetDecodeMaxConcurrent(0) })

	release, err := parquetio.AcquireDecode(context.Background())
	if err != nil {
		t.Fatalf("acquire first slot: %v", err)
	}
	defer release()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := parquetio.AcquireDecode(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("blocked acquire error = %v, want context canceled", err)
	}
}

func TestBulkDecodeLeavesControlMetadataCapacityWithinTotalLimit(t *testing.T) {
	data, err := marshalParquetTenantMetadata(context.Background(), TenantMetadata{TenantID: "tenant-a", Status: TenantStatusActive})
	if err != nil {
		t.Fatal(err)
	}
	ConfigureParquetDecodeMaxConcurrent(3)
	t.Cleanup(func() { ConfigureParquetDecodeMaxConcurrent(0) })
	for range 2 {
		release, err := parquetio.AcquireDecode(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(release)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	metadata, err := decodeParquetTenantMetadata(ctx, data)
	if err != nil || metadata.TenantID != "tenant-a" || metadata.Status != TenantStatusActive {
		t.Fatalf("control metadata blocked by bulk decoders: %+v, %v", metadata, err)
	}
	blocked, stop := context.WithTimeout(context.Background(), 30*time.Millisecond)
	if _, err := parquetio.AcquireDecode(blocked); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("bulk decoder consumed reserved capacity: %v", err)
	}
	stop()
	control := parquetio.WithControlDecode(context.Background())
	release, err := parquetio.AcquireDecode(control)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	blocked, stop = context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer stop()
	if _, err := decodeParquetTenantMetadata(blocked, data); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("control decoder exceeded configured total concurrency: %v", err)
	}
}

func TestQueuedEntityDecodeLeavesControlReadsAvailable(t *testing.T) {
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { files.Close() })
	ctx := context.Background()
	if err := files.Put(ctx, "control", []byte("ready")); err != nil {
		t.Fatal(err)
	}
	guarded := NewReadProtectedObjectStore(files, ReadProtectionConfig{MaxConcurrent: 1})
	store := NewTenantStore(guarded, "test")
	page := EntityPageData{TenantID: "tenant-a", Shard: "00", Version: 1, Entities: []graph.Entity{{ID: "host:a", Kind: "host"}}}
	meta, err := store.putParquetEntityPage(ctx, "tenant-a", page)
	if err != nil {
		t.Fatal(err)
	}
	ConfigureParquetDecodeMaxConcurrent(1)
	t.Cleanup(func() { ConfigureParquetDecodeMaxConcurrent(0) })
	release, err := parquetio.AcquireDecode(ctx)
	if err != nil {
		t.Fatal(err)
	}
	release = sync.OnceFunc(release)
	t.Cleanup(release)
	loadCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() {
		_, err := store.loadLocalEntityPage(loadCtx, "tenant-a", 1, EntityPageSpec{Shard: "00", Objects: []IndexObject{{Role: "page", Key: meta.Key}}}, EntityScanOptions{}, scanCursor{})
		done <- err
	}()
	// The decoder is held by this test. Give the queued lookup a chance to
	// open its object, which previously consumed the only read permit.
	time.Sleep(30 * time.Millisecond)
	readCtx, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	data, _, err := guarded.GetWithMeta(readCtx, "control")
	stop()
	release()
	if decodeErr := <-done; decodeErr != nil {
		t.Fatal(decodeErr)
	}
	if err != nil || string(data) != "ready" {
		t.Fatalf("control read behind queued decoder: data=%q error=%v", data, err)
	}
}

func TestSnapshotDecodeFailureReleasesReaderAndAdmission(t *testing.T) {
	fields := graph.Fields{}
	for i := 0; i < 20_000; i++ {
		fields[fmt.Sprintf("field-%05d", i)] = float64(i)
	}
	data, err := marshalParquetSnapshotRecord(context.Background(), snapshotRecord{
		TenantID: "tenant-a", Snapshot: graph.Snapshot{Version: 1, Entities: []graph.Entity{{ID: "host:a", Kind: "host", Fields: fields}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	file, err := pqfile.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if file.NumRowGroups() < 2 {
		t.Fatal("fixture must span multiple row groups")
	}
	column, err := file.MetaData().RowGroup(1).ColumnChunk(0)
	if err != nil {
		t.Fatal(err)
	}
	failAt := column.DataPageOffset()
	file.Close()
	ConfigureParquetDecodeMaxConcurrent(1)
	t.Cleanup(func() { ConfigureParquetDecodeMaxConcurrent(0) })
	readFailure := errors.New("snapshot read failure")
	for _, canceled := range []bool{false, true} {
		t.Run(fmt.Sprintf("canceled-%t", canceled), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			source := &snapshotFailureReader{Reader: bytes.NewReader(data), failAt: failAt, err: readFailure}
			want := readFailure
			if canceled {
				source.cancel = cancel
				want = context.Canceled
			}
			_, err := decodeParquetSnapshotRecordReader(ctx, source)
			if !errors.Is(err, want) {
				t.Fatalf("decode error = %v, want %v", err, want)
			}
			if !source.reached || !source.closed {
				t.Fatalf("failure reached = %v, reader closed = %v", source.reached, source.closed)
			}
			next, stop := context.WithTimeout(context.Background(), time.Second)
			defer stop()
			release, err := parquetio.AcquireDecode(next)
			if err != nil {
				t.Fatalf("decode admission leaked: %v", err)
			}
			release()
		})
	}
}

type snapshotFailureReader struct {
	*bytes.Reader
	failAt  int64
	err     error
	cancel  context.CancelFunc
	reached bool
	closed  bool
}

func (r *snapshotFailureReader) ReadAt(p []byte, off int64) (int, error) {
	if off <= r.failAt && r.failAt < off+int64(len(p)) {
		r.reached = true
		if r.cancel == nil {
			return 0, r.err
		}
		r.cancel()
	}
	return r.Reader.ReadAt(p, off)
}

func (r *snapshotFailureReader) Close() error {
	r.closed = true
	return nil
}

func TestControlLoadConcurrencyLeavesBulkReaderCapacity(t *testing.T) {
	controlCtx := parquetio.WithControlDecode(context.Background())
	bulkCtx := context.Background()

	ConfigureParquetDecodeMaxConcurrent(0)
	t.Cleanup(func() { ConfigureParquetDecodeMaxConcurrent(0) })
	if got := parquetio.ControlLoadConcurrency(controlCtx, 4); got != 4 {
		t.Fatalf("unbounded control concurrency = %d, want 4", got)
	}

	ConfigureParquetDecodeMaxConcurrent(2)
	if got := parquetio.ControlLoadConcurrency(controlCtx, 4); got != 1 {
		t.Fatalf("limit=2 control concurrency = %d, want 1", got)
	}
	if got := parquetio.ControlLoadConcurrency(bulkCtx, 4); got != 4 {
		t.Fatalf("limit=2 bulk concurrency = %d, want 4", got)
	}

	ConfigureParquetDecodeMaxConcurrent(4)
	if got := parquetio.ControlLoadConcurrency(controlCtx, 4); got != 2 {
		t.Fatalf("limit=4 control concurrency = %d, want 2", got)
	}

	ConfigureParquetDecodeMaxConcurrent(8)
	if got := parquetio.ControlLoadConcurrency(controlCtx, 4); got != 4 {
		t.Fatalf("limit=8 control concurrency = %d, want 4", got)
	}
}

func TestBatchLookupConcurrencyAndLocalEntityPageBudget(t *testing.T) {
	ctx := context.Background()
	ConfigureParquetDecodeMaxConcurrent(0)
	t.Cleanup(func() { ConfigureParquetDecodeMaxConcurrent(0) })
	if got := parquetio.BatchLookupConcurrency(ctx, 16); got != 16 {
		t.Fatalf("unbounded batch lookup concurrency = %d, want 16", got)
	}
	ConfigureParquetDecodeMaxConcurrent(4)
	if got := parquetio.BatchLookupConcurrency(ctx, 16); got != 2 {
		t.Fatalf("limit=4 batch lookup concurrency = %d, want 2", got)
	}
	// Three slots allow two data pages to progress. Rounding the ordinary
	// batch allowance down to one must not serialize a cold existence scan.
	ConfigureParquetDecodeMaxConcurrent(3)
	if got := parquetio.ExistenceLookupConcurrency(16); got != 2 {
		t.Fatalf("limit=3 existence lookup concurrency = %d, want 2", got)
	}
	ConfigureParquetDecodeMaxConcurrent(2)
	if got := parquetio.BatchLookupConcurrency(ctx, 16); got != 1 {
		t.Fatalf("limit=2 batch lookup concurrency = %d, want 1", got)
	}
	if got := parquetio.ExistenceLookupConcurrency(16); got != 1 {
		t.Fatalf("limit=2 existence lookup concurrency = %d, want a single data reader", got)
	}

	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	localStore := NewTenantStore(files, "test")
	localStore.ConfigureIndexObjectCache(IndexObjectCacheConfig{MaxEntries: 4096, MaxBytes: 384 << 20})
	if localStore.entityPageCache.maxBytes != 384<<20 {
		t.Fatalf("local entityPageCache maxBytes = %d, want %d", localStore.entityPageCache.maxBytes, int64(384<<20))
	}
}

// Signal when receipt GC requests its decode slot, so it competes with the
// snapshot while the snapshot still owns the sole object-read permit.
type decodeAdmissionProbeContext struct {
	context.Context
	once      sync.Once
	attempted chan struct{}
}

func (c *decodeAdmissionProbeContext) Value(key any) any {
	if parquetio.WithDecodeAdmission(context.Background()).Value(key) != nil {
		c.once.Do(func() { close(c.attempted) })
	}
	return c.Context.Value(key)
}

func TestSnapshotAndReceiptGCShareSingleDecodeAndReadSlot(t *testing.T) {
	ConfigureParquetDecodeMaxConcurrent(1)
	t.Cleanup(func() { ConfigureParquetDecodeMaxConcurrent(0) })
	for _, kind := range []string{"entity", "edge"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			files, err := OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			const tenant, key, shard = "tenant-a", "snapshot-part", "00"
			guarded := NewReadProtectedObjectStore(files, ReadProtectionConfig{MaxConcurrent: 1})
			probe := &gcReceiptReadProbe{ObjectStore: guarded, key: key}
			store := NewTenantStore(probe, "test")
			var data []byte
			var loadSnapshot func() error
			if kind == "entity" {
				data, err = marshalParquetEntityPage(ctx, EntityPageData{TenantID: tenant, Version: 1, Shard: shard, Entities: []graph.Entity{{ID: "host:a", Kind: "host"}}})
				loadSnapshot = func() error {
					_, err := store.loadSnapshotEntityPage(ctx, tenant, 1, SnapshotEntityPageSpec{Shard: shard, Key: key, Format: IndexFormatParquet})
					return err
				}
			} else {
				data, err = marshalParquetEdgeShard(ctx, EdgeShardData{TenantID: tenant, Version: 1, RelationType: "runs_on", Shard: shard})
				loadSnapshot = func() error {
					_, err := store.loadSnapshotEdgeShard(ctx, tenant, 1, SnapshotEdgeShardSpec{Shard: shard, RelationType: "runs_on", Key: key, Format: IndexFormatParquet})
					return err
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := files.Put(ctx, key, data); err != nil {
				t.Fatal(err)
			}
			old := time.Now().Add(-24 * time.Hour)
			receipt := receiptGCFixture("old", old)
			receiptKey := store.ingestBatchKey(tenant, receipt.Request.Source, receipt.Request.CollectorID, receipt.Request.BatchID)
			if err := putIngestRecordFixture(ctx, store, receiptKey, receipt); err != nil {
				t.Fatal(err)
			}
			opened, proceed := make(chan struct{}), make(chan struct{})
			probe.wrap = func(r fileReader) fileReader {
				close(opened)
				select {
				case <-proceed:
				case <-ctx.Done():
				}
				return r
			}
			snapshotDone := make(chan error, 1)
			go func() { snapshotDone <- loadSnapshot() }()
			select {
			case <-opened:
			case err := <-snapshotDone:
				t.Fatalf("snapshot did not open its object: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			// The snapshot must already own decoding before holding the reader.
			probeCtx, stopProbe := context.WithTimeout(ctx, 20*time.Millisecond)
			releaseProbe, probeErr := parquetio.AcquireDecode(probeCtx)
			hasDecode := errors.Is(probeErr, context.DeadlineExceeded)
			if probeErr == nil {
				releaseProbe()
			}
			stopProbe()
			receiptCtx := &decodeAdmissionProbeContext{Context: ctx, attempted: make(chan struct{})}
			gcDone := make(chan error, 1)
			go func() {
				read, err := readGCReceiptForTest(store, receiptCtx, receiptKey, time.Now().Add(-time.Hour), true)
				if err == nil && read.record.Request.BatchID != receipt.Request.BatchID {
					err = fmt.Errorf("wrong receipt %q", read.record.Request.BatchID)
				}
				gcDone <- err
			}()
			select {
			case <-receiptCtx.attempted:
			case <-ctx.Done():
				t.Error("receipt did not request admission")
			}
			close(proceed)
			snapshotErr, receiptErr := <-snapshotDone, <-gcDone
			if !hasDecode || snapshotErr != nil || receiptErr != nil {
				t.Fatalf("decode held at open = %t, snapshot = %v, receipt GC = %v", hasDecode, snapshotErr, receiptErr)
			}
		})
	}
}
