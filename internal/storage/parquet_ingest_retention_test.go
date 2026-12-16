package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/codec"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
)

func TestIngestReceiptRetentionHint(t *testing.T) {
	now := time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC)
	cutoff := now.Add(-time.Hour)
	cases := []struct {
		name string
		edit func(*IngestBatchRecord)
		keep bool
	}{
		{"expired", func(r *IngestBatchRecord) {}, false},
		{"multi-item", func(r *IngestBatchRecord) {
			for i := 0; i < 32; i++ {
				item := ingestEntityRequest(r.Request.BatchID, fmt.Sprintf("host:%03d", i)).Items[0]
				r.Request.Items = append(r.Request.Items, item)
			}
			r.Result.Applied = len(r.Request.Items)
		}, false},
		{"recent", func(r *IngestBatchRecord) { r.FinishedAt = now.Add(-time.Minute) }, true},
		{"boundary", func(r *IngestBatchRecord) { r.FinishedAt = cutoff }, true},
		{"one-ns-old", func(r *IngestBatchRecord) { r.FinishedAt = cutoff.Add(-time.Nanosecond) }, false},
		{"future", func(r *IngestBatchRecord) { r.FinishedAt = now.Add(time.Minute) }, true},
		{"unfinished", func(r *IngestBatchRecord) { r.FinishedAt = time.Time{} }, true},
		{"failed", func(r *IngestBatchRecord) { r.Result.Failed = 1 }, true},
		{"error-code", func(r *IngestBatchRecord) { r.Result.ErrorCode = "conflict" }, true},
		{"logical-noop", func(r *IngestBatchRecord) { r.Result.Skipped = true }, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			record := receiptGCFixture(tc.name, now.Add(-2*time.Hour))
			tc.edit(&record)
			var local IngestBatchRecord
			for _, mode := range []string{"current", "s3", "no-statistics", "mixed-footer"} {
				data := retentionReceiptFixture(t, record, mode)
				if mode == "current" || mode == "s3" {
					got, err := decodeParquetIngestRecord(t.Context(), data)
					if err != nil {
						t.Fatalf("%s: decode: %v", mode, err)
					}
					if mode == "current" {
						local = got
					} else if !reflect.DeepEqual(got, local) {
						t.Fatalf("remote receipt for %s does not match local payload: %+v vs %+v", tc.name, got, local)
					}
				}
				keep, err := receiptRetentionHintForTest(context.Background(), data, cutoff)
				wantKeep := tc.keep
				if (mode == "current" || mode == "s3") && (tc.name == "failed" || tc.name == "error-code") {
					// Exact old footer timestamps go directly to full validation,
					// where failed receipts are still retained.
					wantKeep = false
				}
				if err != nil || keep != wantKeep {
					t.Fatalf("%s: keep=%t want=%t err=%v", mode, keep, wantKeep, err)
				}
			}
		})
	}
}

func TestCollectorCheckpointRetainsPreviousEncodingForRollback(t *testing.T) {
	ctx := t.Context()
	// S3 has no local file change notifications on conditional writes.
	cache := NewWriterObjectCache(struct{ ObjectStore }{NewMemoryStore()}, WriterObjectCacheConfig{MaxKeys: 64, MaxBytes: 1 << 20})
	store := NewTenantStore(cache, "test")
	defer store.StopBackground()
	store.s3IngestOptimizations = true
	r := receiptGCFixture("before", time.Date(2026, 11, 13, 9, 10, 11, 123456789, time.UTC))
	r.Result.Cursor = "prior-cursor"
	var prior CollectorStatus
	applyCollectorStatusResult(&prior, r.TenantID, r.Request, r.Result, r.StartedAt, r.FinishedAt)
	key := store.collectorStatusKey(r.TenantID, r.Request.Source, r.Request.CollectorID)
	original, err := marshalParquetCollectorStatus(ctx, prior)
	if err != nil {
		t.Fatal(err)
	}
	m, err := cache.PutConditional(ctx, key, original, PutCondition{IfNoneMatch: true})
	if err != nil {
		t.Fatal(err)
	}
	before, err := store.collectorBeforeImage(ctx, key, prior, m)
	if err != nil || !bytes.Equal(before, original) {
		t.Fatalf("rollback lost exact prior bytes: %v", err)
	}
	next := prior
	next.LastVersion++
	next.LastCursor = "new-cursor"
	if _, err := store.putCollectorStatusWithPrevious(ctx, key, next, &prior, m); err != nil {
		t.Fatal(err)
	}
	current, err := cache.Inner.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeParquetCollectorStatus(ctx, current)
	if err != nil || got != next {
		t.Fatalf("checkpoint mismatch: %+v, %v", got, err)
	}
	before, err = store.collectorBeforeImage(ctx, key, prior, m)
	if err != nil {
		t.Fatal(err)
	}
	got, err = decodeParquetCollectorStatus(ctx, before)
	if err != nil || got != prior {
		t.Fatalf("rollback picked up a different ETag: %+v, %v", got, err)
	}
}

func receiptRetentionHintForTest(ctx context.Context, data []byte, cutoff time.Time) (bool, error) {
	reader, err := pqfile.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		return false, err
	}
	defer reader.Close()
	return keepParquetIngestReceipt(ctx, reader, cutoff)
}

// Construct older/unusual-but-readable layouts and corrupt receipts without
// depending on the retention filter. All normal fields still use the real codec.
func retentionReceiptFixture(t testing.TB, record IngestBatchRecord, mode string) []byte {
	t.Helper()
	if mode == "current" || mode == "s3" {
		data, err := encodeIngestReceipt(context.Background(), record, mode == "s3")
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	normalized, hash, err := normalizeIngestRecordForParquet(record)
	if err != nil {
		t.Fatal(err)
	}
	var rows []parquetCommitRow
	if err := visitIngestRecordRows(normalized, func(row parquetCommitRow) error {
		rows = append(rows, row)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if mode == "metadata-later" {
		if len(rows) < 3 || rows[1].Kind != ingestRowItem || rows[2].Kind != commitRowUpsertEntity {
			t.Fatal("fixture needs payload rows")
		}
		// Move an entity row ahead of metadata, but keep the item row after
		// metadata (which initializes the Request.Items slice).
		rows[0], rows[1], rows[2] = rows[2], rows[0], rows[1]
	}
	if mode == "bad-hash" {
		hash = "invalid-content-hash"
	}
	schema := codec.ParquetCommitArrowSchema()
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	header := graph.Commit{LayoutVersion: CurrentObjectLayoutVersion, TenantID: normalized.TenantID,
		ID: normalized.Request.BatchID, Version: normalized.Result.Version, CreatedAt: normalized.FinishedAt}
	for i, row := range rows {
		if mode == "mixed-footer" {
			header.CreatedAt = normalized.FinishedAt.Add(time.Duration(i) * time.Second)
		}
		codec.AppendParquetCommitRow(builder, normalized.TenantID, "", header, hash, row)
	}
	batch := builder.NewRecordBatch()
	defer batch.Release()
	table := array.NewTableFromRecords(schema, []arrow.RecordBatch{batch})
	defer table.Release()
	properties := parquetio.DataWriterProperties(schema)
	if mode == "no-statistics" || mode == "metadata-later" {
		properties = parquet.NewWriterProperties(parquet.WithStats(false))
	}
	var out bytes.Buffer
	if err := pqarrow.WriteTable(table, &out, table.NumRows(), properties, pqarrow.NewArrowWriterProperties()); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func TestIngestReceiptGCHintFallsBackAndPreservesValidation(t *testing.T) {
	now := time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC)
	for _, mode := range []string{"metadata-later", "bad-hash", "no-statistics", "mixed-footer", "active-wal"} {
		t.Run(mode, func(t *testing.T) {
			ctx := WithMutationTime(context.Background(), now)
			store := NewTenantStore(NewMemoryStore(), "test")
			record := receiptGCFixture(mode, now.Add(-2*time.Hour))
			putReceiptGCCollectorStatus(t, store, record)
			data := retentionReceiptFixture(t, record, mode)
			_, decodeErr := decodeParquetIngestRecord(ctx, data)
			if (mode == "bad-hash") != (decodeErr != nil) {
				t.Fatalf("fixture validity: %v", decodeErr)
			}
			key := store.ingestBatchKey("tenant-a", record.Request.Source, record.Request.CollectorID, record.Request.BatchID)
			if err := store.Objects.Put(ctx, key, data); err != nil {
				t.Fatal(err)
			}
			if keep, err := receiptRetentionHintForTest(ctx, data, now.Add(-time.Hour)); keep || err != nil {
				t.Fatalf("expired/unknown header should reach full validation: keep=%t err=%v", keep, err)
			}
			if mode == "active-wal" {
				store.setIngestReceiptGCGuard(func(tenant string, request IngestRequest) bool {
					return tenant == "tenant-a" && request.BatchID == record.Request.BatchID
				})
			}
			report, err := store.RunGC(ctx, "tenant-a", GCOptions{IngestReceiptMaxAge: time.Hour})
			if err != nil {
				t.Fatal(err)
			}
			wantDeleted := mode == "metadata-later" || mode == "no-statistics" || mode == "mixed-footer"
			_, err = store.Objects.Get(ctx, key)
			if wantDeleted && (!errors.Is(err, ErrNotFound) || report.DeletedIngestReceipts != 1) ||
				!wantDeleted && (err != nil || report.DeletedIngestReceipts != 0) {
				t.Fatalf("deletion changed: report=%+v get=%v", report, err)
			}
		})
	}
}

func TestIngestReceiptRetentionAdmissionAndCancellation(t *testing.T) {
	data := retentionReceiptFixture(t, receiptGCFixture("recent", time.Now()), "current")
	expired := retentionReceiptFixture(t, receiptGCFixture("expired", time.Now().Add(-2*time.Hour)), "current")
	ConfigureParquetDecodeMaxConcurrent(1)
	t.Cleanup(func() { ConfigureParquetDecodeMaxConcurrent(0) })
	release, err := parquetio.AcquireDecode(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, _, err = decodeParquetIngestRecordForGC(ctx, data, time.Now().Add(-time.Hour))
	release()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("prefilter bypassed decode admission: %v", err)
	}
	for _, input := range [][]byte{[]byte("PAR1invalidPAR1"), data, expired} {
		decodeCtx, stopDecode := context.WithTimeout(context.Background(), time.Second)
		_, _, decodeErr := decodeParquetIngestRecordForGC(decodeCtx, input, time.Now().Add(-time.Hour))
		stopDecode()
		if errors.Is(decodeErr, context.DeadlineExceeded) {
			t.Fatal("retention filtering and full validation acquired the decode slot twice")
		}
		probe, stop := context.WithTimeout(context.Background(), time.Second)
		release, err := parquetio.AcquireDecode(probe)
		stop()
		if err != nil {
			t.Fatalf("prefilter leaked decode admission: %v", err)
		}
		release()
	}
	canceled, stop := context.WithCancel(context.Background())
	stop()
	if _, _, err := decodeParquetIngestRecordForGC(canceled, data, time.Now()); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation lost: %v", err)
	}
}

func BenchmarkIngestReceiptRetention(b *testing.B) {
	now := time.Now().UTC()
	for _, count := range []int{1, 100} {
		record := receiptGCFixture("bench", now.Add(-time.Minute))
		record.Request.Items = nil
		for i := range count {
			item := ingestEntityRequest("bench", fmt.Sprintf("host:%d", i)).Items[0]
			item.Entity.Fields = graph.Fields{"name": fmt.Sprintf("machine-%d", i), "count": float64(i), "state": "online"}
			record.Request.Items = append(record.Request.Items, item)
		}
		for _, expired := range []bool{false, true} {
			if expired {
				record.FinishedAt = now.Add(-2 * time.Hour)
				record.StartedAt = record.FinishedAt.Add(-time.Second)
			}
			data := retentionReceiptFixture(b, record, "current")
			for _, filtered := range []bool{false, true} {
				b.Run(fmt.Sprintf("items_%d/expired_%t/prefilter_%t", count, expired, filtered), func(b *testing.B) {
					b.ReportAllocs()
					b.SetBytes(int64(len(data)))
					for i := 0; i < b.N; i++ {
						if filtered {
							_, keep, err := decodeParquetIngestRecordForGC(context.Background(), data, now.Add(-time.Hour))
							if err != nil || keep == expired {
								b.Fatalf("retention hint: %t %v", keep, err)
							}
							continue
						}
						if _, err := decodeParquetIngestRecord(context.Background(), data); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		}
	}
}
