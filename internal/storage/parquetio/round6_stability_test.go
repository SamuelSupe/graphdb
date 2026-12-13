package parquetio

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

// TestProp_Round6_StreamingReadRecordReaderRejectsForgedFooterWithoutOOM verifies P0-R6-33:
// ReadRecordReader (used by streaming entity-page, edge-shard, and snapshot-record
// decoders) MUST reject forged 2B-row footers and compression-bomb row groups BEFORE
// opening Arrow record readers or allocating streaming buffers.
func TestProp_Round6_StreamingReadRecordReaderRejectsForgedFooterWithoutOOM(t *testing.T) {
	ctx := context.Background()
	const origRows = 12345
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	}, nil)
	raw, err := WriteRecordTable(ctx, schema, parquet.NewWriterProperties(), false, func(b *array.RecordBuilder) error {
		col := b.Field(0).(*array.Int64Builder)
		for range origRows {
			col.Append(42)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WriteRecordTable: %v", err)
	}

	// Sanity check: legitimate file streams cleanly through ReadRecordReader.
	pqValid, err := pqfile.NewParquetReader(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("NewParquetReader valid: %v", err)
	}
	frValid, err := pqarrow.NewFileReader(pqValid, pqarrow.ArrowReadProperties{BatchSize: 1024}, memory.DefaultAllocator)
	if err != nil {
		pqValid.Close()
		t.Fatalf("NewFileReader valid: %v", err)
	}
	rr, rel, err := ReadRecordReader(ctx, frValid, nil, nil)
	if err != nil {
		pqValid.Close()
		t.Fatalf("valid ReadRecordReader failed: %v", err)
	}
	var streamed int64
	for rr.Next() {
		streamed += rr.RecordBatch().NumRows()
	}
	rr.Release()
	rel()
	pqValid.Close()
	if streamed != origRows {
		t.Fatalf("valid streamed rows=%d, want %d", streamed, origRows)
	}

	// Case 1: Forged 2,000,000,000 rows in streaming ReadRecordReader -> rejected!
	forgedGiant := forgeParquetNumRows(t, raw, origRows, 2_000_000_000)
	pqGiant, err := pqfile.NewParquetReader(bytes.NewReader(forgedGiant))
	if err != nil {
		t.Fatalf("NewParquetReader giant: %v", err)
	}
	frGiant, err := pqarrow.NewFileReader(pqGiant, pqarrow.ArrowReadProperties{BatchSize: 1024}, memory.DefaultAllocator)
	if err != nil {
		pqGiant.Close()
		t.Fatalf("NewFileReader giant: %v", err)
	}
	if rr2, rel2, err := ReadRecordReader(ctx, frGiant, nil, nil); err == nil || !strings.Contains(err.Error(), "exceeds safe limit") {
		if rr2 != nil {
			rr2.Release()
		}
		if rel2 != nil {
			rel2()
		}
		pqGiant.Close()
		t.Fatalf("ReadRecordReader(2B rows) err=%v, want safe limit error", err)
	}
	pqGiant.Close()

	// Case 2: Forged compression bomb (5,000,000 rows from ~50 compressed bytes) -> rejected!
	forgedBomb := forgeParquetNumRows(t, raw, origRows, 5_000_000)
	pqBomb, err := pqfile.NewParquetReader(bytes.NewReader(forgedBomb))
	if err != nil {
		t.Fatalf("NewParquetReader bomb: %v", err)
	}
	frBomb, err := pqarrow.NewFileReader(pqBomb, pqarrow.ArrowReadProperties{BatchSize: 1024}, memory.DefaultAllocator)
	if err != nil {
		pqBomb.Close()
		t.Fatalf("NewFileReader bomb: %v", err)
	}
	if rr3, rel3, err := ReadRecordReader(ctx, frBomb, nil, nil); err == nil || !strings.Contains(err.Error(), "implausible row count") {
		if rr3 != nil {
			rr3.Release()
		}
		if rel3 != nil {
			rel3()
		}
		pqBomb.Close()
		t.Fatalf("ReadRecordReader(compression bomb) err=%v, want implausible row count error", err)
	}
	pqBomb.Close()
}
