package parquetio

import (
	"bytes"
	"context"
	"encoding/binary"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
)

func zigzagVarint(v int64) []byte {
	zz := uint64((v << 1) ^ (v >> 63))
	return binary.AppendUvarint(nil, zz)
}

// forgeParquetNumRows patches the Thrift Compact Protocol footer of a valid
// single-column Parquet file built with origRows rows so FileMetaData.num_rows,
// RowGroup[0].num_rows, and ColumnMetaData.num_values all report forgedRows
// while leaving the compressed page bytes untouched.
func forgeParquetNumRows(t *testing.T, raw []byte, origRows, forgedRows int64) []byte {
	t.Helper()
	if len(raw) < 12 || string(raw[len(raw)-4:]) != "PAR1" {
		t.Fatalf("invalid parquet trailer")
	}
	footerLen := int(binary.LittleEndian.Uint32(raw[len(raw)-8 : len(raw)-4]))
	footerStart := len(raw) - 8 - footerLen
	if footerStart < 4 {
		t.Fatalf("invalid footer length %d for file size %d", footerLen, len(raw))
	}
	origNeedle := zigzagVarint(origRows)
	forgedRepl := zigzagVarint(forgedRows)
	footer := raw[footerStart : len(raw)-8]
	count := bytes.Count(footer, origNeedle)
	if count < 2 {
		t.Fatalf("expected >=2 occurrences of zigzag(%d)=%x in parquet footer, found %d", origRows, origNeedle, count)
	}
	newFooter := bytes.ReplaceAll(footer, origNeedle, forgedRepl)
	out := make([]byte, 0, footerStart+len(newFooter)+8)
	out = append(out, raw[:footerStart]...)
	out = append(out, newFooter...)
	var lenBuf [4]byte
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(newFooter)))
	out = append(out, lenBuf[:]...)
	out = append(out, []byte("PAR1")...)
	return out
}

// TestProp_Round5_ForgedParquetFooterNumRowsRejectedWithoutOOM verifies P0-E2:
// real Thrift-valid Parquet files whose footer declares either an extreme row
// count (2_000_000_000) or a compression-bomb row-to-compressed-byte ratio
// (5_000_000 rows from a few compressed bytes) are rejected by
// ValidateParquetRowBudget, ReadRowGroupsFast, and ReadTable BEFORE allocating
// upfront Arrow buffers (preventing OOM crashes).
func TestProp_Round5_ForgedParquetFooterNumRowsRejectedWithoutOOM(t *testing.T) {
	ctx := context.Background()
	const origRows = 12345 // zigzag(12345) = 0xf2 0xc0 0x01 (unique 3-byte varint in footer)
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	}, nil)
	raw, err := WriteRecordTable(ctx, schema, parquet.NewWriterProperties(), false, func(b *array.RecordBuilder) error {
		col := b.Field(0).(*array.Int64Builder)
		for range origRows {
			col.Append(7) // highly compressible RLE constant column (~50 compressed bytes)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WriteRecordTable: %v", err)
	}

	// Sanity check: legitimate file decodes cleanly.
	tbl, rel, err := ReadTable(ctx, raw)
	if err != nil {
		t.Fatalf("valid ReadTable failed: %v", err)
	}
	if tbl.NumRows() != origRows {
		tbl.Release()
		rel()
		t.Fatalf("valid NumRows=%d, want %d", tbl.NumRows(), origRows)
	}
	tbl.Release()
	rel()

	// Case 1: Forged 2,000,000,000 rows (would allocate 16 GB upfront without P0-E2!).
	forgedGiant := forgeParquetNumRows(t, raw, origRows, 2_000_000_000)
	pqReader, err := pqfile.NewParquetReader(bytes.NewReader(forgedGiant))
	if err != nil {
		t.Fatalf("NewParquetReader on Thrift-valid forged 2B-row footer failed: %v", err)
	}
	if got := pqReader.MetaData().RowGroup(0).NumRows(); got != 2_000_000_000 {
		pqReader.Close()
		t.Fatalf("forged RowGroup.NumRows()=%d, want 2000000000", got)
	}
	if err := ValidateParquetRowBudget(pqReader, nil); err == nil || !strings.Contains(err.Error(), "exceeds safe limit") {
		pqReader.Close()
		t.Fatalf("ValidateParquetRowBudget(2B rows) err=%v, want safe limit error", err)
	}
	if _, _, err := ReadRowGroupsFast(ctx, pqReader, nil); err == nil {
		pqReader.Close()
		t.Fatal("ReadRowGroupsFast accepted forged 2B-row Parquet file!")
	}
	pqReader.Close()
	if tbl2, rel2, err := ReadTable(ctx, forgedGiant); err == nil {
		tbl2.Release()
		rel2()
		t.Fatal("ReadTable accepted forged 2B-row Parquet file!")
	}

	// Case 2: Compression bomb — 5,000,000 rows (< 16M cap, < 256MB alloc cap) from tiny compressed data!
	forgedBomb := forgeParquetNumRows(t, raw, origRows, 5_000_000)
	pqBomb, err := pqfile.NewParquetReader(bytes.NewReader(forgedBomb))
	if err != nil {
		t.Fatalf("NewParquetReader on forged compression-bomb footer failed: %v", err)
	}
	if got := pqBomb.MetaData().RowGroup(0).NumRows(); got != 5_000_000 {
		pqBomb.Close()
		t.Fatalf("forged bomb RowGroup.NumRows()=%d, want 5000000", got)
	}
	if err := ValidateParquetRowBudget(pqBomb, nil); err == nil || !strings.Contains(err.Error(), "implausible row count") {
		pqBomb.Close()
		t.Fatalf("ValidateParquetRowBudget(compression bomb) err=%v, want implausible row count error", err)
	}
	pqBomb.Close()
	if tbl3, rel3, err := ReadControlTable(ctx, forgedBomb); err == nil {
		tbl3.Release()
		rel3()
		t.Fatal("ReadControlTable accepted forged compression-bomb Parquet file!")
	}
}
