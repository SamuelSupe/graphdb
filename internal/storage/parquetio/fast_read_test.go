package parquetio

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
)

func TestReadRowGroupsFastLargeGrowthAndForgedRowCount(t *testing.T) {
	ctx := context.Background()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "i", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "f", Type: arrow.PrimitiveTypes.Float64, Nullable: false},
		{Name: "b", Type: arrow.FixedWidthTypes.Boolean, Nullable: false},
		{Name: "s", Type: arrow.BinaryTypes.String, Nullable: false},
	}, nil)

	// 1. Legitimate row group exceeding fastReadInitialCap (4096) exercises
	// incremental growth across int64, float64, bool, and string fast readers.
	const rows = 9000
	data, err := WriteRecordTable(ctx, schema, DataWriterProperties(schema), false, func(builder *array.RecordBuilder) error {
		bi := builder.Field(0).(*array.Int64Builder)
		bf := builder.Field(1).(*array.Float64Builder)
		bb := builder.Field(2).(*array.BooleanBuilder)
		bs := builder.Field(3).(*array.StringBuilder)
		for i := 0; i < rows; i++ {
			bi.Append(int64(i))
			bf.Append(float64(i) * 0.5)
			bb.Append(i%3 == 0)
			if i%2 == 0 {
				bs.Append("v")
			} else {
				bs.Append("")
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WriteRecordTable: %v", err)
	}
	pqReader, err := pqfile.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("NewParquetReader: %v", err)
	}
	defer pqReader.Close()

	table, ok, err := ReadRowGroupsFast(ctx, pqReader, nil)
	if err != nil || !ok {
		t.Fatalf("ReadRowGroupsFast ok=%v err=%v", ok, err)
	}
	defer table.Release()
	if table.NumRows() != rows {
		t.Fatalf("NumRows = %d, want %d", table.NumRows(), rows)
	}
	tr := array.NewTableReader(table, 2048)
	defer tr.Release()
	seen := 0
	for tr.Next() {
		rec := tr.RecordBatch()
		ic := rec.Column(0).(*array.Int64)
		fc := rec.Column(1).(*array.Float64)
		bc := rec.Column(2).(*array.Boolean)
		sc := rec.Column(3).(*array.String)
		for i := 0; i < int(rec.NumRows()); i++ {
			idx := seen + i
			if ic.Value(i) != int64(idx) || fc.Value(i) != float64(idx)*0.5 || bc.Value(i) != (idx%3 == 0) {
				t.Fatalf("row %d mismatch", idx)
			}
			wantS := ""
			if idx%2 == 0 {
				wantS = "v"
			}
			if sc.Value(i) != wantS {
				t.Fatalf("row %d string = %q, want %q", idx, sc.Value(i), wantS)
			}
		}
		seen += int(rec.NumRows())
	}
	if seen != rows {
		t.Fatalf("read %d rows, want %d", seen, rows)
	}

	// 2. Verify columnStatsProveZero rejects mismatched NumValues and huge rgRows.
	zeroData, err := WriteRecordTable(ctx, schema, parquet.NewWriterProperties(
		parquet.WithCompression(compress.Codecs.Snappy),
		parquet.WithDictionaryDefault(false),
	), false, func(builder *array.RecordBuilder) error {
		builder.Field(0).(*array.Int64Builder).Append(0)
		builder.Field(1).(*array.Float64Builder).Append(0)
		builder.Field(2).(*array.BooleanBuilder).Append(false)
		builder.Field(3).(*array.StringBuilder).Append("")
		return nil
	})
	if err != nil {
		t.Fatalf("WriteRecordTable zero: %v", err)
	}
	zeroReader, err := pqfile.NewParquetReader(bytes.NewReader(zeroData))
	if err != nil {
		t.Fatalf("NewParquetReader zero: %v", err)
	}
	defer zeroReader.Close()
	colMeta, err := zeroReader.MetaData().RowGroup(0).ColumnChunk(0)
	if err != nil {
		t.Fatalf("ColumnChunk: %v", err)
	}
	if !columnStatsProveZero(colMeta, 1, arrow.INT64, true) {
		t.Fatal("expected valid 1-row zero column to pass columnStatsProveZero")
	}
	if columnStatsProveZero(colMeta, 2, arrow.INT64, true) {
		t.Fatal("columnStatsProveZero accepted mismatched rgRows != NumValues")
	}
	if columnStatsProveZero(colMeta, fastReadMaxStatsZeroRows+1, arrow.INT64, true) {
		t.Fatal("columnStatsProveZero accepted oversized rgRows")
	}

	// 3. Patch footer to claim forged huge NumRows (100_000_000) in a tiny
	// 1-row file; ReadRowGroupsFast must reject cleanly without OOM.
	forged := forgeParquetRowCount(t, zeroData, 100_000_000)
	forgedReader, err := pqfile.NewParquetReader(bytes.NewReader(forged))
	if err != nil {
		t.Fatalf("NewParquetReader forged: %v", err)
	}
	defer forgedReader.Close()
	if tbl, ok, err := ReadRowGroupsFast(ctx, forgedReader, nil); err == nil && ok {
		tbl.Release()
		t.Fatal("ReadRowGroupsFast succeeded on forged 100M-row truncated parquet file")
	}
}

// forgeParquetRowCount rewrites the Parquet Thrift FileMetaData footer of a
// small valid file to report forgedRows in both file and row-group metadata.
func forgeParquetRowCount(t *testing.T, data []byte, forgedRows int64) []byte {
	t.Helper()
	if len(data) < 12 {
		t.Fatalf("parquet too short: %d", len(data))
	}
	footerLen := int(binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4]))
	footerStart := len(data) - 8 - footerLen
	fileMeta, err := metadata.NewFileMetaData(data[footerStart:len(data)-8], nil)
	if err != nil {
		t.Fatalf("NewFileMetaData: %v", err)
	}
	fileMeta.NumRows = forgedRows
	for _, rg := range fileMeta.RowGroups {
		rg.NumRows = forgedRows
		for _, col := range rg.Columns {
			if col.MetaData != nil {
				col.MetaData.NumValues = forgedRows
			}
		}
	}
	var out bytes.Buffer
	out.Write(data[:footerStart])
	serialized, err := fileMeta.Serialize(context.Background())
	if err != nil {
		t.Fatalf("Serialize footer: %v", err)
	}
	out.Write(serialized)
	var tail [8]byte
	binary.LittleEndian.PutUint32(tail[:4], uint32(len(serialized)))
	copy(tail[4:], "PAR1")
	out.Write(tail[:])
	return out.Bytes()
}
