package parquetio

import (
	"bytes"
	"context"
	"reflect"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

func buildMultiRowGroupTestParquet(t *testing.T) []byte {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "key", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "ver", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()

	// 3 row groups of 3 rows each:
	// RG 0: ["alpha-1", "alpha-2", "alpha-3"], ver [10, 20, 30]
	// RG 1: ["beta-1",  "beta-2",  "beta-3"],  ver [100, 200, 300]
	// RG 2: ["gamma-1", "gamma-2", "gamma-3"], ver [1000, 2000, 3000]
	keys := []string{"alpha-1", "alpha-2", "alpha-3", "beta-1", "beta-2", "beta-3", "gamma-1", "gamma-2", "gamma-3"}
	vers := []int64{10, 20, 30, 100, 200, 300, 1000, 2000, 3000}
	for i := range keys {
		b.Field(0).(*array.StringBuilder).Append(keys[i])
		b.Field(1).(*array.Int64Builder).Append(vers[i])
	}
	rec := b.NewRecordBatch()
	defer rec.Release()
	tbl := array.NewTableFromRecords(schema, []arrow.RecordBatch{rec})
	defer tbl.Release()

	var buf bytes.Buffer
	wp := parquet.NewWriterProperties(
		parquet.WithCompression(compress.Codecs.Snappy),
		parquet.WithStats(true),
	)
	ap := pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema(), pqarrow.WithAllocator(memory.DefaultAllocator))
	if err := pqarrow.WriteTable(tbl, &buf, 3, wp, ap); err != nil {
		t.Fatalf("WriteTable: %v", err)
	}
	return buf.Bytes()
}

func TestArch_P2_1_ParquetPredicatePushdownRowGroupPruning(t *testing.T) {
	raw := buildMultiRowGroupTestParquet(t)
	reader, err := pqfile.NewParquetReader(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("NewParquetReader: %v", err)
	}
	defer reader.Close()
	if reader.NumRowGroups() != 3 {
		t.Fatalf("NumRowGroups = %d, want 3", reader.NumRowGroups())
	}

	// IN-set pruning: only RG 0 and RG 2 match.
	inGroups := PruneRowGroupsByteArrayInSet(reader, 0, []string{"alpha-2", "gamma-1", "zzz-miss"})
	if !reflect.DeepEqual(inGroups, []int{0, 2}) {
		t.Fatalf("PruneRowGroupsByteArrayInSet = %v, want [0 2]", inGroups)
	}
	if empty := PruneRowGroupsByteArrayInSet(reader, 0, []string{"delta-1"}); len(empty) != 0 {
		t.Fatalf("disjoint IN-set = %v, want []", empty)
	}

	// Prefix pruning: "beta-" hits ONLY RG 1.
	prefGroups := PruneRowGroupsStringPrefix(reader, 0, "beta-")
	if !reflect.DeepEqual(prefGroups, []int{1}) {
		t.Fatalf("PruneRowGroupsStringPrefix(beta-) = %v, want [1]", prefGroups)
	}

	// String range pruning: ("alpha-3", "gamma-1") -> exclusive bounds hit ONLY RG 1.
	lo, hi := "alpha-3", "gamma-1"
	rngGroups := PruneRowGroupsStringRange(reader, 0, &lo, false, &hi, false)
	if !reflect.DeepEqual(rngGroups, []int{1}) {
		t.Fatalf("PruneRowGroupsStringRange exclusive = %v, want [1]", rngGroups)
	}

	// Int64 range pruning: [150, 250] hits ONLY RG 1.
	minV, maxV := int64(150), int64(250)
	intGroups := PruneRowGroupsInt64Range(reader, 1, &minV, &maxV)
	if !reflect.DeepEqual(intGroups, []int{1}) {
		t.Fatalf("PruneRowGroupsInt64Range = %v, want [1]", intGroups)
	}

	// Read only pruned row group 1 and verify row count == 3!
	tbl, err := ReadPreparedTableRowGroups(context.Background(), reader, []int{0, 1}, prefGroups)
	if err != nil {
		t.Fatalf("ReadPreparedTableRowGroups: %v", err)
	}
	defer tbl.Release()
	if tbl.NumRows() != 3 {
		t.Fatalf("pruned table NumRows = %d, want 3", tbl.NumRows())
	}
}
