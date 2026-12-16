package parquetio

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
)

func stringPageFixture(t testing.TB, longValue bool) ([]byte, []string) {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{{Name: "plain", Type: arrow.BinaryTypes.String}, {Name: "dictionary", Type: arrow.BinaryTypes.String}}, nil)
	props := parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Zstd), parquet.WithCompressionLevel(1),
		parquet.WithDictionaryDefault(false), parquet.WithDictionaryFor("dictionary", true), parquet.WithDataPageVersion(parquet.DataPageV2),
		parquet.WithBatchSize(64), parquet.WithDataPageSize(4096))
	values := make([]string, 4099)
	for i := range values {
		if i%13 != 0 {
			values[i] = fmt.Sprintf("rack-%05d/主机-%04d/東京/%020d\x00", i, i%391, i)
		}
	}
	if longValue {
		// Force a single value to span several blocks and exceed the
		// encoder's history window before advancing to the next page.
		values[2047] = strings.Repeat("主机-\x00/東京", 30000)
	}
	data, err := WriteRecordTable(t.Context(), schema, props, false, func(b *array.RecordBuilder) error {
		for _, col := range b.Fields() {
			col.(*array.StringBuilder).AppendValues(values, nil)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return data, values
}

func TestFastStringsSurviveDataPageChanges(t *testing.T) {
	data, values := stringPageFixture(t, true)
	reader, err := pqfile.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	table, ok, err := ReadRowGroupsFast(t.Context(), reader, nil)
	reader.Close()
	if err != nil || !ok {
		t.Fatalf("read string columns: fast=%v err=%v", ok, err)
	}
	defer table.Release()
	if table.NumRows() != int64(len(values)) || table.NumCols() != 2 {
		t.Fatalf("shape %d x %d", table.NumRows(), table.NumCols())
	}
	for col := range 2 {
		row := 0
		for _, chunk := range table.Column(col).Data().Chunks() {
			column := chunk.(*array.String)
			for i := range column.Len() {
				if got := column.Value(i); got != values[row] {
					t.Fatalf("column %d row %d mismatch (got %d bytes, want %d)", col, row, len(got), len(values[row]))
				}
				row++
			}
		}
	}
}

func BenchmarkReadStringPages(b *testing.B) {
	data, _ := stringPageFixture(b, false)
	b.ReportAllocs()
	for b.Loop() {
		table, release, err := ReadTable(b.Context(), data)
		if err != nil {
			b.Fatal(err)
		}
		table.Release()
		release()
	}
}
