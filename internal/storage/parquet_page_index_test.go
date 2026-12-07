package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage/parquetio"
)

// Wide, small files exercise the production workload: column initialization can
// cost far more than reading the few rows, with or without actual page indexes.
func pageIndexFixture(t testing.TB, columns, rows int, indexed bool) []byte {
	t.Helper()
	fields := make([]arrow.Field, columns)
	for i := range fields {
		fields[i] = arrow.Field{Name: fmt.Sprintf("column_%02d", i), Type: arrow.BinaryTypes.String, Nullable: true}
	}
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema(fields, nil))
	defer builder.Release()
	for col := range fields {
		values := builder.Field(col).(*array.StringBuilder)
		for row := range rows {
			if (row+col)%7 == 0 {
				values.AppendNull()
			} else {
				values.Append(fmt.Sprintf("row-%02d-column-%02d", row, col))
			}
		}
	}
	record := builder.NewRecordBatch()
	defer record.Release()
	table := array.NewTableFromRecords(record.Schema(), []arrow.RecordBatch{record})
	defer table.Release()
	var out bytes.Buffer
	props := parquet.NewWriterProperties(parquet.WithPageIndexEnabled(indexed), parquet.WithDictionaryDefault(false))
	if err := pqarrow.WriteTable(table, &out, 4, props, pqarrow.NewArrowWriterProperties()); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func pageIndexArrowReader(t testing.TB, data []byte, parallel bool) (*pqfile.Reader, *pqarrow.FileReader) {
	t.Helper()
	file, err := pqfile.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	reader, err := pqarrow.NewFileReader(file, pqarrow.ArrowReadProperties{BatchSize: 3, Parallel: parallel}, memory.DefaultAllocator)
	if err != nil {
		file.Close()
		t.Fatal(err)
	}
	return file, reader
}

func pageIndexReadRecords(t testing.TB, reader *pqarrow.FileReader, columns, groups []int, prepared bool) arrow.Table {
	t.Helper()
	ctx := context.Background()
	var records pqarrow.RecordReader
	var err error
	if prepared {
		var release func()
		records, release, err = parquetio.ReadRecordReader(ctx, reader, columns, groups)
		if err == nil {
			defer release()
		}
	} else {
		records, err = reader.GetRecordReader(ctx, columns, groups)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer records.Release()
	var batches []arrow.RecordBatch
	for records.Next() {
		batch := records.RecordBatch()
		batch.Retain()
		batches = append(batches, batch)
	}
	defer func() {
		for _, batch := range batches {
			batch.Release()
		}
	}()
	if err := records.Err(); err != nil {
		t.Fatal(err)
	}
	return array.NewTableFromRecords(records.Schema(), batches)
}

func TestParquetPageIndexPreparedReadsMatchArrow(t *testing.T) {
	for _, indexed := range []bool{false, true} {
		for _, parallel := range []bool{false, true} {
			t.Run(fmt.Sprintf("indexes-%t/parallel-%t", indexed, parallel), func(t *testing.T) {
				data := pageIndexFixture(t, 33, 12, indexed)
				file, reader := pageIndexArrowReader(t, data, parallel)
				defer file.Close()
				if file.NumRowGroups() != 3 {
					t.Fatalf("got %d row groups", file.NumRowGroups())
				}
				// Reuse one file reader sequentially across overlapping projections,
				// repeated groups, a wider projection, and an explicit empty selection.
				for _, selection := range []struct{ columns, groups []int }{
					{[]int{0, 7}, []int{2}},
					{[]int{5, 32}, []int{2, 0, 2}},
					{nil, nil},
					{[]int{1}, []int{}},
				} {
					baselineFile, baselineReader := pageIndexArrowReader(t, data, parallel)
					want := pageIndexReadRecords(t, baselineReader, selection.columns, selection.groups, false)
					got := pageIndexReadRecords(t, reader, selection.columns, selection.groups, true)
					matched := array.TableEqual(got, want)
					got.Release()
					want.Release()
					baselineFile.Close()
					if !matched {
						t.Fatalf("changed result for columns %v, groups %v", selection.columns, selection.groups)
					}
				}
				for group := 0; group < file.NumRowGroups(); group++ {
					indexes, err := file.GetPageIndexReader().RowGroup(group)
					if err != nil {
						t.Fatal(err)
					}
					if !indexed {
						if indexes != nil {
							t.Fatal("non-indexed fixture unexpectedly has indexes")
						}
						continue
					}
					if indexes == nil {
						t.Fatal("preparation disabled persisted page indexes")
					}
					for col := 0; col < 33; col++ {
						column, err := indexes.GetColumnIndex(col)
						if err != nil || column == nil {
							t.Fatalf("column index %d/%d lost: %v", group, col, err)
						}
						offset, err := indexes.GetOffsetIndex(col)
						if err != nil || offset == nil {
							t.Fatalf("offset index %d/%d lost: %v", group, col, err)
						}
					}
				}
			})
		}
	}
}

type pageIndexTrackedSource struct {
	*bytes.Reader
	closed bool
}

func (r *pageIndexTrackedSource) Close() error { r.closed = true; return nil }

func TestParquetPageIndexTablePreservesResultsAndSourceOwnership(t *testing.T) {
	for _, indexed := range []bool{false, true} {
		data := pageIndexFixture(t, 67, 9, indexed)
		want, err := pqarrow.ReadTable(context.Background(), bytes.NewReader(data), nil, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
		if err != nil {
			t.Fatal(err)
		}
		source := &pageIndexTrackedSource{Reader: bytes.NewReader(data)}
		got, release, err := parquetio.ReadTableReader(context.Background(), source)
		if err != nil {
			want.Release()
			t.Fatal(err)
		}
		matched := array.TableEqual(want, got)
		got.Release()
		release()
		want.Release()
		if !matched || source.closed {
			t.Fatalf("table changed=%t, caller source closed=%t", !matched, source.closed)
		}
	}
}

func TestParquetPageIndexSelectedGroupsLeaveOtherGroupsUnread(t *testing.T) {
	data := pageIndexFixture(t, 3, 12, true)
	file, reader := pageIndexArrowReader(t, data, true)
	defer file.Close()
	// The skipped group has malformed index metadata. Reading an earlier group
	// must remain possible; preparing every group eagerly would change this.
	offset, length := int64(-1), int32(1)
	column := file.MetaData().RowGroups[2].Columns[2]
	column.ColumnIndexOffset, column.ColumnIndexLength = &offset, &length
	got := pageIndexReadRecords(t, reader, []int{0}, []int{0}, true)
	if got.NumRows() != 4 {
		got.Release()
		t.Fatal("unexpected row count in selected group")
	}
	got.Release()
	// Even though the bad column is not projected, Arrow originally validates
	// the whole selected group. Keep that validation rather than hiding damage.
	_, release, err := parquetio.ReadRecordReader(context.Background(), reader, []int{0}, []int{2})
	if release != nil {
		release()
	}
	if err == nil {
		t.Fatal("malformed index in a selected group was ignored")
	}
}

func TestParquetPageIndexSeekRetainsOffsetIndexBehavior(t *testing.T) {
	data := pageIndexFixture(t, 5, 12, true)
	baselineFile, baseline := pageIndexArrowReader(t, data, true)
	defer baselineFile.Close()
	file, reader := pageIndexArrowReader(t, data, true)
	defer file.Close()
	want, err := baseline.GetRecordReader(context.Background(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer want.Release()
	got, release, err := parquetio.ReadRecordReader(context.Background(), reader, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	defer got.Release()
	if err := want.SeekToRow(5); err != nil {
		t.Fatal(err)
	}
	if err := got.SeekToRow(5); err != nil {
		t.Fatal(err)
	}
	for want.Next() {
		if !got.Next() || !array.RecordEqual(want.RecordBatch(), got.RecordBatch()) {
			t.Fatal("prepared reader changed indexed seek results")
		}
	}
	if got.Next() || want.Err() != nil || got.Err() != nil {
		t.Fatalf("seek completion differs: baseline=%v prepared=%v", want.Err(), got.Err())
	}
}

func TestParquetPageIndexPreparationErrorsReleaseAdmission(t *testing.T) {
	ConfigureParquetDecodeMaxConcurrent(1)
	t.Cleanup(func() { ConfigureParquetDecodeMaxConcurrent(0) })
	data := pageIndexFixture(t, 3, 8, false)
	for _, mode := range []string{"canceled", "negative-group", "out-of-range-group", "invalid-page-index"} {
		t.Run(mode, func(t *testing.T) {
			file, reader := pageIndexArrowReader(t, data, true)
			defer file.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var groups []int
			switch mode {
			case "canceled":
				cancel()
			case "negative-group":
				groups = []int{-1}
			case "out-of-range-group":
				groups = []int{file.NumRowGroups()}
			case "invalid-page-index":
				offset, length := int64(-1), int32(1)
				column := file.MetaData().RowGroups[0].Columns[0]
				column.ColumnIndexOffset, column.ColumnIndexLength = &offset, &length
			}
			_, release, err := parquetio.ReadRecordReader(ctx, reader, nil, groups)
			if release != nil {
				release()
			}
			if err == nil || (mode == "canceled" && !errors.Is(err, context.Canceled)) {
				t.Fatalf("unexpected error: %v", err)
			}
			next, stop := context.WithTimeout(context.Background(), time.Second)
			defer stop()
			release, err = parquetio.AcquireDecode(next)
			if err != nil {
				t.Fatalf("admission leaked: %v", err)
			}
			release()
		})
	}
}

func TestParquetPageIndexPreparationReducesWideFileAllocations(t *testing.T) {
	for _, columns := range []int{33, 67} {
		t.Run(fmt.Sprint(columns), func(t *testing.T) {
			data := pageIndexFixture(t, columns, 4, false)
			measure := func(prepared bool) float64 {
				return testing.AllocsPerRun(5, func() {
					file, reader := pageIndexArrowReader(t, data, false)
					var records pqarrow.RecordReader
					var err error
					if prepared {
						var release func()
						records, release, err = parquetio.ReadRecordReader(context.Background(), reader, nil, nil)
						if err == nil {
							defer release()
						}
					} else {
						records, err = reader.GetRecordReader(context.Background(), nil, nil)
					}
					if err != nil {
						file.Close()
						t.Fatal(err)
					}
					records.Release()
					file.Close()
				})
			}
			legacy, prepared := measure(false), measure(true)
			t.Logf("columns=%d allocations: legacy=%.0f prepared=%.0f", columns, legacy, prepared)
			if prepared >= legacy*0.8 {
				t.Fatalf("wide-file initialization still allocates too much: legacy %.0f, prepared %.0f", legacy, prepared)
			}
		})
	}
}

func BenchmarkParquetPageIndexReadTable(b *testing.B) {
	for _, columns := range []int{33, 67} {
		data := pageIndexFixture(b, columns, 4, false)
		for _, prepared := range []bool{false, true} {
			b.Run(fmt.Sprintf("columns_%d/prepared_%t", columns, prepared), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					var table arrow.Table
					var err error
					if prepared {
						var release func()
						table, release, err = parquetio.ReadTable(context.Background(), data)
						if err == nil {
							table.Release()
							release()
						}
					} else {
						table, err = pqarrow.ReadTable(context.Background(), bytes.NewReader(data), nil, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
						if err == nil {
							table.Release()
						}
					}
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
