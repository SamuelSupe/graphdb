package parquetio

import (
	"context"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

// prepareParquetPageIndexes computes page-index ranges once per selected row
// group. Arrow v18.6 creates a RowGroupReader per column; without WillNeed each
// of those readers walks ALL column metadata again, making setup quadratic in
// the column count, even for files without page indexes.
//
// WillNeed mutates an unsynchronized reader-local map. Call this only while the
// caller exclusively owns the reader, before starting any column workers; keep
// the prepared map unchanged until all of those workers have finished. nil
// selects all row groups, while a non-nil empty slice selects none, like Arrow.
func prepareParquetPageIndexes(ctx context.Context, reader *pqfile.Reader, rowGroups []int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	count := reader.NumRowGroups()
	// Arrow's WillNeed does not validate row-group ordinals before indexing its
	// metadata. Validate before calling it so malformed selections cannot panic.
	for _, group := range rowGroups {
		if group < 0 || group >= count {
			return fmt.Errorf("invalid row group specified: %d, file only has %d row groups", group, count)
		}
	}
	prepare := func(group int) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Preserve Arrow's default: inspect all columns of this row group and
		// retain both kinds of page indexes. In particular, do not suppress
		// invalid index locations or disable indexes to save allocations.
		return reader.GetPageIndexReader().WillNeed([]int32{int32(group)}, nil,
			metadata.PageIndexSelection{ColumnIndex: true, OffsetIndex: true})
	}
	if rowGroups == nil {
		for group := 0; group < count; group++ {
			if err := prepare(group); err != nil {
				return err
			}
		}
	} else {
		for _, group := range rowGroups {
			if err := prepare(group); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

// ReadPreparedTable reads a table after the caller acquires decode admission.
// The caller already owns a decode admission slot and the Parquet reader. This
// also lets receipt GC reuse its parsed footer after the retention prefilter.
func ReadPreparedTable(ctx context.Context, reader *pqfile.Reader) (arrow.Table, error) {
	if err := ValidateParquetRowBudget(reader, nil); err != nil {
		return nil, err
	}
	if err := prepareParquetPageIndexes(ctx, reader, nil); err != nil {
		return nil, err
	}
	if table, ok, err := readFlatTableFast(ctx, reader); ok || err != nil {
		return table, err
	}
	arrowReader, err := pqarrow.NewFileReader(reader, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		return nil, err
	}
	return arrowReader.ReadTable(ctx)
}
