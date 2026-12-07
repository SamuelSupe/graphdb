package parquetio

import (
	"bytes"
	"context"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

var (
	defaultMetadataWriterProps = parquet.NewWriterProperties(
		parquet.WithCompression(compress.Codecs.Snappy),
		parquet.WithDictionaryDefault(false),
		parquet.WithAllocator(PooledAllocator()),
	)
	defaultDataWriterProps = parquet.NewWriterProperties(
		parquet.WithCompression(compress.Codecs.Snappy),
		parquet.WithDictionaryDefault(false),
		parquet.WithAllocator(PooledAllocator()),
	)
	defaultNoStatsDataWriterProps = parquet.NewWriterProperties(
		parquet.WithCompression(compress.Codecs.Snappy),
		parquet.WithDictionaryDefault(false),
		parquet.WithStats(false),
		parquet.WithAllocator(PooledAllocator()),
	)
	defaultArrowWriterProps = pqarrow.NewArrowWriterProperties(
		pqarrow.WithStoreSchema(),
		pqarrow.WithAllocator(PooledAllocator()),
	)
)

// DefaultMetadataWriterProperties returns cached Snappy writer properties for
// small control/metadata Parquet tables.
func DefaultMetadataWriterProperties() *parquet.WriterProperties {
	return defaultMetadataWriterProps
}

// NoStatsDataWriterProperties returns cached Snappy writer properties with
// column statistics and dictionaries disabled.
func NoStatsDataWriterProperties() *parquet.WriterProperties {
	return defaultNoStatsDataWriterProps
}

// DefaultArrowWriterProperties returns cached Arrow writer properties with
// schema metadata enabled.
func DefaultArrowWriterProperties() pqarrow.ArrowWriterProperties {
	return defaultArrowWriterProps
}

func DataWriterProperties(schema *arrow.Schema, extra ...parquet.WriterProperty) *parquet.WriterProperties {
	if len(extra) == 0 {
		return defaultDataWriterProps
	}
	options := make([]parquet.WriterProperty, 0, 3+len(extra))
	options = append(options,
		parquet.WithCompression(compress.Codecs.Snappy),
		parquet.WithDictionaryDefault(false),
		parquet.WithAllocator(PooledAllocator()),
	)
	return parquet.NewWriterProperties(append(options, extra...)...)
}

const MaxParquetMetadataRowGroupRows int64 = 1024

func MetadataRowGroupRows(rows int64) int64 {
	if rows < 1 {
		return 1
	}
	return min(rows, MaxParquetMetadataRowGroupRows)
}

// WriteRecordTable builds a single-batch Arrow table using fill and writes it
// as a Snappy-compressed Parquet buffer, ensuring all Arrow resources are released.
func WriteRecordTable(
	ctx context.Context,
	schema *arrow.Schema,
	writerProps *parquet.WriterProperties,
	metadataRowGroups bool,
	fill func(*array.RecordBuilder) error,
) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	builder := array.NewRecordBuilder(PooledAllocator(), schema)
	defer builder.Release()
	if err := fill(builder); err != nil {
		return nil, err
	}
	batch := builder.NewRecordBatch()
	defer batch.Release()
	table := array.NewTableFromRecords(schema, []arrow.RecordBatch{batch})
	defer table.Release()

	rowGroupSize := table.NumRows()
	if metadataRowGroups {
		rowGroupSize = MetadataRowGroupRows(rowGroupSize)
	} else if rowGroupSize < 1 {
		rowGroupSize = 1
	}
	if writerProps == nil {
		writerProps = defaultMetadataWriterProps
	}
	var buf bytes.Buffer
	buf.Grow(4096)
	if err := pqarrow.WriteTable(table, &buf, rowGroupSize, writerProps, defaultArrowWriterProps); err != nil {
		return nil, err
	}
	return buf.Bytes(), ctx.Err()
}
