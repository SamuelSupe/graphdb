package parquetio

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

type writerPropsBundle struct {
	codec      compress.Compression
	dictionary bool
	metadata   *parquet.WriterProperties
	data       *parquet.WriterProperties
	noStats    *parquet.WriterProperties
}

var (
	activeWriterProps       atomic.Pointer[writerPropsBundle]
	defaultArrowWriterProps = pqarrow.NewArrowWriterProperties(
		pqarrow.WithStoreSchema(),
		pqarrow.WithAllocator(PooledAllocator()),
	)
)

func init() {
	b := buildWriterPropsBundle(compress.Codecs.Snappy, false)
	activeWriterProps.Store(&b)
}

func buildWriterPropsBundle(codec compress.Compression, dictionary bool) writerPropsBundle {
	return writerPropsBundle{
		codec:      codec,
		dictionary: dictionary,
		metadata: parquet.NewWriterProperties(
			parquet.WithCompression(codec),
			parquet.WithDictionaryDefault(dictionary),
			parquet.WithAllocator(PooledAllocator()),
		),
		data: parquet.NewWriterProperties(
			parquet.WithCompression(codec),
			parquet.WithDictionaryDefault(dictionary),
			parquet.WithAllocator(PooledAllocator()),
		),
		noStats: parquet.NewWriterProperties(
			parquet.WithCompression(codec),
			parquet.WithDictionaryDefault(dictionary),
			parquet.WithStats(false),
			parquet.WithAllocator(PooledAllocator()),
		),
	}
}

// ConfigureWriter configures Parquet compression ("snappy", "zstd", "gzip",
// or "none") and dictionary encoding for subsequently written Parquet objects.
// Existing objects remain readable regardless of write settings.
func ConfigureWriter(compression string, dictionary bool) error {
	var codec compress.Compression
	switch strings.ToLower(strings.TrimSpace(compression)) {
	case "", "snappy":
		codec = compress.Codecs.Snappy
	case "zstd":
		codec = compress.Codecs.Zstd
	case "gzip":
		codec = compress.Codecs.Gzip
	case "none", "uncompressed":
		codec = compress.Codecs.Uncompressed
	default:
		return fmt.Errorf("unsupported parquet compression %q (want snappy, zstd, gzip, or none)", compression)
	}
	b := buildWriterPropsBundle(codec, dictionary)
	activeWriterProps.Store(&b)
	return nil
}

// DefaultMetadataWriterProperties returns cached writer properties for
// small control/metadata Parquet tables.
func DefaultMetadataWriterProperties() *parquet.WriterProperties {
	return activeWriterProps.Load().metadata
}

// NoStatsDataWriterProperties returns cached writer properties with
// column statistics disabled.
func NoStatsDataWriterProperties() *parquet.WriterProperties {
	return activeWriterProps.Load().noStats
}

// DefaultArrowWriterProperties returns cached Arrow writer properties with
// schema metadata enabled.
func DefaultArrowWriterProperties() pqarrow.ArrowWriterProperties {
	return defaultArrowWriterProps
}

func DataWriterProperties(schema *arrow.Schema, extra ...parquet.WriterProperty) *parquet.WriterProperties {
	b := activeWriterProps.Load()
	if len(extra) == 0 {
		return b.data
	}
	options := make([]parquet.WriterProperty, 0, 3+len(extra))
	options = append(options,
		parquet.WithCompression(b.codec),
		parquet.WithDictionaryDefault(b.dictionary),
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
		writerProps = DefaultMetadataWriterProperties()
	}
	var buf bytes.Buffer
	buf.Grow(4096)
	if err := pqarrow.WriteTable(table, &buf, rowGroupSize, writerProps, defaultArrowWriterProps); err != nil {
		return nil, err
	}
	return buf.Bytes(), ctx.Err()
}
