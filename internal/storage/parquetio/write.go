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
	compactNoStatsWriterProps     = newCompactWriterProperties(parquet.WithStats(false))
	compactManifestProps          = newCompactWriterProperties(parquet.WithStats(false), parquet.WithCompressionLevelFor("segment_content_hash", 3))
	compactPageProps              = newCompactPageProperties(false)
	compactPageTimeProps          = newCompactPageProperties(true)
	defaultNoStatsDataWriterProps = parquet.NewWriterProperties(
		parquet.WithCompression(compress.Codecs.Snappy),
		parquet.WithDictionaryDefault(false),
		parquet.WithStats(false),
		parquet.WithAllocator(PooledAllocator()),
	)
	primitiveArrowWriterProps = pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(PooledAllocator()))
	defaultArrowWriterProps   = pqarrow.NewArrowWriterProperties(
		pqarrow.WithStoreSchema(),
		pqarrow.WithAllocator(PooledAllocator()),
	)
)

func newCompactWriterProperties(extra ...parquet.WriterProperty) *parquet.WriterProperties {
	base := []parquet.WriterProperty{
		parquet.WithCompression(compress.Codecs.Zstd),
		parquet.WithCompressionLevel(1),
		parquet.WithDictionaryDefault(false),
		parquet.WithAllocator(PooledAllocator()),
	}
	return parquet.NewWriterProperties(append(base, extra...)...)
}

// CompactManifestProperties spends extra compression effort only on the
// long column of hexadecimal segment digests in a growing manifest.
func CompactManifestProperties() *parquet.WriterProperties { return compactManifestProps }

func newCompactPageProperties(dictionary bool) *parquet.WriterProperties {
	opts := []parquet.WriterProperty{
		parquet.WithDataPageVersion(parquet.DataPageV2),
		parquet.WithStats(false),
	}
	// Keep the predicates used by entity and edge scans, and numeric and
	// boolean columns where all-zero statistics can skip decoding.
	for _, name := range []string{
		"shard", "kind", "from", "to", "source", "field_source_source", "entity_source_source", "edge_source_source",
		"bool_value", "entity_source_stale", "source_priority", "field_source_priority", "field_source_version",
		"entity_source_priority", "edge_source_priority",
	} {
		opts = append(opts, parquet.WithStatsFor(name, true))
	}
	if dictionary {
		// A page with hundreds of timestamps can have thousands of rows.
		// Cap the dictionary per column so unique imports fall back to plain encoding.
		opts = append(opts, parquet.WithDictionaryPageSizeLimit(16<<10))
		for _, name := range []string{
			"entity_updated_at", "edge_updated_at", "field_source_updated_at",
			"entity_source_observed_at", "edge_source_observed_at",
		} {
			opts = append(opts, parquet.WithDictionaryFor(name, true))
		}
	}
	return newCompactWriterProperties(opts...)
}

// CompactPageProperties keeps tiny pages free of dictionary headers.
func CompactPageProperties(rows int64) *parquet.WriterProperties {
	if rows < 512 {
		return compactPageProps
	}
	return compactPageTimeProps
}

// CompactNoStatsWriterProperties is for primitive tables that are always
// decoded in full. Keep the serialized Arrow schema for tables carrying
// metadata such as per-commit fingerprints required by older readers.
func CompactNoStatsWriterProperties() *parquet.WriterProperties {
	return compactNoStatsWriterProps
}

// NoStatsDataWriterProperties returns cached Snappy writer properties with
// column statistics and dictionaries disabled.
func NoStatsDataWriterProperties() *parquet.WriterProperties {
	return defaultNoStatsDataWriterProps
}

// PrimitiveArrowWriterProperties omits the redundant serialized Arrow
// schema. Only use it for Parquet-native primitive columns without metadata.
func PrimitiveArrowWriterProperties() pqarrow.ArrowWriterProperties {
	return primitiveArrowWriterProps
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
// as a Parquet buffer. Nil properties select the usual Snappy encoding.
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
	arrowProps := defaultArrowWriterProps
	if (writerProps == compactNoStatsWriterProps || writerProps == compactManifestProps) && schema.Metadata().Len() == 0 {
		arrowProps = primitiveArrowWriterProps
	}
	if err := pqarrow.WriteTable(table, &buf, rowGroupSize, writerProps, arrowProps); err != nil {
		return nil, err
	}
	return buf.Bytes(), ctx.Err()
}
