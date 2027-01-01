package parquetio

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

type writerPropsBundle struct {
	codec           compress.Compression
	dictionary      bool
	compactCodec    compress.Compression
	compactLevel    int
	metadata        *parquet.WriterProperties
	data            *parquet.WriterProperties
	noStats         *parquet.WriterProperties
	compactNoStats  *parquet.WriterProperties
	compactManifest *parquet.WriterProperties
	compactPage     *parquet.WriterProperties
	compactPageTime *parquet.WriterProperties
}

var (
	configureWriterMu         sync.Mutex
	activeWriterProps         atomic.Pointer[writerPropsBundle]
	primitiveArrowWriterProps = pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(PooledAllocator()))
	defaultArrowWriterProps   = pqarrow.NewArrowWriterProperties(
		pqarrow.WithStoreSchema(),
		pqarrow.WithAllocator(PooledAllocator()),
	)
)

func init() {
	b := buildWriterPropsBundle(compress.Codecs.Snappy, false, compress.Codecs.Zstd, 1)
	activeWriterProps.Store(&b)
}

func parseCompressionCodec(compression string, fallback compress.Compression) (compress.Compression, error) {
	switch strings.ToLower(strings.TrimSpace(compression)) {
	case "":
		return fallback, nil
	case "snappy":
		return compress.Codecs.Snappy, nil
	case "zstd":
		return compress.Codecs.Zstd, nil
	case "gzip":
		return compress.Codecs.Gzip, nil
	case "none", "uncompressed":
		return compress.Codecs.Uncompressed, nil
	default:
		return 0, fmt.Errorf("unsupported parquet compression %q (want snappy, zstd, gzip, or none)", compression)
	}
}

func buildWriterPropsBundle(codec compress.Compression, dictionary bool, compactCodec compress.Compression, compactLevel int) writerPropsBundle {
	manifestExtra := []parquet.WriterProperty{parquet.WithStats(false)}
	if compactCodec == compress.Codecs.Zstd {
		manifestExtra = append(manifestExtra, parquet.WithCompressionLevelFor("segment_content_hash", max(compactLevel, 3)))
	}
	return writerPropsBundle{
		codec:        codec,
		dictionary:   dictionary,
		compactCodec: compactCodec,
		compactLevel: compactLevel,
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
		compactNoStats:  newCompactWriterPropertiesWith(compactCodec, compactLevel, parquet.WithStats(false)),
		compactManifest: newCompactWriterPropertiesWith(compactCodec, compactLevel, manifestExtra...),
		compactPage:     newCompactPagePropertiesWith(compactCodec, compactLevel, false),
		compactPageTime: newCompactPagePropertiesWith(compactCodec, compactLevel, true),
	}
}

func newCompactWriterPropertiesWith(codec compress.Compression, level int, extra ...parquet.WriterProperty) *parquet.WriterProperties {
	base := []parquet.WriterProperty{
		parquet.WithCompression(codec),
		parquet.WithDictionaryDefault(false),
		parquet.WithAllocator(PooledAllocator()),
	}
	if level > 0 && (codec == compress.Codecs.Zstd || codec == compress.Codecs.Gzip) {
		base = append(base, parquet.WithCompressionLevel(level))
	}
	return parquet.NewWriterProperties(append(base, extra...)...)
}

func newCompactPagePropertiesWith(codec compress.Compression, level int, dictionary bool) *parquet.WriterProperties {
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
	return newCompactWriterPropertiesWith(codec, level, opts...)
}

// ConfigureWriter configures Parquet compression ("snappy", "zstd", "gzip",
// or "none") and dictionary encoding for subsequently written Parquet objects.
// Existing objects remain readable regardless of write settings.
func ConfigureWriter(compression string, dictionary bool) error {
	codec, err := parseCompressionCodec(compression, compress.Codecs.Snappy)
	if err != nil {
		return err
	}
	configureWriterMu.Lock()
	defer configureWriterMu.Unlock()
	cur := activeWriterProps.Load()
	b := buildWriterPropsBundle(codec, dictionary, cur.compactCodec, cur.compactLevel)
	activeWriterProps.Store(&b)
	return nil
}

// ConfigureCompactWriter configures compression ("zstd", "snappy", "gzip", or
// "none") and optional compression level for compact Parquet pages and
// manifests. Level <= 0 defaults to 1.
func ConfigureCompactWriter(compression string, level int) error {
	codec, err := parseCompressionCodec(compression, compress.Codecs.Zstd)
	if err != nil {
		return err
	}
	if level < 0 {
		return fmt.Errorf("parquet compact compression level must be >= 0")
	}
	if level == 0 {
		level = 1
	}
	configureWriterMu.Lock()
	defer configureWriterMu.Unlock()
	cur := activeWriterProps.Load()
	b := buildWriterPropsBundle(cur.codec, cur.dictionary, codec, level)
	activeWriterProps.Store(&b)
	return nil
}

// DefaultMetadataWriterProperties returns cached writer properties for
// small control/metadata Parquet tables.
func DefaultMetadataWriterProperties() *parquet.WriterProperties {
	return activeWriterProps.Load().metadata
}

// CompactManifestProperties spends extra compression effort only on the
// long column of hexadecimal segment digests in a growing manifest.
func CompactManifestProperties() *parquet.WriterProperties {
	return activeWriterProps.Load().compactManifest
}

// CompactPageProperties keeps tiny pages free of dictionary headers.
func CompactPageProperties(rows int64) *parquet.WriterProperties {
	b := activeWriterProps.Load()
	if rows < 512 {
		return b.compactPage
	}
	return b.compactPageTime
}

// CompactNoStatsWriterProperties is for primitive tables that are always
// decoded in full. Keep the serialized Arrow schema for tables carrying
// metadata such as per-commit fingerprints required by older readers.
func CompactNoStatsWriterProperties() *parquet.WriterProperties {
	return activeWriterProps.Load().compactNoStats
}

// NoStatsDataWriterProperties returns cached writer properties with
// column statistics disabled.
func NoStatsDataWriterProperties() *parquet.WriterProperties {
	return activeWriterProps.Load().noStats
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
// as a Parquet buffer. Nil properties select the configured metadata encoding.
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
	b := activeWriterProps.Load()
	if writerProps == nil {
		writerProps = b.metadata
	}
	var buf bytes.Buffer
	buf.Grow(4096)
	arrowProps := defaultArrowWriterProps
	if (writerProps == b.compactNoStats || writerProps == b.compactManifest) && schema.Metadata().Len() == 0 {
		arrowProps = primitiveArrowWriterProps
	}
	if err := pqarrow.WriteTable(table, &buf, rowGroupSize, writerProps, arrowProps); err != nil {
		return nil, err
	}
	return buf.Bytes(), ctx.Err()
}
