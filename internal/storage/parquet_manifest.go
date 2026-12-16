package storage

import (
	"context"
	"fmt"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
)

const (
	parquetManifestColumnLayoutVersion = iota
	parquetManifestColumnTenantID
	parquetManifestColumnVersion
	parquetManifestColumnHeadCommitID
	parquetManifestColumnSnapshotKey
	parquetManifestColumnSnapshotCatalogKey
	parquetManifestColumnSnapshotVersion
	parquetManifestColumnUpdatedAt
	parquetManifestColumnContentHash
	parquetManifestColumnCommitSegmentCount
	parquetManifestColumnCommitKeyCount
	parquetManifestColumnRowKind
	parquetManifestColumnOrdinal
	parquetManifestColumnCommitKey
	parquetManifestColumnSegmentKey
	parquetManifestColumnSegmentCodec
	parquetManifestColumnSegmentFirstVersion
	parquetManifestColumnSegmentLastVersion
	parquetManifestColumnSegmentCount
	parquetManifestColumnSegmentContentHash
	parquetManifestColumnWriterFence
	parquetManifestColumnWriterFenceEpoch
	parquetManifestColumnDataHash
	parquetManifestColumnLegacyMergeThrough
	parquetManifestColumnSegmentSize
)

const (
	manifestRowKindMetadata      = "metadata"
	manifestRowKindCommitSegment = "commit_segment"
	manifestRowKindCommitKey     = "commit_key"
)

func marshalParquetManifest(ctx context.Context, manifest Manifest) ([]byte, error) {
	return encodeParquetManifest(ctx, manifest, false)
}

func encodeParquetManifest(ctx context.Context, manifest Manifest, compact bool) ([]byte, error) {
	normalized := normalizeManifestForParquet(manifest)
	hash, err := manifestContentHash(normalized)
	if err != nil {
		return nil, err
	}
	updatedAt := parquetio.FormatTime(normalized.UpdatedAt)
	layoutVersion := int64(normalized.LayoutVersion)
	segmentCount := int64(len(normalized.CommitSegments))
	commitKeyCount := int64(len(normalized.CommitKeys))

	hasSegmentSize := false
	for _, seg := range normalized.CommitSegments {
		if seg.Size > 0 {
			hasSegmentSize = true
			break
		}
	}
	schema := cachedParquetManifestSchema
	if hasSegmentSize {
		schema = parquetManifestExtendedSchema
	} else if normalized.LegacyMergeThrough != 0 {
		schema = parquetManifestLegacyMergeSchema
	}
	var props *parquet.WriterProperties
	if compact {
		props = parquetio.CompactManifestProperties()
	}
	return parquetio.WriteRecordTable(ctx, schema, props, true, func(builder *array.RecordBuilder) error {
		rowCount := len(normalized.CommitSegments) + len(normalized.CommitKeys)
		if rowCount == 0 {
			rowCount = 1
		}
		builder.Reserve(rowCount)
		bLayoutVersion := builder.Field(parquetManifestColumnLayoutVersion).(*array.Int64Builder)
		bTenantID := builder.Field(parquetManifestColumnTenantID).(*array.StringBuilder)
		bVersion := builder.Field(parquetManifestColumnVersion).(*array.Int64Builder)
		bHeadCommitID := builder.Field(parquetManifestColumnHeadCommitID).(*array.StringBuilder)
		bSnapshotKey := builder.Field(parquetManifestColumnSnapshotKey).(*array.StringBuilder)
		bSnapshotCatalogKey := builder.Field(parquetManifestColumnSnapshotCatalogKey).(*array.StringBuilder)
		bSnapshotVersion := builder.Field(parquetManifestColumnSnapshotVersion).(*array.Int64Builder)
		bUpdatedAt := builder.Field(parquetManifestColumnUpdatedAt).(*array.StringBuilder)
		bContentHash := builder.Field(parquetManifestColumnContentHash).(*array.StringBuilder)
		bCommitSegmentCount := builder.Field(parquetManifestColumnCommitSegmentCount).(*array.Int64Builder)
		bCommitKeyCount := builder.Field(parquetManifestColumnCommitKeyCount).(*array.Int64Builder)
		bRowKind := builder.Field(parquetManifestColumnRowKind).(*array.StringBuilder)
		bOrdinal := builder.Field(parquetManifestColumnOrdinal).(*array.Int64Builder)
		bCommitKey := builder.Field(parquetManifestColumnCommitKey).(*array.StringBuilder)
		bSegmentKey := builder.Field(parquetManifestColumnSegmentKey).(*array.StringBuilder)
		bSegmentCodec := builder.Field(parquetManifestColumnSegmentCodec).(*array.StringBuilder)
		bSegmentFirstVersion := builder.Field(parquetManifestColumnSegmentFirstVersion).(*array.Int64Builder)
		bSegmentLastVersion := builder.Field(parquetManifestColumnSegmentLastVersion).(*array.Int64Builder)
		bSegmentCount := builder.Field(parquetManifestColumnSegmentCount).(*array.Int64Builder)
		bSegmentContentHash := builder.Field(parquetManifestColumnSegmentContentHash).(*array.StringBuilder)
		bWriterFence := builder.Field(parquetManifestColumnWriterFence).(*array.StringBuilder)
		bWriterFenceEpoch := builder.Field(parquetManifestColumnWriterFenceEpoch).(*array.Int64Builder)
		bDataHash := builder.Field(parquetManifestColumnDataHash).(*array.StringBuilder)

		appendRow := func(kind string, ordinal int, commitKey string, segment CommitSegmentRef) {
			bLayoutVersion.Append(layoutVersion)
			bTenantID.Append(normalized.TenantID)
			bVersion.Append(normalized.Version)
			bHeadCommitID.Append(normalized.HeadCommitID)
			bSnapshotKey.Append(normalized.SnapshotKey)
			bSnapshotCatalogKey.Append(normalized.SnapshotCatalogKey)
			bSnapshotVersion.Append(normalized.SnapshotVersion)
			bUpdatedAt.Append(updatedAt)
			bContentHash.Append(hash)
			bCommitSegmentCount.Append(segmentCount)
			bCommitKeyCount.Append(commitKeyCount)
			bRowKind.Append(kind)
			bOrdinal.Append(int64(ordinal))
			bCommitKey.Append(commitKey)
			bSegmentKey.Append(segment.Key)
			bSegmentCodec.Append(segment.Codec)
			bSegmentFirstVersion.Append(segment.FirstVersion)
			bSegmentLastVersion.Append(segment.LastVersion)
			bSegmentCount.Append(int64(segment.Count))
			bSegmentContentHash.Append(segment.ContentHash)
			bWriterFence.Append(normalized.WriterFence)
			bWriterFenceEpoch.Append(normalized.WriterFenceEpoch)
			bDataHash.Append(normalized.DataHash)
			if hasSegmentSize || normalized.LegacyMergeThrough != 0 {
				builder.Field(parquetManifestColumnLegacyMergeThrough).(*array.Int64Builder).Append(normalized.LegacyMergeThrough)
			}
			if hasSegmentSize {
				builder.Field(parquetManifestColumnSegmentSize).(*array.Int64Builder).Append(segment.Size)
			}
		}

		if len(normalized.CommitSegments) == 0 && len(normalized.CommitKeys) == 0 {
			appendRow(manifestRowKindMetadata, 0, "", CommitSegmentRef{})
		} else {
			for i, segment := range normalized.CommitSegments {
				appendRow(manifestRowKindCommitSegment, i, "", segment)
			}
			for i, key := range normalized.CommitKeys {
				appendRow(manifestRowKindCommitKey, i, key, CommitSegmentRef{})
			}
		}
		return nil
	})
}

func decodeParquetManifest(ctx context.Context, data []byte) (Manifest, error) {
	table, release, err := parquetio.ReadControlTable(ctx, data)
	if err != nil {
		return Manifest{}, err
	}
	defer release()
	defer table.Release()
	if table.NumCols() <= int64(parquetManifestColumnDataHash) || table.Schema().Field(parquetManifestColumnDataHash).Name != "data_hash" {
		return Manifest{}, fmt.Errorf("unsupported pre-2.0 manifest: use a new data directory for GGraphDB 2.0")
	}
	if table.NumRows() < 1 {
		return Manifest{}, fmt.Errorf("parquet manifest is empty")
	}

	reader := array.NewTableReader(table, 1024)
	defer reader.Release()

	var manifest Manifest
	var expectedUpdatedAt string
	var expectedHash string
	var segmentCount int64
	var commitKeyCount int64
	rows := 0
	for reader.Next() {
		batch := reader.RecordBatch()
		columns, err := parquetManifestColumns(batch)
		if err != nil {
			return Manifest{}, err
		}
		for i := 0; i < int(batch.NumRows()); i++ {
			if rows == 0 {
				expectedUpdatedAt = strings.Clone(columns.updatedAt.Value(i))
				manifest = Manifest{
					LayoutVersion:      int(columns.layoutVersion.Value(i)),
					TenantID:           strings.Clone(columns.tenantID.Value(i)),
					Version:            columns.version.Value(i),
					HeadCommitID:       strings.Clone(columns.headCommitID.Value(i)),
					SnapshotKey:        strings.Clone(columns.snapshotKey.Value(i)),
					SnapshotCatalogKey: strings.Clone(columns.snapshotCatalogKey.Value(i)),
					SnapshotVersion:    columns.snapshotVersion.Value(i),
					UpdatedAt:          parquetio.ParseTime(expectedUpdatedAt),
				}
				if columns.writerFence != nil {
					manifest.WriterFence = strings.Clone(columns.writerFence.Value(i))
				}
				if columns.writerFenceEpoch != nil {
					manifest.WriterFenceEpoch = columns.writerFenceEpoch.Value(i)
				}
				if columns.dataHash != nil {
					manifest.DataHash = strings.Clone(columns.dataHash.Value(i))
				}
				if columns.legacyMergeThrough != nil {
					manifest.LegacyMergeThrough = columns.legacyMergeThrough.Value(i)
				}
				expectedHash = strings.Clone(columns.contentHash.Value(i))
				segmentCount = columns.commitSegmentCount.Value(i)
				commitKeyCount = columns.commitKeyCount.Value(i)
			} else if !manifestRowMatchesMetadata(manifest, expectedUpdatedAt, columns, i) ||
				expectedHash != columns.contentHash.Value(i) ||
				segmentCount != columns.commitSegmentCount.Value(i) ||
				commitKeyCount != columns.commitKeyCount.Value(i) {
				return Manifest{}, fmt.Errorf("manifest identity mismatch")
			}
			switch kind := columns.rowKind.Value(i); kind {
			case manifestRowKindMetadata:
				if segmentCount != 0 || commitKeyCount != 0 {
					return Manifest{}, fmt.Errorf("manifest metadata row cannot contain tail entries")
				}
			case manifestRowKindCommitSegment:
				if int64(len(manifest.CommitSegments)) != columns.ordinal.Value(i) {
					return Manifest{}, fmt.Errorf("manifest commit segment ordinal mismatch")
				}
				seg := CommitSegmentRef{
					Key:          strings.Clone(columns.segmentKey.Value(i)),
					Codec:        strings.Clone(columns.segmentCodec.Value(i)),
					FirstVersion: columns.segmentFirstVersion.Value(i),
					LastVersion:  columns.segmentLastVersion.Value(i),
					Count:        int(columns.segmentCount.Value(i)),
					ContentHash:  strings.Clone(columns.segmentContentHash.Value(i)),
				}
				if columns.segmentSize != nil {
					seg.Size = columns.segmentSize.Value(i)
				}
				manifest.CommitSegments = append(manifest.CommitSegments, seg)
			case manifestRowKindCommitKey:
				if int64(len(manifest.CommitKeys)) != columns.ordinal.Value(i) {
					return Manifest{}, fmt.Errorf("manifest commit key ordinal mismatch")
				}
				manifest.CommitKeys = append(manifest.CommitKeys, strings.Clone(columns.commitKey.Value(i)))
			default:
				return Manifest{}, fmt.Errorf("unknown manifest row kind %q", kind)
			}
			rows++
		}
	}
	if int64(len(manifest.CommitSegments)) != segmentCount || int64(len(manifest.CommitKeys)) != commitKeyCount {
		return Manifest{}, fmt.Errorf("manifest tail count mismatch")
	}
	hash, err := manifestContentHash(manifest)
	if err != nil {
		return Manifest{}, err
	}
	if expectedHash == "" || expectedHash != hash {
		return Manifest{}, fmt.Errorf("manifest content hash mismatch")
	}
	manifest.SnapshotVersion = manifestSnapshotBase(manifest)
	return manifest, nil
}

type parquetManifestColumnSet struct {
	layoutVersion       *array.Int64
	tenantID            *array.String
	version             *array.Int64
	headCommitID        *array.String
	snapshotKey         *array.String
	snapshotCatalogKey  *array.String
	snapshotVersion     *array.Int64
	updatedAt           *array.String
	contentHash         *array.String
	commitSegmentCount  *array.Int64
	commitKeyCount      *array.Int64
	rowKind             *array.String
	ordinal             *array.Int64
	commitKey           *array.String
	segmentKey          *array.String
	segmentCodec        *array.String
	segmentFirstVersion *array.Int64
	segmentLastVersion  *array.Int64
	segmentCount        *array.Int64
	segmentContentHash  *array.String
	writerFence         *array.String
	writerFenceEpoch    *array.Int64
	dataHash            *array.String
	legacyMergeThrough  *array.Int64
	segmentSize         *array.Int64
}

func parquetManifestColumns(batch arrow.RecordBatch) (parquetManifestColumnSet, error) {
	var columns parquetManifestColumnSet
	var err error
	if columns.layoutVersion, err = parquetio.Int64Column(batch, parquetManifestColumnLayoutVersion, "layout_version"); err != nil {
		return columns, err
	}
	if columns.tenantID, err = parquetio.StringColumn(batch, parquetManifestColumnTenantID, "tenant_id"); err != nil {
		return columns, err
	}
	if columns.version, err = parquetio.Int64Column(batch, parquetManifestColumnVersion, "version"); err != nil {
		return columns, err
	}
	if columns.headCommitID, err = parquetio.StringColumn(batch, parquetManifestColumnHeadCommitID, "head_commit_id"); err != nil {
		return columns, err
	}
	if columns.snapshotKey, err = parquetio.StringColumn(batch, parquetManifestColumnSnapshotKey, "snapshot_key"); err != nil {
		return columns, err
	}
	if columns.snapshotCatalogKey, err = parquetio.StringColumn(batch, parquetManifestColumnSnapshotCatalogKey, "snapshot_catalog_key"); err != nil {
		return columns, err
	}
	if columns.snapshotVersion, err = parquetio.Int64Column(batch, parquetManifestColumnSnapshotVersion, "snapshot_version"); err != nil {
		return columns, err
	}
	if columns.updatedAt, err = parquetio.StringColumn(batch, parquetManifestColumnUpdatedAt, "updated_at"); err != nil {
		return columns, err
	}
	if columns.contentHash, err = parquetio.StringColumn(batch, parquetManifestColumnContentHash, "content_hash"); err != nil {
		return columns, err
	}
	if columns.commitSegmentCount, err = parquetio.Int64Column(batch, parquetManifestColumnCommitSegmentCount, "commit_segment_count"); err != nil {
		return columns, err
	}
	if columns.commitKeyCount, err = parquetio.Int64Column(batch, parquetManifestColumnCommitKeyCount, "commit_key_count"); err != nil {
		return columns, err
	}
	if columns.rowKind, err = parquetio.StringColumn(batch, parquetManifestColumnRowKind, "row_kind"); err != nil {
		return columns, err
	}
	if columns.ordinal, err = parquetio.Int64Column(batch, parquetManifestColumnOrdinal, "ordinal"); err != nil {
		return columns, err
	}
	if columns.commitKey, err = parquetio.StringColumn(batch, parquetManifestColumnCommitKey, "commit_key"); err != nil {
		return columns, err
	}
	if columns.segmentKey, err = parquetio.StringColumn(batch, parquetManifestColumnSegmentKey, "segment_key"); err != nil {
		return columns, err
	}
	if columns.segmentCodec, err = parquetio.StringColumn(batch, parquetManifestColumnSegmentCodec, "segment_codec"); err != nil {
		return columns, err
	}
	if columns.segmentFirstVersion, err = parquetio.Int64Column(batch, parquetManifestColumnSegmentFirstVersion, "segment_first_version"); err != nil {
		return columns, err
	}
	if columns.segmentLastVersion, err = parquetio.Int64Column(batch, parquetManifestColumnSegmentLastVersion, "segment_last_version"); err != nil {
		return columns, err
	}
	if columns.segmentCount, err = parquetio.Int64Column(batch, parquetManifestColumnSegmentCount, "segment_count"); err != nil {
		return columns, err
	}
	if columns.segmentContentHash, err = parquetio.StringColumn(batch, parquetManifestColumnSegmentContentHash, "segment_content_hash"); err != nil {
		return columns, err
	}
	if batch.NumCols() > int64(parquetManifestColumnWriterFence) {
		if columns.writerFence, err = parquetio.StringColumn(batch, parquetManifestColumnWriterFence, "writer_fence"); err != nil {
			return columns, err
		}
	}
	if batch.NumCols() > int64(parquetManifestColumnWriterFenceEpoch) {
		if columns.writerFenceEpoch, err = parquetio.Int64Column(batch, parquetManifestColumnWriterFenceEpoch, "writer_fence_epoch"); err != nil {
			return columns, err
		}
	}
	if batch.NumCols() > int64(parquetManifestColumnDataHash) {
		if columns.dataHash, err = parquetio.StringColumn(batch, parquetManifestColumnDataHash, "data_hash"); err != nil {
			return columns, err
		}
	}
	if batch.NumCols() > int64(parquetManifestColumnLegacyMergeThrough) {
		if columns.legacyMergeThrough, err = parquetio.Int64Column(batch, parquetManifestColumnLegacyMergeThrough, "legacy_merge_through"); err != nil {
			return columns, err
		}
	}
	if batch.NumCols() > int64(parquetManifestColumnSegmentSize) {
		if columns.segmentSize, err = parquetio.Int64Column(batch, parquetManifestColumnSegmentSize, "segment_size"); err != nil {
			return columns, err
		}
	}
	return columns, nil
}

var cachedParquetManifestSchema = arrow.NewSchema([]arrow.Field{
	{Name: "layout_version", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	{Name: "tenant_id", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "version", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	{Name: "head_commit_id", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "snapshot_key", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "snapshot_catalog_key", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "snapshot_version", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	{Name: "updated_at", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "content_hash", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "commit_segment_count", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	{Name: "commit_key_count", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	{Name: "row_kind", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "ordinal", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	{Name: "commit_key", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "segment_key", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "segment_codec", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "segment_first_version", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	{Name: "segment_last_version", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	{Name: "segment_count", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	{Name: "segment_content_hash", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "writer_fence", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "writer_fence_epoch", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	{Name: "data_hash", Type: arrow.BinaryTypes.String, Nullable: false},
}, nil)

var parquetManifestLegacyMergeSchema = arrow.NewSchema(append(cachedParquetManifestSchema.Fields(),
	arrow.Field{Name: "legacy_merge_through", Type: arrow.PrimitiveTypes.Int64}), nil)

var parquetManifestExtendedSchema = arrow.NewSchema(append(parquetManifestLegacyMergeSchema.Fields(),
	arrow.Field{Name: "segment_size", Type: arrow.PrimitiveTypes.Int64}), nil)

func normalizeManifestForParquet(manifest Manifest) Manifest {
	manifest.LayoutVersion = CurrentObjectLayoutVersion
	manifest.CommitSegments = append([]CommitSegmentRef(nil), manifest.CommitSegments...)
	manifest.CommitKeys = append([]string(nil), manifest.CommitKeys...)
	return manifest
}

func manifestRowMatchesMetadata(manifest Manifest, expectedUpdatedAt string, columns parquetManifestColumnSet, row int) bool {
	if manifest.LayoutVersion != int(columns.layoutVersion.Value(row)) ||
		manifest.TenantID != columns.tenantID.Value(row) ||
		manifest.Version != columns.version.Value(row) ||
		manifest.HeadCommitID != columns.headCommitID.Value(row) ||
		manifest.SnapshotKey != columns.snapshotKey.Value(row) ||
		manifest.SnapshotCatalogKey != columns.snapshotCatalogKey.Value(row) ||
		manifest.SnapshotVersion != columns.snapshotVersion.Value(row) {
		return false
	}
	if columns.writerFence != nil && manifest.WriterFence != columns.writerFence.Value(row) {
		return false
	}
	if columns.writerFenceEpoch != nil && manifest.WriterFenceEpoch != columns.writerFenceEpoch.Value(row) {
		return false
	}
	if columns.dataHash != nil && manifest.DataHash != columns.dataHash.Value(row) {
		return false
	}
	if columns.legacyMergeThrough != nil && manifest.LegacyMergeThrough != columns.legacyMergeThrough.Value(row) {
		return false
	}
	rowUpdatedAt := columns.updatedAt.Value(row)
	return expectedUpdatedAt == rowUpdatedAt ||
		parquetio.FormatTime(manifest.UpdatedAt) == parquetio.FormatTime(parquetio.ParseTime(rowUpdatedAt))
}

func manifestContentHash(manifest Manifest) (string, error) {
	normalized := normalizeManifestForParquet(manifest)
	parts := []string{
		formatInt64ForHash(int64(normalized.LayoutVersion)),
		normalized.TenantID,
		formatInt64ForHash(normalized.Version),
		normalized.HeadCommitID,
		normalized.SnapshotKey,
		normalized.SnapshotCatalogKey,
		formatInt64ForHash(normalized.SnapshotVersion),
		parquetio.FormatTime(normalized.UpdatedAt),
		formatInt64ForHash(int64(len(normalized.CommitSegments))),
		formatInt64ForHash(int64(len(normalized.CommitKeys))),
	}
	if normalized.WriterFence != "" {
		parts = append(parts, normalized.WriterFence)
	}
	if normalized.WriterFenceEpoch > 0 {
		parts = append(parts, formatInt64ForHash(normalized.WriterFenceEpoch))
	}
	if normalized.DataHash != "" {
		parts = append(parts, normalized.DataHash)
	}
	if normalized.LegacyMergeThrough != 0 {
		if normalized.LegacyMergeThrough <= normalized.SnapshotVersion ||
			normalized.LegacyMergeThrough > normalized.Version ||
			!strings.HasPrefix(normalized.DataHash, graph.ContentHashAlgorithm+":") {
			return "", fmt.Errorf("invalid legacy merge boundary %d for snapshot %d and head %d", normalized.LegacyMergeThrough, normalized.SnapshotVersion, normalized.Version)
		}
		parts = append(parts, "legacy_merge_through", formatInt64ForHash(normalized.LegacyMergeThrough))
	}
	for _, segment := range normalized.CommitSegments {
		parts = append(parts,
			segment.Key,
			segment.Codec,
			formatInt64ForHash(segment.FirstVersion),
			formatInt64ForHash(segment.LastVersion),
			formatInt64ForHash(int64(segment.Count)),
			segment.ContentHash,
		)
	}
	parts = append(parts, normalized.CommitKeys...)
	return parquetScalarContentHash(parts...), nil
}
