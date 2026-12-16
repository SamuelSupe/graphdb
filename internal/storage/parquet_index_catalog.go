package storage

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
)

const indexCatalogCodecParquet = "index-catalog-arrow-parquet-v1"

const (
	parquetIndexCatalogColumnLayoutVersion = iota
	parquetIndexCatalogColumnTenantID
	parquetIndexCatalogColumnVersion
	parquetIndexCatalogColumnUpdatedAt
	parquetIndexCatalogColumnCatalogHash
	parquetIndexCatalogColumnIndexCount
	parquetIndexCatalogColumnEdgeShardCount
	parquetIndexCatalogColumnEntityPageCount
	parquetIndexCatalogColumnRowKind
	parquetIndexCatalogColumnParentOrdinal
	parquetIndexCatalogColumnChildOrdinal
	parquetIndexCatalogColumnName
	parquetIndexCatalogColumnKind
	parquetIndexCatalogColumnField
	parquetIndexCatalogColumnRelationType
	parquetIndexCatalogColumnShard
	parquetIndexCatalogColumnIndexType
	parquetIndexCatalogColumnStatus
	parquetIndexCatalogColumnFormat
	parquetIndexCatalogColumnCodec
	parquetIndexCatalogColumnRole
	parquetIndexCatalogColumnObjectKey
	parquetIndexCatalogColumnRowCount
	parquetIndexCatalogColumnEntryCount
	parquetIndexCatalogColumnDistinctValues
	parquetIndexCatalogColumnEdgeCount
	parquetIndexCatalogColumnEntityCount
	parquetIndexCatalogColumnStatValue
	parquetIndexCatalogColumnStatCount
	parquetIndexCatalogColumnObjectContentHash
	parquetIndexCatalogColumnSchemaHash
	parquetIndexCatalogColumnSpecUpdatedAt
	parquetIndexCatalogColumnObjectSize
)

const (
	indexCatalogRowMetadata         = "metadata"
	indexCatalogRowIndex            = "index"
	indexCatalogRowIndexObject      = "index_object"
	indexCatalogRowIndexTopValue    = "index_top_value"
	indexCatalogRowEdgeShard        = "edge_shard"
	indexCatalogRowEdgeShardObject  = "edge_shard_object"
	indexCatalogRowEntityPage       = "entity_page"
	indexCatalogRowEntityPageObject = "entity_page_object"
)

func marshalParquetIndexCatalog(ctx context.Context, catalog IndexCatalog) ([]byte, error) {
	return encodeParquetIndexCatalog(ctx, catalog, false)
}

func encodeParquetIndexCatalog(ctx context.Context, catalog IndexCatalog, compact bool) ([]byte, error) {
	catalog = normalizeIndexCatalogForParquet(catalog)
	rows, err := indexCatalogRows(catalog)
	if err != nil {
		return nil, err
	}
	hash, err := indexCatalogContentHashForRows(catalog, rows)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		rows = []indexCatalogRow{{Kind: indexCatalogRowMetadata}}
	}
	updatedAt := parquetio.FormatTime(catalog.UpdatedAt)
	layoutVersion := int64(catalog.LayoutVersion)
	indexCount := int64(len(catalog.Indexes))
	edgeShardCount := int64(len(catalog.EdgeShards))
	entityPageCount := int64(len(catalog.EntityPages))

	hasObjectSize := false
	for _, row := range rows {
		if row.ObjectSize > 0 {
			hasObjectSize = true
			break
		}
	}
	schema := parquetIndexCatalogArrowSchema()
	if hasObjectSize {
		schema = cachedParquetIndexCatalogSizedSchema
	}

	var props *parquet.WriterProperties
	if compact {
		props = parquetio.CompactNoStatsWriterProperties()
	}
	return parquetio.WriteRecordTable(ctx, schema, props, true, func(builder *array.RecordBuilder) error {
		bLayoutVersion := builder.Field(parquetIndexCatalogColumnLayoutVersion).(*array.Int64Builder)
		bTenantID := builder.Field(parquetIndexCatalogColumnTenantID).(*array.StringBuilder)
		bVersion := builder.Field(parquetIndexCatalogColumnVersion).(*array.Int64Builder)
		bUpdatedAt := builder.Field(parquetIndexCatalogColumnUpdatedAt).(*array.StringBuilder)
		bCatalogHash := builder.Field(parquetIndexCatalogColumnCatalogHash).(*array.StringBuilder)
		bIndexCount := builder.Field(parquetIndexCatalogColumnIndexCount).(*array.Int64Builder)
		bEdgeShardCount := builder.Field(parquetIndexCatalogColumnEdgeShardCount).(*array.Int64Builder)
		bEntityPageCount := builder.Field(parquetIndexCatalogColumnEntityPageCount).(*array.Int64Builder)
		bRowKind := builder.Field(parquetIndexCatalogColumnRowKind).(*array.StringBuilder)
		bParentOrdinal := builder.Field(parquetIndexCatalogColumnParentOrdinal).(*array.Int64Builder)
		bChildOrdinal := builder.Field(parquetIndexCatalogColumnChildOrdinal).(*array.Int64Builder)
		bName := builder.Field(parquetIndexCatalogColumnName).(*array.StringBuilder)
		bKind := builder.Field(parquetIndexCatalogColumnKind).(*array.StringBuilder)
		bField := builder.Field(parquetIndexCatalogColumnField).(*array.StringBuilder)
		bRelationType := builder.Field(parquetIndexCatalogColumnRelationType).(*array.StringBuilder)
		bShard := builder.Field(parquetIndexCatalogColumnShard).(*array.StringBuilder)
		bIndexType := builder.Field(parquetIndexCatalogColumnIndexType).(*array.StringBuilder)
		bStatus := builder.Field(parquetIndexCatalogColumnStatus).(*array.StringBuilder)
		bFormat := builder.Field(parquetIndexCatalogColumnFormat).(*array.StringBuilder)
		bCodec := builder.Field(parquetIndexCatalogColumnCodec).(*array.StringBuilder)
		bRole := builder.Field(parquetIndexCatalogColumnRole).(*array.StringBuilder)
		bObjectKey := builder.Field(parquetIndexCatalogColumnObjectKey).(*array.StringBuilder)
		bRowCount := builder.Field(parquetIndexCatalogColumnRowCount).(*array.Int64Builder)
		bEntryCount := builder.Field(parquetIndexCatalogColumnEntryCount).(*array.Int64Builder)
		bDistinctValues := builder.Field(parquetIndexCatalogColumnDistinctValues).(*array.Int64Builder)
		bEdgeCount := builder.Field(parquetIndexCatalogColumnEdgeCount).(*array.Int64Builder)
		bEntityCount := builder.Field(parquetIndexCatalogColumnEntityCount).(*array.Int64Builder)
		bStatValue := builder.Field(parquetIndexCatalogColumnStatValue).(*array.StringBuilder)
		bStatCount := builder.Field(parquetIndexCatalogColumnStatCount).(*array.Int64Builder)
		bObjectContentHash := builder.Field(parquetIndexCatalogColumnObjectContentHash).(*array.StringBuilder)
		bSchemaHash := builder.Field(parquetIndexCatalogColumnSchemaHash).(*array.StringBuilder)
		bSpecUpdatedAt := builder.Field(parquetIndexCatalogColumnSpecUpdatedAt).(*array.StringBuilder)
		var bObjectSize *array.Int64Builder
		if hasObjectSize {
			bObjectSize = builder.Field(parquetIndexCatalogColumnObjectSize).(*array.Int64Builder)
		}

		for _, row := range rows {
			bLayoutVersion.Append(layoutVersion)
			bTenantID.Append(catalog.TenantID)
			bVersion.Append(catalog.Version)
			bUpdatedAt.Append(updatedAt)
			bCatalogHash.Append(hash)
			bIndexCount.Append(indexCount)
			bEdgeShardCount.Append(edgeShardCount)
			bEntityPageCount.Append(entityPageCount)
			bRowKind.Append(row.Kind)
			bParentOrdinal.Append(int64(row.ParentOrdinal))
			bChildOrdinal.Append(int64(row.ChildOrdinal))
			bName.Append(row.Name)
			bKind.Append(row.EntityKind)
			bField.Append(row.Field)
			bRelationType.Append(row.RelationType)
			bShard.Append(row.Shard)
			bIndexType.Append(row.IndexType)
			bStatus.Append(row.Status)
			bFormat.Append(row.Format)
			bCodec.Append(row.Codec)
			bRole.Append(row.Role)
			bObjectKey.Append(row.ObjectKey)
			bRowCount.Append(int64(row.RowCount))
			bEntryCount.Append(int64(row.EntryCount))
			bDistinctValues.Append(int64(row.DistinctValues))
			bEdgeCount.Append(int64(row.EdgeCount))
			bEntityCount.Append(int64(row.EntityCount))
			bStatValue.Append(row.StatValue)
			bStatCount.Append(int64(row.StatCount))
			bObjectContentHash.Append(row.ContentHash)
			bSchemaHash.Append(row.SchemaHash)
			bSpecUpdatedAt.Append(parquetio.FormatTime(row.UpdatedAt))
			if bObjectSize != nil {
				bObjectSize.Append(row.ObjectSize)
			}
		}
		return nil
	})
}

func decodeParquetIndexCatalog(ctx context.Context, data []byte) (IndexCatalog, error) {
	return decodeParquetIndexCatalogReader(ctx, bytes.NewReader(data))
}

func decodeParquetIndexCatalogReader(ctx context.Context, source parquet.ReaderAtSeeker) (IndexCatalog, error) {
	table, release, err := parquetio.ReadTableReader(parquetio.WithControlDecode(ctx), source)
	if err != nil {
		return IndexCatalog{}, err
	}
	defer release()
	defer table.Release()
	if table.NumRows() < 1 {
		return IndexCatalog{}, fmt.Errorf("parquet index catalog is empty")
	}
	if table.NumCols() < int64(parquetIndexCatalogColumnSpecUpdatedAt+1) {
		return IndexCatalog{}, fmt.Errorf("parquet index catalog has %d columns, want at least %d", table.NumCols(), parquetIndexCatalogColumnSpecUpdatedAt+1)
	}

	reader := array.NewTableReader(table, 1024)
	defer reader.Release()

	var catalog IndexCatalog
	var expectedUpdatedAt string
	var expectedHash string
	var indexCount int64
	var edgeShardCount int64
	var entityPageCount int64
	rows := 0
	for reader.Next() {
		batch := reader.RecordBatch()
		columns, err := parquetIndexCatalogColumns(batch)
		if err != nil {
			return IndexCatalog{}, err
		}
		for i := 0; i < int(batch.NumRows()); i++ {
			if rows == 0 {
				expectedUpdatedAt = strings.Clone(columns.updatedAt.Value(i))
				catalog = IndexCatalog{
					LayoutVersion: int(columns.layoutVersion.Value(i)),
					TenantID:      strings.Clone(columns.tenantID.Value(i)),
					Version:       columns.version.Value(i),
					UpdatedAt:     parquetio.ParseTime(expectedUpdatedAt),
				}
				expectedHash = strings.Clone(columns.catalogHash.Value(i))
				indexCount = columns.indexCount.Value(i)
				edgeShardCount = columns.edgeShardCount.Value(i)
				entityPageCount = columns.entityPageCount.Value(i)
			} else if catalog.LayoutVersion != int(columns.layoutVersion.Value(i)) ||
				catalog.TenantID != columns.tenantID.Value(i) ||
				catalog.Version != columns.version.Value(i) ||
				(expectedUpdatedAt != columns.updatedAt.Value(i) && parquetio.FormatTime(catalog.UpdatedAt) != parquetio.FormatTime(parquetio.ParseTime(columns.updatedAt.Value(i)))) ||
				expectedHash != columns.catalogHash.Value(i) ||
				indexCount != columns.indexCount.Value(i) ||
				edgeShardCount != columns.edgeShardCount.Value(i) ||
				entityPageCount != columns.entityPageCount.Value(i) {
				return IndexCatalog{}, fmt.Errorf("index catalog identity mismatch")
			}
			row := indexCatalogRowFromColumns(columns, i)
			if err := applyIndexCatalogRow(&catalog, row); err != nil {
				return IndexCatalog{}, err
			}
			rows++
		}
	}
	if int64(len(catalog.Indexes)) != indexCount ||
		int64(len(catalog.EdgeShards)) != edgeShardCount ||
		int64(len(catalog.EntityPages)) != entityPageCount {
		return IndexCatalog{}, fmt.Errorf("index catalog count mismatch")
	}
	hash, err := indexCatalogContentHash(catalog)
	if err != nil {
		return IndexCatalog{}, err
	}
	if expectedHash == "" || expectedHash != hash {
		return IndexCatalog{}, fmt.Errorf("index catalog content hash mismatch")
	}
	catalog.contentHash = hash
	return catalog, nil
}

type indexCatalogRow struct {
	Kind           string
	ParentOrdinal  int
	ChildOrdinal   int
	Name           string
	EntityKind     string
	Field          string
	RelationType   string
	Shard          string
	IndexType      string
	Status         string
	Format         string
	Codec          string
	Role           string
	ObjectKey      string
	RowCount       int
	EntryCount     int
	DistinctValues int
	EdgeCount      int
	EntityCount    int
	StatValue      string
	StatCount      int
	ContentHash    string
	SchemaHash     string
	UpdatedAt      time.Time
	ObjectSize     int64
}

type parquetIndexCatalogColumnSet struct {
	layoutVersion     *array.Int64
	tenantID          *array.String
	version           *array.Int64
	updatedAt         *array.String
	catalogHash       *array.String
	indexCount        *array.Int64
	edgeShardCount    *array.Int64
	entityPageCount   *array.Int64
	rowKind           *array.String
	parentOrdinal     *array.Int64
	childOrdinal      *array.Int64
	name              *array.String
	kind              *array.String
	field             *array.String
	relationType      *array.String
	shard             *array.String
	indexType         *array.String
	status            *array.String
	format            *array.String
	codec             *array.String
	role              *array.String
	objectKey         *array.String
	rowCount          *array.Int64
	entryCount        *array.Int64
	distinctValues    *array.Int64
	edgeCount         *array.Int64
	entityCount       *array.Int64
	statValue         *array.String
	statCount         *array.Int64
	objectContentHash *array.String
	schemaHash        *array.String
	specUpdatedAt     *array.String
	objectSize        *array.Int64
}

func indexCatalogRows(catalog IndexCatalog) ([]indexCatalogRow, error) {
	count := len(catalog.Indexes) + len(catalog.EdgeShards) + len(catalog.EntityPages)
	for _, index := range catalog.Indexes {
		count += len(index.Objects) + len(index.TopValues)
	}
	edges := make(map[[2]string]struct{}, len(catalog.EdgeShards))
	for _, shard := range catalog.EdgeShards {
		slot := [2]string{shard.RelationType, shard.Shard}
		if _, duplicate := edges[slot]; duplicate || strings.IndexByte(shard.Shard, 0) >= 0 {
			return nil, fmt.Errorf("duplicate or invalid edge shard %q for %q", shard.Shard, shard.RelationType)
		}
		edges[slot] = struct{}{}
		count += len(shard.Objects)
		if shard.AdjacencyRoot != nil {
			count++
		}
	}
	pages := make(map[string]struct{}, len(catalog.EntityPages))
	for _, page := range catalog.EntityPages {
		if _, duplicate := pages[page.Shard]; duplicate || strings.IndexByte(page.Shard, 0) >= 0 {
			return nil, fmt.Errorf("duplicate or invalid entity shard %q", page.Shard)
		}
		pages[page.Shard] = struct{}{}
		count += len(page.Objects)
	}
	rows := make([]indexCatalogRow, 0, count)
	for i, index := range catalog.Indexes {
		rows = append(rows, indexCatalogRow{
			Kind:           indexCatalogRowIndex,
			ParentOrdinal:  i,
			Name:           index.Name,
			EntityKind:     index.Kind,
			Field:          index.Field,
			IndexType:      index.Type,
			Status:         index.Status,
			Format:         index.Format,
			Codec:          index.Codec,
			RowCount:       index.RowCount,
			EntryCount:     index.EntryCount,
			DistinctValues: index.DistinctValues,
			ContentHash:    index.ContentHash,
			SchemaHash:     index.SchemaHash,
			UpdatedAt:      index.UpdatedAt,
		})
		for j, object := range index.Objects {
			rows = append(rows, indexCatalogRowFromObject(indexCatalogRowIndexObject, i, j, object))
		}
		for j, value := range index.TopValues {
			rows = append(rows, indexCatalogRow{
				Kind:          indexCatalogRowIndexTopValue,
				ParentOrdinal: i,
				ChildOrdinal:  j,
				StatValue:     value.Value,
				StatCount:     value.Count,
			})
		}
	}
	for i, shard := range catalog.EdgeShards {
		rows = append(rows, indexCatalogRow{
			Kind:          indexCatalogRowEdgeShard,
			ParentOrdinal: i,
			RelationType:  shard.RelationType,
			Role:          shard.ImpactDirection,
			Shard:         shard.Shard,
			Format:        shard.Format,
			Codec:         shard.Codec,
			RowCount:      shard.RowCount,
			EdgeCount:     shard.EdgeCount,
			ContentHash:   shard.ContentHash,
			SchemaHash:    shard.SchemaHash,
			UpdatedAt:     shard.UpdatedAt,
		})
		for j, object := range shard.Objects {
			rows = append(rows, indexCatalogRowFromObject(indexCatalogRowEdgeShardObject, i, j, object))
		}
		if shard.AdjacencyRoot != nil {
			data, err := json.Marshal(shard.AdjacencyRoot)
			if err != nil {
				return nil, fmt.Errorf("marshal edge adjacency root: %w", err)
			}
			rows = append(rows, indexCatalogRow{Kind: "edge_adjacency_v1", ParentOrdinal: i, Role: string(data)})
		}
	}
	for i, page := range catalog.EntityPages {
		rows = append(rows, indexCatalogRow{
			Kind:          indexCatalogRowEntityPage,
			ParentOrdinal: i,
			Shard:         page.Shard,
			Format:        page.Format,
			Codec:         page.Codec,
			RowCount:      page.RowCount,
			EntityCount:   page.EntityCount,
			ContentHash:   page.ContentHash,
			SchemaHash:    page.SchemaHash,
			UpdatedAt:     page.UpdatedAt,
		})
		for j, object := range page.Objects {
			rows = append(rows, indexCatalogRowFromObject(indexCatalogRowEntityPageObject, i, j, object))
		}
	}
	return rows, nil
}

func indexCatalogRowFromObject(kind string, parent int, child int, object IndexObject) indexCatalogRow {
	return indexCatalogRow{
		Kind:          kind,
		ParentOrdinal: parent,
		ChildOrdinal:  child,
		Role:          object.Role,
		ObjectKey:     object.Key,
		Format:        object.Format,
		Codec:         object.Codec,
		RowCount:      object.RowCount,
		ContentHash:   object.ContentHash,
		SchemaHash:    object.SchemaHash,
		ObjectSize:    object.Size,
	}
}

func applyIndexCatalogRow(catalog *IndexCatalog, row indexCatalogRow) error {
	if row.ParentOrdinal < 0 || row.ChildOrdinal < 0 {
		return fmt.Errorf("invalid negative index catalog ordinal")
	}
	switch row.Kind {
	case indexCatalogRowMetadata:
		return nil
	case indexCatalogRowIndex:
		if len(catalog.Indexes) != row.ParentOrdinal {
			return fmt.Errorf("index catalog index ordinal mismatch")
		}
		catalog.Indexes = append(catalog.Indexes, IndexSpec{
			Name:           row.Name,
			Kind:           row.EntityKind,
			Field:          row.Field,
			Type:           row.IndexType,
			Status:         row.Status,
			Format:         row.Format,
			Codec:          row.Codec,
			RowCount:       row.RowCount,
			EntryCount:     row.EntryCount,
			DistinctValues: row.DistinctValues,
			ContentHash:    row.ContentHash,
			SchemaHash:     row.SchemaHash,
			UpdatedAt:      row.UpdatedAt,
		})
	case indexCatalogRowIndexObject:
		if row.ParentOrdinal >= len(catalog.Indexes) || len(catalog.Indexes[row.ParentOrdinal].Objects) != row.ChildOrdinal {
			return fmt.Errorf("index catalog index object ordinal mismatch")
		}
		catalog.Indexes[row.ParentOrdinal].Objects = append(catalog.Indexes[row.ParentOrdinal].Objects, row.indexObject())
	case indexCatalogRowIndexTopValue:
		if row.ParentOrdinal >= len(catalog.Indexes) || len(catalog.Indexes[row.ParentOrdinal].TopValues) != row.ChildOrdinal {
			return fmt.Errorf("index catalog top value ordinal mismatch")
		}
		catalog.Indexes[row.ParentOrdinal].TopValues = append(catalog.Indexes[row.ParentOrdinal].TopValues, IndexValueStat{Value: row.StatValue, Count: row.StatCount})
	case indexCatalogRowEdgeShard:
		if len(catalog.EdgeShards) != row.ParentOrdinal {
			return fmt.Errorf("index catalog edge shard ordinal mismatch")
		}
		catalog.EdgeShards = append(catalog.EdgeShards, EdgeShard{
			RelationType:    row.RelationType,
			ImpactDirection: row.Role,
			Shard:           row.Shard,
			Format:          row.Format,
			Codec:           row.Codec,
			RowCount:        row.RowCount,
			EdgeCount:       row.EdgeCount,
			ContentHash:     row.ContentHash,
			SchemaHash:      row.SchemaHash,
			UpdatedAt:       row.UpdatedAt,
		})
	case "edge_adjacency_v1":
		if row.ParentOrdinal >= len(catalog.EdgeShards) || catalog.EdgeShards[row.ParentOrdinal].AdjacencyRoot != nil {
			return fmt.Errorf("invalid adjacency root ordinal")
		}
		var root AdjacencyRef
		if err := json.Unmarshal([]byte(row.Role), &root); err != nil {
			return err
		}
		if root.Count != catalog.EdgeShards[row.ParentOrdinal].EdgeCount || root.Height < 0 || root.Height > 32 || root.Key == "" || len(root.Hash) != 64 {
			return fmt.Errorf("invalid adjacency root")
		}
		catalog.EdgeShards[row.ParentOrdinal].AdjacencyRoot = &root
	case indexCatalogRowEdgeShardObject:
		if row.ParentOrdinal >= len(catalog.EdgeShards) || len(catalog.EdgeShards[row.ParentOrdinal].Objects) != row.ChildOrdinal {
			return fmt.Errorf("index catalog edge shard object ordinal mismatch")
		}
		catalog.EdgeShards[row.ParentOrdinal].Objects = append(catalog.EdgeShards[row.ParentOrdinal].Objects, row.indexObject())
	case indexCatalogRowEntityPage:
		if len(catalog.EntityPages) != row.ParentOrdinal {
			return fmt.Errorf("index catalog entity page ordinal mismatch")
		}
		catalog.EntityPages = append(catalog.EntityPages, EntityPageSpec{
			Shard:       row.Shard,
			Format:      row.Format,
			Codec:       row.Codec,
			RowCount:    row.RowCount,
			EntityCount: row.EntityCount,
			ContentHash: row.ContentHash,
			SchemaHash:  row.SchemaHash,
			UpdatedAt:   row.UpdatedAt,
		})
	case indexCatalogRowEntityPageObject:
		if row.ParentOrdinal >= len(catalog.EntityPages) || len(catalog.EntityPages[row.ParentOrdinal].Objects) != row.ChildOrdinal {
			return fmt.Errorf("index catalog entity page object ordinal mismatch")
		}
		catalog.EntityPages[row.ParentOrdinal].Objects = append(catalog.EntityPages[row.ParentOrdinal].Objects, row.indexObject())
	default:
		return fmt.Errorf("unknown index catalog row kind %q", row.Kind)
	}
	return nil
}

func (row indexCatalogRow) indexObject() IndexObject {
	return IndexObject{
		Role:        row.Role,
		Key:         row.ObjectKey,
		Format:      row.Format,
		Codec:       row.Codec,
		RowCount:    row.RowCount,
		ContentHash: row.ContentHash,
		SchemaHash:  row.SchemaHash,
		Size:        row.ObjectSize,
	}
}

func parquetIndexCatalogColumns(batch arrow.RecordBatch) (parquetIndexCatalogColumnSet, error) {
	var columns parquetIndexCatalogColumnSet
	var err error
	if columns.layoutVersion, err = parquetio.Int64Column(batch, parquetIndexCatalogColumnLayoutVersion, "layout_version"); err != nil {
		return columns, err
	}
	if columns.tenantID, err = parquetio.StringColumn(batch, parquetIndexCatalogColumnTenantID, "tenant_id"); err != nil {
		return columns, err
	}
	if columns.version, err = parquetio.Int64Column(batch, parquetIndexCatalogColumnVersion, "version"); err != nil {
		return columns, err
	}
	if columns.updatedAt, err = parquetio.StringColumn(batch, parquetIndexCatalogColumnUpdatedAt, "updated_at"); err != nil {
		return columns, err
	}
	if columns.catalogHash, err = parquetio.StringColumn(batch, parquetIndexCatalogColumnCatalogHash, "catalog_hash"); err != nil {
		return columns, err
	}
	if columns.indexCount, err = parquetio.Int64Column(batch, parquetIndexCatalogColumnIndexCount, "index_count"); err != nil {
		return columns, err
	}
	if columns.edgeShardCount, err = parquetio.Int64Column(batch, parquetIndexCatalogColumnEdgeShardCount, "edge_shard_count"); err != nil {
		return columns, err
	}
	if columns.entityPageCount, err = parquetio.Int64Column(batch, parquetIndexCatalogColumnEntityPageCount, "entity_page_count"); err != nil {
		return columns, err
	}
	if columns.rowKind, err = parquetio.StringColumn(batch, parquetIndexCatalogColumnRowKind, "row_kind"); err != nil {
		return columns, err
	}
	if columns.parentOrdinal, err = parquetio.Int64Column(batch, parquetIndexCatalogColumnParentOrdinal, "parent_ordinal"); err != nil {
		return columns, err
	}
	if columns.childOrdinal, err = parquetio.Int64Column(batch, parquetIndexCatalogColumnChildOrdinal, "child_ordinal"); err != nil {
		return columns, err
	}
	if columns.name, err = parquetio.StringColumn(batch, parquetIndexCatalogColumnName, "name"); err != nil {
		return columns, err
	}
	if columns.kind, err = parquetio.StringColumn(batch, parquetIndexCatalogColumnKind, "kind"); err != nil {
		return columns, err
	}
	if columns.field, err = parquetio.StringColumn(batch, parquetIndexCatalogColumnField, "field"); err != nil {
		return columns, err
	}
	if columns.relationType, err = parquetio.StringColumn(batch, parquetIndexCatalogColumnRelationType, "relation_type"); err != nil {
		return columns, err
	}
	if columns.shard, err = parquetio.StringColumn(batch, parquetIndexCatalogColumnShard, "shard"); err != nil {
		return columns, err
	}
	if columns.indexType, err = parquetio.StringColumn(batch, parquetIndexCatalogColumnIndexType, "index_type"); err != nil {
		return columns, err
	}
	if columns.status, err = parquetio.StringColumn(batch, parquetIndexCatalogColumnStatus, "status"); err != nil {
		return columns, err
	}
	if columns.format, err = parquetio.StringColumn(batch, parquetIndexCatalogColumnFormat, "format"); err != nil {
		return columns, err
	}
	if columns.codec, err = parquetio.StringColumn(batch, parquetIndexCatalogColumnCodec, "codec"); err != nil {
		return columns, err
	}
	if columns.role, err = parquetio.StringColumn(batch, parquetIndexCatalogColumnRole, "role"); err != nil {
		return columns, err
	}
	if columns.objectKey, err = parquetio.StringColumn(batch, parquetIndexCatalogColumnObjectKey, "object_key"); err != nil {
		return columns, err
	}
	if columns.rowCount, err = parquetio.Int64Column(batch, parquetIndexCatalogColumnRowCount, "row_count"); err != nil {
		return columns, err
	}
	if columns.entryCount, err = parquetio.Int64Column(batch, parquetIndexCatalogColumnEntryCount, "entry_count"); err != nil {
		return columns, err
	}
	if columns.distinctValues, err = parquetio.Int64Column(batch, parquetIndexCatalogColumnDistinctValues, "distinct_values"); err != nil {
		return columns, err
	}
	if columns.edgeCount, err = parquetio.Int64Column(batch, parquetIndexCatalogColumnEdgeCount, "edge_count"); err != nil {
		return columns, err
	}
	if columns.entityCount, err = parquetio.Int64Column(batch, parquetIndexCatalogColumnEntityCount, "entity_count"); err != nil {
		return columns, err
	}
	if columns.statValue, err = parquetio.StringColumn(batch, parquetIndexCatalogColumnStatValue, "stat_value"); err != nil {
		return columns, err
	}
	if columns.statCount, err = parquetio.Int64Column(batch, parquetIndexCatalogColumnStatCount, "stat_count"); err != nil {
		return columns, err
	}
	if columns.objectContentHash, err = parquetio.StringColumn(batch, parquetIndexCatalogColumnObjectContentHash, "object_content_hash"); err != nil {
		return columns, err
	}
	if columns.schemaHash, err = parquetio.StringColumn(batch, parquetIndexCatalogColumnSchemaHash, "schema_hash"); err != nil {
		return columns, err
	}
	if columns.specUpdatedAt, err = parquetio.StringColumn(batch, parquetIndexCatalogColumnSpecUpdatedAt, "spec_updated_at"); err != nil {
		return columns, err
	}
	if batch.NumCols() > int64(parquetIndexCatalogColumnObjectSize) {
		if columns.objectSize, err = parquetio.Int64Column(batch, parquetIndexCatalogColumnObjectSize, "object_size"); err != nil {
			return columns, err
		}
	}
	return columns, nil
}

func indexCatalogRowFromColumns(columns parquetIndexCatalogColumnSet, row int) indexCatalogRow {
	var objSize int64
	if columns.objectSize != nil {
		objSize = columns.objectSize.Value(row)
	}
	return indexCatalogRow{
		Kind:           strings.Clone(columns.rowKind.Value(row)),
		ParentOrdinal:  int(columns.parentOrdinal.Value(row)),
		ChildOrdinal:   int(columns.childOrdinal.Value(row)),
		Name:           strings.Clone(columns.name.Value(row)),
		EntityKind:     strings.Clone(columns.kind.Value(row)),
		Field:          strings.Clone(columns.field.Value(row)),
		RelationType:   strings.Clone(columns.relationType.Value(row)),
		Shard:          strings.Clone(columns.shard.Value(row)),
		IndexType:      strings.Clone(columns.indexType.Value(row)),
		Status:         strings.Clone(columns.status.Value(row)),
		Format:         strings.Clone(columns.format.Value(row)),
		Codec:          strings.Clone(columns.codec.Value(row)),
		Role:           strings.Clone(columns.role.Value(row)),
		ObjectKey:      strings.Clone(columns.objectKey.Value(row)),
		RowCount:       int(columns.rowCount.Value(row)),
		EntryCount:     int(columns.entryCount.Value(row)),
		DistinctValues: int(columns.distinctValues.Value(row)),
		EdgeCount:      int(columns.edgeCount.Value(row)),
		EntityCount:    int(columns.entityCount.Value(row)),
		StatValue:      strings.Clone(columns.statValue.Value(row)),
		StatCount:      int(columns.statCount.Value(row)),
		ContentHash:    strings.Clone(columns.objectContentHash.Value(row)),
		SchemaHash:     strings.Clone(columns.schemaHash.Value(row)),
		UpdatedAt:      parquetio.ParseTime(columns.specUpdatedAt.Value(row)),
		ObjectSize:     objSize,
	}
}

var (
	cachedParquetIndexCatalogSchema = arrow.NewSchema([]arrow.Field{
		{Name: "layout_version", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "tenant_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "version", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "updated_at", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "catalog_hash", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "index_count", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "edge_shard_count", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "entity_page_count", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "row_kind", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "parent_ordinal", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "child_ordinal", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "kind", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "field", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "relation_type", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "shard", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "index_type", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "status", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "format", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "codec", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "role", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "object_key", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "row_count", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "entry_count", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "distinct_values", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "edge_count", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "entity_count", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "stat_value", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "stat_count", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "object_content_hash", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "schema_hash", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "spec_updated_at", Type: arrow.BinaryTypes.String, Nullable: false},
	}, nil)
	cachedParquetIndexCatalogSizedSchema = arrow.NewSchema(append(
		cachedParquetIndexCatalogSchema.Fields(),
		arrow.Field{Name: "object_size", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	), nil)
	cachedParquetIndexCatalogSchemaHash = objectSchemaHash([]string{
		"layout_version",
		"tenant_id",
		"version",
		"updated_at",
		"catalog_hash",
		"index_count",
		"edge_shard_count",
		"entity_page_count",
		"row_kind",
		"parent_ordinal",
		"child_ordinal",
		"name",
		"kind",
		"field",
		"relation_type",
		"shard",
		"index_type",
		"status",
		"format",
		"codec",
		"role",
		"object_key",
		"row_count",
		"entry_count",
		"distinct_values",
		"edge_count",
		"entity_count",
		"stat_value",
		"stat_count",
		"object_content_hash",
		"schema_hash",
		"spec_updated_at",
		indexCatalogCodecParquet,
	})
)

func parquetIndexCatalogArrowSchema() *arrow.Schema {
	return cachedParquetIndexCatalogSchema
}

func parquetIndexCatalogSchemaHash() string {
	return cachedParquetIndexCatalogSchemaHash
}

func normalizeIndexCatalogForParquet(catalog IndexCatalog) IndexCatalog {
	catalog.LayoutVersion = CurrentObjectLayoutVersion
	catalog.Indexes = append([]IndexSpec(nil), catalog.Indexes...)
	catalog.EdgeShards = append([]EdgeShard(nil), catalog.EdgeShards...)
	catalog.EntityPages = append([]EntityPageSpec(nil), catalog.EntityPages...)
	return catalog
}

func indexCatalogContentHash(catalog IndexCatalog) (string, error) {
	catalog = normalizeIndexCatalogForParquet(catalog)
	rows, err := indexCatalogRows(catalog)
	if err != nil {
		return "", err
	}
	return indexCatalogContentHashForRows(catalog, rows)
}

func indexCatalogContentHashForRows(catalog IndexCatalog, rows []indexCatalogRow) (string, error) {
	parts := [...]string{
		formatInt64ForHash(int64(catalog.LayoutVersion)),
		catalog.TenantID,
		formatInt64ForHash(catalog.Version),
		formatInt64ForHash(int64(len(catalog.Indexes))),
		formatInt64ForHash(int64(len(catalog.EdgeShards))),
		formatInt64ForHash(int64(len(catalog.EntityPages))),
	}
	hash := sha256.New()
	buffer := bufio.NewWriterSize(hash, 4096)
	// Preserve the NUL-separated on-disk hash without materializing all scalar
	// values and their concatenation for every cursor or catalog publication.
	for i, part := range parts {
		if i != 0 {
			_ = buffer.WriteByte(0)
		}
		_, _ = buffer.WriteString(part)
	}
	for _, row := range rows {
		for _, part := range indexCatalogRowHashParts(row) {
			_ = buffer.WriteByte(0)
			_, _ = buffer.WriteString(part)
		}
	}
	if err := buffer.Flush(); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func indexCatalogRowHashParts(row indexCatalogRow) [23]string {
	return [23]string{
		row.Kind,
		formatInt64ForHash(int64(row.ParentOrdinal)),
		formatInt64ForHash(int64(row.ChildOrdinal)),
		row.Name,
		row.EntityKind,
		row.Field,
		row.RelationType,
		row.Shard,
		row.IndexType,
		row.Status,
		row.Format,
		row.Codec,
		row.Role,
		row.ObjectKey,
		formatInt64ForHash(int64(row.RowCount)),
		formatInt64ForHash(int64(row.EntryCount)),
		formatInt64ForHash(int64(row.DistinctValues)),
		formatInt64ForHash(int64(row.EdgeCount)),
		formatInt64ForHash(int64(row.EntityCount)),
		row.StatValue,
		formatInt64ForHash(int64(row.StatCount)),
		row.ContentHash,
		row.SchemaHash,
	}
}
