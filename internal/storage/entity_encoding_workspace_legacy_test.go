package storage

// Frozen pre-workspace encoding path: comparisons include the former per-entity
// allocations, not merely a disabled cache around the new reusable algorithm.
import (
	"bytes"
	"context"
	"maps"
	"slices"
	"sort"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage/codec"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage/parquetio"
)

func legacyMarshalEntityPageForWorkspaceTest(ctx context.Context, page EntityPageData) ([]byte, error) {
	schema := parquetEntityPageArrowSchema()
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	pageUpdatedAt := parquetio.FormatTime(page.UpdatedAt)

	// Physical shard locality lets min/max statistics skip unrelated row groups.
	// Keep page.Entities in its canonical order for logical content hashes.
	type rowPosition struct {
		index int
		shard string
	}
	var order []rowPosition
	if isIndexPackID(page.Shard) {
		order = make([]rowPosition, len(page.Entities))
		for i, entity := range page.Entities {
			order[i] = rowPosition{index: i, shard: entityShardID(entity.ID)}
		}
		sort.Slice(order, func(i, j int) bool {
			if order[i].shard != order[j].shard {
				return order[i].shard < order[j].shard
			}
			return page.Entities[order[i].index].ID < page.Entities[order[j].index].ID
		})
	}
	var shardRowEnds []int64
	lastShard := ""
	for i := range page.Entities {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		entity := page.Entities[i]
		rowShard := page.Shard
		if order != nil {
			entity = page.Entities[order[i].index]
			rowShard = order[i].shard
		}
		if i > 0 && rowShard != lastShard {
			shardRowEnds = append(shardRowEnds, int64(builder.Field(0).Len()))
		}
		lastShard = rowShard
		rows, err := legacyEntityRowsForWorkspaceTest(entity)
		if err != nil {
			return nil, err
		}
		createdAt := parquetio.FormatTime(entity.CreatedAt)
		updatedAt := parquetio.FormatTime(entity.UpdatedAt)
		for _, row := range rows {
			builder.Field(parquetEntityColumnTenantID).(*array.StringBuilder).Append(page.TenantID)
			builder.Field(parquetEntityColumnShard).(*array.StringBuilder).Append(rowShard)
			builder.Field(parquetEntityColumnPageVersion).(*array.Int64Builder).Append(page.Version)
			builder.Field(parquetEntityColumnPageUpdatedAt).(*array.StringBuilder).Append(pageUpdatedAt)
			builder.Field(parquetEntityColumnID).(*array.StringBuilder).Append(entity.ID)
			builder.Field(parquetEntityColumnKind).(*array.StringBuilder).Append(entity.Kind)
			builder.Field(parquetEntityColumnSource).(*array.StringBuilder).Append(entity.Source)
			builder.Field(parquetEntityColumnExternalID).(*array.StringBuilder).Append(entity.ExternalID)
			builder.Field(parquetEntityColumnEntityVersion).(*array.Int64Builder).Append(entity.Version)
			builder.Field(parquetEntityColumnEntityCreatedAt).(*array.StringBuilder).Append(createdAt)
			builder.Field(parquetEntityColumnEntityUpdatedAt).(*array.StringBuilder).Append(updatedAt)
			builder.Field(parquetEntityColumnConfidence).(*array.Float64Builder).Append(entity.Confidence)
			builder.Field(parquetEntityColumnSourceRank).(*array.Int64Builder).Append(int64(entity.SourceRank))
			builder.Field(parquetEntityColumnSplitFrom).(*array.StringBuilder).Append(entity.SplitFrom)
			builder.Field(parquetEntityColumnRowKind).(*array.StringBuilder).Append(row.Kind)
			builder.Field(parquetEntityColumnOrdinal).(*array.Int64Builder).Append(int64(row.Ordinal))
			builder.Field(parquetEntityColumnEntryKey).(*array.StringBuilder).Append(row.Key)
			builder.Field(parquetEntityColumnValueKind).(*array.StringBuilder).Append(row.Value.Kind)
			builder.Field(parquetEntityColumnStringValue).(*array.StringBuilder).Append(row.Value.StringValue)
			builder.Field(parquetEntityColumnBoolValue).(*array.BooleanBuilder).Append(row.Value.BoolValue)
			builder.Field(parquetEntityColumnFloatValue).(*array.Float64Builder).Append(row.Value.FloatValue)
			builder.Field(parquetEntityColumnFieldSourceSource).(*array.StringBuilder).Append(row.FieldSource.Source)
			builder.Field(parquetEntityColumnFieldSourcePriority).(*array.Int64Builder).Append(int64(row.FieldSource.Priority))
			builder.Field(parquetEntityColumnFieldSourceConfidence).(*array.Float64Builder).Append(row.FieldSource.Confidence)
			builder.Field(parquetEntityColumnFieldSourceVersion).(*array.Int64Builder).Append(row.FieldSource.Version)
			builder.Field(parquetEntityColumnFieldSourceUpdatedAt).(*array.StringBuilder).Append(parquetio.FormatTime(row.FieldSource.UpdatedAt))
			builder.Field(parquetEntityColumnEntitySourceSource).(*array.StringBuilder).Append(row.EntitySource.Source)
			builder.Field(parquetEntityColumnEntitySourceExternalID).(*array.StringBuilder).Append(row.EntitySource.ExternalID)
			builder.Field(parquetEntityColumnEntitySourceConfidence).(*array.Float64Builder).Append(row.EntitySource.Confidence)
			builder.Field(parquetEntityColumnEntitySourcePriority).(*array.Int64Builder).Append(int64(row.EntitySource.Priority))
			builder.Field(parquetEntityColumnEntitySourceObservedAt).(*array.StringBuilder).Append(parquetio.FormatTime(row.EntitySource.ObservedAt))
			builder.Field(parquetEntityColumnEntitySourceStale).(*array.BooleanBuilder).Append(row.EntitySource.Stale)
			builder.Field(parquetEntityColumnEntitySourceStaleAt).(*array.StringBuilder).Append(parquetio.FormatTime(row.EntitySource.StaleAt))
		}
	}

	record := builder.NewRecordBatch()
	defer record.Release()
	var buf bytes.Buffer
	writerProps := parquetio.DataWriterProperties(schema)
	arrowProps := pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema(), pqarrow.WithAllocator(memory.DefaultAllocator))
	writer, err := pqarrow.NewFileWriter(schema, &buf, writerProps, arrowProps)
	if err != nil {
		return nil, err
	}
	defer writer.Close()
	// Align larger shards while avoiding a wide footer for each tiny shard.
	// Small packs retain the existing 512-row statistics-pruning granularity.
	shardRowEnds = append(shardRowEnds, record.NumRows())
	rowGroupSize := parquetEntityPageRowGroupSize
	previousEnd := int64(0)
	for _, end := range shardRowEnds {
		if end-previousEnd < 512 {
			shardRowEnds = []int64{record.NumRows()}
			rowGroupSize = 512
			break
		}
		previousEnd = end
	}
	start := int64(0)
	for _, end := range shardRowEnds {
		for start < end {
			stop := min(start+rowGroupSize, end)
			slice := record.NewSlice(start, stop)
			err := writer.Write(slice)
			slice.Release()
			if err != nil {
				return nil, err
			}
			start = stop
		}
	}
	if record.NumRows() == 0 {
		if err := writer.Write(record); err != nil {
			return nil, err
		}
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), objectContextErr(ctx)
}

func legacyEntityRowsForWorkspaceTest(entity graph.Entity) ([]entityPageRow, error) {
	rowCount := len(entity.Fields) + len(entity.FieldSources) + len(entity.Identity) + len(entity.Sources) + len(entity.MergedFrom)
	if entity.ExistenceSource != nil {
		rowCount++
	}
	rows := make([]entityPageRow, 0, max(1, rowCount))
	fieldNames := codec.SortedAnyMapKeys(entity.Fields)
	for i, field := range fieldNames {
		value, err := parquetio.ValueFromAny(entity.Fields[field])
		if err != nil {
			return nil, err
		}
		rows = append(rows, entityPageRow{Kind: entityPageRowField, Ordinal: i, Key: field, Value: value})
	}
	sourceFields := slices.Sorted(maps.Keys(entity.FieldSources))
	for i, field := range sourceFields {
		rows = append(rows, entityPageRow{Kind: codec.EntityPageRowFieldSource, Ordinal: i, Key: field, FieldSource: entity.FieldSources[field]})
	}
	identityKeys := codec.SortedAnyMapKeys(entity.Identity)
	for i, key := range identityKeys {
		value, err := parquetio.ValueFromAny(entity.Identity[key])
		if err != nil {
			return nil, err
		}
		rows = append(rows, entityPageRow{Kind: codec.EntityPageRowIdentity, Ordinal: i, Key: key, Value: value})
	}
	for i, source := range entity.Sources {
		rows = append(rows, entityPageRow{Kind: entityPageRowSource, Ordinal: i, EntitySource: source})
	}
	for i, mergedFrom := range entity.MergedFrom {
		rows = append(rows, entityPageRow{
			Kind:    codec.EntityPageRowMergedFrom,
			Ordinal: i,
			Value:   parquetValue{Kind: parquetValueKindString, StringValue: mergedFrom},
		})
	}
	if entity.ExistenceSource != nil {
		rows = append(rows, entityPageRow{Kind: entityPageRowExistenceSource, FieldSource: *entity.ExistenceSource})
	}
	if len(rows) == 0 {
		rows = append(rows, entityPageRow{Kind: entityPageRowMetadata})
	}
	return rows, nil
}

func legacyMarshalEntityRecordForWorkspaceTest(ctx context.Context, record EntityRecord) ([]byte, error) {
	schema := parquetEntityRecordArrowSchema()
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()

	rows, err := legacyEntityRowsForWorkspaceTest(record.Entity)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		builder.Field(parquetEntityRecordColumnTenantID).(*array.StringBuilder).Append(record.TenantID)
		builder.Field(parquetEntityRecordColumnID).(*array.StringBuilder).Append(record.ID)
		builder.Field(parquetEntityRecordColumnPage).(*array.StringBuilder).Append(record.Page)
		builder.Field(parquetEntityRecordColumnOrdinal).(*array.Int64Builder).Append(int64(record.Ordinal))
		builder.Field(parquetEntityRecordColumnPageHash).(*array.StringBuilder).Append(record.PageHash)
		builder.Field(parquetEntityRecordColumnPageETag).(*array.StringBuilder).Append(record.PageETag)
		builder.Field(parquetEntityRecordColumnContentHash).(*array.StringBuilder).Append(record.ContentHash)
		builder.Field(parquetEntityRecordColumnDeleted).(*array.BooleanBuilder).Append(record.Deleted)
		builder.Field(parquetEntityRecordColumnVersion).(*array.Int64Builder).Append(record.Version)
		builder.Field(parquetEntityRecordColumnUpdatedAt).(*array.StringBuilder).Append(parquetio.FormatTime(record.UpdatedAt))
		builder.Field(parquetEntityRecordColumnKind).(*array.StringBuilder).Append(record.Entity.Kind)
		builder.Field(parquetEntityRecordColumnSource).(*array.StringBuilder).Append(record.Entity.Source)
		builder.Field(parquetEntityRecordColumnExternalID).(*array.StringBuilder).Append(record.Entity.ExternalID)
		builder.Field(parquetEntityRecordColumnEntityVersion).(*array.Int64Builder).Append(record.Entity.Version)
		builder.Field(parquetEntityRecordColumnEntityCreatedAt).(*array.StringBuilder).Append(parquetio.FormatTime(record.Entity.CreatedAt))
		builder.Field(parquetEntityRecordColumnEntityUpdatedAt).(*array.StringBuilder).Append(parquetio.FormatTime(record.Entity.UpdatedAt))
		builder.Field(parquetEntityRecordColumnConfidence).(*array.Float64Builder).Append(record.Entity.Confidence)
		builder.Field(parquetEntityRecordColumnSourceRank).(*array.Int64Builder).Append(int64(record.Entity.SourceRank))
		builder.Field(parquetEntityRecordColumnSplitFrom).(*array.StringBuilder).Append(record.Entity.SplitFrom)
		builder.Field(parquetEntityRecordColumnRowKind).(*array.StringBuilder).Append(row.Kind)
		builder.Field(parquetEntityRecordColumnRowOrdinal).(*array.Int64Builder).Append(int64(row.Ordinal))
		builder.Field(parquetEntityRecordColumnEntryKey).(*array.StringBuilder).Append(row.Key)
		builder.Field(parquetEntityRecordColumnValueKind).(*array.StringBuilder).Append(row.Value.Kind)
		builder.Field(parquetEntityRecordColumnStringValue).(*array.StringBuilder).Append(row.Value.StringValue)
		builder.Field(parquetEntityRecordColumnBoolValue).(*array.BooleanBuilder).Append(row.Value.BoolValue)
		builder.Field(parquetEntityRecordColumnFloatValue).(*array.Float64Builder).Append(row.Value.FloatValue)
		builder.Field(parquetEntityRecordColumnFieldSourceSource).(*array.StringBuilder).Append(row.FieldSource.Source)
		builder.Field(parquetEntityRecordColumnFieldSourcePriority).(*array.Int64Builder).Append(int64(row.FieldSource.Priority))
		builder.Field(parquetEntityRecordColumnFieldSourceConfidence).(*array.Float64Builder).Append(row.FieldSource.Confidence)
		builder.Field(parquetEntityRecordColumnFieldSourceVersion).(*array.Int64Builder).Append(row.FieldSource.Version)
		builder.Field(parquetEntityRecordColumnFieldSourceUpdatedAt).(*array.StringBuilder).Append(parquetio.FormatTime(row.FieldSource.UpdatedAt))
		builder.Field(parquetEntityRecordColumnEntitySourceSource).(*array.StringBuilder).Append(row.EntitySource.Source)
		builder.Field(parquetEntityRecordColumnEntitySourceExternalID).(*array.StringBuilder).Append(row.EntitySource.ExternalID)
		builder.Field(parquetEntityRecordColumnEntitySourceConfidence).(*array.Float64Builder).Append(row.EntitySource.Confidence)
		builder.Field(parquetEntityRecordColumnEntitySourcePriority).(*array.Int64Builder).Append(int64(row.EntitySource.Priority))
		builder.Field(parquetEntityRecordColumnEntitySourceObservedAt).(*array.StringBuilder).Append(parquetio.FormatTime(row.EntitySource.ObservedAt))
		builder.Field(parquetEntityRecordColumnEntitySourceStale).(*array.BooleanBuilder).Append(row.EntitySource.Stale)
		builder.Field(parquetEntityRecordColumnEntitySourceStaleAt).(*array.StringBuilder).Append(parquetio.FormatTime(row.EntitySource.StaleAt))
	}

	batch := builder.NewRecordBatch()
	defer batch.Release()

	var buf bytes.Buffer
	if err := writeParquetEntityRecordBatch(&buf, batch); err != nil {
		return nil, err
	}
	return buf.Bytes(), objectContextErr(ctx)
}
