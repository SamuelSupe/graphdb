package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/codec"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

func (s *TenantStore) writeParquetEntityPages(ctx context.Context, tenantID string, pages []EntityPageData, version int64) error {
	return s.writeParquetEntityPagesWithOptions(ctx, tenantID, pages, version, true)
}

func (s *TenantStore) writeParquetEntityPagesDeferredRecords(ctx context.Context, tenantID string, pages []EntityPageData, version int64, checkExisting bool) ([]entityRecordWriteJob, map[string]struct{}, error) {
	writeRecords := s.WriteEntityRecords
	groups := entityPageDataPackGroups(pages, !writeRecords, s.EntityPagePackMaxBytes)
	metas, err := s.writeParquetEntityPageGroups(ctx, tenantID, groups, checkExisting)
	if err != nil || !writeRecords {
		return nil, nil, err
	}
	recordJobs := []entityRecordWriteJob{}
	currentIDs := map[string]struct{}{}
	for index, group := range groups {
		for _, page := range group.Pages {
			pageHash := entityPageContentHash(page)
			for _, entity := range page.Entities {
				record := newEntityRecord(tenantID, entity, page.Shard, pageHash, metas[index].ETag, page.Version, page.UpdatedAt)
				key := s.entityRecordKey(tenantID, entity.ID)
				currentIDs[entity.ID] = struct{}{}
				recordJobs = append(recordJobs, entityRecordWriteJob{Key: key, Record: record})
			}
		}
	}
	return recordJobs, currentIDs, nil
}

func (s *TenantStore) writeParquetEntityPagesWithOptions(ctx context.Context, tenantID string, pages []EntityPageData, version int64, checkExisting bool) error {
	recordJobs, currentIDs, err := s.writeParquetEntityPagesDeferredRecords(ctx, tenantID, pages, version, checkExisting)
	if err != nil || !s.WriteEntityRecords {
		return err
	}
	if err := s.putEntityRecordBatch(ctx, recordJobs); err != nil {
		return err
	}
	return s.tombstoneStaleEntityRecords(ctx, tenantID, currentIDs, version)
}

func (s *TenantStore) writeParquetEntityPageGroups(ctx context.Context, tenantID string, groups []entityPageDataPackGroup, checkExisting bool) ([]ObjectMeta, error) {
	layout := s.indexLayoutFor(ctx)
	metas := make([]ObjectMeta, len(groups))
	err := s.runFileWriteJobs(ctx, len(groups), func(workCtx context.Context, index int) error {
		group := groups[index]
		for i := range group.Pages {
			group.Pages[i].TenantID = tenantID
		}
		pack := mergeEntityPagePack(group)
		pack.TenantID = tenantID
		key := layout.parquetEntityPageVersionKey(tenantID, pack.Version, pack.Shard)
		if pack.pageRole != "" {
			key = layout.parquetEntityPageVersionKey(tenantID, pack.Version, group.ID)
		}
		if len(group.Pages) > 1 {
			key = layout.parquetEntityPagePackVersionKey(tenantID, pack.Version, group.ID)
			if checkExisting {
				if pageMeta, ok, err := s.existingParquetEntityPagePackMeta(workCtx, key, tenantID, group.Pages); err != nil || ok {
					metas[index] = pageMeta
					return err
				}
			}
		}
		pageMeta, err := s.putParquetEntityPageObject(workCtx, key, tenantID, pack, checkExisting && len(group.Pages) <= 1)
		metas[index] = pageMeta
		return err
	})
	return metas, err
}

func (s *TenantStore) putParquetEntityPage(ctx context.Context, tenantID string, page EntityPageData) (ObjectMeta, error) {
	key := s.indexLayoutFor(ctx).parquetEntityPageVersionKey(tenantID, page.Version, page.Shard)
	return s.putParquetEntityPageObject(ctx, key, tenantID, page, true)
}

func (s *TenantStore) putParquetEntityPageObject(ctx context.Context, key string, tenantID string, page EntityPageData, checkExisting bool) (ObjectMeta, error) {
	if checkExisting {
		if meta, ok, err := s.existingParquetEntityPageMeta(ctx, key, tenantID, page); err != nil || ok {
			return meta, err
		}
	}
	var data []byte
	var err error
	if len(page.encodedParquet) > 0 {
		if err = objectContextErr(ctx); err != nil {
			return ObjectMeta{}, err
		}
		data = page.encodedParquet
	} else {
		data, err = encodeParquetEntityPage(ctx, page, &entityEncodingWorkspaces, s.s3IndexOptimizations && len(page.Entities) >= 128)
		if err != nil {
			return ObjectMeta{}, err
		}
	}
	meta, err := s.createIndexPage(ctx, tenantID, key, data)
	if err == nil {
		s.recordObjectKeySize(key, int64(len(data)))
	}
	if errors.Is(err, ErrConflict) {
		meta, err = s.putConflictingParquetEntityPageObject(ctx, key, tenantID, page, data)
	}
	// Do not duplicate the writer's full graph in the decoded read cache. The
	// first reader fills the bounded cache on demand from this immutable object.
	return meta, err
}

func (s *TenantStore) putConflictingParquetEntityPageObject(ctx context.Context, key string, tenantID string, page EntityPageData, data []byte) (ObjectMeta, error) {
	existing, meta, err := s.Objects.GetWithMeta(ctx, key)
	if err != nil {
		return ObjectMeta{}, err
	}
	decoded, decodeErr := decodeParquetEntityPage(ctx, existing, tenantID, page.Shard, page.Version)
	if decodeErr == nil && entityPageContentHash(decoded) == entityPageContentHash(page) {
		s.recordObjectKeySize(key, int64(len(existing)))
		return meta, nil
	}
	nextMeta, err := s.Objects.PutConditional(ctx, key, data, PutCondition{IfMatch: meta.ETag})
	if err == nil {
		s.recordObjectKeySize(key, int64(len(data)))
	}
	return nextMeta, err
}

func (s *TenantStore) existingParquetEntityPageMeta(ctx context.Context, key string, tenantID string, page EntityPageData) (ObjectMeta, bool, error) {
	mayExist, err := s.objectKeyMayExist(ctx, key)
	if err != nil || !mayExist {
		return ObjectMeta{}, false, err
	}
	data, meta, err := s.Objects.GetWithMeta(withExpectedObjectNotFound(ctx), key)
	if errors.Is(err, ErrNotFound) {
		return ObjectMeta{}, false, nil
	}
	if err != nil {
		return ObjectMeta{}, false, err
	}
	existing, err := decodeParquetEntityPage(ctx, data, tenantID, page.Shard, page.Version)
	if err != nil {
		return meta, false, nil
	}
	pageHash := entityPageContentHash(page)
	if entityPageContentHash(existing) == pageHash {
		s.recordObjectKeySize(key, int64(len(data)))
		s.putCachedEntityPage(tenantID, page.Version, key, pageHash, parquetEntityPageSchemaHash(), existing, meta.ETag)
		return meta, true, nil
	}
	return meta, false, nil
}

func (s *TenantStore) existingParquetEntityPagePackMeta(ctx context.Context, key string, tenantID string, pages []EntityPageData) (ObjectMeta, bool, error) {
	if len(pages) == 0 {
		return ObjectMeta{}, false, nil
	}
	mayExist, err := s.objectKeyMayExist(ctx, key)
	if err != nil || !mayExist {
		return ObjectMeta{}, false, err
	}
	data, meta, err := s.Objects.GetWithMeta(withExpectedObjectNotFound(ctx), key)
	if errors.Is(err, ErrNotFound) {
		return ObjectMeta{}, false, nil
	}
	if err != nil {
		return ObjectMeta{}, false, err
	}
	decoded, err := decodeParquetEntityPage(ctx, data, tenantID, "", pages[0].Version)
	if err != nil {
		return meta, false, nil
	}
	byShard := make(map[string][]graph.Entity, len(pages))
	for _, entity := range decoded.Entities {
		sid := entityShardID(entity.ID)
		byShard[sid] = append(byShard[sid], entity)
	}
	for _, page := range pages {
		existing := EntityPageData{
			LayoutVersion: decoded.LayoutVersion,
			TenantID:      decoded.TenantID,
			Shard:         page.Shard,
			Entities:      byShard[page.Shard],
			Version:       decoded.Version,
			UpdatedAt:     decoded.UpdatedAt,
		}
		if entityPageContentHash(existing) != entityPageContentHash(page) {
			return meta, false, nil
		}
	}
	s.recordObjectKeySize(key, int64(len(data)))
	return meta, true, nil
}

func marshalParquetEntityPage(ctx context.Context, page EntityPageData) ([]byte, error) {
	return marshalParquetEntityPageWithWorkspacePool(ctx, page, &entityEncodingWorkspaces)
}

func decodeParquetEntityPage(ctx context.Context, data []byte, tenantID string, shard string, version int64) (EntityPageData, error) {
	return decodeParquetEntityPageReader(ctx, bytes.NewReader(data), tenantID, shard, version)
}

func decodeParquetEntityPageReader(ctx context.Context, source parquet.ReaderAtSeeker, tenantID string, shard string, version int64) (EntityPageData, error) {
	reader, err := pqfile.NewParquetReader(source)
	if err != nil {
		return EntityPageData{}, err
	}
	defer reader.Close()
	if reader.MetaData().Schema.NumColumns() < parquetEntityColumnEntitySourceStaleAt+1 {
		return EntityPageData{}, fmt.Errorf("parquet entity page has %d columns, want at least %d", reader.MetaData().Schema.NumColumns(), parquetEntityColumnEntitySourceStaleAt+1)
	}
	page := EntityPageData{
		LayoutVersion: CurrentObjectLayoutVersion,
		TenantID:      tenantID,
		Shard:         shard,
		Version:       version,
		Entities:      []graph.Entity{},
		hashCanonical: true,
	}
	byID := map[string]*graph.Entity{}
	rowGroups := parquetEntityShardRowGroups(reader, shard)
	if len(rowGroups) == 0 {
		return page, objectContextErr(ctx)
	}
	var selectedRows int64
	for _, rgIdx := range rowGroups {
		selectedRows += reader.MetaData().RowGroup(rgIdx).NumRows()
	}
	entityOrdinals := reader.NumRows()
	usedFast := false
	if selectedRows > 0 && selectedRows <= 65536 {
		releaseFast, err := parquetio.AcquireDecode(ctx)
		if err != nil {
			return EntityPageData{}, err
		}
		table, ok, fastErr := parquetio.ReadRowGroupsFast(ctx, reader, rowGroups)
		if fastErr != nil {
			releaseFast()
			return EntityPageData{}, fastErr
		}
		if ok {
			usedFast = true
			tr := array.NewTableReader(table, parquetEntityPageReadBatchSize)
			var batchErr error
			for tr.Next() {
				if batchErr = appendParquetEntityPageRecord(tr.RecordBatch(), tenantID, shard, version, &page, byID, &entityOrdinals); batchErr != nil {
					break
				}
			}
			tr.Release()
			table.Release()
			releaseFast()
			if batchErr != nil {
				return EntityPageData{}, batchErr
			}
		} else {
			releaseFast()
		}
	}
	if !usedFast {
		columns := make([]int, reader.MetaData().Schema.NumColumns())
		for i := range columns {
			columns[i] = i
		}
		fileReader, err := pqarrow.NewFileReader(reader, pqarrow.ArrowReadProperties{BatchSize: parquetEntityPageReadBatchSize}, memory.DefaultAllocator)
		if err != nil {
			return EntityPageData{}, err
		}
		recordReader, release, err := parquetio.ReadRecordReader(ctx, fileReader, columns, rowGroups)
		if err != nil {
			return EntityPageData{}, err
		}
		defer release()
		defer recordReader.Release()
		for recordReader.Next() {
			err = appendParquetEntityPageRecord(recordReader.RecordBatch(), tenantID, shard, version, &page, byID, &entityOrdinals)
			if err != nil {
				return EntityPageData{}, err
			}
		}
		if err := recordReader.Err(); err != nil {
			return EntityPageData{}, err
		}
	}
	page.Entities = make([]graph.Entity, 0, len(byID))
	for _, entity := range byID {
		codec.NormalizeDecodedEntityInPlace(entity)
		page.Entities = append(page.Entities, *entity)
	}
	sort.Slice(page.Entities, func(i, j int) bool { return page.Entities[i].ID < page.Entities[j].ID })
	return page, nil
}

func appendParquetEntityPageRecord(record arrow.RecordBatch, tenantID string, shard string, version int64, page *EntityPageData, byID map[string]*graph.Entity, entityOrdinals *int64) error {
	if record.NumCols() < int64(parquetEntityColumnEntitySourceStaleAt+1) {
		return fmt.Errorf("parquet entity record has %d columns, want at least %d", record.NumCols(), parquetEntityColumnEntitySourceStaleAt+1)
	}
	columns, err := parquetEntityPageColumns(record)
	if err != nil {
		return err
	}
	for i := 0; i < int(record.NumRows()); i++ {
		rowTenant := columns.tenantID.Value(i)
		if rowTenant != "" {
			if page.TenantID == "" || page.TenantID == tenantID {
				if page.TenantID != rowTenant {
					page.TenantID = strings.Clone(rowTenant)
				}
			} else if page.TenantID != rowTenant {
				return fmt.Errorf("parquet entity page tenant mismatch")
			}
		}
		rowShard := columns.shard.Value(i)
		if shard != "" && rowShard != "" && rowShard != shard {
			continue
		}
		if rowShard != "" {
			if shard == "" {
				if page.Shard == "" {
					page.Shard = strings.Clone(rowShard)
				}
			} else if page.Shard == "" || page.Shard == shard {
				if page.Shard != rowShard {
					page.Shard = strings.Clone(rowShard)
				}
			} else if page.Shard != rowShard {
				return fmt.Errorf("parquet entity page shard mismatch")
			}
		}
		rowVersion := columns.pageVersion.Value(i)
		if rowVersion != 0 {
			if page.Version == 0 || version == 0 || page.Version == version {
				page.Version = rowVersion
			} else if page.Version != rowVersion {
				return fmt.Errorf("parquet entity page version mismatch")
			}
		}
		if page.UpdatedAt.IsZero() {
			page.UpdatedAt = parquetio.ParseTime(columns.pageUpdatedAt.Value(i))
		}
		entityID := columns.id.Value(i)
		entity := byID[entityID]
		if entity == nil {
			created := graph.Entity{
				ID:         strings.Clone(entityID),
				Kind:       strings.Clone(columns.kind.Value(i)),
				Source:     strings.Clone(columns.source.Value(i)),
				ExternalID: strings.Clone(columns.externalID.Value(i)),
				Version:    columns.entityVersion.Value(i),
				CreatedAt:  parquetio.ParseTime(columns.entityCreatedAt.Value(i)),
				UpdatedAt:  parquetio.ParseTime(columns.entityUpdatedAt.Value(i)),
				Confidence: columns.confidence.Value(i),
				SourceRank: int(columns.sourceRank.Value(i)),
				SplitFrom:  strings.Clone(columns.splitFrom.Value(i)),
			}
			byID[created.ID] = &created
			entity = &created
		}
		if err := codec.ApplyEntityRow(entity, entityPageRowFromColumns(columns, i), entityOrdinals); err != nil {
			return err
		}
	}
	return nil
}

func marshalParquetEntityPageWithWorkspacePool(ctx context.Context, page EntityPageData, pool *entityEncodingWorkspacePool) ([]byte, error) {
	return encodeParquetEntityPage(ctx, page, pool, false)
}

func encodeParquetEntityPage(ctx context.Context, page EntityPageData, pool *entityEncodingWorkspacePool, compact bool) ([]byte, error) {
	work := pool.get()
	defer pool.put(work)
	schema := parquetEntityPageArrowSchema()
	builder := array.NewRecordBuilder(parquetio.PooledAllocator(), schema)
	defer builder.Release()
	if compact {
		rows := 0
		for _, entity := range page.Entities {
			rows += entityPageRowCount(entity)
			if rows >= 16384 {
				break
			}
		}
		builder.Reserve(min(rows, 16384))
	}
	pageUpdatedAt := parquetio.FormatTime(page.UpdatedAt)

	// Physical shard locality lets min/max statistics skip unrelated row groups.
	// Keep page.Entities in its canonical order for logical content hashes.
	var order []entityRowPosition
	if isIndexPackID(page.Shard) {
		if cap(work.order) < len(page.Entities) {
			work.order = make([]entityRowPosition, len(page.Entities))
		} else {
			work.order = work.order[:len(page.Entities)]
		}
		order = work.order
		for i, entity := range page.Entities {
			order[i] = entityRowPosition{index: i, shard: entityShardID(entity.ID)}
		}
		sort.Slice(order, func(i, j int) bool {
			if order[i].shard != order[j].shard {
				return order[i].shard < order[j].shard
			}
			return page.Entities[order[i].index].ID < page.Entities[order[j].index].ID
		})
	}
	shardRowEnds := work.shardRowEnds[:0]
	defer func() { work.shardRowEnds = shardRowEnds }()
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
		rows, err := work.entityRows(entity)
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
	// A tiny row group pays a full footer and 33 column headers. Coalesce
	// adjacent small shards on S3 while keeping large shards independently
	// prunable. Keep at most two ordinary groups in a single cold decode.
	shardRowEnds = append(shardRowEnds, record.NumRows())
	rowGroupSize := parquetEntityPageRowGroupSize
	if compact && len(shardRowEnds) > 1 {
		rowGroupSize *= 2
		shardRowEnds = coalesceShardRows(shardRowEnds, parquetEntityPageRowGroupSize)
	} else {
		previousEnd := int64(0)
		for _, end := range shardRowEnds {
			if end-previousEnd < 512 {
				shardRowEnds = append(shardRowEnds[:0], record.NumRows())
				rowGroupSize = 512
				break
			}
			previousEnd = end
		}
	}
	if compact {
		props := parquetio.CompactPageProperties(record.NumRows())
		return writeParquetRecordGroups(ctx, record, props, sharedEntityPageFileSchema, shardRowEnds, rowGroupSize)
	}
	return writeParquetRecordGroups(ctx, record, cachedParquetEntityPageWriterProps, nil, shardRowEnds, rowGroupSize)
}

func (s *TenantStore) loadValidatedParquetEntityPageObject(ctx context.Context, tenantID string, version int64, spec EntityPageSpec) (EntityPageData, string, bool, error) {
	page, etag, ok, err := s.borrowValidatedParquetEntityPageObject(ctx, tenantID, version, spec)
	if err != nil || !ok {
		return EntityPageData{}, etag, ok, err
	}
	return copyEntityPage(page), etag, true, nil
}

// Group neighboring small logical shards into physical row groups. Keep
// boundaries on whole shards where possible so indexed reads can prune
// unrelated ranges. Oversized shards are split by the writer.
func coalesceShardRows(ends []int64, target int64) []int64 {
	out := ends[:0]
	var start int64
	for i, end := range ends {
		if end-start < target && i+1 < len(ends) && ends[i+1]-start <= target*2 {
			continue
		}
		out = append(out, end)
		start = end
	}
	return out
}
