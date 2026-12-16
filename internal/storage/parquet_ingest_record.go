package storage

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strconv"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/codec"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

const ingestRecordCodecParquet = "ingest-record-arrow-parquet-v1"

const (
	ingestRowReplicatedReceipt = "ingest_replicated_receipt"
	ingestRowMetadata          = "ingest_metadata"
	ingestRowItem              = "ingest_item"
	ingestRowDeleteEntity      = "ingest_delete_entity"
	ingestRowDeleteEdge        = "ingest_delete_edge"
	ingestRowPrecondition      = "ingest_precondition"
	ingestRowFailure           = "ingest_failure"
	ingestRowConflict          = "ingest_conflict"
	ingestRowConflictValue     = "ingest_conflict_value"
	ingestConflictValueOld     = "existing"
	ingestConflictValueNew     = "incoming"
)

var (
	// Receipt GC uses the repeated finished timestamp in this footer column.
	parquetIngestWriterProps = parquetio.DataWriterProperties(codec.ParquetCommitArrowSchema(),
		parquet.WithStats(false), parquet.WithStatsFor("created_at", true))
	remoteIngestWriterProps = parquetio.DataWriterProperties(codec.ParquetCommitArrowSchema(),
		parquet.WithStats(false), parquet.WithStatsFor("created_at", true),
		parquet.WithCompression(compress.Codecs.Zstd), parquet.WithCompressionLevel(1))
	remoteReceiptSchema = primitiveFileSchema(codec.ParquetCommitArrowSchema(), remoteIngestWriterProps, parquetio.PrimitiveArrowWriterProperties())
)

func marshalParquetIngestRecord(ctx context.Context, record IngestBatchRecord) ([]byte, error) {
	return encodeIngestReceipt(ctx, record, false)
}

func encodeIngestReceipt(ctx context.Context, record IngestBatchRecord, remote bool) ([]byte, error) {
	// An epoch-free binding is only published by ordinary HA protocol 13.
	// Tenant-sharded receipts can still move to a protocol-12 destination.
	compact := record.ReplicatedReceipt != nil && record.ReplicatedReceipt.Epoch == 0

	normalized, hash, err := normalizeIngestRecordForParquet(record)
	if err != nil {
		return nil, err
	}
	schema := codec.ParquetCommitArrowSchema()
	builder := array.NewRecordBuilder(parquetio.PooledAllocator(), schema)
	defer builder.Release()
	estimatedRows := 2 + len(normalized.Request.Items)*6 + len(normalized.Request.Preconditions) + len(normalized.Result.Failures) + len(normalized.Result.Conflicts)*3
	builder.Reserve(estimatedRows)
	header := graph.Commit{
		LayoutVersion: CurrentObjectLayoutVersion,
		TenantID:      normalized.TenantID,
		ID:            normalized.Request.BatchID,
		Version:       normalized.Result.Version,
		CreatedAt:     normalized.FinishedAt,
	}
	rowWriter := codec.NewParquetCommitRowWriter(builder)
	if err := visitIngestRecordRows(normalized, func(row parquetCommitRow) error {
		rowWriter.Append(normalized.TenantID, "", header, hash, row)
		return nil
	}); err != nil {
		return nil, err
	}

	batch := builder.NewRecordBatch()
	defer batch.Release()
	var writerProps *parquet.WriterProperties
	var arrowProps pqarrow.ArrowWriterProperties
	if compact {
		batch = sparseIngestBatch(batch)
		defer batch.Release()
		schema = batch.Schema()
		writerProps = parquetio.NoStatsDataWriterProperties()
	} else if remote && estimatedRows >= 128 {
		writerProps = remoteIngestWriterProps
	} else {
		writerProps = parquetIngestWriterProps
	}
	// Dense remote receipts contain only required primitive columns. Preserve
	// the entire payload and the created_at statistics used by receipt GC.
	if remote && !compact {
		return writeParquetRecordGroups(ctx, batch, writerProps, remoteReceiptSchema, nil, batch.NumRows())
	}
	if compact {
		arrowProps = parquetio.PrimitiveArrowWriterProperties()
	} else {
		arrowProps = parquetio.DefaultArrowWriterProperties()
	}
	table := array.NewTableFromRecords(schema, []arrow.RecordBatch{batch})
	defer table.Release()

	var buf bytes.Buffer
	buf.Grow(4096)
	rowGroupSize := table.NumRows()
	if rowGroupSize < 1 {
		rowGroupSize = 1
	}
	if err := pqarrow.WriteTable(table, &buf, rowGroupSize, writerProps, arrowProps); err != nil {
		return nil, err
	}
	return buf.Bytes(), objectContextErr(ctx)
}

func decodeParquetIngestRecord(ctx context.Context, data []byte) (IngestBatchRecord, error) {
	table, release, err := parquetio.ReadTable(ctx, data)
	if err != nil {
		return IngestBatchRecord{}, err
	}
	defer release()
	defer table.Release()
	return decodeParquetIngestRecordTable(table)
}

type ingestDeleteRows struct {
	entities map[int]graph.EntityDeleteRequest
	edges    map[int]graph.EdgeDeleteRequest
}

func applyIngestRecordRow(record *IngestBatchRecord, build *commitBuild, deletes *ingestDeleteRows, row parquetCommitRow) error {
	switch row.Kind {
	case ingestRowReplicatedReceipt:
		index, indexErr := strconv.ParseUint(row.ID, 10, 64)
		digest, digestErr := hex.DecodeString(row.SourceID)
		if record.ReplicatedReceipt != nil || indexErr != nil || index == 0 || digestErr != nil || len(digest) != 32 {
			return fmt.Errorf("invalid replicated ingest receipt")
		}
		var epoch uint64
		if row.ExternalID != "" {
			var err error
			epoch, err = strconv.ParseUint(row.ExternalID, 10, 64)
			if err != nil || epoch == 0 {
				return fmt.Errorf("invalid replicated ingest receipt epoch")
			}
		}
		record.ReplicatedReceipt = &ReplicatedIngestReceipt{
			Generation: row.VersionValue, Index: index, Epoch: epoch, Digest: row.SourceID, SkipReason: row.Reason,
		}
	case ingestRowMetadata:
		record.Request.Source = row.Source
		record.Request.CollectorID = row.ExternalID
		record.Request.BatchID = row.ID
		record.Request.IdempotencyKey = row.TargetID
		record.Request.Cursor = row.SourceID
		record.Request.FullSync = row.Required
		record.Request.StaleAction = row.Action
		record.Request.StaleKind = row.KindName
		record.Request.FailureMode = row.Strategy
		if row.Unique {
			expected := row.FieldSource.Version
			record.Request.ExpectedVersion = &expected
		}
		record.Result.BatchID = row.To
		record.Result.Version = row.VersionValue
		record.Result.Applied = row.SourcePriority
		record.Result.Failed = row.FieldSource.Priority
		record.Result.ErrorCode = row.ComponentKind
		record.Result.Suppressed = row.EdgeSource.Priority
		record.Result.Skipped = row.Indexed
		record.Result.SkipReason = row.SplitFrom
		record.Result.DetailsTruncated = row.Directed
		record.Result.Cursor = row.Reason
		record.StartedAt = row.CreatedAtValue
		record.FinishedAt = row.UpdatedAtValue
		if row.NestedOrdinal > 0 {
			record.Request.Items = make([]IngestItem, row.NestedOrdinal)
		}
	case ingestRowItem:
		record.Request.Items = ensureIngestItemsLen(record.Request.Items, row.ParentOrdinal)
		record.Request.Items[row.ParentOrdinal].ExternalID = row.ExternalID
	case ingestRowDeleteEntity:
		if deletes.entities == nil {
			deletes.entities = map[int]graph.EntityDeleteRequest{}
		}
		deletes.entities[row.ParentOrdinal] = graph.EntityDeleteRequest{
			ID: row.ID, Kind: row.KindName, Source: row.Source, ExternalID: row.ExternalID, SourceRank: row.SourcePriority, Confidence: row.Confidence, Reason: row.Reason,
		}
	case ingestRowDeleteEdge:
		if deletes.edges == nil {
			deletes.edges = map[int]graph.EdgeDeleteRequest{}
		}
		deletes.edges[row.ParentOrdinal] = graph.EdgeDeleteRequest{
			ID: row.ID, Type: row.TypeName, From: row.From, To: row.To, Source: row.Source, SourceRank: row.SourcePriority, Confidence: row.Confidence, Reason: row.Reason,
		}
	case ingestRowPrecondition:
		record.Request.Preconditions = ensureIngestPreconditionsLen(record.Request.Preconditions, row.ParentOrdinal)
		condition := IngestPrecondition{
			ResourceType: row.ComponentKind,
			ID:           row.ID,
			Field:        row.EntryKey,
			Op:           row.Action,
			ValueFrom:    row.Strategy,
		}
		if row.Required {
			value, err := parquetio.AnyFromValue(row.Value)
			if err != nil {
				return err
			}
			condition.Value = value
		}
		record.Request.Preconditions[row.ParentOrdinal] = condition
	case ingestRowFailure:
		record.Result.Failures = setIngestFailureAt(record.Result.Failures, row.ParentOrdinal, IngestFailure{
			Index: row.ChildOrdinal, ExternalID: row.ExternalID, Error: row.Reason,
		})
	case ingestRowConflict:
		record.Result.Conflicts = setIngestConflictAt(record.Result.Conflicts, row.ParentOrdinal, IngestConflict{
			ResourceType:     row.ComponentKind,
			Index:            row.ChildOrdinal,
			ExternalID:       row.ExternalID,
			ExistingID:       row.Action,
			EntityID:         row.ID,
			EdgeID:           row.TargetID,
			CanonicalID:      row.SourceID,
			IncomingID:       row.SplitFrom,
			Field:            row.EntryKey,
			AliasField:       row.Strategy,
			ExistingSource:   row.Source,
			ExistingPriority: row.SourcePriority,
			IncomingSource:   row.From,
			IncomingPriority: row.FieldSource.Priority,
			Message:          row.Reason,
		})
	case ingestRowConflictValue:
		value, err := parquetio.AnyFromValue(row.Value)
		if err != nil {
			return err
		}
		record.Result.Conflicts = ensureIngestConflictsLen(record.Result.Conflicts, row.ParentOrdinal)
		switch row.ComponentKind {
		case ingestConflictValueOld:
			record.Result.Conflicts[row.ParentOrdinal].ExistingValue = value
		case ingestConflictValueNew:
			record.Result.Conflicts[row.ParentOrdinal].IncomingValue = value
		default:
			return fmt.Errorf("unknown ingest conflict value role %q", row.ComponentKind)
		}
	default:
		return build.Apply(row)
	}
	return nil
}

func applyIngestBuildRows(record *IngestBatchRecord, build *commitBuild, deletes ingestDeleteRows) {
	for ordinal, item := range build.CITypes() {
		record.Request.Items = ensureIngestItemsLen(record.Request.Items, ordinal)
		record.Request.Items[ordinal].CIType = &item
	}
	for ordinal, item := range build.Relations() {
		record.Request.Items = ensureIngestItemsLen(record.Request.Items, ordinal)
		record.Request.Items[ordinal].Relation = &item
	}
	for ordinal, item := range build.TakeEntities() {
		item := item
		record.Request.Items = ensureSliceLen(record.Request.Items, ordinal)
		record.Request.Items[ordinal].Entity = &item
	}
	for ordinal, item := range build.TakeEdges() {
		item := item
		record.Request.Items = ensureSliceLen(record.Request.Items, ordinal)
		record.Request.Items[ordinal].Edge = &item
	}
	for _, ordinal := range codec.SortedIntKeys(deletes.entities) {
		record.Request.Items = ensureIngestItemsLen(record.Request.Items, ordinal)
		item := deletes.entities[ordinal]
		record.Request.Items[ordinal].DeleteEntity = &item
	}
	for _, ordinal := range codec.SortedIntKeys(deletes.edges) {
		record.Request.Items = ensureIngestItemsLen(record.Request.Items, ordinal)
		item := deletes.edges[ordinal]
		record.Request.Items[ordinal].DeleteEdge = &item
	}
}

func visitIngestRecordRows(record IngestBatchRecord, visit func(parquetCommitRow) error) error {
	metaRow := parquetCommitRow{
		Kind:           ingestRowMetadata,
		Source:         record.Request.Source,
		ExternalID:     record.Request.CollectorID,
		ID:             record.Request.BatchID,
		TargetID:       record.Request.IdempotencyKey,
		SourceID:       record.Request.Cursor,
		Required:       record.Request.FullSync,
		Indexed:        record.Result.Skipped,
		Directed:       record.Result.DetailsTruncated,
		Unique:         record.Request.ExpectedVersion != nil,
		Action:         record.Request.StaleAction,
		KindName:       record.Request.StaleKind,
		Strategy:       record.Request.FailureMode,
		ComponentKind:  record.Result.ErrorCode,
		To:             record.Result.BatchID,
		SplitFrom:      record.Result.SkipReason,
		Reason:         record.Result.Cursor,
		SourcePriority: record.Result.Applied,
		VersionValue:   record.Result.Version,
		CreatedAtValue: record.StartedAt,
		UpdatedAtValue: record.FinishedAt,
		NestedOrdinal:  len(record.Request.Items),
		FieldSource:    graph.FieldSource{Priority: record.Result.Failed},
		EdgeSource:     graph.EdgeSource{Priority: record.Result.Suppressed},
	}
	if record.Request.ExpectedVersion != nil {
		metaRow.FieldSource.Version = *record.Request.ExpectedVersion
	}
	if err := visit(metaRow); err != nil {
		return err
	}
	if receipt := record.ReplicatedReceipt; receipt != nil {
		row := parquetCommitRow{
			Kind: ingestRowReplicatedReceipt, ID: strconv.FormatUint(receipt.Index, 10),
			SourceID: receipt.Digest, VersionValue: receipt.Generation, Reason: receipt.SkipReason,
		}
		if receipt.Epoch != 0 {
			row.ExternalID = strconv.FormatUint(receipt.Epoch, 10)
		}
		if err := visit(row); err != nil {
			return err
		}
	}
	for i, condition := range record.Request.Preconditions {
		row := parquetCommitRow{
			Kind:          ingestRowPrecondition,
			ParentOrdinal: i,
			ComponentKind: condition.ResourceType,
			ID:            condition.ID,
			EntryKey:      condition.Field,
			Action:        condition.Op,
			Strategy:      condition.ValueFrom,
			Required:      condition.Value != nil,
		}
		if condition.Value != nil {
			value, err := parquetio.ValueFromAny(condition.Value)
			if err != nil {
				return err
			}
			row.Value = value
		}
		if err := visit(row); err != nil {
			return err
		}
	}
	for i, item := range record.Request.Items {
		if err := visit(parquetCommitRow{Kind: ingestRowItem, ParentOrdinal: i, ExternalID: item.ExternalID}); err != nil {
			return err
		}
		if item.CIType != nil {
			ciRows, err := codec.CITypeRows(i, *item.CIType)
			if err != nil {
				return err
			}
			for _, row := range ciRows {
				if err := visit(row); err != nil {
					return err
				}
			}
		}
		if item.Relation != nil {
			for _, row := range codec.RelationTypeRows(i, *item.Relation) {
				if err := visit(row); err != nil {
					return err
				}
			}
		}
		if item.Entity != nil {
			if err := codec.VisitEntityMutationRows(commitRowUpsertEntity, i, 0, *item.Entity, visit); err != nil {
				return err
			}
		}
		if item.Edge != nil {
			if err := codec.VisitEdgeMutationRows(commitRowUpsertEdge, i, *item.Edge, visit); err != nil {
				return err
			}
		}
		if item.DeleteEntity != nil {
			request := item.DeleteEntity
			if err := visit(parquetCommitRow{
				Kind:           ingestRowDeleteEntity,
				ParentOrdinal:  i,
				ID:             request.ID,
				KindName:       request.Kind,
				Source:         request.Source,
				ExternalID:     request.ExternalID,
				SourcePriority: request.SourceRank,
				Confidence:     request.Confidence,
				Reason:         request.Reason,
			}); err != nil {
				return err
			}
		}
		if item.DeleteEdge != nil {
			request := item.DeleteEdge
			if err := visit(parquetCommitRow{
				Kind:           ingestRowDeleteEdge,
				ParentOrdinal:  i,
				ID:             request.ID,
				TypeName:       request.Type,
				From:           request.From,
				To:             request.To,
				Source:         request.Source,
				SourcePriority: request.SourceRank,
				Confidence:     request.Confidence,
				Reason:         request.Reason,
			}); err != nil {
				return err
			}
		}
	}
	for i, failure := range record.Result.Failures {
		if err := visit(parquetCommitRow{
			Kind:          ingestRowFailure,
			ParentOrdinal: i,
			ChildOrdinal:  failure.Index,
			ExternalID:    failure.ExternalID,
			Reason:        failure.Error,
		}); err != nil {
			return err
		}
	}
	for i, conflict := range record.Result.Conflicts {
		if err := visit(parquetCommitRow{
			Kind:           ingestRowConflict,
			ComponentKind:  conflict.ResourceType,
			ParentOrdinal:  i,
			ChildOrdinal:   conflict.Index,
			ExternalID:     conflict.ExternalID,
			Action:         conflict.ExistingID,
			ID:             conflict.EntityID,
			TargetID:       conflict.EdgeID,
			SourceID:       conflict.CanonicalID,
			SplitFrom:      conflict.IncomingID,
			EntryKey:       conflict.Field,
			Strategy:       conflict.AliasField,
			Source:         conflict.ExistingSource,
			SourcePriority: conflict.ExistingPriority,
			From:           conflict.IncomingSource,
			FieldSource:    graph.FieldSource{Priority: conflict.IncomingPriority},
			Reason:         conflict.Message,
		}); err != nil {
			return err
		}
		if conflict.ExistingValue != nil {
			value, err := parquetio.ValueFromAny(conflict.ExistingValue)
			if err != nil {
				return err
			}
			if err := visit(parquetCommitRow{Kind: ingestRowConflictValue, ComponentKind: ingestConflictValueOld, ParentOrdinal: i, Value: value}); err != nil {
				return err
			}
		}
		if conflict.IncomingValue != nil {
			value, err := parquetio.ValueFromAny(conflict.IncomingValue)
			if err != nil {
				return err
			}
			if err := visit(parquetCommitRow{Kind: ingestRowConflictValue, ComponentKind: ingestConflictValueNew, ParentOrdinal: i, Value: value}); err != nil {
				return err
			}
		}
	}
	return nil
}

func isFastNormalizedFloat(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && !(v == 0 && math.Signbit(v))
}

func isFastNormalizedFieldMap(fields map[string]any, forbidLabels bool) bool {
	for k, v := range fields {
		if forbidLabels && k == graph.ReservedLabelsField {
			return false
		}
		switch val := v.(type) {
		case nil, string, bool:
		case float64:
			if !isFastNormalizedFloat(val) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func canFastNormalizeIngestRecord(record IngestBatchRecord) bool {
	if len(record.Request.Preconditions) != 0 || len(record.Result.Conflicts) != 0 {
		return false
	}
	for i := range record.Request.Items {
		item := &record.Request.Items[i]
		if item.CIType != nil || item.Relation != nil {
			return false
		}
		if e := item.Entity; e != nil {
			if len(e.FieldConflicts) != 0 || len(e.FieldWriteModes) != 0 || len(e.FieldSources) != 0 ||
				len(e.Sources) != 0 || len(e.Identity) != 0 || e.ExistenceSource != nil ||
				!e.CreatedAt.IsZero() || !e.UpdatedAt.IsZero() || !isFastNormalizedFloat(e.Confidence) {
				return false
			}
			if !isFastNormalizedFieldMap(e.Fields, true) {
				return false
			}
		}
		if ed := item.Edge; ed != nil {
			if len(ed.FieldSources) != 0 || len(ed.Sources) != 0 || ed.ExistenceSource != nil ||
				!ed.CreatedAt.IsZero() || !ed.UpdatedAt.IsZero() || !isFastNormalizedFloat(ed.Confidence) {
				return false
			}
			if !isFastNormalizedFieldMap(ed.Fields, false) {
				return false
			}
		}
		if item.DeleteEntity != nil && !isFastNormalizedFloat(item.DeleteEntity.Confidence) {
			return false
		}
		if item.DeleteEdge != nil && !isFastNormalizedFloat(item.DeleteEdge.Confidence) {
			return false
		}
	}
	return true
}

func normalizeIngestRecordForParquet(record IngestBatchRecord) (IngestBatchRecord, string, error) {
	if canFastNormalizeIngestRecord(record) {
		record.StartedAt = record.StartedAt.UTC().Round(0)
		record.FinishedAt = record.FinishedAt.UTC().Round(0)
		if record.Request.Items == nil {
			record.Request.Items = []IngestItem{}
		}
		record.Result.SkipReason = ""
		hash, err := codec.HashJSON(record)
		if err != nil {
			return IngestBatchRecord{}, "", err
		}
		return record, hash, nil
	}
	payload, err := ingestRecordPayloadJSON(record)
	if err != nil {
		return IngestBatchRecord{}, "", err
	}
	var normalized IngestBatchRecord
	if err := json.Unmarshal(payload, &normalized); err != nil {
		return IngestBatchRecord{}, "", err
	}
	hash, err := ingestRecordPayloadHash(normalized)
	if err != nil {
		return IngestBatchRecord{}, "", err
	}
	return normalized, hash, nil
}

func ingestRecordPayloadHash(record IngestBatchRecord) (string, error) {
	record.StartedAt = record.StartedAt.UTC()
	record.FinishedAt = record.FinishedAt.UTC()
	record.Request = codec.IngestRequestTimesUTC(record.Request)
	if record.Request.Items == nil {
		record.Request.Items = []IngestItem{}
	}
	record.Result.SkipReason = ""
	return codec.HashJSON(record)
}

func ingestRecordPayloadJSON(record IngestBatchRecord) ([]byte, error) {
	record.StartedAt = record.StartedAt.UTC()
	record.FinishedAt = record.FinishedAt.UTC()
	record.Request = codec.IngestRequestTimesUTC(record.Request)
	if record.Request.Items == nil {
		record.Request.Items = []IngestItem{}
	}
	// The reason describes this response attempt. A later idempotency replay has
	// a different reason from the original logical no-op, so it is not durable
	// ingest-record state.
	record.Result.SkipReason = ""
	return json.Marshal(record)
}

func ingestRecordContentHash(record IngestBatchRecord) (string, error) {
	_, hash, err := normalizeIngestRecordForParquet(record)
	return hash, err
}

func ensureSliceLen[T any](values []T, index int) []T {
	if len(values) > index {
		return values
	}
	if cap(values) > index {
		return values[:index+1]
	}
	grown := make([]T, index+1)
	copy(grown, values)
	return grown
}

func setSliceAt[T any](values []T, index int, value T) []T {
	values = ensureSliceLen(values, index)
	values[index] = value
	return values
}

func ensureIngestItemsLen(values []IngestItem, index int) []IngestItem {
	return ensureSliceLen(values, index)
}

func ensureIngestPreconditionsLen(values []IngestPrecondition, index int) []IngestPrecondition {
	return ensureSliceLen(values, index)
}

func setIngestFailureAt(values []IngestFailure, index int, value IngestFailure) []IngestFailure {
	return setSliceAt(values, index, value)
}

func ensureIngestConflictsLen(values []IngestConflict, index int) []IngestConflict {
	return ensureSliceLen(values, index)
}

func setIngestConflictAt(values []IngestConflict, index int, value IngestConflict) []IngestConflict {
	return setSliceAt(values, index, value)
}

func decodeParquetIngestRecordTable(table arrow.Table) (IngestBatchRecord, error) {
	var err error
	if table.NumRows() < 1 {
		return IngestBatchRecord{}, fmt.Errorf("parquet ingest record is empty")
	}
	compact := len(table.Schema().FieldIndices(sparseIngestTenantColumn)) != 0
	if compact {
		table, err = expandSparseIngestTable(table)
		if err != nil {
			return IngestBatchRecord{}, err
		}
		defer table.Release()
	}
	if table.NumCols() < int64(parquetCommitColumnEdgeSourceObservedAt+1) {
		return IngestBatchRecord{}, fmt.Errorf("parquet ingest record has %d columns, want at least %d", table.NumCols(), parquetCommitColumnEdgeSourceObservedAt+1)
	}

	var record IngestBatchRecord
	var expectedHash string
	build := codec.NewCommitBuilder(table.NumRows())
	deletes := ingestDeleteRows{}
	rows := 0
	reader := array.NewTableReader(table, 4096)
	defer reader.Release()
	for reader.Next() {
		batch := reader.RecordBatch()
		columns, err := codec.ParquetCommitColumns(batch)
		if err != nil {
			return IngestBatchRecord{}, err
		}
		for i := 0; i < int(batch.NumRows()); i++ {
			rowTenant := columns.CommitTenantIDAt(i)
			rowBatch := columns.CommitIDAt(i)
			rowVersion := columns.VersionAt(i)
			rowHash := columns.ContentHashAt(i)
			if columns.TenantIDAt(i) != rowTenant {
				return IngestBatchRecord{}, fmt.Errorf("ingest record tenant mismatch")
			}
			if rows == 0 {
				record.TenantID = rowTenant
				record.Request.BatchID = rowBatch
				record.Result.Version = rowVersion
				expectedHash = rowHash
			} else if record.TenantID != rowTenant || record.Request.BatchID != rowBatch || record.Result.Version != rowVersion || expectedHash != rowHash {
				return IngestBatchRecord{}, fmt.Errorf("ingest record identity mismatch")
			}
			row := codec.ParquetCommitRowFromColumns(columns, i)
			if err := columns.ValidateOrdinals(i, table.NumRows(), row.Kind != ingestRowFailure && row.Kind != ingestRowConflict); err != nil {
				return IngestBatchRecord{}, err
			}
			if err := applyIngestRecordRow(&record, build, &deletes, row); err != nil {
				return IngestBatchRecord{}, err
			}
			rows++
		}
	}
	applyIngestBuildRows(&record, build, deletes)
	if compact && (record.ReplicatedReceipt == nil || record.ReplicatedReceipt.Epoch != 0) {
		return IngestBatchRecord{}, fmt.Errorf("sparse parquet ingest record has no ordinary HA receipt binding")
	}
	hash, err := ingestRecordPayloadHash(record)
	if err != nil {
		return IngestBatchRecord{}, err
	}
	if expectedHash == "" || expectedHash != hash {
		// Fall back to full normalization hash if needed for historical compatibility.
		if expectedHash == "" {
			return IngestBatchRecord{}, fmt.Errorf("ingest record content hash mismatch")
		}
		normHash, normErr := ingestRecordContentHash(record)
		if normErr != nil {
			return IngestBatchRecord{}, normErr
		}
		if expectedHash != normHash {
			return IngestBatchRecord{}, fmt.Errorf("ingest record content hash mismatch")
		}
	}
	return record, nil
}
