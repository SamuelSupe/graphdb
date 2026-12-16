package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/storage/codec"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
)

const (
	taskCodecParquet       = "task-arrow-parquet-v1"
	indexTaskCodecParquet  = "index-task-arrow-parquet-v1"
	taskResultCodecParquet = "task-result-arrow-parquet-v1"
)

const (
	parquetTaskColumnTenantID = iota
	parquetTaskColumnID
	parquetTaskColumnType
	parquetTaskColumnStatus
	parquetTaskColumnPhase
	parquetTaskColumnProgressCompleted
	parquetTaskColumnProgressTotal
	parquetTaskColumnOwnerID
	parquetTaskColumnCatalogVersion
	parquetTaskColumnResultKey
	parquetTaskColumnError
	parquetTaskColumnStartedAt
	parquetTaskColumnUpdatedAt
	parquetTaskColumnFinishedAt
	parquetTaskColumnContentHash
	parquetTaskColumnRowKind
	parquetTaskColumnEntryKey
	parquetTaskColumnValueKind
	parquetTaskColumnStringValue
	parquetTaskColumnBoolValue
	parquetTaskColumnFloatValue
)

const (
	taskRowMetadata   = "metadata"
	taskRowParam      = "param"
	taskRowCheckpoint = "checkpoint"
	taskRowResult     = "result"
)

type parquetTaskRow struct {
	Kind  string
	Key   string
	Value parquetValue
}

type parquetTaskIdentity struct {
	TenantID          string
	ID                string
	Type              string
	Status            string
	Phase             string
	ProgressCompleted int
	ProgressTotal     int
	OwnerID           string
	CatalogVersion    int64
	ResultKey         string
	Error             string
	StartedAt         string
	UpdatedAt         string
	FinishedAt        string
	ContentHash       string
}

type parquetTaskColumnSet struct {
	tenantID          *array.String
	id                *array.String
	taskType          *array.String
	status            *array.String
	phase             *array.String
	progressCompleted *array.Int64
	progressTotal     *array.Int64
	ownerID           *array.String
	catalogVersion    *array.Int64
	resultKey         *array.String
	taskError         *array.String
	startedAt         *array.String
	updatedAt         *array.String
	finishedAt        *array.String
	contentHash       *array.String
	rowKind           *array.String
	entryKey          *array.String
	valueKind         *array.String
	stringValue       *array.String
	boolValue         *array.Boolean
	floatValue        *array.Float64
}

func marshalParquetTask(ctx context.Context, task Task) ([]byte, error) {
	normalized, hash, err := normalizeTaskForParquet(task)
	if err != nil {
		return nil, err
	}
	identity := parquetTaskIdentity{
		TenantID:          normalized.TenantID,
		ID:                normalized.ID,
		Type:              normalized.Type,
		Status:            normalized.Status,
		Phase:             normalized.Phase,
		ProgressCompleted: normalized.ProgressCompleted,
		ProgressTotal:     normalized.ProgressTotal,
		OwnerID:           normalized.OwnerID,
		ResultKey:         normalized.ResultKey,
		Error:             normalized.Error,
		StartedAt:         parquetio.FormatTime(normalized.StartedAt),
		UpdatedAt:         parquetio.FormatTime(normalized.UpdatedAt),
		FinishedAt:        parquetio.FormatTime(normalized.FinishedAt),
		ContentHash:       hash,
	}
	rows, err := taskRows(normalized.Params, normalized.Checkpoint, normalized.Result)
	if err != nil {
		return nil, err
	}
	return marshalParquetTaskRows(ctx, identity, rows)
}

func decodeParquetTask(ctx context.Context, data []byte) (Task, error) {
	identity, rows, err := decodeParquetTaskRows(ctx, data)
	if err != nil {
		return Task{}, err
	}
	task := Task{
		ID:                identity.ID,
		TenantID:          identity.TenantID,
		Type:              identity.Type,
		Status:            identity.Status,
		Phase:             identity.Phase,
		ProgressCompleted: identity.ProgressCompleted,
		ProgressTotal:     identity.ProgressTotal,
		OwnerID:           identity.OwnerID,
		ResultKey:         identity.ResultKey,
		Error:             identity.Error,
		StartedAt:         parquetio.ParseTime(identity.StartedAt),
		UpdatedAt:         parquetio.ParseTime(identity.UpdatedAt),
		FinishedAt:        parquetio.ParseTime(identity.FinishedAt),
	}
	for _, row := range rows {
		switch row.Kind {
		case taskRowMetadata:
		case taskRowParam:
			value, err := parquetio.AnyFromValue(row.Value)
			if err != nil {
				return Task{}, err
			}
			if task.Params == nil {
				task.Params = map[string]any{}
			}
			task.Params[row.Key] = value
		case taskRowCheckpoint:
			value, err := parquetio.AnyFromValue(row.Value)
			if err != nil {
				return Task{}, err
			}
			if task.Checkpoint == nil {
				task.Checkpoint = map[string]any{}
			}
			task.Checkpoint[row.Key] = value
		case taskRowResult:
			value, err := parquetio.AnyFromValue(row.Value)
			if err != nil {
				return Task{}, err
			}
			if task.Result == nil {
				task.Result = map[string]any{}
			}
			task.Result[row.Key] = value
		default:
			return Task{}, fmt.Errorf("unknown task row kind %q", row.Kind)
		}
	}
	hash, err := taskContentHash(task)
	if err != nil {
		return Task{}, err
	}
	if identity.ContentHash == "" || identity.ContentHash != hash {
		return Task{}, fmt.Errorf("task content hash mismatch")
	}
	return task, nil
}

func marshalParquetIndexTask(ctx context.Context, task IndexTask) ([]byte, error) {
	normalized, hash, err := normalizeIndexTaskForParquet(task)
	if err != nil {
		return nil, err
	}
	return marshalParquetTaskRows(ctx, parquetTaskIdentity{
		TenantID:          normalized.TenantID,
		ID:                normalized.ID,
		Type:              normalized.Type,
		Status:            normalized.Status,
		Phase:             normalized.Phase,
		ProgressCompleted: normalized.ProgressCompleted,
		ProgressTotal:     normalized.ProgressTotal,
		OwnerID:           normalized.OwnerID,
		CatalogVersion:    normalized.CatalogVersion,
		Error:             normalized.Error,
		StartedAt:         parquetio.FormatTime(normalized.StartedAt),
		UpdatedAt:         parquetio.FormatTime(normalized.UpdatedAt),
		FinishedAt:        parquetio.FormatTime(normalized.FinishedAt),
		ContentHash:       hash,
	}, []parquetTaskRow{{Kind: taskRowMetadata}})
}

func decodeParquetIndexTask(ctx context.Context, data []byte) (IndexTask, error) {
	identity, rows, err := decodeParquetTaskRows(ctx, data)
	if err != nil {
		return IndexTask{}, err
	}
	for _, row := range rows {
		if row.Kind != taskRowMetadata {
			return IndexTask{}, fmt.Errorf("unknown index task row kind %q", row.Kind)
		}
	}
	task := IndexTask{
		ID:                identity.ID,
		TenantID:          identity.TenantID,
		Type:              identity.Type,
		Status:            identity.Status,
		Phase:             identity.Phase,
		ProgressCompleted: identity.ProgressCompleted,
		ProgressTotal:     identity.ProgressTotal,
		OwnerID:           identity.OwnerID,
		CatalogVersion:    identity.CatalogVersion,
		Error:             identity.Error,
		StartedAt:         parquetio.ParseTime(identity.StartedAt),
		UpdatedAt:         parquetio.ParseTime(identity.UpdatedAt),
		FinishedAt:        parquetio.ParseTime(identity.FinishedAt),
	}
	hash, err := indexTaskContentHash(task)
	if err != nil {
		return IndexTask{}, err
	}
	if identity.ContentHash == "" || identity.ContentHash != hash {
		return IndexTask{}, fmt.Errorf("index task content hash mismatch")
	}
	return task, nil
}

func marshalParquetTaskResult(ctx context.Context, tenantID string, taskID string, result map[string]any) ([]byte, error) {
	normalized, hash, err := normalizeTaskResultForParquet(result)
	if err != nil {
		return nil, err
	}
	rows, err := taskValueRows(taskRowResult, normalized)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		rows = []parquetTaskRow{{Kind: taskRowMetadata}}
	}
	return marshalParquetTaskRows(ctx, parquetTaskIdentity{
		TenantID:    tenantID,
		ID:          taskID,
		Type:        "task_result",
		ContentHash: hash,
	}, rows)
}

func decodeParquetTaskResult(ctx context.Context, data []byte, tenantID string, taskID string) (map[string]any, error) {
	return decodeParquetTaskResultReader(ctx, bytes.NewReader(data), tenantID, taskID)
}

func decodeParquetTaskResultReader(ctx context.Context, source parquet.ReaderAtSeeker, tenantID string, taskID string) (map[string]any, error) {
	identity, rows, err := decodeParquetTaskRowsReader(ctx, source)
	if err != nil {
		return nil, err
	}
	if identity.TenantID != tenantID || identity.ID != taskID {
		return nil, fmt.Errorf("task result identity mismatch")
	}
	result := map[string]any{}
	for _, row := range rows {
		switch row.Kind {
		case taskRowMetadata:
		case taskRowResult:
			value, err := parquetio.AnyFromValue(row.Value)
			if err != nil {
				return nil, err
			}
			result[row.Key] = value
		default:
			return nil, fmt.Errorf("unknown task result row kind %q", row.Kind)
		}
	}
	hash, err := taskResultContentHash(result)
	if err != nil {
		return nil, err
	}
	if identity.ContentHash == "" || identity.ContentHash != hash {
		return nil, fmt.Errorf("task result content hash mismatch")
	}
	return result, nil
}

func marshalParquetTaskRows(ctx context.Context, identity parquetTaskIdentity, rows []parquetTaskRow) ([]byte, error) {
	if len(rows) == 0 {
		rows = []parquetTaskRow{{Kind: taskRowMetadata}}
	}
	return parquetio.WriteRecordTable(ctx, parquetTaskArrowSchema(), nil, false, func(builder *array.RecordBuilder) error {
		bTenantID := builder.Field(parquetTaskColumnTenantID).(*array.StringBuilder)
		bID := builder.Field(parquetTaskColumnID).(*array.StringBuilder)
		bType := builder.Field(parquetTaskColumnType).(*array.StringBuilder)
		bStatus := builder.Field(parquetTaskColumnStatus).(*array.StringBuilder)
		bPhase := builder.Field(parquetTaskColumnPhase).(*array.StringBuilder)
		bProgressCompleted := builder.Field(parquetTaskColumnProgressCompleted).(*array.Int64Builder)
		bProgressTotal := builder.Field(parquetTaskColumnProgressTotal).(*array.Int64Builder)
		bOwnerID := builder.Field(parquetTaskColumnOwnerID).(*array.StringBuilder)
		bCatalogVersion := builder.Field(parquetTaskColumnCatalogVersion).(*array.Int64Builder)
		bResultKey := builder.Field(parquetTaskColumnResultKey).(*array.StringBuilder)
		bError := builder.Field(parquetTaskColumnError).(*array.StringBuilder)
		bStartedAt := builder.Field(parquetTaskColumnStartedAt).(*array.StringBuilder)
		bUpdatedAt := builder.Field(parquetTaskColumnUpdatedAt).(*array.StringBuilder)
		bFinishedAt := builder.Field(parquetTaskColumnFinishedAt).(*array.StringBuilder)
		bContentHash := builder.Field(parquetTaskColumnContentHash).(*array.StringBuilder)
		bRowKind := builder.Field(parquetTaskColumnRowKind).(*array.StringBuilder)
		bEntryKey := builder.Field(parquetTaskColumnEntryKey).(*array.StringBuilder)
		bValueKind := builder.Field(parquetTaskColumnValueKind).(*array.StringBuilder)
		bStringValue := builder.Field(parquetTaskColumnStringValue).(*array.StringBuilder)
		bBoolValue := builder.Field(parquetTaskColumnBoolValue).(*array.BooleanBuilder)
		bFloatValue := builder.Field(parquetTaskColumnFloatValue).(*array.Float64Builder)

		for _, row := range rows {
			bTenantID.Append(identity.TenantID)
			bID.Append(identity.ID)
			bType.Append(identity.Type)
			bStatus.Append(identity.Status)
			bPhase.Append(identity.Phase)
			bProgressCompleted.Append(int64(identity.ProgressCompleted))
			bProgressTotal.Append(int64(identity.ProgressTotal))
			bOwnerID.Append(identity.OwnerID)
			bCatalogVersion.Append(identity.CatalogVersion)
			bResultKey.Append(identity.ResultKey)
			bError.Append(identity.Error)
			bStartedAt.Append(identity.StartedAt)
			bUpdatedAt.Append(identity.UpdatedAt)
			bFinishedAt.Append(identity.FinishedAt)
			bContentHash.Append(identity.ContentHash)
			bRowKind.Append(row.Kind)
			bEntryKey.Append(row.Key)
			bValueKind.Append(row.Value.Kind)
			bStringValue.Append(row.Value.StringValue)
			bBoolValue.Append(row.Value.BoolValue)
			bFloatValue.Append(row.Value.FloatValue)
		}
		return nil
	})
}

func decodeParquetTaskRows(ctx context.Context, data []byte) (parquetTaskIdentity, []parquetTaskRow, error) {
	return decodeParquetTaskRowsReader(parquetio.WithControlDecode(ctx), bytes.NewReader(data))
}

func decodeParquetTaskRowsReader(ctx context.Context, source parquet.ReaderAtSeeker) (parquetTaskIdentity, []parquetTaskRow, error) {
	// Streamed reader decodes (such as full-tenant backup restores) use normal
	// admission so large restores cannot starve the reserved control-decode slot.
	table, release, err := parquetio.ReadTableReader(ctx, source)
	if err != nil {
		return parquetTaskIdentity{}, nil, err
	}
	defer release()
	defer table.Release()
	if table.NumRows() < 1 {
		return parquetTaskIdentity{}, nil, fmt.Errorf("parquet task is empty")
	}
	if table.NumCols() < int64(parquetTaskColumnFloatValue+1) {
		return parquetTaskIdentity{}, nil, fmt.Errorf("parquet task has %d columns, want at least %d", table.NumCols(), parquetTaskColumnFloatValue+1)
	}
	var identity parquetTaskIdentity
	rows := []parquetTaskRow{}
	seen := false
	reader := array.NewTableReader(table, 4096)
	defer reader.Release()
	for reader.Next() {
		batch := reader.RecordBatch()
		columns, err := parquetTaskColumns(batch)
		if err != nil {
			return parquetTaskIdentity{}, nil, err
		}
		for i := 0; i < int(batch.NumRows()); i++ {
			if !seen {
				identity = parquetTaskIdentityFromColumns(columns, i)
				seen = true
			} else if !parquetTaskIdentityMatches(identity, columns, i) {
				return parquetTaskIdentity{}, nil, fmt.Errorf("task identity mismatch")
			}
			rows = append(rows, parquetTaskRowFromColumns(columns, i))
		}
	}
	return identity, rows, nil
}

func parquetTaskIdentityMatches(identity parquetTaskIdentity, columns parquetTaskColumnSet, row int) bool {
	return identity.TenantID == columns.tenantID.Value(row) &&
		identity.ID == columns.id.Value(row) &&
		identity.Type == columns.taskType.Value(row) &&
		identity.Status == columns.status.Value(row) &&
		identity.Phase == columns.phase.Value(row) &&
		identity.ProgressCompleted == int(columns.progressCompleted.Value(row)) &&
		identity.ProgressTotal == int(columns.progressTotal.Value(row)) &&
		identity.OwnerID == columns.ownerID.Value(row) &&
		identity.CatalogVersion == columns.catalogVersion.Value(row) &&
		identity.ResultKey == columns.resultKey.Value(row) &&
		identity.Error == columns.taskError.Value(row) &&
		identity.StartedAt == columns.startedAt.Value(row) &&
		identity.UpdatedAt == columns.updatedAt.Value(row) &&
		identity.FinishedAt == columns.finishedAt.Value(row) &&
		identity.ContentHash == columns.contentHash.Value(row)
}

func parquetTaskColumns(record arrow.RecordBatch) (parquetTaskColumnSet, error) {
	var columns parquetTaskColumnSet
	var err error
	stringColumns := []struct {
		target **array.String
		index  int
		name   string
	}{
		{&columns.tenantID, parquetTaskColumnTenantID, "tenant_id"},
		{&columns.id, parquetTaskColumnID, "id"},
		{&columns.taskType, parquetTaskColumnType, "type"},
		{&columns.status, parquetTaskColumnStatus, "status"},
		{&columns.phase, parquetTaskColumnPhase, "phase"},
		{&columns.ownerID, parquetTaskColumnOwnerID, "owner_id"},
		{&columns.resultKey, parquetTaskColumnResultKey, "result_key"},
		{&columns.taskError, parquetTaskColumnError, "error"},
		{&columns.startedAt, parquetTaskColumnStartedAt, "started_at"},
		{&columns.updatedAt, parquetTaskColumnUpdatedAt, "updated_at"},
		{&columns.finishedAt, parquetTaskColumnFinishedAt, "finished_at"},
		{&columns.contentHash, parquetTaskColumnContentHash, "content_hash"},
		{&columns.rowKind, parquetTaskColumnRowKind, "row_kind"},
		{&columns.entryKey, parquetTaskColumnEntryKey, "entry_key"},
		{&columns.valueKind, parquetTaskColumnValueKind, "value_kind"},
		{&columns.stringValue, parquetTaskColumnStringValue, "string_value"},
	}
	for _, item := range stringColumns {
		if *item.target, err = parquetio.StringColumn(record, item.index, item.name); err != nil {
			return columns, err
		}
	}
	if columns.progressCompleted, err = parquetio.Int64Column(record, parquetTaskColumnProgressCompleted, "progress_completed"); err != nil {
		return columns, err
	}
	if columns.progressTotal, err = parquetio.Int64Column(record, parquetTaskColumnProgressTotal, "progress_total"); err != nil {
		return columns, err
	}
	if columns.catalogVersion, err = parquetio.Int64Column(record, parquetTaskColumnCatalogVersion, "catalog_version"); err != nil {
		return columns, err
	}
	if columns.boolValue, err = parquetio.BoolColumn(record, parquetTaskColumnBoolValue, "bool_value"); err != nil {
		return columns, err
	}
	if columns.floatValue, err = parquetio.Float64Column(record, parquetTaskColumnFloatValue, "float_value"); err != nil {
		return columns, err
	}
	return columns, nil
}

func parquetTaskIdentityFromColumns(columns parquetTaskColumnSet, row int) parquetTaskIdentity {
	return parquetTaskIdentity{
		TenantID:          strings.Clone(columns.tenantID.Value(row)),
		ID:                strings.Clone(columns.id.Value(row)),
		Type:              strings.Clone(columns.taskType.Value(row)),
		Status:            strings.Clone(columns.status.Value(row)),
		Phase:             strings.Clone(columns.phase.Value(row)),
		ProgressCompleted: int(columns.progressCompleted.Value(row)),
		ProgressTotal:     int(columns.progressTotal.Value(row)),
		OwnerID:           strings.Clone(columns.ownerID.Value(row)),
		CatalogVersion:    columns.catalogVersion.Value(row),
		ResultKey:         strings.Clone(columns.resultKey.Value(row)),
		Error:             strings.Clone(columns.taskError.Value(row)),
		StartedAt:         strings.Clone(columns.startedAt.Value(row)),
		UpdatedAt:         strings.Clone(columns.updatedAt.Value(row)),
		FinishedAt:        strings.Clone(columns.finishedAt.Value(row)),
		ContentHash:       strings.Clone(columns.contentHash.Value(row)),
	}
}

func parquetTaskRowFromColumns(columns parquetTaskColumnSet, row int) parquetTaskRow {
	return parquetTaskRow{
		Kind: strings.Clone(columns.rowKind.Value(row)),
		Key:  strings.Clone(columns.entryKey.Value(row)),
		Value: parquetValue{
			Kind:        strings.Clone(columns.valueKind.Value(row)),
			StringValue: strings.Clone(columns.stringValue.Value(row)),
			BoolValue:   columns.boolValue.Value(row),
			FloatValue:  columns.floatValue.Value(row),
		},
	}
}

var cachedParquetTaskSchema = arrow.NewSchema([]arrow.Field{
	{Name: "tenant_id", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "id", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "type", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "status", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "phase", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "progress_completed", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	{Name: "progress_total", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	{Name: "owner_id", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "catalog_version", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	{Name: "result_key", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "error", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "started_at", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "updated_at", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "finished_at", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "content_hash", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "row_kind", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "entry_key", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "value_kind", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "string_value", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "bool_value", Type: arrow.FixedWidthTypes.Boolean, Nullable: false},
	{Name: "float_value", Type: arrow.PrimitiveTypes.Float64, Nullable: false},
}, nil)

func parquetTaskArrowSchema() *arrow.Schema {
	return cachedParquetTaskSchema
}

// taskSnapshot detaches the mutable maps and nested slices using the same
// value representation as the persisted task. Encoding rejects cycles.
func taskSnapshot(task Task) (Task, error) {
	payload, err := taskPayloadJSON(task)
	if err != nil {
		return Task{}, err
	}
	var normalized Task
	if err := json.Unmarshal(payload, &normalized); err != nil {
		return Task{}, err
	}
	return normalized, nil
}

func normalizeTaskForParquet(task Task) (Task, string, error) {
	normalized, err := taskSnapshot(task)
	if err != nil {
		return Task{}, "", err
	}
	canonical, err := taskPayloadJSON(normalized)
	if err != nil {
		return Task{}, "", err
	}
	return normalized, codec.ContentHash(canonical), nil
}

func normalizeIndexTaskForParquet(task IndexTask) (IndexTask, string, error) {
	payload, err := indexTaskPayloadJSON(task)
	if err != nil {
		return IndexTask{}, "", err
	}
	var normalized IndexTask
	if err := json.Unmarshal(payload, &normalized); err != nil {
		return IndexTask{}, "", err
	}
	canonical, err := indexTaskPayloadJSON(normalized)
	if err != nil {
		return IndexTask{}, "", err
	}
	return normalized, codec.ContentHash(canonical), nil
}

func normalizeTaskResultForParquet(result map[string]any) (map[string]any, string, error) {
	payload, err := taskResultPayloadJSON(result)
	if err != nil {
		return nil, "", err
	}
	normalized := map[string]any{}
	if err := json.Unmarshal(payload, &normalized); err != nil {
		return nil, "", err
	}
	canonical, err := taskResultPayloadJSON(normalized)
	if err != nil {
		return nil, "", err
	}
	return normalized, codec.ContentHash(canonical), nil
}

func taskRows(params map[string]any, checkpoint map[string]any, result map[string]any) ([]parquetTaskRow, error) {
	rows, err := taskValueRows(taskRowParam, params)
	if err != nil {
		return nil, err
	}
	checkpointRows, err := taskValueRows(taskRowCheckpoint, checkpoint)
	if err != nil {
		return nil, err
	}
	rows = append(rows, checkpointRows...)
	resultRows, err := taskValueRows(taskRowResult, result)
	if err != nil {
		return nil, err
	}
	rows = append(rows, resultRows...)
	if len(rows) == 0 {
		rows = append(rows, parquetTaskRow{Kind: taskRowMetadata})
	}
	return rows, nil
}

func taskValueRows(kind string, values map[string]any) ([]parquetTaskRow, error) {
	keys := codec.SortedAnyMapKeys(values)
	rows := make([]parquetTaskRow, 0, len(keys))
	for _, key := range keys {
		value, err := parquetio.ValueFromAny(values[key])
		if err != nil {
			return nil, err
		}
		rows = append(rows, parquetTaskRow{Kind: kind, Key: key, Value: value})
	}
	return rows, nil
}

func taskContentHash(task Task) (string, error) {
	// Decoded Parquet task values are already JSON-normalized.
	payload, err := taskPayloadJSON(task)
	if err != nil {
		return "", err
	}
	return codec.ContentHash(payload), nil
}

func indexTaskContentHash(task IndexTask) (string, error) {
	payload, err := indexTaskPayloadJSON(task)
	if err != nil {
		return "", err
	}
	return codec.ContentHash(payload), nil
}

func taskResultContentHash(result map[string]any) (string, error) {
	// Decoded Parquet values already contain only JSON-normalized types. Keep
	// the persisted hash while avoiding a second copy of a potentially large
	// snapshot as nested maps and slices.
	payload, err := taskResultPayloadJSON(result)
	if err != nil {
		return "", err
	}
	return codec.ContentHash(payload), nil
}

func taskPayloadJSON(task Task) ([]byte, error) {
	task.StartedAt = task.StartedAt.UTC()
	task.UpdatedAt = task.UpdatedAt.UTC()
	task.FinishedAt = task.FinishedAt.UTC()
	return json.Marshal(task)
}

func indexTaskPayloadJSON(task IndexTask) ([]byte, error) {
	task.StartedAt = task.StartedAt.UTC()
	task.UpdatedAt = task.UpdatedAt.UTC()
	task.FinishedAt = task.FinishedAt.UTC()
	return json.Marshal(task)
}

func taskResultPayloadJSON(result map[string]any) ([]byte, error) {
	return json.Marshal(result)
}
