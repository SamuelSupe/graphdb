package storage

import (
	"context"
	"fmt"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

const collectorStatusCodecParquet = "collector-status-arrow-parquet-v1"

const (
	parquetCollectorStatusColumnTenantID = iota
	parquetCollectorStatusColumnSource
	parquetCollectorStatusColumnCollectorID
	parquetCollectorStatusColumnLastBatchID
	parquetCollectorStatusColumnLastVersion
	parquetCollectorStatusColumnContentHash
	parquetCollectorStatusColumnLastCursor
	parquetCollectorStatusColumnLastStartedAt
	parquetCollectorStatusColumnLastFinishedAt
	parquetCollectorStatusColumnLastError
	parquetCollectorStatusColumnAppliedTotal
	parquetCollectorStatusColumnFailedTotal
)

var collectorFileSchema = primitiveFileSchema(parquetCollectorStatusArrowSchema(), parquetio.NoStatsDataWriterProperties(), parquetio.PrimitiveArrowWriterProperties())

func marshalParquetCollectorStatus(ctx context.Context, status CollectorStatus) ([]byte, error) {
	return parquetio.WriteRecordTable(ctx, parquetCollectorStatusArrowSchema(), nil, true, func(builder *array.RecordBuilder) error {
		appendCollectorStatus(builder, status)
		return nil
	})
}

func (s *TenantStore) encodeCollectorStatus(ctx context.Context, status CollectorStatus) ([]byte, error) {
	if !s.s3IngestOptimizations {
		return marshalParquetCollectorStatus(ctx, status)
	}
	if err := objectContextErr(ctx); err != nil {
		return nil, err
	}
	schema := parquetCollectorStatusArrowSchema()
	b := array.NewRecordBuilder(parquetio.PooledAllocator(), schema)
	defer b.Release()
	appendCollectorStatus(b, status)
	batch := b.NewRecordBatch()
	defer batch.Release()
	return writeParquetRecordGroups(ctx, batch, parquetio.NoStatsDataWriterProperties(), collectorFileSchema, nil, 1)
}

func appendCollectorStatus(builder *array.RecordBuilder, status CollectorStatus) {
	builder.Field(parquetCollectorStatusColumnTenantID).(*array.StringBuilder).Append(status.TenantID)
	builder.Field(parquetCollectorStatusColumnSource).(*array.StringBuilder).Append(status.Source)
	builder.Field(parquetCollectorStatusColumnCollectorID).(*array.StringBuilder).Append(status.CollectorID)
	builder.Field(parquetCollectorStatusColumnLastBatchID).(*array.StringBuilder).Append(status.LastBatchID)
	builder.Field(parquetCollectorStatusColumnLastVersion).(*array.Int64Builder).Append(status.LastVersion)
	builder.Field(parquetCollectorStatusColumnContentHash).(*array.StringBuilder).Append(collectorStatusContentHash(status))
	builder.Field(parquetCollectorStatusColumnLastCursor).(*array.StringBuilder).Append(status.LastCursor)
	builder.Field(parquetCollectorStatusColumnLastStartedAt).(*array.StringBuilder).Append(parquetio.FormatTime(status.LastStartedAt))
	builder.Field(parquetCollectorStatusColumnLastFinishedAt).(*array.StringBuilder).Append(parquetio.FormatTime(status.LastFinishedAt))
	builder.Field(parquetCollectorStatusColumnLastError).(*array.StringBuilder).Append(status.LastError)
	builder.Field(parquetCollectorStatusColumnAppliedTotal).(*array.Int64Builder).Append(int64(status.AppliedTotal))
	builder.Field(parquetCollectorStatusColumnFailedTotal).(*array.Int64Builder).Append(int64(status.FailedTotal))
}

func decodeParquetCollectorStatus(ctx context.Context, data []byte) (CollectorStatus, error) {
	table, release, err := parquetio.ReadControlTable(ctx, data)
	if err != nil {
		return CollectorStatus{}, err
	}
	defer release()
	defer table.Release()
	if table.NumRows() != 1 {
		return CollectorStatus{}, fmt.Errorf("parquet collector status has %d rows, want 1", table.NumRows())
	}
	if table.NumCols() < int64(parquetCollectorStatusColumnFailedTotal+1) {
		return CollectorStatus{}, fmt.Errorf("parquet collector status has %d columns, want at least %d", table.NumCols(), parquetCollectorStatusColumnFailedTotal+1)
	}

	reader := array.NewTableReader(table, 1)
	defer reader.Release()
	if !reader.Next() {
		return CollectorStatus{}, fmt.Errorf("parquet collector status is empty")
	}
	batch := reader.RecordBatch()
	tenantColumn, err := parquetio.StringColumn(batch, parquetCollectorStatusColumnTenantID, "tenant_id")
	if err != nil {
		return CollectorStatus{}, err
	}
	sourceColumn, err := parquetio.StringColumn(batch, parquetCollectorStatusColumnSource, "source")
	if err != nil {
		return CollectorStatus{}, err
	}
	collectorColumn, err := parquetio.StringColumn(batch, parquetCollectorStatusColumnCollectorID, "collector_id")
	if err != nil {
		return CollectorStatus{}, err
	}
	lastBatchColumn, err := parquetio.StringColumn(batch, parquetCollectorStatusColumnLastBatchID, "last_batch_id")
	if err != nil {
		return CollectorStatus{}, err
	}
	lastVersionColumn, err := parquetio.Int64Column(batch, parquetCollectorStatusColumnLastVersion, "last_version")
	if err != nil {
		return CollectorStatus{}, err
	}
	hashColumn, err := parquetio.StringColumn(batch, parquetCollectorStatusColumnContentHash, "content_hash")
	if err != nil {
		return CollectorStatus{}, err
	}
	cursorColumn, err := parquetio.StringColumn(batch, parquetCollectorStatusColumnLastCursor, "last_cursor")
	if err != nil {
		return CollectorStatus{}, err
	}
	startedColumn, err := parquetio.StringColumn(batch, parquetCollectorStatusColumnLastStartedAt, "last_started_at")
	if err != nil {
		return CollectorStatus{}, err
	}
	finishedColumn, err := parquetio.StringColumn(batch, parquetCollectorStatusColumnLastFinishedAt, "last_finished_at")
	if err != nil {
		return CollectorStatus{}, err
	}
	errorColumn, err := parquetio.StringColumn(batch, parquetCollectorStatusColumnLastError, "last_error")
	if err != nil {
		return CollectorStatus{}, err
	}
	appliedColumn, err := parquetio.Int64Column(batch, parquetCollectorStatusColumnAppliedTotal, "applied_total")
	if err != nil {
		return CollectorStatus{}, err
	}
	failedColumn, err := parquetio.Int64Column(batch, parquetCollectorStatusColumnFailedTotal, "failed_total")
	if err != nil {
		return CollectorStatus{}, err
	}
	status := CollectorStatus{
		TenantID:       strings.Clone(tenantColumn.Value(0)),
		Source:         strings.Clone(sourceColumn.Value(0)),
		CollectorID:    strings.Clone(collectorColumn.Value(0)),
		LastBatchID:    strings.Clone(lastBatchColumn.Value(0)),
		LastVersion:    lastVersionColumn.Value(0),
		LastCursor:     strings.Clone(cursorColumn.Value(0)),
		LastStartedAt:  parquetio.ParseTime(startedColumn.Value(0)),
		LastFinishedAt: parquetio.ParseTime(finishedColumn.Value(0)),
		LastError:      strings.Clone(errorColumn.Value(0)),
		AppliedTotal:   int(appliedColumn.Value(0)),
		FailedTotal:    int(failedColumn.Value(0)),
	}
	if status.TenantID != tenantColumn.Value(0) ||
		status.Source != sourceColumn.Value(0) ||
		status.CollectorID != collectorColumn.Value(0) ||
		status.LastBatchID != lastBatchColumn.Value(0) ||
		status.LastVersion != lastVersionColumn.Value(0) {
		return CollectorStatus{}, fmt.Errorf("collector status identity mismatch")
	}
	hash := collectorStatusContentHash(status)
	if hashColumn.Value(0) == "" || hashColumn.Value(0) != hash {
		return CollectorStatus{}, fmt.Errorf("collector status content hash mismatch")
	}
	return status, nil
}

var cachedParquetCollectorStatusSchema = arrow.NewSchema([]arrow.Field{
	{Name: "tenant_id", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "source", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "collector_id", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "last_batch_id", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "last_version", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	{Name: "content_hash", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "last_cursor", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "last_started_at", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "last_finished_at", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "last_error", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "applied_total", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	{Name: "failed_total", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
}, nil)

func parquetCollectorStatusArrowSchema() *arrow.Schema {
	return cachedParquetCollectorStatusSchema
}

func collectorStatusContentHash(status CollectorStatus) string {
	return parquetScalarContentHash(
		status.TenantID,
		status.Source,
		status.CollectorID,
		status.LastBatchID,
		formatInt64ForHash(status.LastVersion),
		status.LastCursor,
		parquetio.FormatTime(status.LastStartedAt),
		parquetio.FormatTime(status.LastFinishedAt),
		status.LastError,
		formatInt64ForHash(int64(status.AppliedTotal)),
		formatInt64ForHash(int64(status.FailedTotal)),
	)
}
