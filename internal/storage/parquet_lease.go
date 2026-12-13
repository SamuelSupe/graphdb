package storage

import (
	"bytes"
	"context"
	"fmt"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

const writerLeaseCodecParquet = "writer-lease-arrow-parquet-v1"

const (
	parquetWriterLeaseColumnTenantID = iota
	parquetWriterLeaseColumnOwnerID
	parquetWriterLeaseColumnExpiresAt
	parquetWriterLeaseColumnUpdatedAt
	parquetWriterLeaseColumnContentHash
	parquetWriterLeaseColumnFenceToken
	parquetWriterLeaseColumnFenceEpoch
	parquetWriterLeaseColumnOwnerEndpoint
)

func marshalParquetWriterLease(ctx context.Context, lease WriterLease) ([]byte, error) {
	schema := parquetWriterLeaseArrowSchema()
	if lease.OwnerEndpoint != "" {
		schema = parquetWriterLeaseEndpointArrowSchema()
	}
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()

	builder.Field(parquetWriterLeaseColumnTenantID).(*array.StringBuilder).Append(lease.TenantID)
	builder.Field(parquetWriterLeaseColumnOwnerID).(*array.StringBuilder).Append(lease.OwnerID)
	builder.Field(parquetWriterLeaseColumnExpiresAt).(*array.StringBuilder).Append(parquetio.FormatTime(lease.ExpiresAt))
	builder.Field(parquetWriterLeaseColumnUpdatedAt).(*array.StringBuilder).Append(parquetio.FormatTime(lease.UpdatedAt))
	builder.Field(parquetWriterLeaseColumnContentHash).(*array.StringBuilder).Append(writerLeaseContentHash(lease))
	builder.Field(parquetWriterLeaseColumnFenceToken).(*array.StringBuilder).Append(lease.FenceToken)
	builder.Field(parquetWriterLeaseColumnFenceEpoch).(*array.Int64Builder).Append(lease.FenceEpoch)
	if lease.OwnerEndpoint != "" {
		builder.Field(parquetWriterLeaseColumnOwnerEndpoint).(*array.StringBuilder).Append(lease.OwnerEndpoint)
	}

	batch := builder.NewRecordBatch()
	defer batch.Release()
	table := array.NewTableFromRecords(schema, []arrow.RecordBatch{batch})
	defer table.Release()

	var buf bytes.Buffer
	writerProps := parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Snappy))
	arrowProps := pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema(), pqarrow.WithAllocator(memory.DefaultAllocator))
	if err := pqarrow.WriteTable(table, &buf, parquetio.MetadataRowGroupRows(table.NumRows()), writerProps, arrowProps); err != nil {
		return nil, err
	}
	return buf.Bytes(), objectContextErr(ctx)
}

func decodeParquetWriterLease(ctx context.Context, data []byte) (WriterLease, error) {
	table, release, err := parquetio.ReadControlTable(ctx, data)
	if err != nil {
		return WriterLease{}, err
	}
	defer release()
	defer table.Release()
	if table.NumRows() != 1 {
		return WriterLease{}, fmt.Errorf("parquet writer lease has %d rows, want 1", table.NumRows())
	}
	if table.NumCols() < int64(parquetWriterLeaseColumnContentHash+1) {
		return WriterLease{}, fmt.Errorf("parquet writer lease has %d columns, want at least %d", table.NumCols(), parquetWriterLeaseColumnContentHash+1)
	}

	reader := array.NewTableReader(table, 1)
	defer reader.Release()
	if !reader.Next() {
		return WriterLease{}, fmt.Errorf("parquet writer lease is empty")
	}
	batch := reader.RecordBatch()
	tenantColumn, err := parquetio.StringColumn(batch, parquetWriterLeaseColumnTenantID, "tenant_id")
	if err != nil {
		return WriterLease{}, err
	}
	ownerColumn, err := parquetio.StringColumn(batch, parquetWriterLeaseColumnOwnerID, "owner_id")
	if err != nil {
		return WriterLease{}, err
	}
	expiresColumn, err := parquetio.StringColumn(batch, parquetWriterLeaseColumnExpiresAt, "expires_at")
	if err != nil {
		return WriterLease{}, err
	}
	updatedColumn, err := parquetio.StringColumn(batch, parquetWriterLeaseColumnUpdatedAt, "updated_at")
	if err != nil {
		return WriterLease{}, err
	}
	hashColumn, err := parquetio.StringColumn(batch, parquetWriterLeaseColumnContentHash, "content_hash")
	if err != nil {
		return WriterLease{}, err
	}
	lease := WriterLease{
		TenantID:  strings.Clone(tenantColumn.Value(0)),
		OwnerID:   strings.Clone(ownerColumn.Value(0)),
		ExpiresAt: parquetio.ParseTime(expiresColumn.Value(0)),
		UpdatedAt: parquetio.ParseTime(updatedColumn.Value(0)),
	}
	if table.NumCols() > int64(parquetWriterLeaseColumnFenceToken) {
		fenceColumn, err := parquetio.StringColumn(batch, parquetWriterLeaseColumnFenceToken, "fence_token")
		if err != nil {
			return WriterLease{}, err
		}
		lease.FenceToken = strings.Clone(fenceColumn.Value(0))
	}
	if table.NumCols() > int64(parquetWriterLeaseColumnFenceEpoch) {
		fenceEpochColumn, err := parquetio.Int64Column(batch, parquetWriterLeaseColumnFenceEpoch, "fence_epoch")
		if err != nil {
			return WriterLease{}, err
		}
		lease.FenceEpoch = fenceEpochColumn.Value(0)
	}
	if table.NumCols() > int64(parquetWriterLeaseColumnOwnerEndpoint) {
		epColumn, err := parquetio.StringColumn(batch, parquetWriterLeaseColumnOwnerEndpoint, "owner_endpoint")
		if err != nil {
			return WriterLease{}, err
		}
		lease.OwnerEndpoint = strings.Clone(epColumn.Value(0))
	}
	if lease.TenantID != tenantColumn.Value(0) || lease.OwnerID != ownerColumn.Value(0) {
		return WriterLease{}, fmt.Errorf("writer lease identity mismatch")
	}
	hash := writerLeaseContentHash(lease)
	if hashColumn.Value(0) == "" || hashColumn.Value(0) != hash {
		return WriterLease{}, fmt.Errorf("writer lease content hash mismatch")
	}
	return lease, nil
}

func parquetWriterLeaseArrowSchema() *arrow.Schema {
	return arrow.NewSchema([]arrow.Field{
		{Name: "tenant_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "owner_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "expires_at", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "updated_at", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "content_hash", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "fence_token", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "fence_epoch", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	}, nil)
}

func parquetWriterLeaseEndpointArrowSchema() *arrow.Schema {
	fields := append(parquetWriterLeaseArrowSchema().Fields(),
		arrow.Field{Name: "owner_endpoint", Type: arrow.BinaryTypes.String, Nullable: false},
	)
	return arrow.NewSchema(fields, nil)
}

func writerLeaseContentHash(lease WriterLease) string {
	parts := []string{
		lease.TenantID,
		lease.OwnerID,
		parquetio.FormatTime(lease.ExpiresAt),
		parquetio.FormatTime(lease.UpdatedAt),
	}
	if lease.FenceToken != "" {
		parts = append(parts, lease.FenceToken)
	}
	if lease.FenceEpoch > 0 {
		parts = append(parts, formatInt64ForHash(lease.FenceEpoch))
	}
	if lease.OwnerEndpoint != "" {
		parts = append(parts, lease.OwnerEndpoint)
	}
	return parquetScalarContentHash(parts...)
}
