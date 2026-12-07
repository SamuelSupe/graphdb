package storage

import (
	"bytes"
	"context"
	"time"

	"github.com/apache/arrow-go/v18/parquet"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage/codec"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage/parquetio"
)

// decodeParquetIngestRecordForGC skips full decoding only for retained receipts.
// Candidates reuse the parsed footer and the same decode admission slot, so a
// backlog of old receipts does not pay for parsing the complete footer twice.
func decodeParquetIngestRecordForGC(ctx context.Context, data []byte, cutoff time.Time) (record IngestBatchRecord, retained bool, err error) {
	if err := ctx.Err(); err != nil {
		return record, false, err
	}
	release, err := parquetio.AcquireDecode(ctx)
	if err != nil {
		return record, false, err
	}
	defer release()
	reader, err := pqfile.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		return record, false, err
	}
	defer reader.Close()
	keep, hintErr := keepParquetIngestReceipt(ctx, reader, cutoff)
	if err := ctx.Err(); err != nil {
		return record, false, err
	}
	if hintErr == nil && keep {
		return record, true, nil
	}
	// Unavailable hints (including older layouts) must reach the unchanged
	// complete decoder. No hint can authorize deleting an unvalidated record.
	table, err := parquetio.ReadPreparedTable(ctx, reader)
	if err != nil {
		return record, false, err
	}
	defer table.Release()
	record, err = decodeParquetIngestRecordTable(table)
	return record, false, err
}

// A retention hint checks footer timestamps or a few fields in the first row
// without building Arrow tables, request payloads or content hashes. A true
// result can only retain an object. False/unknown still requires complete
// integrity, identity and WAL checks. The persisted format remains unchanged.
func keepParquetIngestReceipt(ctx context.Context, reader *pqfile.Reader, cutoff time.Time) (bool, error) {
	if reader.NumRowGroups() == 0 || reader.NumRows() < 1 {
		return false, nil
	}
	if keep, known := ingestReceiptFooterRetention(reader, cutoff); known {
		return keep, ctx.Err()
	}
	// The metadata row is first in existing receipt writers. Do not assume an
	// unfamiliar schema or row ordering uses these same positions/semantics.
	schema := reader.MetaData().Schema
	for _, column := range []struct {
		index int
		name  string
	}{
		{codec.ParquetCommitColumnRowKind, "row_kind"},
		{codec.ParquetCommitColumnUpdatedAtValue, "updated_at_value"},
		{codec.ParquetCommitColumnFieldSourcePriority, "field_source_priority"},
		{codec.ParquetCommitColumnComponentKind, "component_kind"},
	} {
		if schema.NumColumns() <= column.index || schema.Column(column.index).Name() != column.name ||
			schema.Column(column.index).MaxRepetitionLevel() != 0 {
			return false, nil
		}
	}
	group := reader.RowGroup(0)
	kind, err := readFirstParquetString(group, codec.ParquetCommitColumnRowKind)
	if err != nil || kind != ingestRowMetadata {
		return false, err
	}
	finished, err := readFirstParquetString(group, codec.ParquetCommitColumnUpdatedAtValue)
	if err != nil {
		return false, err
	}
	if finished == "" {
		return true, ctx.Err() // Unfinished receipts cannot be collected.
	}
	finishedAt, err := time.Parse(time.RFC3339Nano, finished)
	if err != nil {
		return false, err
	}
	if finishedAt.IsZero() || !finishedAt.Before(cutoff) {
		return true, ctx.Err()
	}
	failed, err := readFirstParquetInt64(group, codec.ParquetCommitColumnFieldSourcePriority)
	if err != nil {
		return false, err
	}
	if failed != 0 {
		return true, ctx.Err()
	}
	errorCode, err := readFirstParquetString(group, codec.ParquetCommitColumnComponentKind)
	return errorCode != "", err
}

// Receipt writers repeat FinishedAt in the commit header's created_at column
// on every row. Exact, non-null footer bounds can avoid even the small metadata
// column decode. Old receipts proceed straight to full validation; incomplete
// statistics or different timestamps fall back to the first metadata row.
func ingestReceiptFooterRetention(reader *pqfile.Reader, cutoff time.Time) (bool, bool) {
	finished, known := ingestReceiptFooterFinishedAt(reader)
	return known && !finished.Before(cutoff), known
}

func ingestReceiptFooterFinishedAt(reader *pqfile.Reader) (time.Time, bool) {
	schema := reader.MetaData().Schema
	if schema.NumColumns() <= codec.ParquetCommitColumnCreatedAt {
		return time.Time{}, false
	}
	column := schema.Column(codec.ParquetCommitColumnCreatedAt)
	if column.Name() != "created_at" || column.PhysicalType() != parquet.Types.ByteArray || column.MaxRepetitionLevel() != 0 {
		return time.Time{}, false
	}
	finished := ""
	for i := 0; i < reader.NumRowGroups(); i++ {
		group := reader.MetaData().RowGroup(i)
		chunk, err := group.ColumnChunk(codec.ParquetCommitColumnCreatedAt)
		if err != nil || group.NumRows() < 1 || chunk.NumValues() != group.NumRows() {
			return time.Time{}, false
		}
		stats, err := chunk.Statistics()
		if err != nil || stats == nil || !stats.HasMinMax() || !stats.HasNullCount() || stats.NullCount() != 0 {
			return time.Time{}, false
		}
		value := string(stats.EncodeMin())
		if value == "" || value != string(stats.EncodeMax()) || (i > 0 && value != finished) {
			return time.Time{}, false
		}
		finished = value
	}
	finishedAt, err := time.Parse(time.RFC3339Nano, finished)
	if err != nil || finishedAt.IsZero() {
		return time.Time{}, false
	}
	return finishedAt, true
}
