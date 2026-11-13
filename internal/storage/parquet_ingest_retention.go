package storage

import (
	"bytes"
	"context"
	"time"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

// decodeParquetIngestRecordForGC skips full decoding only for retained receipts.
// Candidates reuse the parsed footer and the same decode admission slot, so a
// backlog of old receipts does not pay for parsing the complete footer twice.
func decodeParquetIngestRecordForGC(ctx context.Context, data []byte, cutoff time.Time) (record IngestBatchRecord, retained bool, err error) {
	if err := ctx.Err(); err != nil {
		return record, false, err
	}
	release, err := acquireParquetDecode(ctx)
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
	arrowReader, err := pqarrow.NewFileReader(reader, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		return record, false, err
	}
	table, err := arrowReader.ReadTable(ctx)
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
		{parquetCommitColumnRowKind, "row_kind"},
		{parquetCommitColumnUpdatedAtValue, "updated_at_value"},
		{parquetCommitColumnFieldSourcePriority, "field_source_priority"},
		{parquetCommitColumnComponentKind, "component_kind"},
	} {
		if schema.NumColumns() <= column.index || schema.Column(column.index).Name() != column.name ||
			schema.Column(column.index).MaxRepetitionLevel() != 0 {
			return false, nil
		}
	}
	group := reader.RowGroup(0)
	kind, err := readFirstParquetString(group, parquetCommitColumnRowKind)
	if err != nil || kind != ingestRowMetadata {
		return false, err
	}
	finished, err := readFirstParquetString(group, parquetCommitColumnUpdatedAtValue)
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
	failed, err := readFirstParquetInt64(group, parquetCommitColumnFieldSourcePriority)
	if err != nil {
		return false, err
	}
	if failed != 0 {
		return true, ctx.Err()
	}
	errorCode, err := readFirstParquetString(group, parquetCommitColumnComponentKind)
	return errorCode != "", err
}

// Receipt writers repeat FinishedAt in the commit header's created_at column
// on every row. Exact, non-null footer bounds can avoid even the small metadata
// column decode. Old receipts proceed straight to full validation; incomplete
// statistics or different timestamps fall back to the first metadata row.
func ingestReceiptFooterRetention(reader *pqfile.Reader, cutoff time.Time) (bool, bool) {
	schema := reader.MetaData().Schema
	if schema.NumColumns() <= parquetCommitColumnCreatedAt {
		return false, false
	}
	column := schema.Column(parquetCommitColumnCreatedAt)
	if column.Name() != "created_at" || column.PhysicalType() != parquet.Types.ByteArray || column.MaxRepetitionLevel() != 0 {
		return false, false
	}
	finished := ""
	for i := 0; i < reader.NumRowGroups(); i++ {
		group := reader.MetaData().RowGroup(i)
		chunk, err := group.ColumnChunk(parquetCommitColumnCreatedAt)
		if err != nil || group.NumRows() < 1 || chunk.NumValues() != group.NumRows() {
			return false, false
		}
		stats, err := chunk.Statistics()
		if err != nil || stats == nil || !stats.HasMinMax() || !stats.HasNullCount() || stats.NullCount() != 0 {
			return false, false
		}
		value := string(stats.EncodeMin())
		if value == "" || value != string(stats.EncodeMax()) || (i > 0 && value != finished) {
			return false, false
		}
		finished = value
	}
	finishedAt, err := time.Parse(time.RFC3339Nano, finished)
	if err != nil || finishedAt.IsZero() {
		return false, false
	}
	return !finishedAt.Before(cutoff), true
}
