package storage

import (
	"fmt"
	"io"
	"sync"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage/codec"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage/parquetio"
)

var sharedParquetEntityRecordFileSchema = mustParquetEntityRecordFileSchema()

func mustParquetEntityRecordFileSchema() *schema.Schema {
	result, err := pqarrow.ToParquet(
		parquetEntityRecordArrowSchema(),
		parquetEntityRecordWriterProperties,
		parquetEntityRecordArrowProperties,
	)
	if err != nil {
		panic(err)
	}
	return result
}

const maxPooledEntityRecordRows = 256

type parquetEntityRecordColumnBuffers struct {
	tenantID               []parquet.ByteArray
	id                     []parquet.ByteArray
	page                   []parquet.ByteArray
	ordinal                []int64
	pageHash               []parquet.ByteArray
	pageETag               []parquet.ByteArray
	contentHash            []parquet.ByteArray
	deleted                []bool
	version                []int64
	updatedAt              []parquet.ByteArray
	kind                   []parquet.ByteArray
	source                 []parquet.ByteArray
	externalID             []parquet.ByteArray
	entityVersion          []int64
	entityCreatedAt        []parquet.ByteArray
	entityUpdatedAt        []parquet.ByteArray
	confidence             []float64
	sourceRank             []int64
	splitFrom              []parquet.ByteArray
	rowKind                []parquet.ByteArray
	rowOrdinal             []int64
	entryKey               []parquet.ByteArray
	valueKind              []parquet.ByteArray
	stringValue            []parquet.ByteArray
	boolValue              []bool
	floatValue             []float64
	fieldSourceSource      []parquet.ByteArray
	fieldSourcePriority    []int64
	fieldSourceConfidence  []float64
	fieldSourceVersion     []int64
	fieldSourceUpdatedAt   []parquet.ByteArray
	entitySourceSource     []parquet.ByteArray
	entitySourceExternalID []parquet.ByteArray
	entitySourceConfidence []float64
	entitySourcePriority   []int64
	entitySourceObservedAt []parquet.ByteArray
	entitySourceStale      []bool
	entitySourceStaleAt    []parquet.ByteArray
}

var parquetEntityRecordColumnPool = sync.Pool{
	New: func() any {
		return &parquetEntityRecordColumnBuffers{}
	},
}

func acquireParquetEntityRecordColumns() *parquetEntityRecordColumnBuffers {
	return parquetEntityRecordColumnPool.Get().(*parquetEntityRecordColumnBuffers)
}

func releaseParquetEntityRecordColumns(c *parquetEntityRecordColumnBuffers) {
	if cap(c.tenantID) > maxPooledEntityRecordRows {
		return
	}
	clearByteArraySlice(&c.tenantID)
	clearByteArraySlice(&c.id)
	clearByteArraySlice(&c.page)
	c.ordinal = c.ordinal[:0]
	clearByteArraySlice(&c.pageHash)
	clearByteArraySlice(&c.pageETag)
	clearByteArraySlice(&c.contentHash)
	c.deleted = c.deleted[:0]
	c.version = c.version[:0]
	clearByteArraySlice(&c.updatedAt)
	clearByteArraySlice(&c.kind)
	clearByteArraySlice(&c.source)
	clearByteArraySlice(&c.externalID)
	c.entityVersion = c.entityVersion[:0]
	clearByteArraySlice(&c.entityCreatedAt)
	clearByteArraySlice(&c.entityUpdatedAt)
	c.confidence = c.confidence[:0]
	c.sourceRank = c.sourceRank[:0]
	clearByteArraySlice(&c.splitFrom)
	clearByteArraySlice(&c.rowKind)
	c.rowOrdinal = c.rowOrdinal[:0]
	clearByteArraySlice(&c.entryKey)
	clearByteArraySlice(&c.valueKind)
	clearByteArraySlice(&c.stringValue)
	c.boolValue = c.boolValue[:0]
	c.floatValue = c.floatValue[:0]
	clearByteArraySlice(&c.fieldSourceSource)
	c.fieldSourcePriority = c.fieldSourcePriority[:0]
	c.fieldSourceConfidence = c.fieldSourceConfidence[:0]
	c.fieldSourceVersion = c.fieldSourceVersion[:0]
	clearByteArraySlice(&c.fieldSourceUpdatedAt)
	clearByteArraySlice(&c.entitySourceSource)
	clearByteArraySlice(&c.entitySourceExternalID)
	c.entitySourceConfidence = c.entitySourceConfidence[:0]
	c.entitySourcePriority = c.entitySourcePriority[:0]
	clearByteArraySlice(&c.entitySourceObservedAt)
	c.entitySourceStale = c.entitySourceStale[:0]
	clearByteArraySlice(&c.entitySourceStaleAt)
	parquetEntityRecordColumnPool.Put(c)
}

func clearByteArraySlice(s *[]parquet.ByteArray) {
	clear(*s)
	*s = (*s)[:0]
}

func stringAsParquetByteArray(s string) parquet.ByteArray {
	if len(s) == 0 {
		return nil
	}
	return unsafe.Slice(unsafe.StringData(s), len(s))
}

func (c *parquetEntityRecordColumnBuffers) appendRow(
	record EntityRecord,
	recordUpdatedAt string,
	entityCreatedAt string,
	entityUpdatedAt string,
	row codec.EntityRow,
) {
	c.tenantID = append(c.tenantID, stringAsParquetByteArray(record.TenantID))
	c.id = append(c.id, stringAsParquetByteArray(record.ID))
	c.page = append(c.page, stringAsParquetByteArray(record.Page))
	c.ordinal = append(c.ordinal, int64(record.Ordinal))
	c.pageHash = append(c.pageHash, stringAsParquetByteArray(record.PageHash))
	c.pageETag = append(c.pageETag, stringAsParquetByteArray(record.PageETag))
	c.contentHash = append(c.contentHash, stringAsParquetByteArray(record.ContentHash))
	c.deleted = append(c.deleted, record.Deleted)
	c.version = append(c.version, record.Version)
	c.updatedAt = append(c.updatedAt, stringAsParquetByteArray(recordUpdatedAt))
	c.kind = append(c.kind, stringAsParquetByteArray(record.Entity.Kind))
	c.source = append(c.source, stringAsParquetByteArray(record.Entity.Source))
	c.externalID = append(c.externalID, stringAsParquetByteArray(record.Entity.ExternalID))
	c.entityVersion = append(c.entityVersion, record.Entity.Version)
	c.entityCreatedAt = append(c.entityCreatedAt, stringAsParquetByteArray(entityCreatedAt))
	c.entityUpdatedAt = append(c.entityUpdatedAt, stringAsParquetByteArray(entityUpdatedAt))
	c.confidence = append(c.confidence, record.Entity.Confidence)
	c.sourceRank = append(c.sourceRank, int64(record.Entity.SourceRank))
	c.splitFrom = append(c.splitFrom, stringAsParquetByteArray(record.Entity.SplitFrom))
	c.rowKind = append(c.rowKind, stringAsParquetByteArray(row.Kind))
	c.rowOrdinal = append(c.rowOrdinal, int64(row.Ordinal))
	c.entryKey = append(c.entryKey, stringAsParquetByteArray(row.Key))
	c.valueKind = append(c.valueKind, stringAsParquetByteArray(row.Value.Kind))
	c.stringValue = append(c.stringValue, stringAsParquetByteArray(row.Value.StringValue))
	c.boolValue = append(c.boolValue, row.Value.BoolValue)
	c.floatValue = append(c.floatValue, row.Value.FloatValue)
	c.fieldSourceSource = append(c.fieldSourceSource, stringAsParquetByteArray(row.FieldSource.Source))
	c.fieldSourcePriority = append(c.fieldSourcePriority, int64(row.FieldSource.Priority))
	c.fieldSourceConfidence = append(c.fieldSourceConfidence, row.FieldSource.Confidence)
	c.fieldSourceVersion = append(c.fieldSourceVersion, row.FieldSource.Version)
	c.fieldSourceUpdatedAt = append(c.fieldSourceUpdatedAt, stringAsParquetByteArray(parquetio.FormatTime(row.FieldSource.UpdatedAt)))
	c.entitySourceSource = append(c.entitySourceSource, stringAsParquetByteArray(row.EntitySource.Source))
	c.entitySourceExternalID = append(c.entitySourceExternalID, stringAsParquetByteArray(row.EntitySource.ExternalID))
	c.entitySourceConfidence = append(c.entitySourceConfidence, row.EntitySource.Confidence)
	c.entitySourcePriority = append(c.entitySourcePriority, int64(row.EntitySource.Priority))
	c.entitySourceObservedAt = append(c.entitySourceObservedAt, stringAsParquetByteArray(parquetio.FormatTime(row.EntitySource.ObservedAt)))
	c.entitySourceStale = append(c.entitySourceStale, row.EntitySource.Stale)
	c.entitySourceStaleAt = append(c.entitySourceStaleAt, stringAsParquetByteArray(parquetio.FormatTime(row.EntitySource.StaleAt)))
}

func writeParquetEntityRecordColumns(output io.Writer, cols *parquetEntityRecordColumnBuffers) error {
	writer := file.NewParquetWriter(
		output,
		sharedParquetEntityRecordFileSchema.Root(),
		file.WithWriterProps(parquetEntityRecordWriterProperties),
	)
	rowGroup := writer.AppendRowGroup()
	writeBytes := func(col int, values []parquet.ByteArray) error {
		w, err := rowGroup.NextColumn()
		if err != nil {
			return err
		}
		bw, ok := w.(*file.ByteArrayColumnChunkWriter)
		if !ok {
			return fmt.Errorf("unexpected string writer %T for column %d", w, col)
		}
		_, err = bw.WriteBatch(values, nil, nil)
		return err
	}
	writeInt64 := func(col int, values []int64) error {
		w, err := rowGroup.NextColumn()
		if err != nil {
			return err
		}
		iw, ok := w.(*file.Int64ColumnChunkWriter)
		if !ok {
			return fmt.Errorf("unexpected int64 writer %T for column %d", w, col)
		}
		_, err = iw.WriteBatch(values, nil, nil)
		return err
	}
	writeFloat64 := func(col int, values []float64) error {
		w, err := rowGroup.NextColumn()
		if err != nil {
			return err
		}
		fw, ok := w.(*file.Float64ColumnChunkWriter)
		if !ok {
			return fmt.Errorf("unexpected float64 writer %T for column %d", w, col)
		}
		_, err = fw.WriteBatch(values, nil, nil)
		return err
	}
	writeBool := func(col int, values []bool) error {
		w, err := rowGroup.NextColumn()
		if err != nil {
			return err
		}
		bw, ok := w.(*file.BooleanColumnChunkWriter)
		if !ok {
			return fmt.Errorf("unexpected bool writer %T for column %d", w, col)
		}
		_, err = bw.WriteBatch(values, nil, nil)
		return err
	}

	var err error
	switch {
	case func() bool { err = writeBytes(parquetEntityRecordColumnTenantID, cols.tenantID); return err != nil }():
	case func() bool { err = writeBytes(parquetEntityRecordColumnID, cols.id); return err != nil }():
	case func() bool { err = writeBytes(parquetEntityRecordColumnPage, cols.page); return err != nil }():
	case func() bool { err = writeInt64(parquetEntityRecordColumnOrdinal, cols.ordinal); return err != nil }():
	case func() bool { err = writeBytes(parquetEntityRecordColumnPageHash, cols.pageHash); return err != nil }():
	case func() bool { err = writeBytes(parquetEntityRecordColumnPageETag, cols.pageETag); return err != nil }():
	case func() bool {
		err = writeBytes(parquetEntityRecordColumnContentHash, cols.contentHash)
		return err != nil
	}():
	case func() bool { err = writeBool(parquetEntityRecordColumnDeleted, cols.deleted); return err != nil }():
	case func() bool { err = writeInt64(parquetEntityRecordColumnVersion, cols.version); return err != nil }():
	case func() bool { err = writeBytes(parquetEntityRecordColumnUpdatedAt, cols.updatedAt); return err != nil }():
	case func() bool { err = writeBytes(parquetEntityRecordColumnKind, cols.kind); return err != nil }():
	case func() bool { err = writeBytes(parquetEntityRecordColumnSource, cols.source); return err != nil }():
	case func() bool { err = writeBytes(parquetEntityRecordColumnExternalID, cols.externalID); return err != nil }():
	case func() bool {
		err = writeInt64(parquetEntityRecordColumnEntityVersion, cols.entityVersion)
		return err != nil
	}():
	case func() bool {
		err = writeBytes(parquetEntityRecordColumnEntityCreatedAt, cols.entityCreatedAt)
		return err != nil
	}():
	case func() bool {
		err = writeBytes(parquetEntityRecordColumnEntityUpdatedAt, cols.entityUpdatedAt)
		return err != nil
	}():
	case func() bool {
		err = writeFloat64(parquetEntityRecordColumnConfidence, cols.confidence)
		return err != nil
	}():
	case func() bool { err = writeInt64(parquetEntityRecordColumnSourceRank, cols.sourceRank); return err != nil }():
	case func() bool { err = writeBytes(parquetEntityRecordColumnSplitFrom, cols.splitFrom); return err != nil }():
	case func() bool { err = writeBytes(parquetEntityRecordColumnRowKind, cols.rowKind); return err != nil }():
	case func() bool { err = writeInt64(parquetEntityRecordColumnRowOrdinal, cols.rowOrdinal); return err != nil }():
	case func() bool { err = writeBytes(parquetEntityRecordColumnEntryKey, cols.entryKey); return err != nil }():
	case func() bool { err = writeBytes(parquetEntityRecordColumnValueKind, cols.valueKind); return err != nil }():
	case func() bool {
		err = writeBytes(parquetEntityRecordColumnStringValue, cols.stringValue)
		return err != nil
	}():
	case func() bool { err = writeBool(parquetEntityRecordColumnBoolValue, cols.boolValue); return err != nil }():
	case func() bool {
		err = writeFloat64(parquetEntityRecordColumnFloatValue, cols.floatValue)
		return err != nil
	}():
	case func() bool {
		err = writeBytes(parquetEntityRecordColumnFieldSourceSource, cols.fieldSourceSource)
		return err != nil
	}():
	case func() bool {
		err = writeInt64(parquetEntityRecordColumnFieldSourcePriority, cols.fieldSourcePriority)
		return err != nil
	}():
	case func() bool {
		err = writeFloat64(parquetEntityRecordColumnFieldSourceConfidence, cols.fieldSourceConfidence)
		return err != nil
	}():
	case func() bool {
		err = writeInt64(parquetEntityRecordColumnFieldSourceVersion, cols.fieldSourceVersion)
		return err != nil
	}():
	case func() bool {
		err = writeBytes(parquetEntityRecordColumnFieldSourceUpdatedAt, cols.fieldSourceUpdatedAt)
		return err != nil
	}():
	case func() bool {
		err = writeBytes(parquetEntityRecordColumnEntitySourceSource, cols.entitySourceSource)
		return err != nil
	}():
	case func() bool {
		err = writeBytes(parquetEntityRecordColumnEntitySourceExternalID, cols.entitySourceExternalID)
		return err != nil
	}():
	case func() bool {
		err = writeFloat64(parquetEntityRecordColumnEntitySourceConfidence, cols.entitySourceConfidence)
		return err != nil
	}():
	case func() bool {
		err = writeInt64(parquetEntityRecordColumnEntitySourcePriority, cols.entitySourcePriority)
		return err != nil
	}():
	case func() bool {
		err = writeBytes(parquetEntityRecordColumnEntitySourceObservedAt, cols.entitySourceObservedAt)
		return err != nil
	}():
	case func() bool {
		err = writeBool(parquetEntityRecordColumnEntitySourceStale, cols.entitySourceStale)
		return err != nil
	}():
	case func() bool {
		err = writeBytes(parquetEntityRecordColumnEntitySourceStaleAt, cols.entitySourceStaleAt)
		return err != nil
	}():
	}
	if err != nil {
		_ = writer.Close()
		return err
	}
	if err := rowGroup.Close(); err != nil {
		_ = writer.Close()
		return err
	}
	return writer.Close()
}

func writeParquetEntityRecordBatch(output io.Writer, batch arrow.RecordBatch) error {
	writer := file.NewParquetWriter(
		output,
		sharedParquetEntityRecordFileSchema.Root(),
		file.WithWriterProps(parquetEntityRecordWriterProperties),
	)
	rowGroup := writer.AppendRowGroup()
	for column := 0; column < int(batch.NumCols()); column++ {
		columnWriter, err := rowGroup.NextColumn()
		if err != nil {
			_ = writer.Close()
			return err
		}
		if err := writeParquetEntityRecordColumn(columnWriter, batch.Column(column)); err != nil {
			_ = writer.Close()
			return fmt.Errorf("write entity record column %d: %w", column, err)
		}
	}
	if err := rowGroup.Close(); err != nil {
		_ = writer.Close()
		return err
	}
	return writer.Close()
}

func writeParquetEntityRecordColumn(writer file.ColumnChunkWriter, values arrow.Array) error {
	if values.NullN() != 0 {
		return fmt.Errorf("unexpected null values")
	}
	switch typed := values.(type) {
	case *array.String:
		column, ok := writer.(*file.ByteArrayColumnChunkWriter)
		if !ok {
			return fmt.Errorf("unexpected string writer %T", writer)
		}
		offsets := typed.ValueOffsets()
		data := typed.ValueBytes()
		base := offsets[0]
		encoded := make([]parquet.ByteArray, typed.Len())
		for i := range encoded {
			encoded[i] = data[offsets[i]-base : offsets[i+1]-base]
		}
		_, err := column.WriteBatch(encoded, nil, nil)
		return err
	case *array.Int64:
		column, ok := writer.(*file.Int64ColumnChunkWriter)
		if !ok {
			return fmt.Errorf("unexpected int64 writer %T", writer)
		}
		_, err := column.WriteBatch(typed.Int64Values(), nil, nil)
		return err
	case *array.Float64:
		column, ok := writer.(*file.Float64ColumnChunkWriter)
		if !ok {
			return fmt.Errorf("unexpected float64 writer %T", writer)
		}
		_, err := column.WriteBatch(typed.Float64Values(), nil, nil)
		return err
	case *array.Boolean:
		column, ok := writer.(*file.BooleanColumnChunkWriter)
		if !ok {
			return fmt.Errorf("unexpected bool writer %T", writer)
		}
		encoded := make([]bool, typed.Len())
		for i := range encoded {
			encoded[i] = typed.Value(i)
		}
		_, err := column.WriteBatch(encoded, nil, nil)
		return err
	default:
		return fmt.Errorf("unsupported array type %T", values)
	}
}
