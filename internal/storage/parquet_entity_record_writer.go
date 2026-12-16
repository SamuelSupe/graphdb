package storage

import (
	"bytes"
	"context"
	"fmt"
	"io"

	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/schema"
)

var (
	sharedParquetEntityRecordFileSchema = primitiveFileSchema(parquetEntityRecordArrowSchema(), parquetEntityRecordWriterProperties, parquetEntityRecordArrowProperties)
	sharedEntityPageFileSchema          = primitiveFileSchema(parquetEntityPageArrowSchema(), parquetio.CompactNoStatsWriterProperties(), parquetio.PrimitiveArrowWriterProperties())
	sharedEdgeShardFileSchema           = primitiveFileSchema(parquetEdgeShardArrowSchema(), parquetio.CompactNoStatsWriterProperties(), parquetio.PrimitiveArrowWriterProperties())
)

func primitiveFileSchema(fields *arrow.Schema, props *parquet.WriterProperties, arrowProps pqarrow.ArrowWriterProperties) *schema.Schema {
	result, err := pqarrow.ToParquet(fields, props, arrowProps)
	if err != nil {
		panic(err)
	}
	return result
}

func writeParquetEntityRecordBatch(output io.Writer, batch arrow.RecordBatch) error {
	writer := file.NewParquetWriter(
		output,
		sharedParquetEntityRecordFileSchema.Root(),
		file.WithWriterProps(parquetEntityRecordWriterProperties),
	)
	var scratch primitiveColumnBuffers
	if err := scratch.writeGroup(writer, batch); err != nil {
		_ = writer.Close()
		return err
	}
	return writer.Close()
}

// The compact pages and entity records have required primitive columns.
// Reuse the byte-array and boolean views for one file only. WriteBatch
// consumes the views synchronously, and the Arrow batch owns their data.
type primitiveColumnBuffers struct {
	strings  []parquet.ByteArray
	booleans []bool
}

func (b *primitiveColumnBuffers) writeGroup(writer *file.Writer, batch arrow.RecordBatch) error {
	rowGroup := writer.AppendRowGroup()
	for i, values := range batch.Columns() {
		column, err := rowGroup.NextColumn()
		if err != nil {
			return err
		}
		if err := b.writeColumn(column, values); err != nil {
			return fmt.Errorf("write Parquet column %d: %w", i, err)
		}
	}
	return rowGroup.Close()
}

// Pre-size the first plain data page, without reserving a whole oversized
// column or interfering with dictionary encoding. Nulls are rejected below.
func reservePlainColumn(writer file.ColumnChunkWriter, size int64) {
	if size <= 1024 {
		return
	}
	if encoder := writer.CurrentEncoder(); encoder.Encoding() == parquet.Encodings.Plain {
		encoder.ReserveForWrite(int(min(size, 256<<10)))
	}
}

func (b *primitiveColumnBuffers) writeColumn(writer file.ColumnChunkWriter, values arrow.Array) error {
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
		// PLAIN byte arrays carry a four-byte length before each value.
		reservePlainColumn(column, int64(len(data))+4*int64(typed.Len()))
		base := offsets[0]
		const chunk = 1024
		if cap(b.strings) < min(chunk, typed.Len()) {
			b.strings = make([]parquet.ByteArray, min(chunk, typed.Len()))
		}
		for start := 0; start < typed.Len(); start += chunk {
			values := b.strings[:min(chunk, typed.Len()-start)]
			for i := range values {
				values[i] = data[offsets[start+i]-base : offsets[start+i+1]-base]
			}
			if _, err := column.WriteBatch(values, nil, nil); err != nil {
				return err
			}
		}
		return nil
	case *array.Int64:
		column, ok := writer.(*file.Int64ColumnChunkWriter)
		if !ok {
			return fmt.Errorf("unexpected int64 writer %T", writer)
		}
		reservePlainColumn(column, 8*int64(typed.Len()))
		_, err := column.WriteBatch(typed.Int64Values(), nil, nil)
		return err
	case *array.Float64:
		column, ok := writer.(*file.Float64ColumnChunkWriter)
		if !ok {
			return fmt.Errorf("unexpected float64 writer %T", writer)
		}
		reservePlainColumn(column, 8*int64(typed.Len()))
		_, err := column.WriteBatch(typed.Float64Values(), nil, nil)
		return err
	case *array.Boolean:
		column, ok := writer.(*file.BooleanColumnChunkWriter)
		if !ok {
			return fmt.Errorf("unexpected bool writer %T", writer)
		}
		if cap(b.booleans) < typed.Len() {
			b.booleans = make([]bool, typed.Len())
		}
		encoded := b.booleans[:typed.Len()]
		for i := range encoded {
			encoded[i] = typed.Value(i)
		}
		_, err := column.WriteBatch(encoded, nil, nil)
		return err
	default:
		return fmt.Errorf("unsupported array type %T", values)
	}
}

// Optional boundaries preserve shard-aligned row groups. Legacy layouts
// retain Arrow schema metadata while primitive batches use a shared schema.
func writeParquetRecordGroups(ctx context.Context, batch arrow.RecordBatch, props *parquet.WriterProperties, compactSchema *schema.Schema, ends []int64, maxRows int64) ([]byte, error) {
	var buf bytes.Buffer
	var write func(arrow.RecordBatch) error
	var closeFile func() error
	if compactSchema != nil && batch.NumRows() > 0 {
		writer := file.NewParquetWriter(&buf, compactSchema.Root(), file.WithWriterProps(props))
		var scratch primitiveColumnBuffers
		write = func(record arrow.RecordBatch) error { return scratch.writeGroup(writer, record) }
		closeFile = writer.Close
	} else {
		arrowProps := parquetio.DefaultArrowWriterProperties()
		if compactSchema != nil {
			arrowProps = parquetio.PrimitiveArrowWriterProperties()
		}
		writer, err := pqarrow.NewFileWriter(batch.Schema(), &buf, props, arrowProps)
		if err != nil {
			return nil, err
		}
		write, closeFile = writer.Write, writer.Close
	}
	closed := false
	defer func() {
		if !closed {
			_ = closeFile()
		}
	}()
	if len(ends) == 0 || batch.NumRows() == 0 {
		if err := write(batch); err != nil {
			return nil, err
		}
	} else {
		var start int64
		for _, end := range ends {
			for start < end {
				if err := objectContextErr(ctx); err != nil {
					return nil, err
				}
				stop := min(start+maxRows, end)
				part := batch.NewSlice(start, stop)
				err := write(part)
				part.Release()
				if err != nil {
					return nil, err
				}
				start = stop
			}
		}
	}
	closed = true
	if err := closeFile(); err != nil {
		return nil, err
	}
	return buf.Bytes(), objectContextErr(ctx)
}
