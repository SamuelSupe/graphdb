package parquetio

import (
	"context"
	"encoding/binary"
	"math"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

const (
	fastReadByteArrayBatch   = 1024
	fastReadBoolBatch        = 4096
	fastReadInitialCap       = 4096
	fastReadMaxStatsZeroRows = 65536
)

// readFlatTableFast reads flat non-nullable primitive Parquet tables directly
// via pqfile, opening each row group once (avoiding arrow-go's per-column
// RowGroup/PageIndexReader O(C^2) metadata expansion) and skipping columns
// whose Parquet statistics prove all rows hold the zero value.
func readFlatTableFast(ctx context.Context, pqReader *pqfile.Reader) (arrow.Table, bool, error) {
	return ReadRowGroupsFast(ctx, pqReader, nil)
}

// ReadRowGroupsFast reads the selected row groups (or all row groups when
// rowGroups is nil) of a flat non-nullable primitive Parquet file directly
// via pqfile without pqarrow's per-column RowGroup expansion.
func ReadRowGroupsFast(ctx context.Context, pqReader *pqfile.Reader, rowGroups []int) (arrow.Table, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	fileMeta := pqReader.MetaData()
	if fileMeta == nil || fileMeta.Schema == nil {
		return nil, false, nil
	}
	numRG := pqReader.NumRowGroups()
	if numRG <= 0 {
		return nil, false, nil
	}
	var selected []int
	var numRows int64
	if rowGroups == nil {
		numRows = pqReader.NumRows()
		selected = make([]int, numRG)
		for i := range selected {
			selected[i] = i
		}
	} else {
		if len(rowGroups) == 0 {
			return nil, false, nil
		}
		selected = rowGroups
		for _, rgIdx := range selected {
			if rgIdx < 0 || rgIdx >= numRG {
				return nil, false, nil
			}
			rgRows := fileMeta.RowGroup(rgIdx).NumRows()
			if rgRows <= 0 || rgRows > math.MaxInt32 || numRows > math.MaxInt32-rgRows {
				return nil, false, nil
			}
			numRows += rgRows
		}
	}
	if numRows <= 0 || numRows > math.MaxInt32 {
		return nil, false, nil
	}
	arrowSchema, err := pqarrow.FromParquet(fileMeta.Schema, nil, fileMeta.KeyValueMetadata())
	if err != nil {
		return nil, false, nil
	}
	numCols := fileMeta.Schema.NumColumns()
	if arrowSchema.NumFields() != numCols || numCols == 0 {
		return nil, false, nil
	}
	for c := 0; c < numCols; c++ {
		descr := fileMeta.Schema.Column(c)
		field := arrowSchema.Field(c)
		if descr == nil || field.Nullable || descr.MaxDefinitionLevel() != 0 || descr.MaxRepetitionLevel() != 0 {
			return nil, false, nil
		}
		switch field.Type.ID() {
		case arrow.STRING:
			if descr.PhysicalType() != parquet.Types.ByteArray {
				return nil, false, nil
			}
		case arrow.INT64:
			if descr.PhysicalType() != parquet.Types.Int64 {
				return nil, false, nil
			}
		case arrow.FLOAT64:
			if descr.PhysicalType() != parquet.Types.Double {
				return nil, false, nil
			}
		case arrow.BOOL:
			if descr.PhysicalType() != parquet.Types.Boolean {
				return nil, false, nil
			}
		default:
			return nil, false, nil
		}
	}

	chunks := make([][]arrow.Array, numCols)
	for c := range chunks {
		chunks[c] = make([]arrow.Array, 0, len(selected))
	}
	releaseChunks := func() {
		for _, col := range chunks {
			for _, arr := range col {
				if arr != nil {
					arr.Release()
				}
			}
		}
	}

	var byteBatch []parquet.ByteArray
	var boolBatch []bool

	parquetGoWriter := strings.HasPrefix(fileMeta.GetCreatedBy(), "parquet-go")
	for _, rgIdx := range selected {
		if err := ctx.Err(); err != nil {
			releaseChunks()
			return nil, false, err
		}
		rg := pqReader.RowGroup(rgIdx)
		rgRows := rg.NumRows()
		if rgRows <= 0 || rgRows > math.MaxInt32 {
			releaseChunks()
			return nil, false, nil
		}
		n := int(rgRows)
		rgMeta := rg.MetaData()

		var zeroStr, zeroI64, zeroBool arrow.Array
		releaseZeros := func() {
			if zeroStr != nil {
				zeroStr.Release()
			}
			if zeroI64 != nil {
				zeroI64.Release()
			}
			if zeroBool != nil {
				zeroBool.Release()
			}
		}

		for c := 0; c < numCols; c++ {
			fieldType := arrowSchema.Field(c).Type.ID()
			if colMeta, metaErr := rgMeta.ColumnChunk(c); metaErr == nil && columnStatsProveZero(colMeta, rgRows, fieldType, parquetGoWriter) {
				var arr arrow.Array
				switch fieldType {
				case arrow.STRING:
					if zeroStr == nil {
						zeroStr = newZeroStringArray(n)
					}
					zeroStr.Retain()
					arr = zeroStr
				case arrow.INT64:
					if zeroI64 == nil {
						zeroI64 = newZeroInt64Array(n)
					}
					zeroI64.Retain()
					arr = zeroI64
				case arrow.BOOL:
					if zeroBool == nil {
						zeroBool = newZeroBoolArray(n)
					}
					zeroBool.Retain()
					arr = zeroBool
				}
				if arr != nil {
					chunks[c] = append(chunks[c], arr)
					continue
				}
			}

			cr, colErr := rg.Column(c)
			if colErr != nil {
				releaseZeros()
				releaseChunks()
				return nil, false, colErr
			}
			var arr arrow.Array
			var readErr error
			var fallback bool
			switch fieldType {
			case arrow.STRING:
				bcr, ok := cr.(*pqfile.ByteArrayColumnChunkReader)
				if !ok {
					fallback = true
					break
				}
				need := min(n, fastReadByteArrayBatch)
				if cap(byteBatch) < need {
					byteBatch = make([]parquet.ByteArray, need)
				}
				arr, fallback, readErr = readStringColumnFast(bcr, n, byteBatch[:need])
			case arrow.INT64:
				icr, ok := cr.(*pqfile.Int64ColumnChunkReader)
				if !ok {
					fallback = true
					break
				}
				arr, readErr = readInt64ColumnFast(icr, n)
			case arrow.FLOAT64:
				fcr, ok := cr.(*pqfile.Float64ColumnChunkReader)
				if !ok {
					fallback = true
					break
				}
				arr, readErr = readFloat64ColumnFast(fcr, n)
			case arrow.BOOL:
				bcr, ok := cr.(*pqfile.BooleanColumnChunkReader)
				if !ok {
					fallback = true
					break
				}
				need := min(n, fastReadBoolBatch)
				if cap(boolBatch) < need {
					boolBatch = make([]bool, need)
				}
				arr, readErr = readBoolColumnFast(bcr, n, boolBatch[:need])
			}
			if fallback {
				releaseZeros()
				releaseChunks()
				return nil, false, nil
			}
			if readErr != nil {
				releaseZeros()
				releaseChunks()
				return nil, false, readErr
			}
			chunks[c] = append(chunks[c], arr)
		}
		releaseZeros()
	}

	cols := make([]arrow.Column, 0, numCols)
	for c := 0; c < numCols; c++ {
		chunked := arrow.NewChunked(arrowSchema.Field(c).Type, chunks[c])
		for _, arr := range chunks[c] {
			arr.Release()
		}
		col := arrow.NewColumn(arrowSchema.Field(c), chunked)
		chunked.Release()
		cols = append(cols, *col)
	}
	table := array.NewTable(arrowSchema, cols, numRows)
	for i := range cols {
		cols[i].Release()
	}
	return table, true, nil
}

func columnStatsProveZero(colMeta *metadata.ColumnChunkMetaData, rgRows int64, fieldType arrow.Type, parquetGoWriter bool) bool {
	if colMeta == nil || rgRows <= 0 || rgRows > fastReadMaxStatsZeroRows {
		return false
	}
	// Require chunk value count and byte sizes to agree with a populated row
	// group so corrupted headers with forged NumRows cannot skip decoding and
	// allocate huge zero arrays.
	if colMeta.NumValues() != rgRows || colMeta.TotalCompressedSize() <= 0 || colMeta.TotalUncompressedSize() <= 0 {
		return false
	}
	// Float64 is intentionally excluded so -0.0 or NaN never gets coerced to +0.0.
	if fieldType != arrow.STRING && fieldType != arrow.INT64 && fieldType != arrow.BOOL {
		return false
	}
	if set, err := colMeta.StatsSet(); err != nil || !set {
		return false
	}
	stats, err := colMeta.Statistics()
	if err != nil || stats == nil || !stats.HasMinMax() {
		return false
	}
	if stats.HasNullCount() && stats.NullCount() != 0 {
		return false
	}
	switch fieldType {
	case arrow.STRING:
		// arrow-go sets hasMinMax = IsSetMin() || IsSetMax(), so a column with
		// Min == "" and a value > DefaultMaxStatsSize (4096) has HasMax dropped
		// while still reporting HasMinMax()==true and Max()==nil. Guarding on
		// TotalUncompressedSize < DefaultMaxStatsSize proves no value exceeded
		// the stats limit and therefore Max was truly "".
		if !parquetGoWriter || colMeta.TotalUncompressedSize() >= parquet.DefaultMaxStatsSize {
			return false
		}
		s, ok := stats.(*metadata.ByteArrayStatistics)
		return ok && len(s.Min()) == 0 && len(s.Max()) == 0
	case arrow.INT64:
		s, ok := stats.(*metadata.Int64Statistics)
		return ok && s.Min() == 0 && s.Max() == 0
	case arrow.BOOL:
		s, ok := stats.(*metadata.BooleanStatistics)
		return ok && !s.Min() && !s.Max()
	default:
		return false
	}
}

func newZeroStringArray(n int) arrow.Array {
	offsets := memory.NewBufferBytes(make([]byte, (n+1)*4))
	empty := memory.NewBufferBytes(nil)
	data := array.NewData(arrow.BinaryTypes.String, n, []*memory.Buffer{nil, offsets, empty}, nil, 0, 0)
	arr := array.NewStringData(data)
	data.Release()
	offsets.Release()
	empty.Release()
	return arr
}

func newZeroInt64Array(n int) arrow.Array {
	buf := memory.NewBufferBytes(make([]byte, n*8))
	data := array.NewData(arrow.PrimitiveTypes.Int64, n, []*memory.Buffer{nil, buf}, nil, 0, 0)
	arr := array.NewInt64Data(data)
	data.Release()
	buf.Release()
	return arr
}

func newZeroBoolArray(n int) arrow.Array {
	buf := memory.NewBufferBytes(make([]byte, bitutil.BytesForBits(int64(n))))
	data := array.NewData(arrow.FixedWidthTypes.Boolean, n, []*memory.Buffer{nil, buf}, nil, 0, 0)
	arr := array.NewBooleanData(data)
	data.Release()
	buf.Release()
	return arr
}

func readInt64ColumnFast(cr *pqfile.Int64ColumnChunkReader, n int) (arrow.Array, error) {
	capVals := min(n, fastReadInitialCap)
	raw := make([]byte, capVals*8)
	vals := arrow.Int64Traits.CastFromBytes(raw)
	offset := 0
	for offset < n {
		if offset == capVals {
			nextCap := min(n, capVals*2)
			nextRaw := make([]byte, nextCap*8)
			copy(nextRaw, raw)
			raw = nextRaw
			capVals = nextCap
			vals = arrow.Int64Traits.CastFromBytes(raw)
		}
		_, read, err := cr.ReadBatch(int64(capVals-offset), vals[offset:capVals], nil, nil)
		if err != nil {
			return nil, err
		}
		if read == 0 {
			break
		}
		offset += read
	}
	if offset != n {
		return nil, arrow.ErrInvalid
	}
	buf := memory.NewBufferBytes(raw)
	data := array.NewData(arrow.PrimitiveTypes.Int64, n, []*memory.Buffer{nil, buf}, nil, 0, 0)
	arr := array.NewInt64Data(data)
	data.Release()
	buf.Release()
	return arr, nil
}

func readFloat64ColumnFast(cr *pqfile.Float64ColumnChunkReader, n int) (arrow.Array, error) {
	capVals := min(n, fastReadInitialCap)
	raw := make([]byte, capVals*8)
	vals := arrow.Float64Traits.CastFromBytes(raw)
	offset := 0
	for offset < n {
		if offset == capVals {
			nextCap := min(n, capVals*2)
			nextRaw := make([]byte, nextCap*8)
			copy(nextRaw, raw)
			raw = nextRaw
			capVals = nextCap
			vals = arrow.Float64Traits.CastFromBytes(raw)
		}
		_, read, err := cr.ReadBatch(int64(capVals-offset), vals[offset:capVals], nil, nil)
		if err != nil {
			return nil, err
		}
		if read == 0 {
			break
		}
		offset += read
	}
	if offset != n {
		return nil, arrow.ErrInvalid
	}
	buf := memory.NewBufferBytes(raw)
	data := array.NewData(arrow.PrimitiveTypes.Float64, n, []*memory.Buffer{nil, buf}, nil, 0, 0)
	arr := array.NewFloat64Data(data)
	data.Release()
	buf.Release()
	return arr, nil
}

func readBoolColumnFast(cr *pqfile.BooleanColumnChunkReader, n int, scratch []bool) (arrow.Array, error) {
	capVals := min(n, fastReadInitialCap)
	raw := make([]byte, bitutil.BytesForBits(int64(capVals)))
	offset := 0
	for offset < n {
		want := min(n-offset, len(scratch))
		_, read, err := cr.ReadBatch(int64(want), scratch[:want], nil, nil)
		if err != nil {
			return nil, err
		}
		if read == 0 {
			break
		}
		if offset+read > capVals {
			nextCap := capVals
			for nextCap < offset+read {
				nextCap = min(n, nextCap*2)
			}
			nextRaw := make([]byte, bitutil.BytesForBits(int64(nextCap)))
			copy(nextRaw, raw)
			raw = nextRaw
			capVals = nextCap
		}
		for i := 0; i < read; i++ {
			if scratch[i] {
				bitutil.SetBit(raw, offset+i)
			}
		}
		offset += read
	}
	if offset != n {
		return nil, arrow.ErrInvalid
	}
	buf := memory.NewBufferBytes(raw)
	data := array.NewData(arrow.FixedWidthTypes.Boolean, n, []*memory.Buffer{nil, buf}, nil, 0, 0)
	arr := array.NewBooleanData(data)
	data.Release()
	buf.Release()
	return arr, nil
}

func readStringColumnFast(cr *pqfile.ByteArrayColumnChunkReader, n int, scratch []parquet.ByteArray) (arrow.Array, bool, error) {
	capVals := min(n, fastReadInitialCap)
	offsetsRaw := make([]byte, (capVals+1)*4)
	var dataRaw []byte
	offset := 0
	totalBytes := 0
	for offset < n {
		want := min(n-offset, len(scratch))
		_, read, err := cr.ReadBatch(int64(want), scratch[:want], nil, nil)
		if err != nil {
			return nil, false, err
		}
		if read == 0 {
			break
		}
		if offset+read > capVals {
			nextCap := capVals
			for nextCap < offset+read {
				nextCap = min(n, nextCap*2)
			}
			nextOffsets := make([]byte, (nextCap+1)*4)
			copy(nextOffsets, offsetsRaw)
			offsetsRaw = nextOffsets
			capVals = nextCap
		}
		batchBytes := 0
		for i := 0; i < read; i++ {
			batchBytes += len(scratch[i])
		}
		if totalBytes > math.MaxInt32-batchBytes {
			return nil, true, nil
		}
		if dataRaw == nil && batchBytes > 0 {
			dataRaw = make([]byte, 0, max(batchBytes, min(n, 64)*16))
		}
		for i := 0; i < read; i++ {
			b := scratch[i]
			dataRaw = append(dataRaw, b...)
			totalBytes += len(b)
			binary.LittleEndian.PutUint32(offsetsRaw[(offset+i+1)*4:], uint32(totalBytes))
		}
		offset += read
	}
	if offset != n {
		return nil, false, arrow.ErrInvalid
	}
	offsetsBuf := memory.NewBufferBytes(offsetsRaw)
	dataBuf := memory.NewBufferBytes(dataRaw)
	data := array.NewData(arrow.BinaryTypes.String, n, []*memory.Buffer{nil, offsetsBuf, dataBuf}, nil, 0, 0)
	arr := array.NewStringData(data)
	data.Release()
	offsetsBuf.Release()
	dataBuf.Release()
	return arr, false, nil
}
