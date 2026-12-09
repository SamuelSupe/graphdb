package storage

import (
	"bytes"
	"context"
	"fmt"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

var parquetEntityCandidateColumns = []int{
	parquetEntityColumnID,
	parquetEntityColumnShard,
	parquetEntityColumnKind,
	parquetEntityColumnSource,
	parquetEntityColumnRowKind,
	parquetEntityColumnFieldSourceSource,
	parquetEntityColumnEntitySourceSource,
}

type parquetEntityCandidateScan struct {
	IDs              map[string]struct{}
	Shards           map[string]string
	RowGroupsRead    int
	RowGroupsSkipped int
}

type parquetEntityCandidateState struct {
	baseSet  bool
	baseOK   bool
	sourceOK bool
	shard    string
}

func shouldScanParquetEntityCandidates(options EntityScanOptions) bool {
	return options.Kind != "" || options.Source != ""
}

func scanParquetEntityPageCandidates(ctx context.Context, data []byte, shard string, options EntityScanOptions, cursor scanCursor) (parquetEntityCandidateScan, error) {
	out, err := scanParquetEntityObjectCandidates(ctx, data, options)
	if err != nil {
		return out, err
	}
	out.IDs = filterParquetEntityCandidates(out, shard, cursor)
	return out, nil
}

func scanParquetEntityObjectCandidates(ctx context.Context, data []byte, options EntityScanOptions) (parquetEntityCandidateScan, error) {
	return scanParquetEntityObjectCandidatesReader(ctx, bytes.NewReader(data), options)
}

func scanParquetEntityObjectCandidatesReader(ctx context.Context, source parquet.ReaderAtSeeker, options EntityScanOptions) (parquetEntityCandidateScan, error) {
	out := parquetEntityCandidateScan{IDs: map[string]struct{}{}, Shards: map[string]string{}}
	reader, err := pqfile.NewParquetReader(source)
	if err != nil {
		return out, err
	}
	defer reader.Close()
	if reader.MetaData().Schema.NumColumns() <= parquetEntityColumnEntitySourceSource {
		return out, fmt.Errorf("parquet entity page has %d columns, want at least %d", reader.MetaData().Schema.NumColumns(), parquetEntityColumnEntitySourceSource+1)
	}

	rowGroups := parquetEntityCandidateRowGroups(reader, options)
	out.RowGroupsRead = len(rowGroups)
	out.RowGroupsSkipped = reader.NumRowGroups() - len(rowGroups)
	if len(rowGroups) == 0 {
		return out, objectContextErr(ctx)
	}
	fileReader, err := pqarrow.NewFileReader(reader, pqarrow.ArrowReadProperties{BatchSize: parquetEntityPageReadBatchSize}, memory.DefaultAllocator)
	if err != nil {
		return out, err
	}
	recordReader, release, err := parquetio.ReadRecordReader(ctx, fileReader, parquetEntityCandidateColumns, rowGroups)
	if err != nil {
		return out, err
	}
	defer release()
	defer recordReader.Release()

	states := map[string]*parquetEntityCandidateState{}
	for recordReader.Next() {
		record := recordReader.RecordBatch()
		if record.NumCols() < int64(len(parquetEntityCandidateColumns)) {
			return out, fmt.Errorf("parquet entity candidate record has %d columns, want %d", record.NumCols(), len(parquetEntityCandidateColumns))
		}
		ids, err := parquetio.StringColumn(record, 0, "entity_id")
		if err != nil {
			return out, err
		}
		shards, err := parquetio.StringColumn(record, 1, "shard")
		if err != nil {
			return out, err
		}
		kinds, err := parquetio.StringColumn(record, 2, "kind")
		if err != nil {
			return out, err
		}
		sources, err := parquetio.StringColumn(record, 3, "source")
		if err != nil {
			return out, err
		}
		rowKinds, err := parquetio.StringColumn(record, 4, "row_kind")
		if err != nil {
			return out, err
		}
		fieldSources, err := parquetio.StringColumn(record, 5, "field_source_source")
		if err != nil {
			return out, err
		}
		entitySources, err := parquetio.StringColumn(record, 6, "entity_source_source")
		if err != nil {
			return out, err
		}
		for row := 0; row < int(record.NumRows()); row++ {
			id := ids.Value(row)
			if id == "" {
				continue
			}
			state := states[id]
			if state == nil {
				id = strings.Clone(id)
				state = &parquetEntityCandidateState{}
				states[id] = state
			}
			if !state.baseSet {
				state.baseSet = true
				state.baseOK = options.Kind == "" || kinds.Value(row) == options.Kind
				state.shard = strings.Clone(shards.Value(row))
			}
			if options.Source == "" {
				state.sourceOK = true
				continue
			}
			if sources.Value(row) == options.Source {
				state.sourceOK = true
				continue
			}
			switch rowKinds.Value(row) {
			case entityPageRowSource:
				if entitySources.Value(row) == options.Source {
					state.sourceOK = true
				}
			case entityPageRowExistenceSource:
				if fieldSources.Value(row) == options.Source {
					state.sourceOK = true
				}
			}
		}
	}
	if err := recordReader.Err(); err != nil {
		return out, err
	}
	for id, state := range states {
		if state.baseOK && state.sourceOK {
			out.IDs[id] = struct{}{}
			out.Shards[id] = state.shard
		}
	}
	return out, objectContextErr(ctx)
}

func filterParquetEntityCandidates(scan parquetEntityCandidateScan, shard string, cursor scanCursor) map[string]struct{} {
	ids := make(map[string]struct{})
	for id := range scan.IDs {
		rowShard := scan.Shards[id]
		if shard != "" {
			if rowShard != "" && rowShard != shard {
				continue
			}
			if rowShard == "" && !indexShardIDMatches(id, shard) {
				continue
			}
		}
		if scanKey(shard, id) <= cursor.After {
			continue
		}
		ids[id] = struct{}{}
	}
	return ids
}

func parquetEntityCandidateRowGroups(reader *pqfile.Reader, options EntityScanOptions) []int {
	rowGroups := make([]int, 0, reader.NumRowGroups())
	for i := 0; i < reader.NumRowGroups(); i++ {
		if options.Kind != "" && !parquetRowGroupStringMayContain(reader, i, parquetEntityColumnKind, options.Kind) {
			continue
		}
		if options.Source != "" &&
			!parquetRowGroupStringMayContain(reader, i, parquetEntityColumnSource, options.Source) &&
			!parquetRowGroupStringMayContain(reader, i, parquetEntityColumnEntitySourceSource, options.Source) &&
			!parquetRowGroupStringMayContain(reader, i, parquetEntityColumnFieldSourceSource, options.Source) {
			continue
		}
		rowGroups = append(rowGroups, i)
	}
	return rowGroups
}

func parquetEntityShardRowGroups(reader *pqfile.Reader, shard string) []int {
	groups := make([]int, 0, reader.NumRowGroups())
	for i := 0; i < reader.NumRowGroups(); i++ {
		// Older pages may omit the shard value. Those rows must still be
		// decoded; missing statistics also conservatively retain the group.
		if shard == "" || parquetRowGroupStringMayContain(reader, i, parquetEntityColumnShard, shard) ||
			parquetRowGroupStringMayContain(reader, i, parquetEntityColumnShard, "") {
			groups = append(groups, i)
		}
	}
	return groups
}

func parquetRowGroupStringMayContain(reader *pqfile.Reader, rowGroup int, column int, value string) bool {
	group := reader.MetaData().RowGroup(rowGroup)
	chunk, err := group.ColumnChunk(column)
	if err != nil {
		return true
	}
	stats, err := chunk.Statistics()
	if err != nil || stats == nil || !stats.HasMinMax() {
		return true
	}
	if value == "" && stats.HasNullCount() && stats.NullCount() > 0 {
		return true
	}
	minBytes := stats.EncodeMin()
	maxBytes := stats.EncodeMax()
	minValue := string(minBytes)
	maxValue := string(maxBytes)
	// arrow-go clears Max (leaving EncodeMax()==nil -> "") when any string in the
	// column chunk exceeds DefaultMaxStatsSize (4096 B) while keeping HasMinMax()==true
	// whenever Min is set! Guard against dropped Max by treating upper bound as +infinity
	// whenever maxBytes is empty and either minBytes is non-empty or the chunk's byte
	// size proves it could hold a >DefaultMaxStatsSize string rather than all-empty "".
	if len(maxBytes) == 0 && (len(minBytes) > 0 || parquetChunkMayHaveDroppedMax(reader, chunk, column)) {
		return value >= minValue
	}
	return value >= minValue && value <= maxValue
}

// parquetChunkMayHaveDroppedMax distinguishes a legitimately all-empty string column
// (min=="", max=="") from a column where min=="" and a >DefaultMaxStatsSize (4096 B)
// string caused arrow-go to drop Max.
func parquetChunkMayHaveDroppedMax(reader *pqfile.Reader, chunk *metadata.ColumnChunkMetaData, column int) bool {
	if chunk.TotalUncompressedSize() < parquet.DefaultMaxStatsSize {
		return false
	}
	colDescr := reader.MetaData().Schema.Column(column)
	if colDescr == nil || colDescr.MaxDefinitionLevel() != 0 || colDescr.MaxRepetitionLevel() != 0 {
		return true
	}
	isPlainOnly := true
	hasPlain := false
	for _, enc := range chunk.Encodings() {
		switch enc {
		case parquet.Encodings.Plain:
			hasPlain = true
		case parquet.Encodings.RLE, parquet.Encodings.BitPacked:
		default:
			isPlainOnly = false
		}
	}
	if !hasPlain || !isPlainOnly {
		// Dictionary/delta encodings compress all-empty columns to a few bytes;
		// >= DefaultMaxStatsSize implies a potentially >4096B string whose Max was dropped.
		return true
	}
	// Pure non-nullable PLAIN ByteArray writes (4 + len(s_i)) bytes per value.
	// Any string > DefaultMaxStatsSize guarantees TotalUncompressedSize > 4*NumValues + DefaultMaxStatsSize,
	// whereas an all-empty column writes 4*NumValues + tiny page headers (<< 4096 B).
	return chunk.TotalUncompressedSize() > 4*chunk.NumValues()+parquet.DefaultMaxStatsSize
}
