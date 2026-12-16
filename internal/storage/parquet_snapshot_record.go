package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/codec"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

const snapshotRecordCodecParquet = "snapshot-record-arrow-parquet-v1"

const parquetSnapshotRecordBatchRows = 16384

func marshalParquetSnapshotRecord(ctx context.Context, record snapshotRecord) ([]byte, error) {
	return encodeParquetSnapshotRecord(ctx, record, false)
}

func encodeParquetSnapshotRecord(ctx context.Context, record snapshotRecord, compact bool) ([]byte, error) {
	if err := objectContextErr(ctx); err != nil {
		return nil, err
	}
	normalized, hash, err := normalizeSnapshotRecordForParquet(record)
	if err != nil {
		return nil, err
	}
	schema := codec.ParquetCommitArrowSchema()
	builder := array.NewRecordBuilder(parquetio.PooledAllocator(), schema)
	defer builder.Release()
	rowWriter := codec.NewParquetCommitRowWriter(builder)
	var buf bytes.Buffer
	buf.Grow(256 << 10)
	props := codec.ParquetCommitDataWriterProperties()
	if compact {
		// Restore verifies the entire snapshot across all row groups and never
		// filters on column statistics. Keep the serialized Arrow schema.
		props = parquetio.CompactNoStatsWriterProperties()
	}
	writer, err := pqarrow.NewFileWriter(schema, &buf, props, parquetio.DefaultArrowWriterProperties())
	if err != nil {
		return nil, err
	}
	defer writer.Close()
	header := graph.Commit{
		LayoutVersion: CurrentObjectLayoutVersion,
		TenantID:      normalized.TenantID,
		ID:            "snapshot-record",
		Version:       normalized.Snapshot.Version,
	}
	pending := 0
	flush := func() error {
		if err := objectContextErr(ctx); err != nil {
			return err
		}
		if pending == 0 {
			return nil
		}
		batch := builder.NewRecordBatch()
		defer batch.Release()
		pending = 0
		return writer.Write(batch)
	}
	emitRow := func(row parquetCommitRow) error {
		rowWriter.Append(normalized.TenantID, "", header, hash, row)
		pending++
		if pending == parquetSnapshotRecordBatchRows {
			return flush()
		}
		return nil
	}
	// Ordinals and the content hash span all row groups. Bound the intermediate
	// Arrow row count independently of snapshot size, including splits within an entity.
	if err := visitSnapshotRecordRows(ctx, normalized, emitRow); err != nil {
		return nil, err
	}
	if err := flush(); err != nil {
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), objectContextErr(ctx)
}

func decodeParquetSnapshotRecord(ctx context.Context, data []byte) (snapshotRecord, error) {
	return decodeParquetSnapshotRecordReader(ctx, bytes.NewReader(data))
}

func decodeParquetSnapshotRecordReader(ctx context.Context, source parquet.ReaderAtSeeker) (snapshotRecord, error) {
	if err := objectContextErr(ctx); err != nil {
		return snapshotRecord{}, err
	}
	file, err := pqfile.NewParquetReader(source)
	if err != nil {
		return snapshotRecord{}, err
	}
	defer file.Close()
	fileReader, err := pqarrow.NewFileReader(file, pqarrow.ArrowReadProperties{BatchSize: 16384}, parquetio.PooledAllocator())
	if err != nil {
		return snapshotRecord{}, err
	}
	reader, release, err := parquetio.ReadRecordReader(ctx, fileReader, nil, nil)
	if err != nil {
		return snapshotRecord{}, err
	}
	defer release()
	defer reader.Release()
	if columns := reader.Schema().NumFields(); columns < parquetCommitColumnEdgeSourceObservedAt+1 {
		return snapshotRecord{}, fmt.Errorf("parquet snapshot record has %d columns, want at least %d", columns, parquetCommitColumnEdgeSourceObservedAt+1)
	}

	var record snapshotRecord
	var expectedHash string
	maxRows := file.NumRows()
	build := codec.NewCommitBuilder(maxRows)
	rows := 0
	for reader.Next() {
		if err := objectContextErr(ctx); err != nil {
			return snapshotRecord{}, err
		}
		batch := reader.RecordBatch()
		columns, err := codec.ParquetCommitColumns(batch)
		if err != nil {
			return snapshotRecord{}, err
		}
		for i := 0; i < int(batch.NumRows()); i++ {
			rawCommitTenant := columns.RawCommitTenantIDAt(i)
			if columns.RawTenantIDAt(i) != rawCommitTenant {
				return snapshotRecord{}, fmt.Errorf("snapshot record tenant mismatch")
			}
			version := columns.VersionAt(i)
			rawHash := columns.RawContentHashAt(i)
			if rows == 0 {
				record = snapshotRecord{
					LayoutVersion: CurrentObjectLayoutVersion,
					TenantID:      strings.Clone(rawCommitTenant),
					Snapshot:      graph.Snapshot{Version: version},
				}
				expectedHash = strings.Clone(rawHash)
			} else if record.TenantID != rawCommitTenant || record.Snapshot.Version != version || expectedHash != rawHash {
				return snapshotRecord{}, fmt.Errorf("snapshot record identity mismatch")
			}
			if err := columns.ValidateOrdinals(i, maxRows, true); err != nil {
				return snapshotRecord{}, fmt.Errorf("invalid parquet snapshot ordinal: %w", err)
			}
			rowKind := columns.RawRowKindAt(i)
			switch rowKind {
			case commitRowMetadata,
				commitRowUpsertCIType, commitRowCITypeExtends, commitRowCITypeField, commitRowCITypeFieldEnum, commitRowCITypeFieldDefault, commitRowCITypeIdentity, commitRowCITypeIdentityField,
				commitRowUpsertRelationType, commitRowRelationFromKind, commitRowRelationToKind,
				commitRowUpsertEntity, commitRowUpsertEdge:
				if err := build.ApplyFromColumns(columns, i); err != nil {
					return snapshotRecord{}, err
				}
			default:
				return snapshotRecord{}, fmt.Errorf("unknown snapshot record row kind %q", rowKind)
			}
			rows++
		}
	}
	if err := reader.Err(); err != nil {
		return snapshotRecord{}, err
	}
	if err := objectContextErr(ctx); err != nil {
		return snapshotRecord{}, err
	}
	if rows == 0 {
		return snapshotRecord{}, fmt.Errorf("parquet snapshot record is empty")
	}
	for ordinal, item := range build.CITypes() {
		if ordinal < 0 || ordinal >= rows {
			return snapshotRecord{}, fmt.Errorf("invalid snapshot ci type ordinal %d", ordinal)
		}
		record.Snapshot.CITypes = codec.SetCITypeAt(record.Snapshot.CITypes, ordinal, item)
	}
	for ordinal, item := range build.Relations() {
		if ordinal < 0 || ordinal >= rows {
			return snapshotRecord{}, fmt.Errorf("invalid snapshot relation type ordinal %d", ordinal)
		}
		record.Snapshot.RelationTypes = codec.SetRelationTypeAt(record.Snapshot.RelationTypes, ordinal, item)
	}
	if record.Snapshot.RelationTypes == nil {
		record.Snapshot.RelationTypes = []graph.RelationType{}
	}
	if maxOrd := build.MaxEntityOrdinal(); maxOrd >= 0 {
		if maxOrd >= rows {
			return snapshotRecord{}, fmt.Errorf("invalid snapshot entity ordinal %d", maxOrd)
		}
		entities := make([]graph.Entity, maxOrd+1)
		for ordinal, item := range build.TakeEntities() {
			if ordinal < 0 || ordinal >= rows {
				return snapshotRecord{}, fmt.Errorf("invalid snapshot entity ordinal %d", ordinal)
			}
			entities[ordinal] = item
		}
		record.Snapshot.Entities = entities
	}
	if maxOrd := build.MaxEdgeOrdinal(); maxOrd >= 0 {
		if maxOrd >= rows {
			return snapshotRecord{}, fmt.Errorf("invalid snapshot edge ordinal %d", maxOrd)
		}
		edges := make([]graph.Edge, maxOrd+1)
		for ordinal, item := range build.TakeEdges() {
			if ordinal < 0 || ordinal >= rows {
				return snapshotRecord{}, fmt.Errorf("invalid snapshot edge ordinal %d", ordinal)
			}
			edges[ordinal] = item
		}
		record.Snapshot.Edges = edges
	}
	// Drop the intermediate builder before hashing so peak decode memory does
	// not retain both the builder and normalized snapshot simultaneously.
	build = nil
	if err := normalizeObjectAfterRead(&record, "snapshot"); err != nil {
		return snapshotRecord{}, err
	}
	hash, err := snapshotRecordContentHash(record)
	if err != nil {
		return snapshotRecord{}, err
	}
	if expectedHash == "" || expectedHash != hash {
		return snapshotRecord{}, fmt.Errorf("snapshot record content hash mismatch")
	}
	return record, objectContextErr(ctx)
}

func normalizeSnapshotRecordForParquet(record snapshotRecord) (snapshotRecord, string, error) {
	if record.normalized {
		// Compaction borrows an already-normalized immutable graph. Streaming
		// the content hash directly avoids materializing a whole-snapshot JSON
		// payload or retaining a second copy of the graph during encoding.
		record.LayoutVersion = CurrentObjectLayoutVersion
		record.Snapshot.Index = nil
		hash, err := snapshotRecordContentHash(record)
		if err != nil {
			return snapshotRecord{}, "", err
		}
		return record, hash, nil
	}
	payload, err := snapshotRecordPayloadJSON(record)
	if err != nil {
		return snapshotRecord{}, "", err
	}
	var normalized snapshotRecord
	if err := json.Unmarshal(payload, &normalized); err != nil {
		return snapshotRecord{}, "", err
	}
	if err := normalizeObjectAfterRead(&normalized, "snapshot"); err != nil {
		return snapshotRecord{}, "", err
	}
	return normalized, codec.ContentHash(payload), nil
}

func visitSnapshotRecordRows(ctx context.Context, record snapshotRecord, visit func(parquetCommitRow) error) error {
	if err := visit(parquetCommitRow{Kind: commitRowMetadata}); err != nil {
		return err
	}
	for i, ciType := range record.Snapshot.CITypes {
		if err := objectContextErr(ctx); err != nil {
			return err
		}
		rows, err := codec.CITypeRows(i, ciType)
		if err != nil {
			return err
		}
		for _, row := range rows {
			if err := visit(row); err != nil {
				return err
			}
		}
	}
	for i, relationType := range record.Snapshot.RelationTypes {
		if err := objectContextErr(ctx); err != nil {
			return err
		}
		for _, row := range codec.RelationTypeRows(i, relationType) {
			if err := visit(row); err != nil {
				return err
			}
		}
	}
	for i, entity := range record.Snapshot.Entities {
		if i&255 == 0 {
			if err := objectContextErr(ctx); err != nil {
				return err
			}
		}
		if err := codec.VisitEntityMutationRows(commitRowUpsertEntity, i, 0, entity, visit); err != nil {
			return err
		}
	}
	for i, edge := range record.Snapshot.Edges {
		if i&255 == 0 {
			if err := objectContextErr(ctx); err != nil {
				return err
			}
		}
		if err := codec.VisitEdgeMutationRows(commitRowUpsertEdge, i, edge, visit); err != nil {
			return err
		}
	}
	return nil
}
