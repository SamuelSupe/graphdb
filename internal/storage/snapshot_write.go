package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/codec"
)

func (s *TenantStore) putSnapshotRecordIfAbsentOrEquivalent(ctx context.Context, key string, record snapshotRecord) error {
	data, err := encodeParquetSnapshotRecord(ctx, record, s.s3IndexOptimizations)
	if err != nil {
		return err
	}
	if _, err := s.Objects.PutConditional(ctx, key, data, PutCondition{IfNoneMatch: true}); err == nil {
		return nil
	} else if !errors.Is(err, ErrConflict) {
		return err
	}
	existing, meta, err := s.Objects.GetWithMeta(ctx, key)
	if err != nil {
		return err
	}
	if bytes.Equal(existing, data) {
		return nil
	}
	if snapshotRecordEquivalent(ctx, existing, key, record) {
		return s.putBytesWithMeta(ctx, key, data, meta)
	}
	return fmt.Errorf("%w: object %q already exists with different content", ErrConflict, key)
}

func (s *TenantStore) loadSnapshotRecord(ctx context.Context, key string) (snapshotRecord, error) {
	data, err := s.Objects.Get(ctx, key)
	if err != nil {
		return snapshotRecord{}, err
	}
	return decodeSnapshotRecordObject(ctx, data)
}

// Validate identity before using a flat snapshot, including when an older
// candidate is discovered by listing and has no current manifest reference.
func (s *TenantStore) loadTenantSnapshotRecord(ctx context.Context, tenantID, key string) (snapshotRecord, error) {
	if err := s.validateTenantObjectKey(tenantID, key); err != nil {
		return snapshotRecord{}, err
	}
	record, err := s.loadSnapshotRecord(ctx, key)
	if err != nil {
		return snapshotRecord{}, err
	}
	if record.TenantID != "" && record.TenantID != tenantID {
		return snapshotRecord{}, fmt.Errorf("snapshot tenant mismatch: key tenant %q object %q contains tenant %q", tenantID, key, record.TenantID)
	}
	if err := validateSnapshotObjectIdentity(key, record.Snapshot); err != nil {
		return snapshotRecord{}, err
	}
	return record, nil
}

func decodeSnapshotRecordObject(ctx context.Context, data []byte) (snapshotRecord, error) {
	if !isParquetBytes(data) {
		return snapshotRecord{}, fmt.Errorf("unsupported snapshot record: only parquet snapshots are readable")
	}
	return decodeParquetSnapshotRecord(ctx, data)
}

func snapshotRecordEquivalent(ctx context.Context, existing []byte, key string, want snapshotRecord) bool {
	got, err := decodeSnapshotRecordObject(ctx, existing)
	if err != nil {
		return false
	}
	if got.TenantID != "" && got.TenantID != want.TenantID {
		return false
	}
	if err := validateSnapshotObjectIdentity(key, got.Snapshot); err != nil {
		return false
	}
	gotGraph, err := graph.FromSnapshot(got.Snapshot)
	if err != nil {
		return false
	}
	wantGraph, err := graph.FromSnapshot(want.Snapshot)
	if err != nil {
		return false
	}
	return reflect.DeepEqual(gotGraph.Snapshot(), wantGraph.Snapshot())
}

func snapshotRecordPayloadJSON(record snapshotRecord) ([]byte, error) {
	record.LayoutVersion = CurrentObjectLayoutVersion
	record.Snapshot.Index = nil
	if record.Snapshot.Entities == nil {
		record.Snapshot.Entities = []graph.Entity{}
	}
	if record.Snapshot.RelationTypes == nil {
		record.Snapshot.RelationTypes = []graph.RelationType{}
	}
	if record.Snapshot.Edges == nil {
		record.Snapshot.Edges = []graph.Edge{}
	}
	return json.Marshal(legacySnapshotRecordWire(record))
}

func snapshotRecordContentHash(record snapshotRecord) (string, error) {
	record.LayoutVersion = CurrentObjectLayoutVersion
	record.Snapshot.Index = nil
	if record.Snapshot.Entities == nil {
		record.Snapshot.Entities = []graph.Entity{}
	}
	if record.Snapshot.RelationTypes == nil {
		record.Snapshot.RelationTypes = []graph.RelationType{}
	}
	if record.Snapshot.Edges == nil {
		record.Snapshot.Edges = []graph.Edge{}
	}
	return codec.HashJSON(legacySnapshotRecordWire(record))
}
