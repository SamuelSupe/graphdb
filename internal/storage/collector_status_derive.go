package storage

import (
	"context"
	"errors"
	"time"
)

func (s *TenantStore) cacheCollectorStatusFromBatches(ctx context.Context, tenantID string, updates []ingestCollectorStatusUpdate) error {
	first := updates[0].request
	key := s.collectorStatusKey(tenantID, first.Source, first.CollectorID)
	if status, meta, ok := s.getCachedCollectorStatus(key); ok {
		for _, update := range updates {
			applyCollectorStatusResult(&status, tenantID, update.request, update.result, update.started, update.finished)
		}
		s.setCachedCollectorStatus(key, status, meta)
		return nil
	}
	// All receipts in this update are already visible to the cold scan.
	// All receipts in this group are already durable. Derive once, including
	// the entire group, without adding any of the following updates twice.
	status, err := s.deriveCollectorStatusFromBatches(ctx, tenantID, first.Source, first.CollectorID)
	if err != nil {
		return err
	}
	s.setCachedCollectorStatus(key, status, ObjectMeta{Key: key})
	return nil
}

func (s *TenantStore) repairCachedCollectorStatusFromBatches(ctx context.Context, tenantID string, record IngestBatchRecord) error {
	key := s.collectorStatusKey(tenantID, record.Request.Source, record.Request.CollectorID)
	status, err := s.deriveCollectorStatusFromBatches(ctx, tenantID, record.Request.Source, record.Request.CollectorID)
	if err != nil {
		return err
	}
	s.setCachedCollectorStatus(key, status, ObjectMeta{Key: key})
	return nil
}

func (s *TenantStore) deriveCollectorStatusFromBatches(ctx context.Context, tenantID string, source string, collectorID string) (CollectorStatus, error) {
	status := CollectorStatus{TenantID: tenantID, Source: source, CollectorID: collectorID}
	var latest IngestBatchRecord
	hasLatest := false
	appliedTotal := 0
	failedTotal := 0
	err := scanObjectPrefix(
		ctx,
		s.Objects,
		s.ingestBatchPrefix(tenantID, source, collectorID),
		func(objects []ObjectInfo) error {
			for _, object := range objects {
				record, _, err := s.loadIngestRecordWithMeta(
					ctx, object.Key,
				)
				if errors.Is(err, ErrNotFound) {
					continue
				}
				if err != nil {
					return err
				}
				if !collectorStatusRecordMatches(
					record, tenantID, source, collectorID,
				) {
					continue
				}
				appliedTotal += record.Result.Applied
				failedTotal += record.Result.Failed
				if !hasLatest ||
					collectorStatusRecordAfter(record, latest) {
					latest = record
					hasLatest = true
				}
			}
			return nil
		},
	)
	if err != nil {
		return status, err
	}
	if hasLatest {
		applyCollectorStatusResult(&status, tenantID, latest.Request, latest.Result, latest.StartedAt, latest.FinishedAt)
		status.AppliedTotal = appliedTotal
		status.FailedTotal = failedTotal
	}
	return status, nil
}

func collectorStatusRecordAfter(left IngestBatchRecord, right IngestBatchRecord) bool {
	leftTime, rightTime := collectorStatusRecordTime(left), collectorStatusRecordTime(right)
	if !leftTime.Equal(rightTime) {
		return leftTime.After(rightTime)
	}
	if left.Result.Version != right.Result.Version {
		return left.Result.Version > right.Result.Version
	}
	return left.Result.BatchID > right.Result.BatchID
}

func collectorStatusRecordMatches(record IngestBatchRecord, tenantID string, source string, collectorID string) bool {
	return (record.TenantID == "" || record.TenantID == tenantID) &&
		record.Request.Source == source &&
		record.Request.CollectorID == collectorID &&
		record.Result.BatchID == record.Request.BatchID
}

func collectorStatusRecordTime(record IngestBatchRecord) time.Time {
	if !record.FinishedAt.IsZero() {
		return record.FinishedAt
	}
	return record.StartedAt
}

// Once a collector has a checkpoint, GC can have removed its earlier batches.
// Continue using that checkpoint across configuration changes and restarts.
func (s *TenantStore) usesCollectorCheckpoint(ctx context.Context, tenant, source, collector string) (bool, error) {
	if s.MaterializeCollectorStatus {
		return true, nil
	}
	key := s.collectorStatusKey(tenant, source, collector)
	if _, meta, ok := s.getCachedCollectorStatus(key); ok {
		return meta.Exists, nil
	}
	meta, err := objectMeta(ctx, s.Objects, key)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return meta.Exists, err
}
