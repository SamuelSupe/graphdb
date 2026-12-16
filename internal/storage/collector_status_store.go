package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

type ingestCollectorStatusUpdate struct {
	request       IngestRequest
	result        IngestResult
	started       time.Time
	finished      time.Time
	alreadyStored bool
	recovering    bool
}

func (s *TenantStore) saveCollectorStatusBatch(
	ctx context.Context,
	tenantID string,
	updates []ingestCollectorStatusUpdate,
) error {
	return s.saveCollectorStatusAfterReceipt(ctx, tenantID, updates, nil)
}

func (s *TenantStore) saveCollectorStatusAfterReceipt(ctx context.Context, tenantID string, updates []ingestCollectorStatusUpdate, releasePublication func()) error {
	if len(updates) == 0 {
		return nil
	}
	first := updates[0]
	for _, update := range updates[1:] {
		if update.request.Source != first.request.Source || update.request.CollectorID != first.request.CollectorID {
			return fmt.Errorf("collector status batch contains multiple collectors")
		}
	}
	unlock, err := s.lockCollectorStatus(ctx, tenantID, first.request.Source, first.request.CollectorID)
	if err != nil {
		return err
	}
	defer unlock()
	checkpointed, err := s.usesCollectorCheckpoint(ctx, tenantID, first.request.Source, first.request.CollectorID)
	if err != nil {
		return err
	}
	if !checkpointed {
		return s.cacheCollectorStatusFromBatches(ctx, tenantID, updates)
	}
	key := s.collectorStatusKey(tenantID, first.request.Source, first.request.CollectorID)
	for attempt := 0; attempt < s.retryCount(); attempt++ {
		status, meta, ok := s.getCachedCollectorStatus(key)
		migrated := false
		if !ok {
			var err error
			status, meta, migrated, err = s.ensureMaterializedCollectorStatus(ctx, tenantID, first.request.Source, first.request.CollectorID)
			if err != nil {
				return err
			}
		}
		if migrated {
			return nil
		}
		// A cold migration scans every visible receipt. Keep publication
		// serialized until it has finished, so the scan cannot include a
		// successor. A warm update retains the collector lock and writer pin.
		if releasePublication != nil && meta.Exists {
			releasePublication()
			releasePublication = nil
		}
		previousStatus := status
		if !applyCollectorUpdates(&status, tenantID, updates) {
			return nil
		}
		if nextMeta, err := s.putCollectorStatusWithPrevious(ctx, key, status, &previousStatus, meta); err == nil {
			s.setCachedCollectorStatus(key, status, nextMeta)
			return nil
		} else if !errors.Is(err, ErrConflict) {
			return err
		}
		s.deleteCachedCollectorStatus(key)
		if attempt+1 >= s.retryCount() {
			break
		}
		if err := retryDelay(ctx, attempt); err != nil {
			return err
		}
	}
	return fmt.Errorf(
		"%w: collector status for source %q collector %q changed while publishing batch",
		ErrConflict, first.request.Source, first.request.CollectorID,
	)
}

func (s *TenantStore) repairCollectorStatusAfterSkip(ctx context.Context, tenantID string, record IngestBatchRecord) error {
	unlock, err := s.lockCollectorStatus(ctx, tenantID, record.Request.Source, record.Request.CollectorID)
	if err != nil {
		return err
	}
	defer unlock()
	checkpointed, err := s.usesCollectorCheckpoint(ctx, tenantID, record.Request.Source, record.Request.CollectorID)
	if err != nil {
		return err
	}
	if !checkpointed {
		return s.repairCachedCollectorStatusFromBatches(ctx, tenantID, record.Request)
	}
	request := record.Request
	result := record.Result
	key := s.collectorStatusKey(tenantID, request.Source, request.CollectorID)
	for attempt := 0; attempt < s.retryCount(); attempt++ {
		status, meta, migrated, err := s.ensureMaterializedCollectorStatus(ctx, tenantID, request.Source, request.CollectorID)
		if err != nil {
			return err
		}
		if migrated || collectorStatusCoversResult(status, result) || !collectorStatusCanRepairSkippedResult(status, meta, result) {
			return nil
		}
		previousStatus := status
		applyCollectorStatusResult(&status, tenantID, request, result, record.StartedAt, record.FinishedAt)
		if nextMeta, err := s.putCollectorStatusWithPrevious(ctx, key, status, &previousStatus, meta); err == nil {
			s.setCachedCollectorStatus(key, status, nextMeta)
			return nil
		} else if !errors.Is(err, ErrConflict) {
			return err
		}
		if attempt+1 >= s.retryCount() {
			break
		}
		if err := retryDelay(ctx, attempt); err != nil {
			return err
		}
	}
	return fmt.Errorf("%w: collector status for source %q collector %q changed while repairing skipped ingest", ErrConflict, request.Source, request.CollectorID)
}

func collectorStatusCoversResult(status CollectorStatus, result IngestResult) bool {
	return status.LastBatchID == result.BatchID && status.LastVersion == result.Version
}

func collectorStatusCanRepairSkippedResult(status CollectorStatus, meta ObjectMeta, result IngestResult) bool {
	if !meta.Exists {
		return true
	}
	if result.Version <= 0 {
		return false
	}
	return status.LastVersion < result.Version
}

func (s *TenantStore) GetCollectorStatus(ctx context.Context, tenantID string, source string, collectorID string) (CollectorStatus, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return CollectorStatus{}, err
	}
	source = strings.TrimSpace(source)
	collectorID = strings.TrimSpace(collectorID)
	if source == "" || collectorID == "" {
		return CollectorStatus{}, fmt.Errorf("source and collector_id are required")
	}

	if s.ReadOnly {
		// Only a writer can serialize a migration with in-flight receipt
		// groups. A reader must not install a partial checkpoint, or keep
		// a sliding-TTL cache that another process cannot invalidate.
		status, meta, err := s.loadCollectorStatusWithMeta(ctx, tenantID, source, collectorID)
		if err != nil || meta.Exists {
			return status, err
		}
		derived, err := s.deriveCollectorStatusFromBatches(ctx, tenantID, source, collectorID)
		if err != nil {
			return CollectorStatus{}, err
		}
		// A concurrent migration may have let GC retire part of the scan.
		status, meta, err = s.loadCollectorStatusWithMeta(ctx, tenantID, source, collectorID)
		if err != nil || meta.Exists {
			return status, err
		}
		return derived, nil
	}

	key := s.collectorStatusKey(tenantID, source, collectorID)
	if status, _, ok := s.getCachedCollectorStatus(key); ok {
		return status, nil
	}
	// A cold read may install the first checkpoint. Do not freeze a
	// partial group or race another scan while receipts are being stored.
	unlockBatch, err := s.lockReceiptPublication(ctx, tenantID)
	if err != nil {
		return CollectorStatus{}, err
	}
	defer unlockBatch()
	unlock, err := s.lockCollectorStatus(ctx, tenantID, source, collectorID)
	if err != nil {
		return CollectorStatus{}, err
	}
	defer unlock()
	if status, _, ok := s.getCachedCollectorStatus(key); ok {
		return status, nil
	}
	checkpointed, err := s.usesCollectorCheckpoint(ctx, tenantID, source, collectorID)
	if err != nil {
		return CollectorStatus{}, err
	}
	if !checkpointed {
		status, err := s.deriveCollectorStatusFromBatches(ctx, tenantID, source, collectorID)
		if err == nil {
			s.setCachedCollectorStatus(key, status, ObjectMeta{Key: key})
		}
		return status, err
	}
	status, _, _, err := s.ensureMaterializedCollectorStatus(ctx, tenantID, source, collectorID)
	return status, err
}

func (s *TenantStore) loadCollectorStatusWithMeta(ctx context.Context, tenantID string, source string, collectorID string) (CollectorStatus, ObjectMeta, error) {
	key := s.collectorStatusKey(tenantID, source, collectorID)
	data, meta, err := s.Objects.GetWithMeta(ctx, key)
	if errors.Is(err, ErrNotFound) {
		return CollectorStatus{TenantID: tenantID, Source: source, CollectorID: collectorID}, ObjectMeta{Key: key}, nil
	}
	if err != nil {
		return CollectorStatus{}, ObjectMeta{}, err
	}
	if !isParquetBytes(data) {
		return CollectorStatus{}, ObjectMeta{}, fmt.Errorf("unsupported collector status %q: only parquet collector status records are readable", key)
	}
	status, err := decodeParquetCollectorStatus(ctx, data)
	if err != nil {
		return CollectorStatus{}, ObjectMeta{}, err
	}
	if status.TenantID != tenantID || status.Source != source || status.CollectorID != collectorID {
		return CollectorStatus{}, ObjectMeta{}, fmt.Errorf("collector status identity mismatch for tenant %q source %q collector %q", tenantID, source, collectorID)
	}
	return status, meta, nil
}

// Prefer the exact object bytes when an older writer used a different
// Parquet encoding. A cache miss must not introduce a remote read.
func (s *TenantStore) collectorBeforeImage(ctx context.Context, key string, previous CollectorStatus, meta ObjectMeta) ([]byte, error) {
	if s.s3IngestOptimizations && meta.Exists && meta.ETag != "" {
		if cache := FindWriterObjectCache(s.Objects); cache != nil {
			data, cached, hasMeta, hit, err := cache.getReadOnlyDataWithMeta(key)
			if err == nil && hit && hasMeta && cached.Exists && cached.ETag == meta.ETag && len(data) > 0 {
				return data, nil
			}
		}
	}
	return s.encodeCollectorStatus(ctx, previous)
}

func (s *TenantStore) putCollectorStatusWithMeta(ctx context.Context, key string, status CollectorStatus, meta ObjectMeta) (ObjectMeta, error) {
	return s.putCollectorStatusWithPrevious(ctx, key, status, nil, meta)
}

func (s *TenantStore) putCollectorStatusWithPrevious(ctx context.Context, key string, status CollectorStatus, previous *CollectorStatus, meta ObjectMeta) (ObjectMeta, error) {
	data, err := s.encodeCollectorStatus(ctx, status)
	if err != nil {
		return ObjectMeta{}, err
	}
	condition := PutCondition{}
	if meta.Exists {
		condition.IfMatch = meta.ETag
		if previous != nil && !s.coordFencedControlKey(status.TenantID, key) {
			if prevBytes, encErr := s.collectorBeforeImage(ctx, key, *previous, meta); encErr == nil {
				condition = condition.WithBeforeImage(prevBytes, meta)
			}
		}
	} else {
		condition.IfNoneMatch = true
	}
	return s.putTenantConditionalIfBound(ctx, status.TenantID, key, data, condition)
}

func applyCollectorUpdates(status *CollectorStatus, tenantID string, updates []ingestCollectorStatusUpdate) bool {
	changed := false
	for _, update := range updates {
		if update.recovering && update.result.Version <= status.LastVersion {
			// A reader can have migrated a partial history between attempts.
			// Add only a receipt that was actually missing. Keep the newer
			// cursor, including when the prior checkpoint CAS response was lost.
			if !update.alreadyStored {
				status.AppliedTotal += update.result.Applied
				status.FailedTotal += update.result.Failed
				changed = true
			}
			continue
		}
		if !collectorStatusCoversResult(*status, update.result) {
			applyCollectorStatusResult(status, tenantID, update.request, update.result, update.started, update.finished)
			changed = true
		}
	}
	return changed
}

func applyCollectorStatusResult(status *CollectorStatus, tenantID string, request IngestRequest, result IngestResult, started time.Time, finished time.Time) {
	status.TenantID = tenantID
	status.Source = request.Source
	status.CollectorID = request.CollectorID
	status.LastBatchID = result.BatchID
	status.LastCursor = request.Cursor
	status.LastVersion = result.Version
	status.LastStartedAt = started
	status.LastFinishedAt = finished
	status.AppliedTotal += result.Applied
	status.FailedTotal += result.Failed
	status.LastError = firstFailure(result)
}

func firstFailure(result IngestResult) string {
	if result.Failed > 0 && len(result.Failures) > 0 {
		return result.Failures[0].Error
	}
	return ""
}

// Only the receipt phase can expose a partial group. Keep this separate
// from the WAL planning lock so publication hooks can read the prior cursor.
func (s *TenantStore) lockReceiptPublication(ctx context.Context, tenantID string) (func(), error) {
	return s.lockTenantContext(ctx, "\x00ingest-metadata:"+tenantID, true)
}

func (s *TenantStore) lockCollectorStatus(ctx context.Context, tenantID, source, collectorID string) (func(), error) {
	// Metadata finalization runs after the graph lock is released. Use the
	// existing bounded lock queue with a namespace no valid tenant can occupy.
	return s.lockTenantContext(ctx, "\x00collector:"+s.collectorStatusKey(tenantID, source, collectorID), true)
}
