package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

func (s *TenantStore) GetIngestAttemptFailure(
	ctx context.Context,
	ownerID string,
	tenantID string,
	source string,
	collectorID string,
	batchID string,
) (IngestBatchRecord, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return IngestBatchRecord{}, err
	}
	source = strings.TrimSpace(source)
	collectorID = strings.TrimSpace(collectorID)
	batchID = strings.TrimSpace(batchID)
	if source == "" || collectorID == "" || batchID == "" {
		return IngestBatchRecord{}, fmt.Errorf("source, collector_id, and batch_id are required")
	}
	record, _, err := s.loadIngestRecordWithMeta(
		ctx,
		s.ingestAttemptFailureKey(tenantID, ownerID, source, collectorID, batchID),
	)
	if err != nil {
		return IngestBatchRecord{}, err
	}
	if err := validateIngestAttempt(record, tenantID, source, collectorID, batchID, false); err != nil {
		return IngestBatchRecord{}, err
	}
	request := IngestRequest{Source: source, CollectorID: collectorID, BatchID: batchID}
	resolved, err := s.ingestAttemptResolved(ctx, ownerID, tenantID, request, record.StartedAt, record.FinishedAt)
	if err != nil {
		return IngestBatchRecord{}, err
	}
	if resolved {
		return IngestBatchRecord{}, ErrNotFound
	}
	return record, nil
}

func validateIngestAttempt(record IngestBatchRecord, tenantID, source, collectorID, batchID string, resolution bool) error {
	if record.TenantID != tenantID ||
		record.Request.Source != source ||
		record.Request.CollectorID != collectorID ||
		record.Result.BatchID != batchID ||
		(record.Result.Failed == 0) != resolution ||
		(resolution && !record.Result.Skipped) ||
		record.Result.Applied != 0 {
		return fmt.Errorf(
			"ingest attempt identity mismatch for tenant %q source %q collector %q batch %q",
			tenantID, source, collectorID, batchID,
		)
	}
	return nil
}

func (s *TenantStore) ingestAttemptResolved(ctx context.Context, ownerID, tenantID string, request IngestRequest, started, finished time.Time) (bool, error) {
	key := s.ingestAttemptResolutionKey(tenantID, ownerID, request.Source, request.CollectorID, request.BatchID)
	record, _, err := s.loadIngestRecordWithMeta(withExpectedObjectNotFound(ctx), key)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := validateIngestAttempt(record, tenantID, request.Source, request.CollectorID, request.BatchID, true); err != nil {
		return false, err
	}
	// Resolution wins a tie with a failure for the same acceptance.
	return !ingestAttemptAfter(started, finished, record.StartedAt, record.FinishedAt), nil
}

// Recovery changes the completion time, but not the acceptance order.
// Keep the old completion-time ordering for legacy records without a start.
func ingestAttemptAfter(start, finish, otherStart, otherFinish time.Time) bool {
	if !start.IsZero() && !otherStart.IsZero() {
		return start.After(otherStart)
	}
	return finish.After(otherFinish)
}

func (s *TenantStore) PersistIngestAttemptFailure(
	ctx context.Context,
	ownerID string,
	tenantID string,
	request IngestRequest,
	result IngestResult,
	started time.Time,
	finished time.Time,
) error {
	if result.Failed == 0 || result.Applied != 0 {
		return fmt.Errorf("ingest attempt failure must be terminally failed")
	}
	return s.putIngestAttempt(ctx, ownerID, tenantID, request, compactIngestAttemptFailure(result), started, finished)
}

func (s *TenantStore) ResolveIngestAttemptFailure(
	ctx context.Context,
	ownerID string,
	tenantID string,
	request IngestRequest,
	result IngestResult,
	started time.Time,
	finished time.Time,
) error {
	if result.Failed > 0 && result.Applied == 0 {
		return fmt.Errorf("resolved ingest attempt must not be terminally failed")
	}
	// A newly accepted exact replay keeps the original successful receipt.
	// Keep its acceptance time here even if no failure has arrived yet: a
	// delayed orphan can still publish an older conflict after a restart.
	resolved := IngestResult{BatchID: request.BatchID, Skipped: true}
	if err := s.putIngestAttempt(ctx, ownerID, tenantID, request, resolved, started, finished); err != nil {
		return err
	}
	// Older writers read only failure records. Retire an obsolete one when
	// possible, but never delete a concurrent replacement unconditionally.
	key := s.ingestAttemptFailureKey(tenantID, ownerID, request.Source, request.CollectorID, request.BatchID)
	existing, meta, err := s.loadIngestRecordWithMeta(withExpectedObjectNotFound(ctx), key)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := validateIngestAttempt(existing, tenantID, request.Source, request.CollectorID, request.BatchID, false); err != nil {
		return err
	}
	if meta.ETag == "" || ingestAttemptAfter(existing.StartedAt, existing.FinishedAt, started, finished) {
		return nil
	}
	err = s.Objects.DeleteConditional(withExpectedObjectNotFound(ctx), key, PutCondition{IfMatch: meta.ETag})
	if errors.Is(err, ErrConditionalDeleteUnsupported) || errors.Is(err, ErrConflict) || errors.Is(err, ErrNotFound) {
		return nil
	}
	return err
}

func (s *TenantStore) putIngestAttempt(
	ctx context.Context,
	ownerID string,
	tenantID string,
	request IngestRequest,
	result IngestResult,
	started time.Time,
	finished time.Time,
) error {
	if deleted, err := s.tenantPurgeTombstoneExists(ctx, tenantID); err != nil {
		return err
	} else if deleted {
		return ErrTenantDeleted
	}
	record := IngestBatchRecord{
		TenantID: tenantID,
		Request: IngestRequest{
			Source:         request.Source,
			CollectorID:    request.CollectorID,
			BatchID:        request.BatchID,
			IdempotencyKey: request.IdempotencyKey,
		},
		Result:     result,
		StartedAt:  started,
		FinishedAt: finished,
	}
	resolution := result.Failed == 0
	key := s.ingestAttemptFailureKey(tenantID, ownerID, request.Source, request.CollectorID, request.BatchID)
	if resolution {
		key = s.ingestAttemptResolutionKey(tenantID, ownerID, request.Source, request.CollectorID, request.BatchID)
	}
	var data []byte
	for attempt := 0; attempt < s.retryCount(); attempt++ {
		existing, meta, before, err := s.loadIngestRecordWithBeforeImage(withExpectedObjectNotFound(ctx), key)
		cond := PutCondition{IfNoneMatch: true}
		if err == nil {
			if err := validateIngestAttempt(existing, tenantID, request.Source, request.CollectorID, request.BatchID, resolution); err != nil {
				return err
			}
			if !ingestAttemptAfter(started, finished, existing.StartedAt, existing.FinishedAt) {
				return nil
			}
			cond = PutCondition{IfMatch: meta.ETag}.WithBeforeImage(before, meta)
		} else if !errors.Is(err, ErrNotFound) {
			return err
		}
		if !resolution {
			resolved, err := s.ingestAttemptResolved(ctx, ownerID, tenantID, request, started, finished)
			if err != nil || resolved {
				return err
			}
		}
		if data == nil {
			data, err = encodeIngestReceipt(ctx, record, s.s3IngestOptimizations)
			if err != nil {
				return fmt.Errorf("encode ingest attempt: %w", err)
			}
		}
		if _, err := s.putTenantGenerationConditional(ctx, tenantID, key, data, cond); err == nil {
			s.markObjectKeyCached(key)
			return nil
		} else if !errors.Is(err, ErrConflict) {
			return err
		}
	}
	return fmt.Errorf("%w: ingest attempt changed while publishing", ErrConflict)
}

func compactIngestAttemptFailure(result IngestResult) IngestResult {
	compact := result
	compact.Failures = nil
	if len(result.Failures) > 0 {
		compact.Failures = []IngestFailure{{
			Index: result.Failures[0].Index,
			Error: result.Failures[0].Error,
		}}
	}
	compact.Conflicts = nil
	if len(result.Conflicts) > 0 {
		compact.Conflicts = []IngestConflict{{Message: result.Conflicts[0].Message}}
	}
	return compact
}
