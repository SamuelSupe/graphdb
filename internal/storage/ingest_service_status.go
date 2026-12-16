package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"go.opentelemetry.io/otel/attribute"
)

// WaitCommitted skips the normal batching delay through this acceptance.
// Earlier batches still run first, and a failed attempt keeps its retry delay.
func (s *IngestService) WaitCommitted(ctx context.Context, acceptance IngestAcceptance) (IngestResult, error) {
	return s.Wait(ctx, acceptance)
}

// Wait returns a completed outcome or stops when the caller or service stops.
// A service error does not revoke durable acceptance; recovery can still finish
// the batch. Already completed outcomes remain available after shutdown.
func (s *IngestService) Wait(ctx context.Context, acceptance IngestAcceptance) (result IngestResult, err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.ingest.wait_committed",
		attribute.Int64("graphdb.ingest.wait.accepted_lsn", int64(acceptance.acceptedLSN)),
		attribute.String("graphdb.ingest.wait.record_id", acceptance.recordID),
	)
	pending := acceptance.pending
	phase := "validate"
	defer func() {
		if span.IsRecording() {
			attrs, links := s.ingestWaitCommittedProgress(pending)
			span.SetAttributes(attrs...)
			for _, link := range links {
				span.AddLink(link)
			}
		}
		span.SetAttributes(
			attribute.String("graphdb.ingest.wait.phase", phase),
			attribute.Bool("graphdb.ingest.wait.timed_out", errors.Is(err, context.DeadlineExceeded)),
			attribute.Bool("graphdb.ingest.wait.canceled", errors.Is(err, context.Canceled)),
			attribute.Int64("graphdb.ingest.wait.result_version", result.Version),
		)
		endStorageSpan(span, err)
	}()
	if acceptance.completion == nil || pending == nil || pending.envelope.RecordID != acceptance.recordID {
		return IngestResult{}, fmt.Errorf("invalid ingest acceptance")
	}
	// Target the acceptance itself. A tenant-wide wake while this record is
	// already in flight would also force the next, unrelated queue to flush.
	select {
	case <-acceptance.completion:
	default:
		phase = "force_flush"
		_, forceSpan := startStorageSpan(ctx, "graphdb.storage.ingest.wait_committed.force_flush",
			tenantTraceAttr(pending.envelope.TenantID),
			attribute.Int64("graphdb.ingest.wait.accepted_lsn", int64(acceptance.acceptedLSN)),
		)
		select {
		case <-acceptance.completion:
		case s.forceCh <- ingestForceRequest{tenantID: pending.envelope.TenantID, throughLSN: pending.acceptedLSN, pending: pending}:
		case <-ctx.Done():
			err = ctx.Err()
		case <-s.runCtx.Done():
			// Preserve the existing completion/fatal-error handling below.
		}
		endStorageSpan(forceSpan, err)
		if err != nil {
			return IngestResult{}, err
		}
	}
	phase = "wait_completion"
	_, waitSpan := startStorageSpan(ctx, "graphdb.storage.ingest.wait_committed.wait_completion")
	select {
	case <-acceptance.completion:
	case <-ctx.Done():
		err = ctx.Err()
		endStorageSpan(waitSpan, err)
		return IngestResult{}, err
	case <-s.runCtx.Done():
		select {
		case <-acceptance.completion:
		default:
			s.mu.Lock()
			err := s.fatalErr
			s.mu.Unlock()
			if err == nil {
				err = ErrIngestWALClosed
			}
			endStorageSpan(waitSpan, err)
			return IngestResult{}, err
		}
	}
	endStorageSpan(waitSpan, nil)
	phase = "validate_completion"
	if pending == nil || pending.envelope.RecordID != acceptance.recordID {
		return IngestResult{}, fmt.Errorf("invalid ingest acceptance")
	}
	s.mu.RLock()
	result, err = pending.result, pending.err
	s.mu.RUnlock()
	phase = "completed"
	return copyIngestResult(result), err
}

func copyIngestResult(result IngestResult) IngestResult {
	result.Failures = slices.Clone(result.Failures)
	result.Conflicts = slices.Clone(result.Conflicts)
	for i := range result.Conflicts {
		conflict := &result.Conflicts[i]
		conflict.ExistingValue = graph.CopyFieldValue(conflict.ExistingValue)
		conflict.IncomingValue = graph.CopyFieldValue(conflict.IncomingValue)
	}
	return result
}

func (s *IngestService) Status(ctx context.Context, tenantID string, source string, collectorID string, batchID string) (IngestBatchStatus, error) {
	key := ingestStatusKey(tenantID, source, collectorID, batchID)
	s.mu.Lock()
	// Polls racing the final group PUT can share its completion. Never
	// force a flush or infer a terminal status from an in-flight append.
	// On timeout return the ordinary pending view. After completion fall
	// through to durable receipt and failure ordering, including replays.
	if p := s.activeByStatus[key]; p != nil && p.finalizing && p.state == IngestStatePrepared {
		s.mu.Unlock()
		const window = 50 * time.Millisecond
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > window {
			timer := time.NewTimer(window)
			select {
			case <-p.done:
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return IngestBatchStatus{}, ctx.Err()
			}
			timer.Stop()
		}
		s.mu.Lock()
	}
	if pending := s.activeByStatus[key]; pending != nil {
		pending.statusRequested = true
		status := statusFromPending(pending, s.config.OwnerID, s.config.WAL.Durability)
		if s.config.Observer != nil {
			s.config.Observer.RecordIngestQueueCache("hit")
		}
		s.mu.Unlock()
		return status, nil
	}
	s.mu.Unlock()
	var record IngestBatchRecord
	err := ErrNotFound
	if ValidateIngestStorageIdentifiers(IngestRequest{Source: source, CollectorID: collectorID, BatchID: batchID}) == nil {
		record, err = s.batchForStatus(ctx, tenantID, source, collectorID, batchID)
	}
	if err != nil && !errors.Is(err, ErrNotFound) {
		return IngestBatchStatus{}, err
	}
	failureStore, durableFailures := s.store.(ingestAttemptFailureStore)
	if durableFailures && (err != nil || record.Result.Failed != 0 || !s.noAttemptFailures(ctx, tenantID, source, record.StartedAt, false)) {
		failure, failureErr := failureStore.GetIngestAttemptFailure(
			ctx, s.config.OwnerID, tenantID, source, collectorID, batchID,
		)
		if failureErr != nil && !errors.Is(failureErr, ErrNotFound) {
			return IngestBatchStatus{}, failureErr
		}
		if failureErr == nil && (errors.Is(err, ErrNotFound) ||
			!ingestAttemptAfter(record.StartedAt, record.FinishedAt, failure.StartedAt, failure.FinishedAt)) {
			return ingestBatchStatusFromRecord(
				s.config.OwnerID, tenantID, source, collectorID, batchID,
				failure, IngestStateFailed,
			), nil
		}
	}
	if err != nil {
		return IngestBatchStatus{}, err
	}
	state := IngestStateCommitted
	if record.Result.Failed > 0 && record.Result.Applied == 0 {
		state = IngestStateFailed
	}
	return ingestBatchStatusFromRecord(
		s.config.OwnerID, tenantID, source, collectorID, batchID,
		record, state,
	), nil
}

// IngestBatchStatusFromRecord converts a persisted IngestBatchRecord into the
// canonical IngestBatchStatus contract returned by GET /v1/ingest/batches/...
// across both WAL-backed writers and reader / direct-mode nodes.
func IngestBatchStatusFromRecord(
	ownerID string,
	tenantID string,
	source string,
	collectorID string,
	batchID string,
	record IngestBatchRecord,
) IngestBatchStatus {
	state := IngestStateCommitted
	if record.Result.Failed > 0 && record.Result.Applied == 0 {
		state = IngestStateFailed
	}
	return ingestBatchStatusFromRecord(ownerID, tenantID, source, collectorID, batchID, record, state)
}

func ingestBatchStatusFromRecord(
	ownerID string,
	tenantID string,
	source string,
	collectorID string,
	batchID string,
	record IngestBatchRecord,
	state string,
) IngestBatchStatus {
	result := copyIngestResult(record.Result)
	return IngestBatchStatus{
		WriterID:    ownerID,
		TenantID:    tenantID,
		Source:      source,
		CollectorID: collectorID,
		BatchID:     batchID,
		State:       state,
		Durability:  "durable",
		AcceptedAt:  record.StartedAt,
		FinishedAt:  record.FinishedAt,
		Result:      &result,
	}
}

func (s *IngestService) Readiness() IngestServiceReadiness {
	s.mu.Lock()
	defer s.mu.Unlock()
	status := IngestServiceReadiness{
		WriterID:     s.config.OwnerID,
		Ready:        !s.closed && s.fatalErr == nil,
		Writable:     !s.closed && s.fatalErr == nil && !s.walFull && s.queueWritableLocked(),
		Recovered:    true,
		Pending:      len(s.active),
		PendingBytes: s.pendingBytes,
		LastError:    s.lastError,
	}
	// Renewal runs independently of Accept and flush. An idle shard can
	// lose its lease before a request propagates the failure to the service.
	if status.Ready && s.wal != nil {
		err := s.wal.currentError()
		if err == nil {
			err = s.wal.leaseExpiredError()
		}
		if err != nil {
			status.Ready, status.Writable = false, false
			status.LastError = ErrIngestWALFailed.Error()
			if errors.Is(err, ErrLeaseHeld) {
				status.LastError = errIngestWALLeaseLost.Error()
			}
		}
	}
	status.Oldest = s.oldestPending
	for _, pending := range s.active {
		if status.LastError == "" && pending.state == IngestStateRetrying && pending.err != nil {
			status.LastError = pending.err.Error()
		}
	}
	return status
}

func (s *IngestService) WriterID() string {
	return s.config.OwnerID
}

func (s *IngestService) ObserveMetrics() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.observeQueueLocked()
}

func acceptanceFromPending(pending *ingestPending, ownerID string, durability string) IngestAcceptance {
	reportedDurability := "memory"
	if durability == IngestWALDurabilitySync {
		reportedDurability = "durable"
	}
	return IngestAcceptance{
		WriterID:       ownerID,
		BatchID:        pending.envelope.Request.BatchID,
		Source:         pending.envelope.Request.Source,
		CollectorID:    pending.envelope.Request.CollectorID,
		State:          pending.state,
		Durability:     reportedDurability,
		AcceptedAt:     pending.envelope.AcceptedAt,
		EstimatedFlush: pending.estimated,
		acceptedLSN:    pending.acceptedLSN,
		recordID:       pending.envelope.RecordID,
		completion:     pending.done,
		pending:        pending,
	}
}

func statusFromPending(pending *ingestPending, ownerID string, durability string) IngestBatchStatus {
	reportedDurability := "memory"
	if durability == IngestWALDurabilitySync {
		reportedDurability = "durable"
	}
	status := IngestBatchStatus{
		WriterID:        ownerID,
		TenantID:        pending.envelope.TenantID,
		Source:          pending.envelope.Request.Source,
		CollectorID:     pending.envelope.Request.CollectorID,
		BatchID:         pending.envelope.Request.BatchID,
		State:           pending.state,
		Durability:      reportedDurability,
		AcceptedLSN:     pending.acceptedLSN,
		AcceptedAt:      pending.envelope.AcceptedAt,
		EstimatedFlush:  pending.estimated,
		FinishedAt:      pending.finishedAt,
		RecoveryPending: pending.state != IngestStateCommitted && pending.state != IngestStateFailed,
	}
	if pending.state == IngestStateCommitted || pending.state == IngestStateFailed {
		result := copyIngestResult(pending.result)
		status.Result = &result
	}
	if pending.err != nil {
		status.LastError = pending.err.Error()
	}
	return status
}

func ingestRequestIdentity(tenantID string, request IngestRequest) string {
	key := request.BatchID
	kind := "batch"
	if request.IdempotencyKey != "" {
		key = request.IdempotencyKey
		kind = "idempotency"
	}
	return tenantID + "\x00" + request.Source + "\x00" + request.CollectorID + "\x00" + kind + "\x00" + key
}

func ingestRecordID(identity string) string {
	sum := sha256.Sum256([]byte(identity))
	return hex.EncodeToString(sum[:])
}

func ingestStatusKey(tenantID string, source string, collectorID string, batchID string) string {
	return tenantID + "\x00" + source + "\x00" + collectorID + "\x00" + batchID
}
