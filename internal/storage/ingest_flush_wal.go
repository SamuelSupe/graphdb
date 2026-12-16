package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"
)

func (s *IngestService) appendTerminalBatch(items []*ingestPending, results []IngestResult) (int, error) {
	retryItems, err := s.appendTerminalBatchPending(items, results)
	return len(items) - len(retryItems), err
}

func (s *IngestService) appendTerminalBatchPending(items []*ingestPending, results []IngestResult) ([]*ingestPending, error) {
	return s.appendTerminalBatchPendingWithOptions(items, results, false)
}

func (s *IngestService) persistIngestAttempt(ctx context.Context, pending *ingestPending, result IngestResult, finished time.Time) error {
	env := &pending.envelope
	if result.Failed > 0 && result.Applied == 0 {
		if store, ok := s.store.(ingestAttemptFailureStore); ok {
			err := store.PersistIngestAttemptFailure(ctx, s.config.OwnerID, env.TenantID, env.Request, result, env.AcceptedAt, finished)
			if err != nil && !errors.Is(err, ErrTenantDeleted) && !errors.Is(err, errIngestGenerationFenced) {
				return fmt.Errorf("persist ingest attempt failure: %w", err)
			}
		}
	} else if result.SkipReason == IngestSkipReasonIdempotentReplay {
		if resolver, ok := s.store.(ingestAttemptFailureResolver); ok {
			err := resolver.ResolveIngestAttemptFailure(ctx, s.config.OwnerID, env.TenantID, env.Request, result, env.AcceptedAt, finished)
			if err != nil && !errors.Is(err, ErrTenantDeleted) && !errors.Is(err, errIngestGenerationFenced) {
				return fmt.Errorf("resolve ingest attempt failure: %w", err)
			}
		}
	}
	return nil
}

func terminalIngestWALRecord(pending *ingestPending, result IngestResult) (ingestWALBatchRecord, error) {
	kind, state := IngestWALFinalized, IngestStateCommitted
	if result.Failed > 0 && result.Applied == 0 {
		kind, state = IngestWALFailed, IngestStateFailed
	}
	payload, err := pendingStatePayload(pending, kind, state, &result, "")
	return ingestWALBatchRecord{kind: kind, payload: payload, id: pending.envelope.RecordID}, err
}

func (s *IngestService) appendTerminalBatchPendingWithOptions(items []*ingestPending, results []IngestResult, skipAttemptPersistence bool) ([]*ingestPending, error) {
	if len(items) != len(results) {
		return items, fmt.Errorf("terminal ingest result count mismatch")
	}
	records := make([]ingestWALBatchRecord, 0, len(items))
	// Preparation has not finalized any prefix; a failure here retries all items.
	for index, pending := range items {
		result := results[index]
		if !skipAttemptPersistence {
			if err := s.persistIngestAttempt(s.runCtx, pending, result, time.Now().UTC()); err != nil {
				return items, err
			}
		}
		record, err := terminalIngestWALRecord(pending, result)
		if err != nil {
			return items, err
		}
		records = append(records, record)
	}

	if s.wal != nil && s.wal.s3IngestOptimizations && len(items) > 1 {
		s.mu.Lock()
		for _, pending := range items {
			pending.finalizing = pending.statusRequested
		}
		s.mu.Unlock()
		defer func() {
			s.mu.Lock()
			for _, pending := range items {
				pending.finalizing = false
			}
			s.mu.Unlock()
		}()
	}
	responses := s.appendWALBatchWithPrune(records)
	var (
		succeededItems   []*ingestPending
		succeededResults []IngestResult
		retryItems       []*ingestPending
		firstErr         error
	)
	for index, response := range responses {
		if response.err != nil {
			if firstErr == nil {
				firstErr = response.err
			}
			retryItems = append(retryItems, items[index])
			continue
		}
		succeededItems = append(succeededItems, items[index])
		succeededResults = append(succeededResults, results[index])
	}
	if len(succeededItems) > 0 {
		s.completePendingBatch(succeededItems, succeededResults, skipAttemptPersistence)
	}
	return retryItems, firstErr
}

func (s *IngestService) appendWALBatchWithPrune(records []ingestWALBatchRecord) []ingestWALAppendResponse {
	checkpointGeneration := s.wal.checkpointGeneration.Load()
	responses := s.wal.appendBatch(s.runCtx, records)
	retryIndexes := make([]int, 0)
	for index, response := range responses {
		if errors.Is(response.err, ErrIngestWALFull) {
			retryIndexes = append(retryIndexes, index)
		}
	}
	if len(retryIndexes) > 0 {
		if err := s.prune(s.runCtx, checkpointGeneration); err == nil {
			retryRecords := make([]ingestWALBatchRecord, len(retryIndexes))
			for index, recordIndex := range retryIndexes {
				retryRecords[index] = records[recordIndex]
			}
			retried := s.wal.appendBatch(s.runCtx, retryRecords)
			for index, recordIndex := range retryIndexes {
				responses[recordIndex] = retried[index]
			}
		}
	}
	var highest uint64
	for _, response := range responses {
		if response.err == nil {
			highest = max(highest, response.result.LSN)
		}
	}
	if highest > 0 {
		s.mu.Lock()
		s.highestLSN = max(s.highestLSN, highest)
		s.mu.Unlock()
	}
	return responses
}

func preparedPlanSupersedesStale(previous, next *IngestPreparedRequest) bool {
	if previous == nil || next == nil {
		return false
	}
	if previous.FlushID == next.FlushID {
		return false
	}
	return next.BaseVersion > previous.BaseVersion ||
		(next.BaseVersion == previous.BaseVersion && next.BaseHeadCommitID != previous.BaseHeadCommitID)
}

func (s *IngestService) appendPreparedBatchState(
	ctx context.Context,
	items []*ingestPending,
	plans []*IngestPreparedRequest,
) error {
	if len(items) != len(plans) {
		return fmt.Errorf("prepared ingest plan count mismatch")
	}
	envelopes := make([]encodedWALPreparedItem, 0, len(items))
	planBytes := make(map[string]int64, len(items))
	for index, pending := range items {
		if plans[index] == nil {
			continue
		}
		s.mu.Lock()
		previous := pending.envelope.Prepared
		s.mu.Unlock()
		if previous != nil {
			// Recovery reconstructs this same durable plan. Retrying a failed
			// publication or metadata write must not consume WAL space again,
			// unless a decisively unpublished plan was re-planned against a newer head.
			if reflect.DeepEqual(previous, plans[index]) {
				continue
			}
			if !preparedPlanSupersedesStale(previous, plans[index]) {
				return fmt.Errorf("%w: durable prepared ingest plan changed", ErrIngestRepairRequired)
			}
		}
		encoded, err := s.marshalPreparedWAL(plans[index])
		if err != nil {
			return err
		}
		planBytes[pending.envelope.RecordID] = int64(len(encoded))
		envelopes = append(envelopes, encodedWALPreparedItem{
			RecordID: pending.envelope.RecordID,
			Prepared: encoded,
		})
	}
	if len(envelopes) == 0 {
		return nil
	}
	req, err := s.wal.preparedRequest(envelopes)
	if err != nil {
		return err
	}
	applyInMemoryPrepared := func(lsn uint64, late bool) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.highestLSN = max(s.highestLSN, lsn)
		for index, pending := range items {
			if plans[index] == nil {
				continue
			}
			current := s.activeByStatus[ingestStatusKey(
				pending.envelope.TenantID,
				pending.envelope.Request.Source,
				pending.envelope.Request.CollectorID,
				pending.envelope.Request.BatchID,
			)]
			if current == nil || current.envelope.RecordID != pending.envelope.RecordID {
				if late {
					continue
				}
				return fmt.Errorf("prepared ingest request is no longer active")
			}
			if late && current.envelope.Prepared != nil && !preparedPlanSupersedesStale(current.envelope.Prepared, plans[index]) {
				continue
			}
			delta := planBytes[current.envelope.RecordID]
			if current.envelope.Prepared == nil {
				current.bytes += delta
				s.adjustQueueLocked(delta)
			}
			current.envelope.State = IngestStatePrepared
			current.envelope.Prepared = plans[index]
			current.envelope.Result = &plans[index].Result
			current.envelope.Error = ""
			current.state = IngestStatePrepared
			current.err = nil
		}
		return nil
	}
	onLatePrepared := func(res ingestWALAppendResult) {
		_ = applyInMemoryPrepared(res.LSN, true)
	}
	checkpointGeneration := s.wal.checkpointGeneration.Load()
	appendResult, err := s.wal.appendInternal(ctx, req, onLatePrepared)
	if errors.Is(err, ErrIngestWALFull) {
		if pruneErr := s.prune(ctx, checkpointGeneration); pruneErr == nil {
			appendResult, err = s.wal.appendInternal(ctx, req, onLatePrepared)
		}
		if len(items) == 1 && errors.Is(err, ErrIngestWALFull) {
			// A checkpoint still needs the accepted request before the plan can
			// be written. Diagnose an impossible single request separately from
			// pressure caused by other requests that may finish later.
			request := items[0].envelope
			request.AcceptedLSN = 0
			accepted, encodeErr := s.marshalAcceptedWAL(request)
			if encodeErr != nil {
				return encodeErr
			}
			const overhead = ingestWALHeaderBytes + ingestWALChecksumBytes
			minimum := min(items[0].bytes, int64(len(accepted)+overhead)) + int64(len(req.payload)+overhead)
			limit := s.config.WAL.MaxBytes - s.config.WAL.terminalReserveBytes()
			if minimum > limit {
				return fmt.Errorf("%w: accepted request and prepared plan need at least %d bytes, WAL preparation limit is %d", ErrIngestWALRecordTooLarge, minimum, limit)
			}
			if !s.hasOtherActiveTenant(items[0].envelope.TenantID) {
				req.headOfLine = true
				appendResult, err = s.wal.appendInternal(ctx, req, onLatePrepared)
			}
		}
	}
	if err != nil {
		return err
	}
	return applyInMemoryPrepared(appendResult.LSN, false)
}

func (s *IngestService) hasOtherActiveTenant(tenantID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, pending := range s.active {
		if pending.envelope.TenantID != tenantID && pending.state != IngestStateFailed {
			return true
		}
	}
	return false
}

func pendingStatePayload(pending *ingestPending, kind IngestWALRecordType, state string, _ *IngestResult, errorMessage string) ([]byte, error) {
	envelope := walPendingStateEnvelope{
		RecordID: pending.envelope.RecordID,
		State:    state,
		Error:    errorMessage,
	}
	if kind == IngestWALFinalized || kind == IngestWALFailed {
		envelope.FinishedAt = time.Now().UTC()
	}
	return json.Marshal(envelope)
}
