package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/ingest"
)

func (s *TenantStore) Ingest(ctx context.Context, tenantID string, request IngestRequest) (IngestResult, error) {
	return s.IngestWithAdmission(ctx, tenantID, request, nil)
}

// IngestWithAdmission may release a direct writer's tenant admission once its
// receipt is durable and its place in collector order is held. The caller
// retains global admission until this method returns, including on errors.
func (s *TenantStore) IngestWithAdmission(ctx context.Context, tenantID string, request IngestRequest, afterReceipt func()) (IngestResult, error) {
	return s.ingest(ctx, tenantID, request, true, false, afterReceipt)
}

// IngestDurable gives a WAL-replayed request a storage-side idempotency fence.
// It closes the crash window between manifest publication and ingest metadata.
func (s *TenantStore) IngestDurable(ctx context.Context, tenantID string, request IngestRequest) (IngestResult, error) {
	return s.ingest(ctx, tenantID, request, true, true, nil)
}

func (s *TenantStore) ingest(ctx context.Context, tenantID string, request IngestRequest, saveFailures bool, durableCommit bool, afterReceipt func()) (IngestResult, error) {
	request, err := ingest.PrepareRequestWithPathValidation(tenantID, request, commitIdentityEncoding(ctx) != 0)
	if err != nil {
		return IngestResult{}, err
	}
	if err := s.validateTaskIngestGeneration(ctx, tenantID); err != nil {
		return IngestResult{}, err
	}
	resumeIngest := func() {}
	if s.ingestBarrier != nil {
		resume, err := s.pauseLocalIngest(ctx, tenantID)
		if err != nil {
			return IngestResult{}, err
		}
		resumeIngest = sync.OnceFunc(resume)
		defer resumeIngest()
	}
	if err := s.EnsureTenantWritable(ctx, tenantID); err != nil {
		if pressure := s.objectStoreBackpressureError(err); pressure != nil {
			return IngestResult{}, pressure
		}
		return IngestResult{}, err
	}
	if err := s.checkWriteBackpressure(ctx, tenantID, false); err != nil {
		return IngestResult{}, err
	}

	ctx, releaseView, err := s.ReadViewContext(ctx, tenantID)
	if err != nil {
		return IngestResult{}, err
	}
	defer releaseView()
	unlock, err := s.lockTenantForeground(ctx, tenantID)
	if err != nil {
		return IngestResult{}, err
	}
	resumeIngest()
	var indexWork *commitIndexUpdate
	foregroundLockHeld := true
	defer func() {
		if foregroundLockHeld {
			unlock()
		}
		if indexWork != nil {
			s.finishCommitIndexUpdate(ctx, tenantID, indexWork, nil)
		}
	}()
	if err := s.validateTaskIngestGeneration(ctx, tenantID); err != nil {
		return IngestResult{}, err
	}
	if err := s.acquireWriterLease(ctx, tenantID); err != nil {
		if pressure := s.objectStoreBackpressureError(err); pressure != nil {
			return IngestResult{}, pressure
		}
		return IngestResult{}, err
	}
	boundCtx, err := s.bindCurrentWriterFence(ctx, tenantID)
	if err != nil {
		return IngestResult{}, err
	}
	ctx = boundCtx
	if err := s.EnsureTenantWritable(ctx, tenantID); err != nil {
		return IngestResult{}, err
	}
	if err := s.checkWriteBackpressure(ctx, tenantID, true); err != nil {
		return IngestResult{}, err
	}
	started := mutationTime(ctx)
	receipt := s.lookupIngestReceipt(ctx, tenantID, request)
	if err := receipt.err; err != nil {
		if pressure := s.objectStoreBackpressureError(err); pressure != nil {
			return IngestResult{}, pressure
		}
		return IngestResult{}, err
	} else if receipt.found {
		previous := replayedIngestResult(receipt.record.Result)
		if err := s.repairIngestMetadataAfterSkip(ctx, tenantID, receipt, saveFailures); err != nil {
			return previous, err
		}
		return previous, nil
	}
	result, mutations, appliedIndices := ingest.BuildIngestMutations(request)
	result.BatchID = request.BatchID
	result.Cursor = request.Cursor
	if ingest.IngestRequestAtomic(request) && result.Failed > 0 {
		ingest.MarkIngestResultFailure(
			&result,
			request,
			appliedIndices,
			fmt.Errorf("%w: one or more ingest items are invalid", ErrIngestAtomicValidation),
		)
	}
	pendingApplied := result.Applied
	if pendingApplied > 0 {
		commitResult, err := s.commitIngestMutationsLocked(ctx, tenantID, request, mutations, durableCommit, started)
		indexWork = commitResult.indexUpdate
		commitResult.indexUpdate = nil
		if err != nil {
			if errors.Is(err, ErrBackpressure) {
				return IngestResult{}, err
			}
			if pressure := s.objectStoreBackpressureError(err); pressure != nil {
				return IngestResult{}, pressure
			}
			ingest.MarkIngestResultFailure(&result, request, appliedIndices, err)
		} else {
			result.Version = commitResult.Version
			result.Skipped = commitResult.Skipped
			result.SkipReason = ingestSkipReasonForCommit(commitResult)
			result.Suppressed = len(commitResult.Suppressed)
			result.Conflicts = append(result.Conflicts, ingest.IngestConflicts(request, commitResult.Suppressed)...)
		}
	}
	if indexWork != nil && s.enqueueLocalIngestIndexUpdate(ctx, tenantID, indexWork, true) {
		indexWork = nil
	} else {
		s.enqueueCommitIndexUpdate(ctx, tenantID, indexWork)
	}
	finished := mutationTime(ctx)
	var releasePublication func()
	if afterReceipt != nil && s.s3IngestOptimizations && s.coordStore() == nil && result.Failed == 0 && !result.Skipped {
		unpin := s.pinWriterLease(tenantID)
		defer unpin()
		releasePublication = func() {
			foregroundLockHeld = false
			unlock()
			afterReceipt()
		}
	}
	metadataErr := s.saveIngestResultMetadata(ctx, tenantID, request, result, started, finished, saveFailures, releasePublication)
	if metadataErr != nil {
		return result, metadataErr
	}
	return result, nil
}

func (s *TenantStore) saveIngestResultMetadata(
	ctx context.Context,
	tenantID string,
	request IngestRequest,
	result IngestResult,
	started time.Time,
	finished time.Time,
	saveFailures bool,
	releasePublication func(),
) error {
	updates := []ingestCollectorStatusUpdate{{request: request, result: result, started: started, finished: finished}}
	var metadataErr error
	// Only a fresh direct admission supplies a release callback. Both
	// conditional creates must finish before handing off the writer slot.
	// Keep the collector lock after the receipts: a prior request can still
	// hold it while this one is publishing the next batch.
	if bound, ok := s.writerFenceFromContext(ctx, tenantID); ok && releasePublication != nil && hasReceiptAlias(request) && request.BatchID != "" && request.BatchID == result.BatchID {
		_, metadataErr = s.createReceiptGroup(ctx, tenantID, bound.fence, updates)
	} else {
		metadataErr = s.saveIngestBatch(ctx, tenantID, IngestBatchRecord{Request: request, Result: result, StartedAt: started, FinishedAt: finished})
	}
	if metadataErr != nil {
		metadataErr = fmt.Errorf("save ingest batch: %w", metadataErr)
		releasePublication = nil
	}
	if err := s.saveCollectorStatusAfterReceipt(ctx, tenantID, updates, releasePublication); err != nil {
		metadataErr = errors.Join(metadataErr, fmt.Errorf("save collector status: %w", err))
	}
	if saveFailures && result.Failed > 0 {
		if err := s.saveDeadLetter(ctx, tenantID, request, result); err != nil {
			metadataErr = errors.Join(metadataErr, fmt.Errorf("save dead letter: %w", err))
		}
	}
	return metadataErr
}

func (s *TenantStore) PersistIngestFailure(
	ctx context.Context,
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
	if !s.writerFenceBound(ctx, tenantID) {
		boundCtx, err := s.acquireAndBindWriterFence(ctx, tenantID)
		if err != nil {
			return err
		}
		ctx = boundCtx
	}
	return s.saveIngestBatch(ctx, tenantID, IngestBatchRecord{
		TenantID:   tenantID,
		Request:    request,
		Result:     result,
		StartedAt:  started,
		FinishedAt: finished,
	})
}

func (s *TenantStore) ResolveIngestFailure(
	ctx context.Context,
	tenantID string,
	entry IngestBatchEntry,
	result IngestResult,
	finished time.Time,
) (IngestResult, error) {
	request, started := entry.Request, entry.AcceptedAt
	if deleted, err := s.tenantPurgeTombstoneExists(ctx, tenantID); err != nil {
		return result, err
	} else if deleted {
		return result, nil
	}
	if err := s.validateLocalIngestGeneration(ctx, tenantID, normalizedIngestAcceptedGeneration(entry)); err != nil {
		if errors.Is(err, errIngestGenerationFenced) || errors.Is(err, ErrTenantDeleted) {
			return result, nil
		}
		return result, err
	}
	if entry.Prepared != nil {
		viewCtx, release, err := s.ReadViewContext(ctx, tenantID)
		if err != nil {
			return result, err
		}
		defer release()
		ctx = viewCtx
		unlock, err := s.lockTenantForeground(ctx, tenantID)
		if err != nil {
			return result, err
		}
		defer unlock()
		if err := s.validateLocalIngestGeneration(ctx, tenantID, normalizedIngestAcceptedGeneration(entry)); err != nil {
			if errors.Is(err, errIngestGenerationFenced) {
				return result, nil
			}
			return result, err
		}
		published, _, err := s.preparedIngestPublished(ctx, tenantID, *entry.Prepared)
		if err != nil {
			return result, err
		}
		if published {
			result = entry.Prepared.Result
			ctx, err = s.acquireAndBindWriterFence(ctx, tenantID)
			if err != nil {
				return result, err
			}
			return result, s.saveIngestResultMetadata(ctx, tenantID, request, result, started, finished, true, nil)
		}
	}
	previous, ok, err := s.loadIngestRecord(ctx, tenantID, request)
	if err != nil {
		if errors.Is(err, ErrIngestIdentityConflict) || errors.Is(err, ErrIdempotencyConflict) {
			return result, nil
		}
		return result, err
	}
	if ok {
		return replayedIngestResult(previous.Result), nil
	}
	if err := s.PersistIngestFailure(ctx, tenantID, request, result, started, finished); err != nil {
		if errors.Is(err, ErrTenantDeleted) || errors.Is(err, errIngestGenerationFenced) {
			return result, nil
		}
		if !errors.Is(err, ErrConflict) &&
			!errors.Is(err, ErrIngestIdentityConflict) &&
			!errors.Is(err, ErrIdempotencyConflict) {
			return result, err
		}
		previous, ok, loadErr := s.loadIngestRecord(ctx, tenantID, request)
		if loadErr != nil {
			if errors.Is(loadErr, ErrIngestIdentityConflict) || errors.Is(loadErr, ErrIdempotencyConflict) {
				return result, nil
			}
			return result, loadErr
		}
		if ok {
			return replayedIngestResult(previous.Result), nil
		}
		return result, err
	}
	return result, nil
}

func replayedIngestResult(result IngestResult) IngestResult {
	result.Skipped = true
	result.SkipReason = IngestSkipReasonIdempotentReplay
	return result
}

func (s *TenantStore) commitIngestMutationsLocked(
	ctx context.Context,
	tenantID string,
	request IngestRequest,
	mutations graph.Mutations,
	durable bool,
	acceptedAt time.Time,
) (CommitResult, error) {
	opts := CommitOptions{
		ExpectedVersion:     request.ExpectedVersion,
		ingestPreconditions: request.Preconditions,
		ingestAcceptedAt:    acceptedAt,
		rejectSuppressed:    ingest.IngestRequestAtomic(request),
	}
	if !durable {
		return s.commitWithRetryLocked(ctx, tenantID, mutations, opts)
	}
	commitRequest := DirectCommitRequest{
		ExpectedVersion: request.ExpectedVersion,
		IdempotencyKey:  durableIngestCommitKey(tenantID, request),
		Mutations:       mutations,
	}
	reservation, replay, err := s.beginDirectCommit(ctx, tenantID, commitRequest, mutationTime(ctx))
	if err != nil {
		return CommitResult{}, err
	}
	if replay != nil {
		return *replay, nil
	}
	opts.directCommit = reservation
	result, err := s.commitWithRetryLocked(ctx, tenantID, mutations, opts)
	if err != nil {
		return CommitResult{}, err
	}
	if err := s.completeDirectCommit(ctx, reservation, result, mutationTime(ctx)); err != nil {
		return result, fmt.Errorf("complete durable ingest commit: %w", err)
	}
	return result, nil
}

func durableIngestCommitKey(tenantID string, request IngestRequest) string {
	identity := tenantID + "\x00" + request.Source + "\x00" + request.CollectorID + "\x00"
	if request.IdempotencyKey != "" {
		identity += "idempotency\x00" + request.IdempotencyKey
	} else {
		identity += "batch\x00" + request.BatchID
	}
	sum := sha256.Sum256([]byte(identity))
	return "ingest-wal-" + hex.EncodeToString(sum[:])
}

func ingestSkipReasonForCommit(result CommitResult) string {
	if result.IdempotentReplay {
		return IngestSkipReasonIdempotentReplay
	}
	if result.Skipped {
		return IngestSkipReasonLogicalNoop
	}
	return ""
}
