package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

const ingestMetadataConcurrency = 8

func (s *TenantStore) saveIngestBatchResultMetadata(
	ctx context.Context,
	tenantID string,
	candidates []*ingestBatchCandidate,
) error {
	return s.saveIngestBatchResultMetadataWithFailures(ctx, tenantID, candidates, true)
}

func (s *TenantStore) saveIngestBatchResultMetadataWithFailures(
	ctx context.Context,
	tenantID string,
	candidates []*ingestBatchCandidate,
	saveFailures bool,
) error {
	unlock, err := s.lockReceiptPublication(ctx, tenantID)
	if err != nil {
		return err
	}
	defer unlock()
	if s.s3IngestOptimizations && s.coordStore() == nil {
		if bound, ok := s.writerFenceFromContext(ctx, tenantID); ok && independentCollectorReceipts(candidates) {
			return s.saveCollectorReceipts(ctx, tenantID, bound.fence, candidates)
		}
	}
	type collectorMetadataGroup struct {
		updates       []ingestCollectorStatusUpdate
		records       sync.WaitGroup
		recordsMu     sync.Mutex
		recordsFailed bool
	}
	collectorOrder := make([]ingestCollectorKey, 0)
	collectorGroups := make(map[ingestCollectorKey]*collectorMetadataGroup)
	now := mutationTime(ctx)
	// All members originally shared a finish time. A repaired receipt
	// must not sort after its newer siblings in a cold history scan.
	var cohortTimes map[string]time.Time
	for _, c := range candidates {
		if c.recoveredReceipt != nil && !c.recoveredReceipt.IsZero() {
			if cohortTimes == nil {
				cohortTimes = make(map[string]time.Time)
			}
			cohortTimes[c.preparedPlan.FlushID] = *c.recoveredReceipt
		}
	}

	recordJobs := make([]func() error, 0, len(candidates))
	for _, candidate := range candidates {
		if candidate.skipMetadata {
			continue
		}
		candidate := candidate
		key := collectorFor(candidate.request)
		group := collectorGroups[key]
		if group == nil {
			group = &collectorMetadataGroup{}
			collectorGroups[key] = group
			collectorOrder = append(collectorOrder, key)
		}
		started, finished := candidate.started, now
		recovering := candidate.recoveredReceipt != nil
		if plan := candidate.preparedPlan; plan != nil {
			if original, ok := cohortTimes[plan.FlushID]; ok {
				finished = original
				recovering = plan.Commit != nil
				if !plan.StartedAt.IsZero() {
					started = plan.StartedAt
				}
			}
		}
		stored := candidate.recoveredReceipt != nil
		if stored {
			finished = *candidate.recoveredReceipt
		}
		group.updates = append(group.updates, ingestCollectorStatusUpdate{
			request: candidate.request, result: candidate.result,
			started: started, finished: finished, alreadyStored: stored, recovering: recovering,
		})
		if stored {
			continue
		}
		group.records.Add(1)
		recordJobs = append(recordJobs, func() error {
			defer group.records.Done()
			var result error
			var receipt *ReplicatedIngestReceipt
			if candidate.replicatedReceipt != nil && candidate.result.BatchID == candidate.request.BatchID &&
				candidate.result.SkipReason != IngestSkipReasonIdempotentReplay {
				value := *candidate.replicatedReceipt
				value.SkipReason = candidate.result.SkipReason
				receipt = &value
			}
			stored, err := s.saveIngestBatchRecord(ctx, tenantID, IngestBatchRecord{
				Request: candidate.request, Result: candidate.result,
				StartedAt: started, FinishedAt: finished, ReplicatedReceipt: receipt,
			})
			if err != nil {
				result = errors.Join(result, fmt.Errorf("save ingest batch: %w", err))
			}
			candidate.receiptStored = receipt != nil && stored
			if saveFailures && candidate.result.Failed > 0 {
				if err := s.saveDeadLetter(ctx, tenantID, candidate.request, candidate.result); err != nil {
					result = errors.Join(result, fmt.Errorf("save dead letter: %w", err))
				}
			}
			if result != nil {
				group.recordsMu.Lock()
				group.recordsFailed = true
				group.recordsMu.Unlock()
			}
			return result
		})
	}
	jobs := append(make([]func() error, 0, len(recordJobs)+len(collectorOrder)), recordJobs...)
	for _, key := range collectorOrder {
		group := collectorGroups[key]
		jobs = append(jobs, func() error {
			group.records.Wait()
			group.recordsMu.Lock()
			recordsFailed := group.recordsFailed
			group.recordsMu.Unlock()
			if recordsFailed {
				return nil
			}
			if err := s.saveCollectorStatusBatch(ctx, tenantID, group.updates); err != nil {
				return fmt.Errorf("save collector status: %w", err)
			}
			return nil
		})
	}
	return runIngestMetadataJobs(jobs)
}

func runIngestMetadataJobs(jobs []func() error) error {
	switch len(jobs) {
	case 0:
		return nil
	case 1:
		return jobs[0]()
	}
	workerCount := min(len(jobs), ingestMetadataConcurrency)
	jobCh := make(chan func() error)
	errCh := make(chan error, len(jobs))
	var workers sync.WaitGroup
	workers.Add(workerCount)
	for range workerCount {
		go func() {
			defer workers.Done()
			for job := range jobCh {
				if err := job(); err != nil {
					errCh <- err
				}
			}
		}()
	}
	for _, job := range jobs {
		jobCh <- job
	}
	close(jobCh)
	workers.Wait()
	close(errCh)
	var result error
	for err := range errCh {
		result = errors.Join(result, err)
	}
	return result
}
