package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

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
	type collectorKey struct {
		source      string
		collectorID string
	}
	type collectorMetadataGroup struct {
		updates       []ingestCollectorStatusUpdate
		records       sync.WaitGroup
		recordsMu     sync.Mutex
		recordsFailed bool
	}
	collectorOrder := make([]collectorKey, 0)
	collectorGroups := make(map[collectorKey]*collectorMetadataGroup)
	finished := mutationTime(ctx)

	// Fast path: when local receipt packing is enabled and all non-skipped
	// candidates are standard standalone receipts, encode and commit them in
	// one single bbolt transaction + one durability barrier.
	if s.LocalReceiptPackingEnabled() && !IsReplicatedContext(ctx) && s.hasStandardLocalObjectChain() {
		if handled, err := s.trySavePackedIngestBatchMetadata(ctx, tenantID, candidates, saveFailures, finished); handled {
			return err
		}
	}

	recordJobs := make([]func() error, 0, len(candidates))
	for _, candidate := range candidates {
		if candidate.skipMetadata {
			continue
		}
		candidate := candidate
		key := collectorKey{source: candidate.request.Source, collectorID: candidate.request.CollectorID}
		group := collectorGroups[key]
		if group == nil {
			group = &collectorMetadataGroup{}
			collectorGroups[key] = group
			collectorOrder = append(collectorOrder, key)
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
				StartedAt: candidate.started, FinishedAt: finished, ReplicatedReceipt: receipt,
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
		group.updates = append(group.updates, ingestCollectorStatusUpdate{
			request: candidate.request, result: candidate.result,
			started: candidate.started, finished: finished,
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

func (s *TenantStore) trySavePackedIngestBatchMetadata(
	ctx context.Context,
	tenantID string,
	candidates []*ingestBatchCandidate,
	saveFailures bool,
	finished time.Time,
) (bool, error) {
	files := s.localFileStore()
	if files == nil {
		return false, nil
	}
	active := make([]*ingestBatchCandidate, 0, len(candidates))
	for _, c := range candidates {
		if c.skipMetadata {
			continue
		}
		if c.replicatedReceipt != nil {
			return false, nil
		}
		active = append(active, c)
	}
	if len(active) == 0 {
		return true, nil
	}

	items := make([]packedIngestReceiptItem, len(active))
	encodeErrs := make([]error, len(active))
	encodeOne := func(i int) {
		c := active[i]
		rec := IngestBatchRecord{
			TenantID:   tenantID,
			Request:    c.request,
			Result:     canonicalStoredIngestResult(c.result),
			StartedAt:  c.started,
			FinishedAt: finished,
		}
		data, err := marshalParquetIngestRecord(ctx, rec)
		if err != nil {
			encodeErrs[i] = fmt.Errorf("save ingest batch: %w", err)
			return
		}
		batchKey := s.ingestBatchKey(tenantID, rec.Request.Source, rec.Request.CollectorID, rec.Result.BatchID)
		aliasKey := ""
		if rec.Request.IdempotencyKey != "" && rec.Request.IdempotencyKey != rec.Result.BatchID {
			aliasKey = s.ingestIdempotencyKey(tenantID, rec.Request.Source, rec.Request.CollectorID, rec.Request.IdempotencyKey)
		}
		items[i] = packedIngestReceiptItem{batchKey: batchKey, aliasKey: aliasKey, data: data}
	}
	if len(active) == 1 {
		encodeOne(0)
	} else {
		var wg sync.WaitGroup
		wg.Add(len(active))
		for i := range active {
			go func(idx int) {
				defer wg.Done()
				encodeOne(idx)
			}(i)
		}
		wg.Wait()
	}
	for _, err := range encodeErrs {
		if err != nil {
			return true, err
		}
	}

	totalBytes := 0
	for _, item := range items {
		totalBytes += len(item.data)
		if item.aliasKey != "" {
			totalBytes += len(item.data)
		}
	}
	packCtx := ctx
	done := func(error) {}
	if metered := FindMeteredObjectStore(s.Objects); metered != nil {
		packCtx, done = metered.start(ctx, "put_ingest_receipt_batch", items[0].batchKey, totalBytes)
	}
	cache := FindWriterObjectCache(s.Objects)
	var batchGens, aliasGens []uint64
	if cache != nil {
		batchGens = make([]uint64, len(items))
		aliasGens = make([]uint64, len(items))
		for i, item := range items {
			batchGens[i] = cache.generation(item.batchKey)
			if item.aliasKey != "" {
				aliasGens[i] = cache.generation(item.aliasKey)
			}
		}
	}
	metas, stored, err := files.putNewIngestReceiptBatch(packCtx, items)
	done(err)
	if err != nil {
		if cache != nil {
			for _, item := range items {
				cache.invalidateMutation(item.batchKey)
				if item.aliasKey != "" {
					cache.invalidateMutation(item.aliasKey)
				}
			}
		}
		return true, fmt.Errorf("save ingest batch: save packed ingest receipts: %w", err)
	}
	if !stored {
		// Conflict or existing loose file: fall back to per-candidate CAS path.
		return false, nil
	}
	for i, item := range items {
		meta := metas[i]
		s.markObjectKeyCached(item.batchKey)
		if cache != nil {
			cache.finishMutation(item.batchKey, batchGens[i], item.data, meta, true, false)
		}
		if item.aliasKey != "" {
			s.markObjectKeyCached(item.aliasKey)
			if cache != nil {
				aliasMeta := meta
				aliasMeta.Key = item.aliasKey
				cache.finishMutation(item.aliasKey, aliasGens[i], item.data, aliasMeta, true, false)
			}
		}
	}

	type collectorKey struct {
		source      string
		collectorID string
	}
	collectorOrder := make([]collectorKey, 0, 2)
	collectorUpdates := make(map[collectorKey][]ingestCollectorStatusUpdate, 2)
	failedCollectors := make(map[collectorKey]bool)
	var resultErr error
	for _, c := range active {
		key := collectorKey{source: c.request.Source, collectorID: c.request.CollectorID}
		if saveFailures && c.result.Failed > 0 {
			if err := s.saveDeadLetter(ctx, tenantID, c.request, c.result); err != nil {
				resultErr = errors.Join(resultErr, fmt.Errorf("save dead letter: %w", err))
				failedCollectors[key] = true
				continue
			}
		}
		if _, exists := collectorUpdates[key]; !exists {
			collectorOrder = append(collectorOrder, key)
		}
		collectorUpdates[key] = append(collectorUpdates[key], ingestCollectorStatusUpdate{
			request: c.request, result: c.result,
			started: c.started, finished: finished,
		})
	}
	if len(collectorOrder) == 1 {
		key := collectorOrder[0]
		if !failedCollectors[key] {
			if err := s.saveCollectorStatusBatch(ctx, tenantID, collectorUpdates[key]); err != nil {
				resultErr = errors.Join(resultErr, fmt.Errorf("save collector status: %w", err))
			}
		}
		return true, resultErr
	}
	jobs := make([]func() error, 0, len(collectorOrder))
	for _, key := range collectorOrder {
		if failedCollectors[key] {
			continue
		}
		updates := collectorUpdates[key]
		jobs = append(jobs, func() error {
			if err := s.saveCollectorStatusBatch(ctx, tenantID, updates); err != nil {
				return fmt.Errorf("save collector status: %w", err)
			}
			return nil
		})
	}
	return true, errors.Join(resultErr, runIngestMetadataJobs(jobs))
}

func runIngestMetadataJobs(jobs []func() error) error {
	if len(jobs) == 0 {
		return nil
	}
	workerCount := min(len(jobs), 8)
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
