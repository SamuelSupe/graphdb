package storage

import (
	"context"
	"sync"
)

const tenantPurgeDeleteConcurrency = 8
const tenantPurgeDeletedKeySampleLimit = 100

func (s *TenantStore) verifyPurgeFence(ctx context.Context, tenantID string) error {
	bound, ok := s.writerFenceFromContext(ctx, tenantID)
	if !ok {
		return nil
	}
	return s.ensureBoundWriterLease(ctx, tenantID, bound.fence)
}

func (s *TenantStore) deleteTenantPurgePage(
	ctx context.Context,
	objects []ObjectInfo,
) ([]string, error) {
	return s.deleteTenantPurgePageFenced(ctx, "", objects)
}

func (s *TenantStore) deleteTenantPurgePageFenced(
	ctx context.Context,
	tenantID string,
	objects []ObjectInfo,
) ([]string, error) {
	if len(objects) == 0 {
		return nil, nil
	}
	// Re-verify the bound writer fence before deleting every page of data-plane
	// objects so a stalled purge whose lease expired can never wipe a recreated tenant.
	if tenantID != "" {
		if err := s.verifyPurgeFence(ctx, tenantID); err != nil {
			return nil, err
		}
	}
	if isS3BackedStore(s.Objects) {
		keys := make([]string, len(objects))
		for i, obj := range objects {
			keys[i] = obj.Key
		}
		if err := deleteObjectBatch(ctx, s.Objects, keys); err != nil {
			return nil, err
		}
		return keys, ctx.Err()
	}
	deleteCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan int)
	deleted := make([]bool, len(objects))
	var workers sync.WaitGroup
	var errorMu sync.Mutex
	var firstErr error
	workerCount := min(tenantPurgeDeleteConcurrency, len(objects))
	for range workerCount {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for index := range jobs {
				if tenantID != "" {
					if err := s.verifyPurgeFence(deleteCtx, tenantID); err != nil {
						errorMu.Lock()
						if firstErr == nil {
							firstErr = err
							cancel()
						}
						errorMu.Unlock()
						continue
					}
				}
				if err := s.Objects.Delete(deleteCtx, objects[index].Key); err != nil {
					errorMu.Lock()
					if firstErr == nil {
						firstErr = err
						cancel()
					}
					errorMu.Unlock()
					continue
				}
				deleted[index] = true
			}
		}()
	}
sendLoop:
	for index := range objects {
		select {
		case jobs <- index:
		case <-deleteCtx.Done():
			break sendLoop
		}
	}
	close(jobs)
	workers.Wait()
	keys := make([]string, 0, len(objects))
	for index, ok := range deleted {
		if ok {
			keys = append(keys, objects[index].Key)
		}
	}
	if firstErr == nil {
		firstErr = ctx.Err()
	}
	return keys, firstErr
}

func (r *TenantPurgeReport) recordDeletedKeys(keys []string) {
	remaining := tenantPurgeDeletedKeySampleLimit - len(r.DeletedKeys)
	if remaining > 0 {
		r.DeletedKeys = append(r.DeletedKeys, keys[:min(remaining, len(keys))]...)
	}
	if r.Deleted > len(r.DeletedKeys) {
		r.DeletedKeysTruncated = true
	}
}
