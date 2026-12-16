package storage

import (
	"context"
	"fmt"
	"sync"
)

const indexWriteConcurrency = 4

type indexPageWriteKey struct{}

// Index builds can publish many generations before any reader opens a page.
// Keep the ETag and listing hot, but let demand reads admit the encoded bytes.
// Repairs still warm the corrected bytes to mask late fills of the old object.
func (s *TenantStore) createIndexPage(ctx context.Context, tenantID, key string, data []byte) (ObjectMeta, error) {
	if s.s3IndexOptimizations {
		ctx = s.retryFencedCreate(ctx, tenantID, key)
	}
	return s.Objects.PutConditional(context.WithValue(ctx, indexPageWriteKey{}, key), key, data, PutCondition{IfNoneMatch: true})
}

func isIndexPageWrite(ctx context.Context, key string) bool {
	return ctx != nil && ctx.Value(indexPageWriteKey{}) == key
}

func runIndexWriteJobs(ctx context.Context, count int, fn func(context.Context, int) error) error {
	return runBoundedJobs(ctx, count, indexWriteConcurrency, fn)
}

func runBoundedJobs(ctx context.Context, count, concurrency int, fn func(context.Context, int) error) error {
	if count == 0 {
		return nil
	}
	writeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	workers := min(concurrency, count)
	jobs := make(chan int)
	errCh := make(chan error, 1)
	var group sync.WaitGroup
	group.Add(workers)
	for range workers {
		go func() {
			defer group.Done()
			for {
				select {
				case <-writeCtx.Done():
					return
				case index, ok := <-jobs:
					if !ok {
						return
					}
					if err := runBoundedJob(writeCtx, index, fn); err != nil {
						select {
						case errCh <- err:
						default:
						}
						cancel()
						return
					}
				}
			}
		}()
	}

dispatch:
	for index := 0; index < count; index++ {
		select {
		case jobs <- index:
		case <-writeCtx.Done():
			break dispatch
		}
	}
	close(jobs)
	group.Wait()
	select {
	case err := <-errCh:
		return err
	default:
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return nil
}

func runBoundedJob(ctx context.Context, index int, fn func(context.Context, int) error) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("panic: %v", recovered)
		}
	}()
	return fn(ctx, index)
}

func (s *TenantStore) putBytesWithMeta(ctx context.Context, key string, data []byte, meta ObjectMeta) error {
	condition := PutCondition{}
	if meta.Exists {
		condition.IfMatch = meta.ETag
	} else {
		condition.IfNoneMatch = true
	}
	_, err := s.Objects.PutConditional(ctx, key, data, condition)
	return err
}

func (s *TenantStore) putBytesWithMetaResult(ctx context.Context, key string, data []byte, meta ObjectMeta) (ObjectMeta, error) {
	condition := PutCondition{}
	if meta.Exists {
		condition.IfMatch = meta.ETag
	} else {
		condition.IfNoneMatch = true
	}
	return s.Objects.PutConditional(ctx, key, data, condition)
}
