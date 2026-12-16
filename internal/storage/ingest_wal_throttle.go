package storage

import (
	"context"
	"time"
)

// The stream writer owns this sequence until the whole group succeeds or
// fails. Validate the lease again after backoff, before reusing the exact
// key and bytes. The normal post-PUT lease check still runs.
func (w *IngestWAL) putSegment(ctx context.Context, key string, data []byte) error {
	if w.s3IngestOptimizations && w.walFenceNS == "" {
		ctx = context.WithValue(ctx, s3CreateRetryKey{}, &s3CreateRetry{
			key:         key,
			budget:      min(5*time.Second, w.config.LeaseTTL/3),
			maxAttempts: defaultS3MaxAttempts,
			recheck: func(attempt int, delay time.Duration) error {
				if err := w.ensureLeaseBeforeMutation(); err != nil {
					return err
				}
				if w.config.Logger != nil {
					w.config.Logger.Info("ingest_wal_segment_retry", map[string]any{"key": key, "attempt": attempt, "backoff_ms": delay.Milliseconds()})
				}
				return nil
			},
		})
	}
	_, err := w.objects.PutConditional(ctx, key, data, PutCondition{IfNoneMatch: true})
	return err
}
