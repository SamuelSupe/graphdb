package storage

import (
	"context"
	"math"
	"math/big"
	"testing"
	"testing/synctest"
	"time"
)

func TestIngestSchedulerClockRollbackAndRetryOrdering(t *testing.T) {
	for _, optimized := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			s := &IngestService{
				config: IngestServiceConfig{AdaptiveFlush: true, FlushInterval: time.Second, FlushMaxRequests: 5, FlushMaxBytes: 1024, RetryInterval: time.Second, QueueMemoryBytes: 4096},
				wal:    &IngestWAL{s3IngestOptimizations: optimized},
				runCtx: ctx, enqueueCh: make(chan *ingestPending), readyCh: make(chan ingestTenantFlush),
				completeCh: make(chan ingestWorkerCompletion), forceCh: make(chan ingestForceRequest), schedulerOK: make(chan struct{}),
			}
			now := time.Now()
			pending := func(id string, lsn uint64, at time.Time) *ingestPending {
				return &ingestPending{envelope: walIngestEnvelope{TenantID: id, AcceptedAt: at}, acceptedLSN: lsn, bytes: 1}
			}
			stalled := pending("busy", 1, now.Add(-2*time.Second))
			skewed := pending("ahead", 2, now.Add(24*time.Hour))
			s.trackWALPendingLocked(skewed)
			go s.schedule(stalled, skewed, pending("ordinary", 3, now.Add(-time.Second/2)))
			check := func(id string, lsns ...uint64) {
				t.Helper()
				select {
				case f := <-s.readyCh:
					if f.tenantID != id || len(f.items) != len(lsns) {
						t.Fatalf("got %s with %d items, want %s %v", f.tenantID, len(f.items), id, lsns)
					}
					for i, v := range lsns {
						if f.items[i].acceptedLSN != v {
							t.Fatalf("sequence at %d = %d, want %d", i, f.items[i].acceptedLSN, v)
						}
					}
				case <-time.After(1100 * time.Millisecond):
					t.Fatalf("waiting for %s at %v, optimized=%t", id, time.Since(now), optimized)
				}
			}
			check("busy", 1)
			s.enqueueCh <- pending("busy", 4, now)
			stalled.retryAttempts = 1
			stalled.err = &BackpressureError{RetryAfter: time.Hour, Reasons: []BackpressureReason{{Code: backpressureReasonCommitTailTooLong}}}
			s.completeCh <- ingestWorkerCompletion{tenantID: "busy", retry: []*ingestPending{stalled}, maxLSN: 1}
			check("ordinary", 3)
			check("ahead", 2)
			if time.Since(now) != time.Second || !skewed.envelope.AcceptedAt.Equal(now.Add(24*time.Hour)) {
				t.Fatalf("flush=%v accepted=%v", time.Since(now), skewed.envelope.AcceptedAt)
			}
			time.Sleep(501 * time.Millisecond)
			if !s.WALUnderPressure("ahead") {
				t.Error("clock rollback masked the stalled tenant")
			}
			if err := s.WakeTenantAfterRecovery(ctx, "busy"); err != nil {
				t.Fatal(err)
			}
			check("busy", 1, 4)
		})
	}
}

func TestIngestRetryDurationBounds(t *testing.T) {
	for _, d := range []time.Duration{1, 20 * time.Millisecond, time.Duration(math.MaxInt64/100) + 1, time.Duration(math.MaxInt64)} {
		s := &IngestService{config: IngestServiceConfig{RetryInterval: d}}
		for i := int64(1); i <= 41; i++ {
			p := &ingestPending{acceptedLSN: uint64(i), retryAttempts: 1}
			product := new(big.Int).Mul(big.NewInt(int64(d)), big.NewInt(80+(i+17)%41))
			product.Quo(product, big.NewInt(100))
			want := time.Duration(math.MaxInt64)
			if product.IsInt64() {
				want = max(1, time.Duration(product.Int64()))
			}
			if got := s.ingestRetryDelay(p); got != want {
				t.Errorf("base=%v lsn=%v got=%v want=%v", d, i, got, want)
				break
			}
		}
	}
	s := &IngestService{config: IngestServiceConfig{FlushInterval: math.MaxInt64, FlushMaxRequests: 10, QueueMemoryBytes: 4096}}
	s.trackWALPendingLocked(&ingestPending{envelope: walIngestEnvelope{TenantID: "a", AcceptedAt: time.Now()}})
	if s.WALUnderPressure("a") {
		t.Fatal("newly accepted work must not be overdue")
	}
}
