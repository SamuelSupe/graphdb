package storage

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestMaintenanceHintsBoundedCoalescedAndPrioritized(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	store.RequestMaintenance("index", MaintenanceIndexGap)
	store.RequestMaintenance("tail", MaintenanceCommitTail)
	for range 10 {
		store.RequestMaintenance("tail", MaintenanceCommitTail)
	}
	hint, ok := store.TakeMaintenanceHint()
	if !ok || hint.TenantID != "tail" {
		t.Fatalf("priority hint = %#v", hint)
	}
	store.RequestMaintenance("tail", MaintenanceCommitTail) // also coalesce in-flight work
	for i := range maxMaintenanceHints * 2 {
		store.RequestMaintenance(fmt.Sprint(i), MaintenanceIndexGap)
	}
	if len(store.maintenanceHints.active) != maxMaintenanceHints || len(store.maintenanceHints.pending) != maxMaintenanceHints-1 {
		t.Fatal("unbounded or duplicate maintenance hints")
	}
	store.CompleteMaintenanceHint(hint)
	store.RequestMaintenance("tail", MaintenanceCommitTail)
	next, _ := store.TakeMaintenanceHint()
	if next.TenantID != "tail" {
		t.Fatal("completed tenant cannot request recovery again")
	}
	store.RequestMaintenance("new-tail", MaintenanceCommitTail)
	next, _ = store.TakeMaintenanceHint()
	if next.TenantID != "new-tail" || len(store.maintenanceHints.active) != maxMaintenanceHints {
		t.Fatal("full index queue crowded out commit-tail recovery")
	}
}

func TestIngestTailRetryBackoff(t *testing.T) {
	service := &IngestService{store: NewTenantStore(NewMemoryStore(), "test"), config: IngestServiceConfig{RetryInterval: time.Second}}
	pending := &ingestPending{err: &BackpressureError{Reasons: []BackpressureReason{{Code: backpressureReasonCommitTailTooLong}}, RetryAfter: time.Second}}
	for i, want := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second} {
		pending.retryAttempts = i + 1
		if got := service.ingestRetryDelay(pending); got != want {
			t.Fatalf("attempt %d: got %s want %s", i+1, got, want)
		}
	}
	pending.err = &BackpressureError{Reasons: []BackpressureReason{{Code: "index_rebuild_running"}}, RetryAfter: time.Second}
	if got := service.ingestRetryDelay(pending); got != time.Second {
		t.Fatalf("unrelated pressure retry changed: %s", got)
	}
}

func TestIngestRecoveryWakeSurvivesWorkerCompletion(t *testing.T) {
	for _, beforeCompletion := range []bool{false, true} {
		t.Run(fmt.Sprint(beforeCompletion), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			service := &IngestService{
				store:     NewTenantStore(NewMemoryStore(), "test"),
				config:    IngestServiceConfig{FlushInterval: time.Hour, FlushMaxRequests: 1, RetryInterval: time.Hour},
				enqueueCh: make(chan *ingestPending), forceCh: make(chan ingestForceRequest),
				completeCh: make(chan ingestWorkerCompletion), shutdownCh: make(chan struct{}),
				schedulerOK: make(chan struct{}), readyCh: make(chan ingestTenantFlush), runCtx: ctx,
			}
			pending := &ingestPending{envelope: walIngestEnvelope{TenantID: "a", AcceptedAt: time.Now()}, acceptedLSN: 1, retryAttempts: 1,
				err: &BackpressureError{Reasons: []BackpressureReason{{Code: backpressureReasonCommitTailTooLong}}}}
			go service.schedule()
			service.enqueueCh <- pending
			defer func() { cancel(); <-service.schedulerOK }()
			select {
			case <-service.readyCh:
			case <-ctx.Done():
				t.Fatal("initial flush not dispatched")
			}
			if beforeCompletion {
				if err := service.WakeTenantAfterRecovery(ctx, "a"); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case service.completeCh <- ingestWorkerCompletion{tenantID: "a", retry: []*ingestPending{pending}}:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if !beforeCompletion {
				// New full batches and synchronous barriers must not defeat tail backoff.
				select {
				case service.enqueueCh <- &ingestPending{envelope: walIngestEnvelope{TenantID: "a", AcceptedAt: time.Now()}}:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				select {
				case service.forceCh <- ingestForceRequest{tenantID: "a", throughLSN: 1}:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				select {
				case <-service.readyCh:
					t.Fatal("tail backoff bypassed")
				case <-time.After(20 * time.Millisecond):
				}
				if err := service.WakeTenantAfterRecovery(ctx, "a"); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case flush := <-service.readyCh:
				if flush.items[0] != pending {
					t.Fatal("retry ordering changed")
				}
			case <-ctx.Done():
				t.Fatal("recovery wake lost")
			}
		})
	}
}

func TestIndexMaintenanceEventuallyRunsUnderContinuousTailPressure(t *testing.T) {
	s := NewTenantStore(NewMemoryStore(), "test")
	defer s.StopBackground()
	s.RequestMaintenance("cold", MaintenanceIndexGap)
	for i := 0; i < 9; i++ {
		s.RequestMaintenance("hot", MaintenanceCommitTail)
		hint, ok := s.TakeMaintenanceHint()
		if !ok {
			t.Fatal("lost pending hints")
		}
		s.CompleteMaintenanceHint(hint)
		if hint.TenantID == "cold" {
			return
		}
	}
	t.Fatal("index recovery starved behind the same writer")
}
