package storage

import (
	"context"
	"testing"
	"time"
)

func TestIngestRecoveryWakeBypassesCommitTailBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	pending := &ingestPending{acceptedLSN: 1, state: IngestStateRetrying,
		envelope: walIngestEnvelope{TenantID: "tenant-a", AcceptedAt: time.Now()},
		err:      &BackpressureError{Reasons: []BackpressureReason{{Code: backpressureReasonCommitTailTooLong}}}}
	service := &IngestService{
		config: IngestServiceConfig{FlushInterval: time.Hour, FlushMaxRequests: 1, FlushMaxBytes: 1024, RetryInterval: time.Hour},
		active: map[string]*ingestPending{"request": pending}, runCtx: ctx,
		enqueueCh: make(chan *ingestPending), readyCh: make(chan ingestTenantFlush),
		forceCh: make(chan ingestForceRequest), completeCh: make(chan ingestWorkerCompletion),
		shutdownCh: make(chan struct{}), schedulerOK: make(chan struct{}),
	}
	go service.schedule()
	defer func() { cancel(); <-service.schedulerOK }()
	awaitFlush := func() {
		t.Helper()
		select {
		case <-service.readyCh:
		case <-time.After(time.Second):
			t.Fatal("recovery failed to wake pending WAL")
		}
	}
	service.enqueueCh <- pending
	awaitFlush()
	completion := ingestWorkerCompletion{tenantID: "tenant-a", retry: []*ingestPending{pending}}
	// Ordinary request barriers must not turn a blocked commit tail into a retry loop.
	service.forceCh <- ingestForceRequest{tenantID: "tenant-a", throughLSN: 1}
	service.completeCh <- completion
	select {
	case <-service.readyCh:
		t.Fatal("ordinary barrier bypassed commit-tail backoff")
	case <-time.After(20 * time.Millisecond):
	}
	if err := service.WakeTenantAfterRecovery(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	awaitFlush()
	// A recovery notification arriving before worker completion must not be lost.
	if err := service.WakeTenantAfterRecovery(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	service.completeCh <- completion
	awaitFlush()
	service.completeCh <- completion
	select {
	case <-service.readyCh:
		t.Fatal("recovery wake disabled backoff for later failures")
	case <-time.After(20 * time.Millisecond):
	}
}
