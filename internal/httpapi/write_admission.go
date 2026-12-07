package httpapi

import (
	"context"
	"errors"
	"sync"
	"time"
)

var errWriteAdmissionQueueTimeout = errors.New("write admission queue timeout")

type WriteAdmission struct {
	slotAdmission
}

func NewWriteAdmission(maxGlobal int, maxPerTenant int, queueTimeout time.Duration) *WriteAdmission {
	admission := &WriteAdmission{}
	admission.finishingEnabled = true
	admission.init(maxGlobal, maxPerTenant, queueTimeout, func() error {
		return errWriteAdmissionQueueTimeout
	})
	return admission
}

func (a *WriteAdmission) Acquire(ctx context.Context, tenantID string) (func(), time.Duration, error) {
	return a.AcquireWithQueueTimeout(ctx, tenantID, a.QueueTimeout())
}

// Publication can release tenant serialization while the request retains its
// global slot through index completion and the response. Both releases are
// idempotent, including error/cancellation paths.
type writeAdmissionLease struct {
	release       func()
	releaseTenant func()
}

func (a *WriteAdmission) AcquireWithQueueTimeout(ctx context.Context, tenantID string, queueTimeout time.Duration) (func(), time.Duration, error) {
	lease, waited, err := a.acquireLease(ctx, tenantID, queueTimeout)
	return lease.release, waited, err
}

func (a *WriteAdmission) acquireLease(ctx context.Context, tenantID string, queueTimeout time.Duration) (writeAdmissionLease, time.Duration, error) {
	start := time.Now()
	if a == nil {
		return writeAdmissionLease{release: func() {}, releaseTenant: func() {}}, 0, nil
	}
	a.waiting.Add(1)
	defer a.waiting.Add(-1)
	waitCtx, cancel := withWriteQueueTimeout(ctx, queueTimeout)
	tenant := a.retainTenant(tenantID)
	if err := a.acquireSlotBlocking(ctx, waitCtx, tenantSlot(tenant)); err != nil {
		a.releaseTenant(tenantID, tenant)
		cancel()
		return writeAdmissionLease{}, time.Since(start), err
	}
	if err := a.acquireSlotBlocking(ctx, waitCtx, a.global); err != nil {
		releaseSlot(tenantSlot(tenant))
		a.releaseTenant(tenantID, tenant)
		cancel()
		return writeAdmissionLease{}, time.Since(start), err
	}
	a.active.Add(1)
	var mu sync.Mutex
	var released, tenantReleased, finishing bool
	releaseTenant := func() {
		mu.Lock()
		defer mu.Unlock()
		if released || tenantReleased || tenant == nil {
			return
		}
		// Allow only one additional finishing cohort per tenant. A hot tenant
		// cannot turn a long index wait into an unbounded queue of graph views
		// or consume every global slot after repeatedly releasing publication.
		select {
		case tenant.finishing <- struct{}{}:
			finishing, tenantReleased = true, true
			releaseSlot(tenant.slot)
		default:
		}
	}
	release := sync.OnceFunc(func() {
		mu.Lock()
		defer mu.Unlock()
		released = true
		a.active.Add(-1)
		releaseSlot(a.global)
		if !tenantReleased {
			releaseSlot(tenantSlot(tenant))
		}
		if finishing {
			releaseSlot(tenant.finishing)
		}
		a.releaseTenant(tenantID, tenant)
		cancel()
	})
	return writeAdmissionLease{release: release, releaseTenant: releaseTenant}, time.Since(start), nil
}

func (a *WriteAdmission) QueueTimeout() time.Duration {
	if a == nil {
		return 0
	}
	return a.queueTimeout
}

func withWriteQueueTimeout(ctx context.Context, queueTimeout time.Duration) (context.Context, context.CancelFunc) {
	if queueTimeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, queueTimeout)
}
