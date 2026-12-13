package httpapi

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

var errWriteAdmissionQueueTimeout = errors.New("write admission queue timeout")

type WriteAdmission struct {
	slotAdmission
	wal             *slotAdmission
	walContractions atomic.Uint64
}

// ConfigureWAL separates acceptance from the regular write gate. Call before
// serving. Global capacity, queue deadlines and aggregate counters stay shared.
func (a *WriteAdmission) ConfigureWAL(maxPerTenant int) {
	if maxPerTenant <= 0 {
		a.wal = nil
		return
	}
	a.wal = &slotAdmission{adaptive: true}
	a.wal.init(0, maxPerTenant, a.queueTimeout, a.timeoutErr)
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
	return a.acquireFor(ctx, tenantID, queueTimeout, nil)
}

func (a *WriteAdmission) acquireFor(ctx context.Context, tenantID string, queueTimeout time.Duration, walPressure func(string) bool) (writeAdmissionLease, time.Duration, error) {
	start := time.Now()
	if a == nil {
		return writeAdmissionLease{release: func() {}, releaseTenant: func() {}}, 0, nil
	}
	a.waiting.Add(1)
	defer a.waiting.Add(-1)
	waitCtx, cancel := withWriteQueueTimeout(ctx, queueTimeout)
	pool := &a.slotAdmission
	if walPressure != nil && a.wal != nil {
		pool = a.wal
	}
	tenant := pool.retainTenant(tenantID)
	if err := a.acquireSlotBlocking(ctx, waitCtx, tenantSlot(tenant)); err != nil {
		pool.releaseTenant(tenantID, tenant)
		cancel()
		return writeAdmissionLease{}, time.Since(start), err
	}
	// Only a bounded set of requests samples pressure ahead of the global
	// gate. A weighted acquisition drains earlier peers without revoking an
	// in-flight append or starving the exclusive waiter behind new arrivals.
	var weight int64
	if tenant != nil && tenant.window != nil {
		weight = 1
		if walPressure(tenantID) {
			weight = int64(pool.perTenantMax)
			if weight > 1 {
				a.walContractions.Add(1)
			}
		}
		if err := tenant.window.Acquire(waitCtx, weight); err != nil {
			releaseSlot(tenant.slot)
			pool.releaseTenant(tenantID, tenant)
			cancel()
			if ctx.Err() == nil {
				err = errWriteAdmissionQueueTimeout
			}
			return writeAdmissionLease{}, time.Since(start), err
		}
	}
	releaseWindow := func() {
		if weight > 0 {
			tenant.window.Release(weight)
		}
	}
	if err := a.acquireSlotBlocking(ctx, waitCtx, a.global); err != nil {
		releaseWindow()
		releaseSlot(tenantSlot(tenant))
		pool.releaseTenant(tenantID, tenant)
		cancel()
		return writeAdmissionLease{}, time.Since(start), err
	}
	a.active.Add(1)
	var mu sync.Mutex
	var released, tenantReleased, finishing bool
	releaseTenant := func() {
		mu.Lock()
		defer mu.Unlock()
		if released || tenantReleased || tenant == nil || tenant.finishing == nil {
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
		releaseWindow()
		if !tenantReleased {
			releaseSlot(tenantSlot(tenant))
		}
		if finishing {
			releaseSlot(tenant.finishing)
		}
		pool.releaseTenant(tenantID, tenant)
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
