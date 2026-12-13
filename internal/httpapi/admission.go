package httpapi

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/query"
	"golang.org/x/sync/semaphore"
)

type slotAdmission struct {
	finishingEnabled bool
	adaptive         bool
	global           chan struct{}
	perTenantMax     int
	queueTimeout     time.Duration
	timeoutErr       func() error
	mu               sync.Mutex
	tenants          map[string]*tenantAdmission
	idle             []*tenantAdmission
	active           atomic.Int64
	waiting          atomic.Int64
}

type tenantAdmission struct {
	window    *semaphore.Weighted
	finishing chan struct{}
	slot      chan struct{}
	refs      int
}

type QueryAdmission struct {
	slotAdmission
}

func (a *slotAdmission) init(maxGlobal int, maxPerTenant int, queueTimeout time.Duration, timeoutErr func() error) {
	a.perTenantMax = maxPerTenant
	a.queueTimeout = queueTimeout
	a.timeoutErr = timeoutErr
	a.tenants = map[string]*tenantAdmission{}
	if maxGlobal > 0 {
		a.global = make(chan struct{}, maxGlobal)
	}
}

func NewQueryAdmission(maxGlobal int, maxPerTenant int, queueTimeout time.Duration) *QueryAdmission {
	admission := &QueryAdmission{}
	admission.init(maxGlobal, maxPerTenant, queueTimeout, queryAdmissionTimeoutError)
	return admission
}

func queryAdmissionTimeoutError() error {
	return fmt.Errorf("%w: query admission queue timeout", query.ErrLimitExceeded)
}

func (a *QueryAdmission) Acquire(ctx context.Context, tenantID string) (func(), error) {
	if a == nil {
		return func() {}, nil
	}
	return a.slotAdmission.acquire(ctx, tenantID)
}

func (a *slotAdmission) acquire(ctx context.Context, tenantID string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a.waiting.Add(1)
	defer a.waiting.Add(-1)

	tenant := a.retainTenant(tenantID)
	tSlot := tenantSlot(tenant)
	// Fast path: try acquiring both slots non-blockingly before allocating a
	// queue-timeout context and timer.
	if tryAcquireSlot(tSlot) {
		if tryAcquireSlot(a.global) {
			if err := ctx.Err(); err != nil {
				releaseSlot(a.global)
				releaseSlot(tSlot)
				a.releaseTenant(tenantID, tenant)
				return nil, err
			}
			return a.makeRelease(tenantID, tenant), nil
		}
		// Tenant slot acquired; wait only on global slot.
		waitCtx, cancel := a.withQueueTimeout(ctx)
		defer cancel()
		if err := a.acquireSlotBlocking(ctx, waitCtx, a.global); err != nil {
			releaseSlot(tSlot)
			a.releaseTenant(tenantID, tenant)
			return nil, err
		}
		return a.makeRelease(tenantID, tenant), nil
	}

	waitCtx, cancel := a.withQueueTimeout(ctx)
	defer cancel()
	if err := a.acquireSlotBlocking(ctx, waitCtx, tSlot); err != nil {
		a.releaseTenant(tenantID, tenant)
		return nil, err
	}
	if err := a.acquireSlotBlocking(ctx, waitCtx, a.global); err != nil {
		releaseSlot(tSlot)
		a.releaseTenant(tenantID, tenant)
		return nil, err
	}
	return a.makeRelease(tenantID, tenant), nil
}

func (a *slotAdmission) makeRelease(tenantID string, tenant *tenantAdmission) func() {
	a.active.Add(1)
	return sync.OnceFunc(func() {
		a.active.Add(-1)
		releaseSlot(a.global)
		releaseSlot(tenantSlot(tenant))
		a.releaseTenant(tenantID, tenant)
	})
}

func (a *slotAdmission) withQueueTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if a.queueTimeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, a.queueTimeout)
}

func (a *slotAdmission) retainTenant(tenantID string) *tenantAdmission {
	if a.perTenantMax <= 0 {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	tenant := a.tenants[tenantID]
	if tenant == nil {
		if n := len(a.idle); n > 0 {
			tenant = a.idle[n-1]
			a.idle[n-1] = nil
			a.idle = a.idle[:n-1]
		} else {
			tenant = &tenantAdmission{slot: make(chan struct{}, a.perTenantMax)}
			if a.adaptive {
				tenant.window = semaphore.NewWeighted(int64(a.perTenantMax))
			}
			if a.finishingEnabled {
				tenant.finishing = make(chan struct{}, a.perTenantMax)
			}
		}
		a.tenants[tenantID] = tenant
	}
	tenant.refs++
	return tenant
}

func (a *slotAdmission) releaseTenant(tenantID string, tenant *tenantAdmission) {
	if tenant == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	current := a.tenants[tenantID]
	if current != tenant {
		return
	}
	tenant.refs--
	if tenant.refs <= 0 && len(tenant.slot) == 0 {
		delete(a.tenants, tenantID)
		if len(a.idle) < 64 {
			tenant.refs = 0
			a.idle = append(a.idle, tenant)
		}
	}
}

func (a *slotAdmission) observation() admissionObservation {
	return admissionObservation{
		Enabled:        true,
		Active:         a.active.Load(),
		Waiting:        a.waiting.Load(),
		GlobalLimit:    cap(a.global),
		PerTenantLimit: a.perTenantMax,
		QueueSeconds:   a.queueTimeout.Seconds(),
	}
}

func tenantSlot(tenant *tenantAdmission) chan struct{} {
	if tenant == nil {
		return nil
	}
	return tenant.slot
}

func tryAcquireSlot(slot chan struct{}) bool {
	if slot == nil {
		return true
	}
	select {
	case slot <- struct{}{}:
		return true
	default:
		return false
	}
}

func (a *slotAdmission) acquireSlotBlocking(parentCtx, waitCtx context.Context, slot chan struct{}) error {
	if slot == nil {
		return nil
	}
	if err := parentCtx.Err(); err != nil {
		return err
	}
	if waitCtx.Err() != nil {
		return a.timeoutErr()
	}
	select {
	case slot <- struct{}{}:
		if err := parentCtx.Err(); err != nil {
			releaseSlot(slot)
			return err
		}
		if waitCtx.Err() != nil {
			releaseSlot(slot)
			return a.timeoutErr()
		}
		return nil
	case <-waitCtx.Done():
		if err := parentCtx.Err(); err != nil {
			return err
		}
		return a.timeoutErr()
	}
}

func releaseSlot(slot chan struct{}) {
	if slot == nil {
		return
	}
	<-slot
}
