package httpapi

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

type WriteAdmission struct {
	global       chan struct{}
	perTenantMax int
	queueTimeout time.Duration
	mu           sync.Mutex
	tenants      map[string]*writeTenantAdmission
	active       atomic.Int64
	waiting      atomic.Int64
}

type writeTenantAdmission struct {
	slot chan struct{}
	refs int
}

func NewWriteAdmission(maxGlobal int, maxPerTenant int, queueTimeout time.Duration) *WriteAdmission {
	admission := &WriteAdmission{perTenantMax: maxPerTenant, queueTimeout: queueTimeout, tenants: map[string]*writeTenantAdmission{}}
	if maxGlobal > 0 {
		admission.global = make(chan struct{}, maxGlobal)
	}
	return admission
}

func (a *WriteAdmission) Acquire(ctx context.Context, tenantID string) (func(), time.Duration, error) {
	return a.AcquireWithQueueTimeout(ctx, tenantID, a.QueueTimeout())
}

func (a *WriteAdmission) AcquireWithQueueTimeout(ctx context.Context, tenantID string, queueTimeout time.Duration) (func(), time.Duration, error) {
	start := time.Now()
	if a == nil {
		return func() {}, 0, nil
	}
	a.waiting.Add(1)
	defer a.waiting.Add(-1)
	ctx, cancel := withWriteQueueTimeout(ctx, queueTimeout)
	tenant := a.retainTenant(tenantID)
	if err := acquireWriteSlot(ctx, writeTenantSlot(tenant)); err != nil {
		a.releaseTenant(tenantID, tenant)
		cancel()
		return nil, time.Since(start), err
	}
	if err := acquireWriteSlot(ctx, a.global); err != nil {
		releaseSlot(writeTenantSlot(tenant))
		a.releaseTenant(tenantID, tenant)
		cancel()
		return nil, time.Since(start), err
	}
	a.active.Add(1)
	return func() {
		a.active.Add(-1)
		releaseSlot(a.global)
		releaseSlot(writeTenantSlot(tenant))
		a.releaseTenant(tenantID, tenant)
		cancel()
	}, time.Since(start), nil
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

func (a *WriteAdmission) retainTenant(tenantID string) *writeTenantAdmission {
	if a.perTenantMax <= 0 {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	tenant := a.tenants[tenantID]
	if tenant == nil {
		tenant = &writeTenantAdmission{slot: make(chan struct{}, a.perTenantMax)}
		a.tenants[tenantID] = tenant
	}
	tenant.refs++
	return tenant
}

func (a *WriteAdmission) releaseTenant(tenantID string, tenant *writeTenantAdmission) {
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
	}
}

func writeTenantSlot(tenant *writeTenantAdmission) chan struct{} {
	if tenant == nil {
		return nil
	}
	return tenant.slot
}

func acquireWriteSlot(ctx context.Context, slot chan struct{}) error {
	if slot == nil {
		return nil
	}
	if ctx.Err() != nil {
		return fmt.Errorf("write admission queue timeout")
	}
	select {
	case slot <- struct{}{}:
		if ctx.Err() != nil {
			releaseSlot(slot)
			return fmt.Errorf("write admission queue timeout")
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("write admission queue timeout")
	}
}
