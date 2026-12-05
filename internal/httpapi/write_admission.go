package httpapi

import (
	"context"
	"errors"
	"time"
)

var errWriteAdmissionQueueTimeout = errors.New("write admission queue timeout")

type WriteAdmission struct {
	slotAdmission
}

func NewWriteAdmission(maxGlobal int, maxPerTenant int, queueTimeout time.Duration) *WriteAdmission {
	admission := &WriteAdmission{}
	admission.init(maxGlobal, maxPerTenant, queueTimeout, func() error {
		return errWriteAdmissionQueueTimeout
	})
	return admission
}

func (a *WriteAdmission) Acquire(ctx context.Context, tenantID string) (func(), time.Duration, error) {
	if a == nil {
		return func() {}, 0, nil
	}
	start := time.Now()
	release, err := a.slotAdmission.acquire(ctx, tenantID)
	return release, time.Since(start), err
}
