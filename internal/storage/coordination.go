package storage

import (
	"context"
	"errors"
	"time"
)

const (
	CoordinationLocal    = "local"
	CoordinationPostgres = "postgres"
	CoordinationCoord    = "coord"
	CoordinationS3CAS    = "s3cas"
)

var ErrWriteConflict = errors.New("write conflict")

var ErrIdempotencyInProgress = errors.New("idempotency request is in progress")

type CoordinatorStatus struct {
	Backend        string    `json:"backend"`
	Available      bool      `json:"available"`
	SchemaVersion  int       `json:"schema_version"`
	Namespace      string    `json:"namespace,omitempty"`
	Tenants        int64     `json:"tenants"`
	OutboxBacklog  int64     `json:"outbox_backlog"`
	DerivedBacklog int64     `json:"derived_backlog"`
	MaxMirrorLag   int64     `json:"max_legacy_mirror_lag"`
	CheckedAt      time.Time `json:"checked_at"`
	LastError      string    `json:"last_error,omitempty"`
}

type CollectorStateUpdate struct {
	Source      string
	CollectorID string
	BatchID     string
	Cursor      string
	Version     int64
}

func (s *TenantStore) CoordinationBackend() string {
	if s == nil {
		return CoordinationLocal
	}
	if FindCoordinatedObjectStore(s.Objects) != nil {
		return CoordinationCoord
	}
	if isS3BackedStore(s.Objects) {
		return CoordinationS3CAS
	}
	return CoordinationLocal
}

func (s *TenantStore) CoordinatorStatus(ctx context.Context) CoordinatorStatus {
	backend := s.CoordinationBackend()
	checkedAt := time.Now().UTC()
	if s == nil {
		return CoordinatorStatus{Backend: backend, Available: true, CheckedAt: checkedAt}
	}
	cs := FindCoordinatedObjectStore(s.Objects)
	if cs == nil {
		return CoordinatorStatus{Backend: backend, Available: true, Namespace: s.Prefix, CheckedAt: checkedAt}
	}
	err := cs.ProbeCoord(ctx)
	status := CoordinatorStatus{
		Backend:   backend,
		Available: err == nil,
		Namespace: s.Prefix,
		CheckedAt: checkedAt,
	}
	if err != nil {
		status.LastError = err.Error()
	}
	cs.setCachedCoordinatorStatus(status)
	return status
}

func (s *TenantStore) CachedCoordinatorStatus() CoordinatorStatus {
	if s == nil {
		return localCoordinatorStatus()
	}
	if cs := FindCoordinatedObjectStore(s.Objects); cs != nil {
		if st, ok := cs.cachedCoordinatorStatus(); ok {
			return st
		}
		return CoordinatorStatus{Backend: CoordinationCoord, Available: true, Namespace: s.Prefix, CheckedAt: time.Now().UTC()}
	}
	return CoordinatorStatus{Backend: s.CoordinationBackend(), Available: true, Namespace: s.Prefix, CheckedAt: time.Now().UTC()}
}

func localCoordinatorStatus() CoordinatorStatus {
	return CoordinatorStatus{Backend: CoordinationLocal, Available: true, CheckedAt: time.Now().UTC()}
}
