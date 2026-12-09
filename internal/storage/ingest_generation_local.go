package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path"
)

func (s *TenantStore) localIngestGenerationKey(tenantID string) string {
	return path.Join(s.Prefix, "control", "tenant-generations", tenantID+".json")
}

func (s *TenantStore) localIngestGeneration(ctx context.Context, tenantID string) (int64, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return 0, err
	}
	key := s.localIngestGenerationKey(tenantID)
	s.clearWriterObjectKey(key)
	probeCtx := withExpectedObjectNotFound(ctx)
	data, err := s.Objects.Get(probeCtx, key)
	generation := int64(1)
	if errors.Is(err, ErrNotFound) {
		if _, markerErr := s.Objects.Get(probeCtx, s.tenantPurgeTombstoneKey(tenantID)); markerErr == nil {
			generation = 2
		} else if !errors.Is(markerErr, ErrNotFound) {
			return 0, markerErr
		}
		return generation, nil
	}
	if err != nil {
		return 0, err
	}
	if err := json.Unmarshal(data, &generation); err != nil || generation < 1 {
		return 0, fmt.Errorf("invalid persisted WAL generation for tenant %q", tenantID)
	}
	return generation, nil
}

// advanceLocalIngestGeneration atomically increments the tenant's WAL/task
// generation record outside the tenant prefix so stale queued WAL work or old
// bulk-import checkpoints cannot apply after purge or restore.
func (s *TenantStore) advanceLocalIngestGeneration(ctx context.Context, tenantID string) error {
	if err := ValidateTenantID(tenantID); err != nil {
		return err
	}
	key := s.localIngestGenerationKey(tenantID)
	probeCtx := withExpectedObjectNotFound(ctx)
	for attempt := 0; attempt < max(3, s.retryCount()); attempt++ {
		s.clearWriterObjectKey(key)
		data, meta, err := s.Objects.GetWithMeta(probeCtx, key)
		generation := int64(1)
		if errors.Is(err, ErrNotFound) {
			if _, markerErr := s.Objects.Get(probeCtx, s.tenantPurgeTombstoneKey(tenantID)); markerErr == nil {
				generation = 2
			} else if !errors.Is(markerErr, ErrNotFound) {
				return markerErr
			}
		} else if err != nil {
			return err
		} else if err := json.Unmarshal(data, &generation); err != nil || generation < 1 {
			return fmt.Errorf("invalid persisted WAL generation for tenant %q", tenantID)
		}
		if generation == math.MaxInt64 {
			return fmt.Errorf("tenant WAL generation exhausted")
		}
		encoded, err := json.Marshal(generation + 1)
		if err != nil {
			return err
		}
		cond := PutCondition{IfNoneMatch: !meta.Exists}
		if meta.Exists {
			cond.IfMatch = meta.ETag
		}
		if _, err := s.Objects.PutConditional(ctx, key, encoded, cond); err == nil {
			return nil
		} else if !errors.Is(err, ErrConflict) {
			return err
		}
	}
	return fmt.Errorf("%w: advance tenant %q WAL generation conflicted", ErrConflict, tenantID)
}

func (s *TenantStore) validateLocalIngestGeneration(ctx context.Context, tenantID string, expected int64) error {
	if expected == 0 {
		return nil
	}
	current, err := s.localIngestGeneration(ctx, tenantID)
	if err != nil {
		return err
	}
	if expected == legacyUnboundIngestGeneration && current == 1 {
		return nil
	}
	if current != expected {
		return fmt.Errorf("%w: %w: tenant %q WAL generation changed from %d to %d", ErrTenantDeleted, errIngestGenerationFenced, tenantID, expected, current)
	}
	return nil
}
