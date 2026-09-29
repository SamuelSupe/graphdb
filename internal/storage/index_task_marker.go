package storage

import (
	"context"
	"errors"
	"fmt"
)

func (s *TenantStore) clearIndexRebuildRunningMarker(ctx context.Context, tenantID, taskID string) error {
	if err := ValidateTenantID(tenantID); err != nil {
		return err
	}
	// Capture the same fencing scope used by tenant-generation deletes, before
	// reading the marker. Do not reacquire a newer scope after a conflicting read.
	checkCurrent, err := s.indexMarkerDeleteGuard(ctx, tenantID)
	if err != nil {
		return err
	}
	key := s.indexRebuildRunningTaskKey(tenantID)
	for attempt := 0; attempt < s.retryCount(); attempt++ {
		s.clearWriterObjectKey(key)
		data, meta, err := s.Objects.GetWithMeta(withExpectedObjectNotFound(ctx), key)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		task, err := decodeIndexRebuildRunningMarker(ctx, tenantID, data)
		if err != nil && !errors.Is(err, errInvalidIndexTask) {
			return err
		}
		if err == nil && task.ID != taskID {
			return nil // A replacement task owns the marker now.
		}
		if meta.ETag == "" {
			return fmt.Errorf("%w: index task marker has no ETag", ErrConflict)
		}
		if err := checkCurrent(); err != nil {
			return err
		}
		// Task identity and ETag must come from ONE read. The generic delete
		// helper rereads metadata and could otherwise delete a replacement task.
		err = s.Objects.DeleteConditional(ctx, key, PutCondition{IfMatch: meta.ETag})
		if err == nil || errors.Is(err, ErrNotFound) {
			return nil
		}
		if !errors.Is(err, ErrConflict) {
			return err
		}
		if attempt+1 < s.retryCount() {
			if err := retryDelay(ctx, attempt); err != nil {
				return err
			}
		}
	}
	return fmt.Errorf("%w: index task marker changed during cleanup", ErrConflict)
}

func (s *TenantStore) indexMarkerDeleteGuard(ctx context.Context, tenantID string) (func() error, error) {
	if s.writerFenceBound(ctx, tenantID) {
		fence, err := s.prepareTenantWrite(ctx, tenantID)
		if err != nil {
			return nil, err
		}
		return func() error { return s.writerFenceStillCurrent(ctx, tenantID, fence) }, nil
	}
	generation, err := s.currentTenantGeneration(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	return func() error { return s.tenantGenerationStillCurrent(ctx, tenantID, generation) }, nil
}
