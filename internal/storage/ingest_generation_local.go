package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path"
	"sync"
	"sync/atomic"
	"time"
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

// Persist the implicit first generation once, under the initial manifest's
// writer lease. Readers of old tenants still consult the purge marker when
// there is no generation. Never replace a prior generation on recreation.
func (s *TenantStore) initializeLocalIngestGeneration(ctx context.Context, tenantID string) error {
	key := s.localIngestGenerationKey(tenantID)
	if _, err := s.Objects.Get(withExpectedObjectNotFound(ctx), s.tenantPurgeTombstoneKey(tenantID)); !errors.Is(err, ErrNotFound) {
		return err
	}
	_, err := s.Objects.PutConditional(ctx, key, []byte("1"), PutCondition{IfNoneMatch: true})
	if errors.Is(err, ErrConflict) {
		return nil
	}
	return err
}

// Only an active writer can advance a tenant generation. Bind a read to that
// lease, not to a TTL. Detaching the slot on lifecycle change also fences
// in-flight fills. Publication and task validation always re-read the object.
func (s *TenantStore) writerLocalGeneration(ctx context.Context, tenantID string) (int64, error) {
	if !s.s3IngestOptimizations || s.ReadOnly || s.coordStore() != nil {
		return s.localIngestGeneration(ctx, tenantID)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.lockMu.Lock()
	var slot *atomic.Int64
	if cached, ok := s.writerLeaseCache[tenantID]; ok && s.cachedWriterLeaseUsable(cached.lease, time.Now()) {
		if cached.generation == nil {
			cached.generation = new(atomic.Int64)
			s.writerLeaseCache[tenantID] = cached
		}
		slot = cached.generation
	}
	s.lockMu.Unlock()
	if slot == nil {
		return s.localIngestGeneration(ctx, tenantID)
	}
	if gen := slot.Load(); gen != 0 {
		return gen, nil
	}
	gen, err := s.localIngestGeneration(ctx, tenantID)
	if err == nil {
		slot.Store(gen)
	}
	return gen, err
}

func (s *TenantStore) clearWriterGeneration(tenantID string) {
	s.lockMu.Lock()
	if cached, ok := s.writerLeaseCache[tenantID]; ok {
		cached.generation = nil
		s.writerLeaseCache[tenantID] = cached
	}
	s.lockMu.Unlock()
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
	s.clearWriterGeneration(tenantID)
	defer s.clearWriterGeneration(tenantID)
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
		s.clearWriterGeneration(tenantID)
		return fmt.Errorf("%w: %w: tenant %q WAL generation changed from %d to %d", ErrTenantDeleted, errIngestGenerationFenced, tenantID, expected, current)
	}
	return nil
}

// Under the tenant lock an existing, registered writer can plan against an
// immutable graph while a fresh generation GET runs. A cold acquisition or
// registry repair may write, so those paths must validate synchronously.
func (s *TenantStore) beginWALGenerationCheck(ctx context.Context, tenantID string, expected int64, entries []IngestBatchEntry) (func() error, bool) {
	if !s.s3IngestOptimizations || s.ReadOnly || expected <= 0 || s.coordStore() != nil ||
		s.writerFenceBound(ctx, tenantID) || !s.isRegisteredTenantCached(tenantID) {
		return nil, false
	}
	if graph, ok := s.getWriteCache(tenantID); !ok || !graph.Meta.Exists {
		return nil, false
	}
	if _, _, ok := s.getCachedWriterLease(tenantID); !ok {
		return nil, false
	}
	for _, e := range entries {
		if e.Prepared != nil || e.ReplicatedReceipt != nil {
			return nil, false
		}
	}
	done := make(chan error, 1)
	go func() {
		done <- s.validateLocalIngestGeneration(ctx, tenantID, expected)
	}()
	return sync.OnceValue(func() error { return <-done }), true
}
