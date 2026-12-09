package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/lease"
)

const (
	DefaultWriterLeaseTTL       = 30 * time.Second
	writerLeaseBatchConcurrency = 8
)

type WriterLease = lease.WriterLease

func (s *TenantStore) writerLeaseTTL() time.Duration {
	if s.LeaseTTL > 0 {
		return s.LeaseTTL
	}
	if isS3BackedStore(s.Objects) || s.coordStore() != nil {
		return DefaultWriterLeaseTTL
	}
	return 0
}

func (s *TenantStore) writerLeaseRenewMargin() time.Duration {
	ttl := s.writerLeaseTTL()
	margin := ttl / 3
	if margin <= 0 {
		return 0
	}
	return margin
}

func (s *TenantStore) acquireWriterLease(ctx context.Context, tenantID string) error {
	if bound, ok := s.writerFenceFromContext(ctx, tenantID); ok {
		return s.ensureBoundWriterLease(ctx, tenantID, bound.fence)
	}
	return s.acquireWriterLeaseMode(ctx, tenantID, false)
}

func (s *TenantStore) acquireWriterLeaseForPurge(ctx context.Context, tenantID string) error {
	return s.acquireWriterLeaseMode(ctx, tenantID, true)
}

func (s *TenantStore) acquireWriterLeaseMode(ctx context.Context, tenantID string, allowPurged bool) error {
	now := mutationTime(ctx)
	if _, _, ok := s.getCachedWriterLeaseAt(tenantID, now); ok {
		return nil
	}
	if !allowPurged {
		purged, err := s.tenantPurgeTombstoneExists(ctx, tenantID)
		if err != nil {
			return err
		}
		if purged {
			return ErrTenantDeleted
		}
	}
	if cs := s.coordStore(); cs != nil {
		return s.acquireCoordWriterLeaseMode(ctx, cs, tenantID, allowPurged)
	}
	token, err := mutationID(ctx, "lease")
	if err != nil {
		return fmt.Errorf("create writer fence: %w", err)
	}
	ttl := s.writerLeaseTTL()
	var expiresAt time.Time
	if ttl > 0 {
		expiresAt = now.Add(ttl)
	}
	next := WriterLease{
		TenantID:   tenantID,
		OwnerID:    s.InstanceID,
		FenceToken: token,
		FenceEpoch: 1,
		UpdatedAt:  now,
		ExpiresAt:  expiresAt,
	}
	if allowPurged {
		metadata, exists, _, err := s.getTenantPurgeTombstone(ctx, tenantID)
		if err != nil {
			return err
		}
		lastEpoch := tenantPurgeFenceEpoch(metadata)
		if exists && lastEpoch >= next.FenceEpoch {
			next.FenceEpoch = lastEpoch + 1
		}
	}
	prev, _, hadPrev := s.getCachedWriterLeaseAny(tenantID)
	key := s.writerLeaseKey(tenantID)
	for attempt := 0; attempt < s.retryCount(); attempt++ {
		s.clearWriterObjectKey(key)
		now = mutationTime(ctx)
		next.UpdatedAt = now
		if ttl > 0 {
			next.ExpiresAt = now.Add(ttl)
		} else {
			next.ExpiresAt = time.Time{}
		}

		current, meta, err := s.getWriterLease(ctx, tenantID, key)
		switch {
		case errors.Is(err, ErrNotFound):
			if meta, err := s.putLease(ctx, key, next, ObjectMeta{Key: key}); err == nil {
				s.invalidateWriterTakeoverState(tenantID)
				return s.finishWriterLeaseAcquire(ctx, tenantID, next, meta)
			} else if !errors.Is(err, ErrConflict) {
				return err
			}
		case err != nil:
			return err
		case current.OwnerID == s.InstanceID || lease.Expired(current, now):
			sameOwner := current.OwnerID == s.InstanceID && current.OwnerID != "" && (current.ExpiresAt.IsZero() || now.Before(current.ExpiresAt))
			candidate := next
			if sameOwner {
				if current.FenceToken != "" {
					candidate.FenceToken = current.FenceToken
				}
				if current.FenceEpoch > 0 {
					candidate.FenceEpoch = current.FenceEpoch
				}
			} else if current.FenceEpoch >= candidate.FenceEpoch {
				candidate.FenceEpoch = current.FenceEpoch + 1
			}
			if meta, err := s.putLease(ctx, key, candidate, meta); err == nil {
				if !sameOwner || !hadPrev || prev.FenceToken != candidate.FenceToken || prev.FenceEpoch != candidate.FenceEpoch || current.FenceToken != candidate.FenceToken {
					s.invalidateWriterTakeoverState(tenantID)
					return s.finishWriterLeaseAcquire(ctx, tenantID, candidate, meta)
				}
				// Same owner lease renewal with already-published fence:
				// avoid rewriting manifest.parquet unnecessarily while refreshing cache.
				s.setCachedWriterLease(tenantID, candidate, meta)
				return nil
			} else if !errors.Is(err, ErrConflict) {
				return err
			}
		default:
			s.deleteCachedWriterLease(tenantID)
			return fmt.Errorf("%w: tenant %q writer lease is held by %q until %s", ErrLeaseHeld, tenantID, current.OwnerID, current.ExpiresAt.Format(time.RFC3339))
		}
		s.deleteCachedWriterLease(tenantID)
		hadPrev = false
		if err := retryDelay(ctx, attempt); err != nil {
			return err
		}
	}
	return fmt.Errorf("%w: tenant %q lease changed during acquire", ErrConflict, tenantID)
}

func (s *TenantStore) finishWriterLeaseAcquire(ctx context.Context, tenantID string, lease WriterLease, meta ObjectMeta) error {
	if err := s.publishWriterFence(ctx, tenantID, lease); err != nil {
		s.deleteCachedWriterLease(tenantID)
		return err
	}
	s.setCachedWriterLease(tenantID, lease, meta)
	return nil
}

// StartLeaseRenewal periodically renews active writer leases held by this instance
// so long-running compactions, index rebuilds, imports, or hot tenants stay fenced
// without expiring mid-operation.
func (s *TenantStore) StartLeaseRenewal(ctx context.Context) {
	ttl := s.writerLeaseTTL()
	if ttl <= 0 {
		return
	}
	interval := max(50*time.Millisecond, ttl/3)
	s.StartBackground(ctx, func(loopCtx context.Context) {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-loopCtx.Done():
				return
			case <-ticker.C:
				s.renewHeldWriterLeases(loopCtx)
			}
		}
	})
}

func (s *TenantStore) renewHeldWriterLeases(ctx context.Context) {
	ttl := s.writerLeaseTTL()
	if ttl <= 0 {
		return
	}
	tenants := s.cachedWriterLeaseTenants()
	runBoundedTenantWork(ctx, tenants, writerLeaseBatchConcurrency, func(workCtx context.Context, tenantID string) {
		renewCtx, cancel := context.WithTimeout(workCtx, min(5*time.Second, ttl))
		defer cancel()
		_ = s.renewSingleWriterLease(renewCtx, tenantID)
	})
}

func (s *TenantStore) renewSingleWriterLease(ctx context.Context, tenantID string) error {
	ttl := s.writerLeaseTTL()
	if ttl <= 0 {
		return nil
	}
	cached, meta, ok := s.getCachedWriterLeaseAny(tenantID)
	if !ok || cached.OwnerID == "" || cached.OwnerID != s.InstanceID {
		return nil
	}
	expected := writerFenceRef{
		ownerID: cached.OwnerID,
		token:   cached.FenceToken,
		epoch:   cached.FenceEpoch,
	}
	now := time.Now().UTC()
	if !cached.ExpiresAt.IsZero() && !now.Before(cached.ExpiresAt) {
		s.evictCachedWriterLeaseIfMatches(tenantID, expected)
		return nil
	}
	if !cached.ExpiresAt.IsZero() && now.Add(ttl/2).Before(cached.ExpiresAt) {
		return nil
	}
	if cs := s.coordStore(); cs != nil {
		ns := coord.TenantLeaseNamespace(s.Prefix, tenantID)
		cl, err := cs.RenewLease(ctx, ns, cached.OwnerID, cached.FenceToken, cached.FenceEpoch, ttl)
		if err != nil {
			if errors.Is(err, coord.ErrLeaseFenced) || errors.Is(err, coord.ErrLeaseHeld) {
				s.evictCachedWriterLeaseIfMatches(tenantID, expected)
			}
			return translateCoordErr(err)
		}
		next := writerLeaseFromCoord(tenantID, cl)
		nextMeta := ObjectMeta{
			Key:          s.writerLeaseKey(tenantID),
			ETag:         formatLeaseETag(cl),
			LastModified: cl.UpdatedAt,
			Exists:       true,
		}
		s.updateCachedWriterLeaseIfMatches(tenantID, expected, next, nextMeta)
		return nil
	}
	next := cached
	next.UpdatedAt = now
	next.ExpiresAt = now.Add(ttl)
	key := s.writerLeaseKey(tenantID)
	nextMeta, err := s.putLease(ctx, key, next, meta)
	if err != nil {
		if errors.Is(err, ErrConflict) {
			s.evictCachedWriterLeaseIfMatches(tenantID, expected)
		}
		return err
	}
	s.updateCachedWriterLeaseIfMatches(tenantID, expected, next, nextMeta)
	return nil
}

// ReleaseHeldWriterLeases retires all writer leases currently cached on this
// node in-place (preserving FenceEpoch so the next writer still increments the
// epoch) to allow zero-wait stateless failover during rolling shutdowns.
func (s *TenantStore) ReleaseHeldWriterLeases(ctx context.Context) {
	tenants := s.cachedWriterLeaseTenants()
	cs := s.coordStore()
	runBoundedTenantWork(ctx, tenants, writerLeaseBatchConcurrency, func(workCtx context.Context, tenantID string) {
		cached, meta, ok := s.getCachedWriterLeaseAny(tenantID)
		if !ok || cached.OwnerID == "" || cached.OwnerID != s.InstanceID {
			return
		}
		expected := writerFenceRef{
			ownerID: cached.OwnerID,
			token:   cached.FenceToken,
			epoch:   cached.FenceEpoch,
		}
		if cs != nil {
			ns := coord.TenantLeaseNamespace(s.Prefix, tenantID)
			_ = cs.ReleaseLease(workCtx, ns, cached.OwnerID, cached.FenceToken, cached.FenceEpoch)
			s.evictCachedWriterLeaseIfMatches(tenantID, expected)
			return
		}
		now := time.Now().UTC()
		retired := cached
		retired.OwnerID = ""
		retired.ExpiresAt = now.Add(-time.Nanosecond)
		retired.UpdatedAt = now
		_, _ = s.putLease(workCtx, s.writerLeaseKey(tenantID), retired, meta)
		s.evictCachedWriterLeaseIfMatches(tenantID, expected)
	})
}

func runBoundedTenantWork(ctx context.Context, tenants []string, maxWorkers int, fn func(context.Context, string)) {
	if len(tenants) == 0 || ctx.Err() != nil {
		return
	}
	if len(tenants) == 1 || maxWorkers <= 1 {
		for _, tenantID := range tenants {
			if ctx.Err() != nil {
				return
			}
			fn(ctx, tenantID)
		}
		return
	}
	workers := min(maxWorkers, len(tenants))
	jobs := make(chan string, len(tenants))
	for _, tenantID := range tenants {
		jobs <- tenantID
	}
	close(jobs)
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for tenantID := range jobs {
				if ctx.Err() != nil {
					return
				}
				fn(ctx, tenantID)
			}
		}()
	}
	wg.Wait()
}

func (s *TenantStore) releaseWriterLeaseForPurge(ctx context.Context, tenantID string) error {
	key := s.writerLeaseKey(tenantID)
	s.clearWriterObjectKey(key)
	lease, meta, err := s.getWriterLease(ctx, tenantID, key)
	if errors.Is(err, ErrNotFound) {
		s.deleteCachedWriterLease(tenantID)
		return nil
	}
	if err != nil {
		return err
	}
	cached, _, ok := s.getCachedWriterLeaseAny(tenantID)
	if !ok || lease.OwnerID != s.InstanceID || lease.FenceToken != cached.FenceToken || lease.FenceEpoch != cached.FenceEpoch {
		return fmt.Errorf("%w: tenant %q writer lease changed during purge", ErrLeaseHeld, tenantID)
	}
	if cs := s.coordStore(); cs != nil {
		ns := coord.TenantLeaseNamespace(s.Prefix, tenantID)
		if err := cs.ReleaseLease(ctx, ns, cached.OwnerID, cached.FenceToken, cached.FenceEpoch); err != nil {
			if errors.Is(err, coord.ErrNotFound) {
				s.deleteCachedWriterLease(tenantID)
				return nil
			}
			return translateCoordErr(err)
		}
		s.deleteCachedWriterLease(tenantID)
		return nil
	}
	err = s.Objects.DeleteConditional(ctx, key, PutCondition{IfMatch: meta.ETag})
	if err == nil || errors.Is(err, ErrNotFound) {
		s.deleteCachedWriterLease(tenantID)
		return nil
	}
	if !errors.Is(err, ErrConditionalDeleteUnsupported) {
		return err
	}
	now := mutationTime(ctx)
	lease.OwnerID = ""
	lease.ExpiresAt = now.Add(-time.Nanosecond)
	lease.UpdatedAt = now
	_, err = s.putLease(ctx, key, lease, meta)
	if err == nil {
		s.deleteCachedWriterLease(tenantID)
	}
	return err
}

func (s *TenantStore) GetWriterLease(ctx context.Context, tenantID string) (WriterLease, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return WriterLease{}, err
	}
	lease, _, err := s.getWriterLease(ctx, tenantID, s.writerLeaseKey(tenantID))
	return lease, err
}

func (s *TenantStore) getWriterLease(ctx context.Context, tenantID string, key string) (WriterLease, ObjectMeta, error) {
	if cs := s.coordStore(); cs != nil {
		ns := coord.TenantLeaseNamespace(s.Prefix, tenantID)
		cl, err := cs.GetLease(ctx, ns)
		if err != nil {
			return WriterLease{}, ObjectMeta{Key: key}, translateCoordErr(err)
		}
		wl := writerLeaseFromCoord(tenantID, cl)
		meta := ObjectMeta{
			Key:          key,
			ETag:         formatLeaseETag(cl),
			LastModified: cl.UpdatedAt,
			Exists:       true,
		}
		return wl, meta, nil
	}
	if cached, meta, ok := s.getCachedWriterLeaseAny(tenantID); ok {
		current, err := objectMeta(ctx, s.Objects, key)
		if err != nil {
			return WriterLease{}, current, err
		}
		if current.ETag == meta.ETag {
			return cached, current, nil
		}
	}
	data, meta, err := s.Objects.GetWithMeta(ctx, key)
	if err != nil {
		return WriterLease{}, meta, err
	}
	if !isParquetBytes(data) {
		return WriterLease{}, meta, fmt.Errorf("unsupported writer lease: only parquet leases are readable")
	}
	lease, err := decodeParquetWriterLease(ctx, data)
	if err != nil {
		return WriterLease{}, meta, err
	}
	if lease.TenantID != "" && lease.TenantID != tenantID {
		return WriterLease{}, meta, fmt.Errorf("writer lease tenant mismatch: path tenant %q contains tenant %q", tenantID, lease.TenantID)
	}
	if lease.TenantID == "" {
		lease.TenantID = tenantID
	}
	return lease, meta, nil
}

func (s *TenantStore) putLease(ctx context.Context, key string, lease WriterLease, meta ObjectMeta) (ObjectMeta, error) {
	data, err := marshalParquetWriterLease(ctx, lease)
	if err != nil {
		return ObjectMeta{}, err
	}
	condition := PutCondition{}
	if meta.Exists {
		condition.IfMatch = meta.ETag
	} else {
		condition.IfNoneMatch = true
	}
	return s.Objects.PutConditional(ctx, key, data, condition)
}

func (s *TenantStore) retryCount() int {
	if s.MaxRetries < 1 {
		return 1
	}
	return s.MaxRetries
}

func writerLeaseFromCoord(tenantID string, cl coord.Lease) WriterLease {
	return WriterLease{
		TenantID:   tenantID,
		OwnerID:    cl.OwnerID,
		FenceToken: cl.FenceToken,
		FenceEpoch: cl.FenceEpoch,
		UpdatedAt:  cl.UpdatedAt,
		ExpiresAt:  cl.ExpiresAt,
	}
}

func (s *TenantStore) acquireCoordWriterLeaseMode(ctx context.Context, cs coord.Store, tenantID string, allowPurged bool) error {
	ns := coord.TenantLeaseNamespace(s.Prefix, tenantID)
	key := s.writerLeaseKey(tenantID)
	if allowPurged {
		metadata, exists, _, err := s.getTenantPurgeTombstone(ctx, tenantID)
		if err != nil {
			return err
		}
		if lastEpoch := tenantPurgeFenceEpoch(metadata); exists && lastEpoch > 0 {
			if setter, ok := cs.(coord.EpochWatermarkSetter); ok {
				if err := setter.EnsureMinEpoch(ctx, ns, lastEpoch); err != nil {
					return translateCoordErr(err)
				}
			}
		}
	}
	prev, _, hadPrev := s.getCachedWriterLeaseAny(tenantID)
	s.clearWriterObjectKey(key)
	cl, err := cs.AcquireLease(ctx, ns, s.InstanceID, s.writerLeaseTTL())
	if err != nil {
		s.deleteCachedWriterLease(tenantID)
		return translateCoordErr(err)
	}
	next := writerLeaseFromCoord(tenantID, cl)
	meta := ObjectMeta{
		Key:          key,
		ETag:         formatLeaseETag(cl),
		LastModified: cl.UpdatedAt,
		Exists:       true,
	}
	if !hadPrev || prev.FenceToken != next.FenceToken || prev.FenceEpoch != next.FenceEpoch {
		s.invalidateWriterTakeoverState(tenantID)
		return s.finishWriterLeaseAcquire(ctx, tenantID, next, meta)
	}
	s.setCachedWriterLease(tenantID, next, meta)
	return nil
}
