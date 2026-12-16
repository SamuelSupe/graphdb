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

func (s *TenantStore) writerLeaseIdleTTL() time.Duration {
	if s.WriterLeaseIdleTTL > 0 {
		return s.WriterLeaseIdleTTL
	}
	ttl := s.writerLeaseTTL()
	if ttl <= 0 {
		return 0
	}
	return max(4*ttl, 2*time.Minute)
}

// TenantWriterLeaseHeldByOther reports whether another writer instance currently
// holds an unexpired writer lease for tenantID. Used by background maintenance
// in multi-writer deployments to avoid stealing leases or churning ErrLeaseHeld.
func (s *TenantStore) TenantWriterLeaseHeldByOther(ctx context.Context, tenantID string) (bool, error) {
	if s.writerLeaseTTL() <= 0 || ValidateTenantID(tenantID) != nil {
		return false, nil
	}
	now := time.Now().UTC()
	if cached, _, ok := s.getCachedWriterLeaseAny(tenantID); ok &&
		cached.OwnerID == s.InstanceID &&
		(cached.ExpiresAt.IsZero() || now.Before(cached.ExpiresAt)) {
		return false, nil
	}
	current, _, err := s.getWriterLease(ctx, tenantID, s.writerLeaseKey(tenantID))
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if current.OwnerID == "" || current.OwnerID == s.InstanceID {
		return false, nil
	}
	return !lease.Expired(current, now), nil
}

// LookupTenantWriterEndpoint reports the currently active writer lease owner and
// advertised HTTP(S) endpoint for tenantID. Returns ownedBySelf=true when this
// instance holds the active lease, or empty ownerID/endpoint when unowned/expired.
func (s *TenantStore) LookupTenantWriterEndpoint(ctx context.Context, tenantID string) (ownerID, endpoint string, ownedBySelf bool, err error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return "", "", false, err
	}
	now := time.Now().UTC()
	if cached, _, ok := s.getCachedWriterLeaseAny(tenantID); ok &&
		cached.OwnerID == s.InstanceID &&
		(cached.ExpiresAt.IsZero() || now.Before(cached.ExpiresAt)) {
		ep := cached.OwnerEndpoint
		if ep == "" {
			ep = s.AdvertiseEndpoint
		}
		return cached.OwnerID, ep, true, nil
	}
	current, _, err := s.getWriterLease(ctx, tenantID, s.writerLeaseKey(tenantID))
	if errors.Is(err, ErrNotFound) {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, err
	}
	if current.OwnerID == "" || lease.Expired(current, now) {
		return "", "", false, nil
	}
	if current.OwnerID == s.InstanceID {
		ep := current.OwnerEndpoint
		if ep == "" {
			ep = s.AdvertiseEndpoint
		}
		return current.OwnerID, ep, true, nil
	}
	return current.OwnerID, current.OwnerEndpoint, false, nil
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
	if s.ReadOnly {
		return fmt.Errorf("%w: tenant %q cannot acquire writer lease on read-only store", ErrLeaseHeld, tenantID)
	}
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
		TenantID:      tenantID,
		OwnerID:       s.InstanceID,
		OwnerEndpoint: s.AdvertiseEndpoint,
		FenceToken:    token,
		FenceEpoch:    1,
		UpdatedAt:     now,
		ExpiresAt:     expiresAt,
	}
	if allowPurged {
		metadata, exists, _, err := s.getTenantPurgeTombstone(ctx, tenantID)
		if err != nil {
			return err
		}
		lastEpoch := tenantPurgeFenceEpoch(metadata)
		if exists && lastEpoch >= next.FenceEpoch {
			next.FenceEpoch, err = coord.AdvanceEpoch(lastEpoch, 1)
			if err != nil {
				return err
			}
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
				s.recordLeaseAcquire(tenantID, "", next.OwnerID, next.FenceEpoch)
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
				candidate.FenceEpoch, err = coord.AdvanceEpoch(current.FenceEpoch, 1)
				if err != nil {
					return err
				}
			}
			if meta, err := s.putLease(ctx, key, candidate, meta); err == nil {
				if !sameOwner || !hadPrev || prev.FenceToken != candidate.FenceToken || prev.FenceEpoch != candidate.FenceEpoch || current.FenceToken != candidate.FenceToken {
					s.invalidateWriterTakeoverState(tenantID)
					s.recordLeaseAcquire(tenantID, current.OwnerID, candidate.OwnerID, candidate.FenceEpoch)
					return s.finishWriterLeaseAcquire(ctx, tenantID, candidate, meta)
				}
				// Same owner lease renewal with already-published fence:
				// avoid rewriting manifest.parquet unnecessarily while refreshing cache.
				expected := writerFenceRef{ownerID: prev.OwnerID, token: prev.FenceToken, epoch: prev.FenceEpoch}
				s.setCachedWriterLeaseIfMissingOrMatches(tenantID, expected, candidate, meta)
				return nil
			} else if !errors.Is(err, ErrConflict) {
				return err
			} else if s.s3IngestOptimizations && sameOwner && hadPrev {
				// A concurrent renewal may have won the CAS. Re-read the
				// actual lease, never just trust a matching owner name.
				expected := writerFenceRef{ownerID: prev.OwnerID, token: prev.FenceToken, epoch: prev.FenceEpoch}
				if writerLeaseMatchesFence(current, expected) {
					fresh, freshMeta, e := s.fetchCurrentWriterLease(ctx, tenantID, expected)
					if e == nil && s.cachedWriterLeaseUsable(fresh, time.Now()) {
						s.setCachedWriterLeaseIfMissingOrMatches(tenantID, expected, fresh, freshMeta)
						return nil
					}
				}
			}
		default:
			s.deleteCachedWriterLease(tenantID)
			s.recordObservedLeaseOwner(tenantID, current.OwnerID, current.FenceEpoch)
			s.recordLeaseConflict(tenantID)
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
	// Stagger background renewal strictly earlier than foreground writerLeaseRenewMargin
	// (ttl/3) to avoid synchronized pure-S3 CAS collisions at 2*ttl/3.
	interval := max(50*time.Millisecond, ttl/4)
	if s.s3IngestOptimizations && s.coordStore() == nil {
		// A tenant can acquire at any phase of the ticker. After half the
		// TTL has elapsed, check again before the final third even if the
		// previous tick just missed eligibility. Only the local scan runs
		// more often; the remote renewal still requires half the TTL.
		interval = max(50*time.Millisecond, ttl/8)
	}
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
	cached, meta, lastActivityAt, busy, ok := s.getCachedWriterLeaseWithActivity(tenantID)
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
	// Release idle writer leases cleanly when no foreground write, local tenant
	// lock, active durable task, or unlocked bound-fence operation has been active
	// for writerLeaseIdleTTL, using an atomic lock+cache handoff to prevent TOCTOU
	// races against concurrent foreground mutations (P0-R7-14).
	if idleTTL := s.writerLeaseIdleTTL(); !busy && idleTTL > 0 && !lastActivityAt.IsZero() && now.Sub(lastActivityAt) >= idleTTL {
		if relLease, relMeta, relExpected, unlock, ok := s.tryBeginIdleLeaseRelease(tenantID, now, idleTTL); ok {
			defer unlock()
			s.releaseSingleWriterLease(ctx, tenantID, relLease, relMeta, relExpected)
			return nil
		}
		// Tenant became busy between checks; re-read activity below before deciding on renewal.
		cached, meta, lastActivityAt, busy, ok = s.getCachedWriterLeaseWithActivity(tenantID)
		if !ok || cached.OwnerID == "" || cached.OwnerID != s.InstanceID {
			return nil
		}
		expected = writerFenceRef{
			ownerID: cached.OwnerID,
			token:   cached.FenceToken,
			epoch:   cached.FenceEpoch,
		}
	}
	if !cached.ExpiresAt.IsZero() && now.Add(ttl/2).Before(cached.ExpiresAt) {
		return nil
	}
	if cs := s.coordStore(); cs != nil {
		ns := coord.TenantLeaseNamespace(s.Prefix, tenantID)
		renewCtx := coord.WithLeaseOwnerEndpoint(ctx, s.AdvertiseEndpoint)
		cl, err := cs.RenewLease(renewCtx, ns, cached.OwnerID, cached.FenceToken, cached.FenceEpoch, ttl)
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
	if s.AdvertiseEndpoint != "" {
		next.OwnerEndpoint = s.AdvertiseEndpoint
	}
	next.UpdatedAt = now
	next.ExpiresAt = now.Add(ttl)
	key := s.writerLeaseKey(tenantID)
	nextMeta, err := s.putLease(ctx, key, next, meta)
	if err != nil {
		if errors.Is(err, ErrConflict) {
			// Another goroutine on this same instance (e.g., foreground acquireWriterLease
			// or ensureBoundWriterLease) may have already renewed this exact fence with a
			// newer ETag; re-read before evicting so we never wipe a freshly renewed entry.
			if latest, latestMeta, gErr := s.getWriterLease(ctx, tenantID, key); gErr == nil &&
				writerLeaseMatchesFence(latest, expected) && s.cachedWriterLeaseUsable(latest, now) {
				s.updateCachedWriterLeaseIfMatches(tenantID, expected, latest, latestMeta)
				return nil
			}
			s.evictCachedWriterLeaseIfMatchesETag(tenantID, expected, meta.ETag)
		}
		return err
	}
	s.updateCachedWriterLeaseIfMatches(tenantID, expected, next, nextMeta)
	return nil
}

func (s *TenantStore) releaseSingleWriterLease(ctx context.Context, tenantID string, cached WriterLease, meta ObjectMeta, expected writerFenceRef) {
	if cs := s.coordStore(); cs != nil {
		ns := coord.TenantLeaseNamespace(s.Prefix, tenantID)
		_ = cs.ReleaseLease(ctx, ns, cached.OwnerID, cached.FenceToken, cached.FenceEpoch)
		s.evictCachedWriterLeaseIfMatches(tenantID, expected)
		return
	}
	now := time.Now().UTC()
	retired := cached
	retired.OwnerID = ""
	retired.OwnerEndpoint = ""
	retired.ExpiresAt = now.Add(-time.Nanosecond)
	retired.UpdatedAt = now
	key := s.writerLeaseKey(tenantID)
	if _, err := s.putLease(ctx, key, retired, meta); errors.Is(err, ErrConflict) {
		// Shutdown may cancel a renewal after S3 accepted it but before its
		// ETag reached the cache. Retry once, only for the same fenced lease.
		latest, current, err := readWriterLeaseObject(ctx, unwrapWriterObjectCache(s.Objects), key)
		if err == nil && current.Exists && current.ETag != "" && latest.TenantID == tenantID && writerLeaseMatchesFence(latest, expected) {
			_, _ = s.putLease(ctx, key, retired, current)
		}
	}
	s.evictCachedWriterLeaseIfMatches(tenantID, expected)
}

// ReleaseHeldWriterLeases retires all writer leases currently cached on this
// node in-place (preserving FenceEpoch so the next writer still increments the
// epoch) to allow zero-wait stateless failover during rolling shutdowns.
func (s *TenantStore) ReleaseHeldWriterLeases(ctx context.Context) {
	tenants := s.cachedWriterLeaseTenants()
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
		s.releaseSingleWriterLease(workCtx, tenantID, cached, meta, expected)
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
	// Always bypass WriterObjectCache when reading pure-S3 writer leases so
	// GetWriterLease / TenantWriterLeaseHeldByOther never observe stale ownership (P1-R7-17).
	rawObjects := unwrapWriterObjectCache(s.Objects)
	if cached, meta, ok := s.getCachedWriterLeaseAny(tenantID); ok {
		current, err := objectMeta(ctx, rawObjects, key)
		if err != nil {
			return WriterLease{}, current, err
		}
		if current.ETag == meta.ETag {
			return cached, current, nil
		}
	}
	lease, meta, err := readWriterLeaseObject(ctx, rawObjects, key)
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

func readWriterLeaseObject(ctx context.Context, objects ObjectStore, key string) (WriterLease, ObjectMeta, error) {
	data, meta, err := objects.GetWithMeta(ctx, key)
	if err != nil {
		return WriterLease{}, meta, err
	}
	if !isParquetBytes(data) {
		return WriterLease{}, meta, fmt.Errorf("unsupported writer lease: only parquet leases are readable")
	}
	lease, err := decodeParquetWriterLease(ctx, data)
	return lease, meta, err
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
		TenantID:      tenantID,
		OwnerID:       cl.OwnerID,
		OwnerEndpoint: cl.OwnerEndpoint,
		FenceToken:    cl.FenceToken,
		FenceEpoch:    cl.FenceEpoch,
		UpdatedAt:     cl.UpdatedAt,
		ExpiresAt:     cl.ExpiresAt,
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
	acqCtx := coord.WithLeaseOwnerEndpoint(ctx, s.AdvertiseEndpoint)
	cl, err := cs.AcquireLease(acqCtx, ns, s.InstanceID, s.writerLeaseTTL())
	if err != nil {
		s.deleteCachedWriterLease(tenantID)
		if errors.Is(err, coord.ErrLeaseHeld) {
			if cur, gErr := cs.GetLease(ctx, ns); gErr == nil && cur.OwnerID != "" {
				s.recordObservedLeaseOwner(tenantID, cur.OwnerID, cur.FenceEpoch)
			}
			s.recordLeaseConflict(tenantID)
		}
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
		prevOwner := ""
		if hadPrev {
			prevOwner = prev.OwnerID
		}
		s.recordLeaseAcquire(tenantID, prevOwner, next.OwnerID, next.FenceEpoch)
		return s.finishWriterLeaseAcquire(ctx, tenantID, next, meta)
	}
	s.setCachedWriterLease(tenantID, next, meta)
	return nil
}
