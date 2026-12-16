package storage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/lease"
)

type writerFenceContextKey struct{}

type boundWriterFence struct {
	store    *TenantStore
	tenantID string
	leaseKey string
	fence    writerFenceRef
}

type writerFenceRef struct {
	ownerID string
	token   string
	epoch   int64
}

type tenantGenerationRef struct {
	lifecycleGen   int64
	manifestExists bool
}

func (s *TenantStore) prepareTenantWrite(ctx context.Context, tenantID string) (writerFenceRef, error) {
	if bound, ok := s.writerFenceFromContext(ctx, tenantID); ok {
		return bound.fence, nil
	}
	if err := s.acquireWriterLease(ctx, tenantID); err != nil {
		return writerFenceRef{}, err
	}
	lease, _, ok := s.getCachedWriterLeaseAny(tenantID)
	if !ok || lease.FenceToken == "" || lease.FenceEpoch <= 0 {
		return writerFenceRef{}, fmt.Errorf("%w: tenant %q has no active writer fence", ErrLeaseHeld, tenantID)
	}
	return writerFenceRef{ownerID: lease.OwnerID, token: lease.FenceToken, epoch: lease.FenceEpoch}, nil
}

func (s *TenantStore) bindCurrentWriterFence(ctx context.Context, tenantID string) (context.Context, error) {
	if bound, ok := s.writerFenceFromContext(ctx, tenantID); ok {
		if err := s.ensureBoundWriterLease(ctx, tenantID, bound.fence); err != nil {
			return nil, err
		}
		return ctx, nil
	}
	return s.rebindCurrentWriterFence(ctx, tenantID)
}

func (s *TenantStore) rebindCurrentWriterFence(ctx context.Context, tenantID string) (context.Context, error) {
	lease, _, ok := s.getCachedWriterLeaseAny(tenantID)
	if !ok || lease.FenceToken == "" || lease.FenceEpoch <= 0 {
		return nil, fmt.Errorf("%w: tenant %q has no active writer fence", ErrLeaseHeld, tenantID)
	}
	bound := boundWriterFence{
		store:    s,
		tenantID: tenantID,
		leaseKey: s.writerLeaseKey(tenantID),
		fence: writerFenceRef{
			ownerID: lease.OwnerID,
			token:   lease.FenceToken,
			epoch:   lease.FenceEpoch,
		},
	}
	ctx = context.WithValue(ctx, writerFenceContextKey{}, bound)
	if s.coordStore() != nil {
		ctx = coord.WithFenceCheck(ctx, coord.FenceCheck{
			Namespace:  coord.TenantLeaseNamespace(s.Prefix, tenantID),
			OwnerID:    lease.OwnerID,
			FenceToken: lease.FenceToken,
			FenceEpoch: lease.FenceEpoch,
		})
	}
	return ctx, nil
}

func (s *TenantStore) acquireAndBindWriterFence(ctx context.Context, tenantID string) (context.Context, error) {
	if err := s.acquireWriterLease(ctx, tenantID); err != nil {
		return nil, err
	}
	return s.bindCurrentWriterFence(ctx, tenantID)
}

func (s *TenantStore) prepareCreateAndBindWriterFence(ctx context.Context, tenantID string) (context.Context, error) {
	if err := s.prepareTenantCreateLease(ctx, tenantID); err != nil {
		return nil, err
	}
	return s.rebindCurrentWriterFence(ctx, tenantID)
}

func (s *TenantStore) writerFenceFromContext(ctx context.Context, tenantID string) (boundWriterFence, bool) {
	bound, ok := ctx.Value(writerFenceContextKey{}).(boundWriterFence)
	return bound, ok && bound.store == s && bound.tenantID == tenantID && bound.leaseKey == s.writerLeaseKey(tenantID)
}

func (s *TenantStore) writerFenceBound(ctx context.Context, tenantID string) bool {
	_, ok := s.writerFenceFromContext(ctx, tenantID)
	return ok
}

func (s *TenantStore) putTenantConditionalIfBound(ctx context.Context, tenantID string, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	if s.writerFenceBound(ctx, tenantID) {
		return s.putTenantConditional(ctx, tenantID, key, data, condition)
	}
	return s.putTenantGenerationConditional(ctx, tenantID, key, data, condition)
}

func (s *TenantStore) fetchCurrentWriterLease(ctx context.Context, tenantID string, expected writerFenceRef) (WriterLease, ObjectMeta, error) {
	key := s.writerLeaseKey(tenantID)
	s.clearWriterObjectKey(key)
	l, meta, err := s.getWriterLease(ctx, tenantID, key)
	if errors.Is(err, ErrNotFound) {
		s.evictCachedWriterLeaseIfMatches(tenantID, expected)
		return WriterLease{}, ObjectMeta{}, fmt.Errorf("%w: tenant %q writer fence was removed", ErrLeaseHeld, tenantID)
	}
	if err != nil {
		return WriterLease{}, ObjectMeta{}, err
	}
	if !writerLeaseMatchesFence(l, expected) {
		s.evictCachedWriterLeaseIfMatches(tenantID, expected)
		return WriterLease{}, ObjectMeta{}, fmt.Errorf("%w: tenant %q writer fence changed", ErrLeaseHeld, tenantID)
	}
	now := mutationTime(ctx)
	if s.coordStore() != nil {
		now = time.Now().UTC()
	}
	if !l.ExpiresAt.IsZero() && !now.Before(l.ExpiresAt) {
		s.evictCachedWriterLeaseIfMatches(tenantID, expected)
		return WriterLease{}, ObjectMeta{}, fmt.Errorf("%w: tenant %q writer fence expired", ErrLeaseHeld, tenantID)
	}
	return l, meta, nil
}

func (s *TenantStore) writerFenceStillCurrent(ctx context.Context, tenantID string, expected writerFenceRef) error {
	_, _, err := s.fetchCurrentWriterLease(ctx, tenantID, expected)
	return err
}

func (s *TenantStore) ensureBoundWriterLease(ctx context.Context, tenantID string, expected writerFenceRef) error {
	s.touchCachedWriterLease(tenantID)
	l, meta, err := s.fetchCurrentWriterLease(ctx, tenantID, expected)
	if err != nil {
		return err
	}
	s.setCachedWriterLeaseIfMissingOrMatches(tenantID, expected, l, meta)
	ttl := s.writerLeaseTTL()
	if ttl <= 0 {
		return nil
	}
	now := mutationTime(ctx)
	if s.coordStore() != nil {
		now = time.Now().UTC()
	}
	if !s.cachedWriterLeaseUsable(l, now) {
		if cs := s.coordStore(); cs != nil {
			ns := coord.TenantLeaseNamespace(s.Prefix, tenantID)
			renewCtx := coord.WithLeaseOwnerEndpoint(ctx, s.AdvertiseEndpoint)
			cl, renewErr := cs.RenewLease(renewCtx, ns, expected.ownerID, expected.token, expected.epoch, ttl)
			if renewErr != nil {
				if errors.Is(renewErr, coord.ErrLeaseFenced) || errors.Is(renewErr, coord.ErrLeaseHeld) {
					s.evictCachedWriterLeaseIfMatches(tenantID, expected)
				}
				return translateCoordErr(renewErr)
			}
			next := writerLeaseFromCoord(tenantID, cl)
			nextMeta := ObjectMeta{
				Key:          s.writerLeaseKey(tenantID),
				ETag:         formatLeaseETag(cl),
				LastModified: cl.UpdatedAt,
				Exists:       true,
			}
			s.setCachedWriterLeaseIfMissingOrMatches(tenantID, expected, next, nextMeta)
			return nil
		}
		next := l
		if s.AdvertiseEndpoint != "" {
			next.OwnerEndpoint = s.AdvertiseEndpoint
		}
		next.UpdatedAt = now
		next.ExpiresAt = now.Add(ttl)
		nextMeta, renewErr := s.putLease(ctx, s.writerLeaseKey(tenantID), next, meta)
		if renewErr != nil {
			if errors.Is(renewErr, ErrConflict) {
				if latest, latestMeta, gErr := s.getWriterLease(ctx, tenantID, s.writerLeaseKey(tenantID)); gErr == nil &&
					writerLeaseMatchesFence(latest, expected) && s.cachedWriterLeaseUsable(latest, now) {
					s.setCachedWriterLeaseIfMissingOrMatches(tenantID, expected, latest, latestMeta)
					return nil
				}
				s.evictCachedWriterLeaseIfMatchesETag(tenantID, expected, meta.ETag)
			}
			return renewErr
		}
		s.setCachedWriterLeaseIfMissingOrMatches(tenantID, expected, next, nextMeta)
	}
	return nil
}

func writerLeaseMatchesFence(l WriterLease, expected writerFenceRef) bool {
	return lease.MatchesFence(l, lease.FenceRef{
		OwnerID: expected.ownerID,
		Token:   expected.token,
		Epoch:   expected.epoch,
	})
}

func (s *TenantStore) coordFencedControlKey(tenantID, key string) bool {
	cs := FindCoordinatedObjectStore(s.Objects)
	if cs == nil {
		return false
	}
	tid, ok := cs.fencedTenantForControlKey(key)
	return ok && tid == tenantID
}

func (s *TenantStore) putTenantConditional(ctx context.Context, tenantID string, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	fence, err := s.prepareTenantWrite(ctx, tenantID)
	if err != nil {
		return ObjectMeta{}, err
	}
	s.touchCachedWriterLease(tenantID)
	atomicCoordFence := s.coordFencedControlKey(tenantID, key)
	if atomicCoordFence {
		// Attach RequireFence so coord.CompareAndSwap verifies the active lease
		// atomically at the commit point — eliminating 2 redundant GetLease RTTs
		// and skipping the pre-write before-image fetch when IfMatch/IfNoneMatch
		// is already provided.
		ctx = coord.WithFenceCheck(ctx, coord.FenceCheck{
			Namespace:  coord.TenantLeaseNamespace(s.Prefix, tenantID),
			OwnerID:    fence.ownerID,
			FenceToken: fence.token,
			FenceEpoch: fence.epoch,
		})
	} else {
		if err := s.writerFenceStillCurrent(ctx, tenantID, fence); err != nil {
			return ObjectMeta{}, err
		}
	}
	return s.putTenantAfterFence(ctx, tenantID, key, data, condition, fence, atomicCoordFence)
}

// putTenantAfterFence consumes the pre-write check for this specific write.
// The caller must freeze the key and condition before checking ownership.
func (s *TenantStore) putTenantAfterFence(ctx context.Context, tenantID string, key string, data []byte, condition PutCondition, fence writerFenceRef, atomicCoordFence bool) (ObjectMeta, error) {
	var previous []byte
	var previousMeta ObjectMeta
	var err error
	needBefore := !atomicCoordFence || (!condition.IfNoneMatch && condition.IfMatch == "")
	if needBefore {
		previous, previousMeta, condition, err = s.prepareConditionalBeforeImage(ctx, key, condition)
		if err != nil {
			return ObjectMeta{}, err
		}
	} else {
		condition = condition.ClearBeforeImage()
	}
	meta, err := s.Objects.PutConditional(ctx, key, data, condition)
	if err != nil {
		if atomicCoordFence && errors.Is(err, ErrLeaseHeld) {
			s.evictCachedWriterLeaseIfMatches(tenantID, fence)
		}
		return meta, err
	}
	if atomicCoordFence {
		return meta, nil
	}
	checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := s.writerFenceStillCurrent(checkCtx, tenantID, fence); err != nil {
		if !errors.Is(err, ErrLeaseHeld) {
			return ObjectMeta{}, err
		}
		rollbackErr := s.rollbackTenantWrite(checkCtx, key, meta, previous, previousMeta)
		if rollbackErr != nil && !errors.Is(rollbackErr, ErrConflict) && !errors.Is(rollbackErr, ErrNotFound) {
			return ObjectMeta{}, errors.Join(err, fmt.Errorf("rollback stale tenant write %q: %w", key, rollbackErr))
		}
		return ObjectMeta{}, fmt.Errorf("%w: tenant %q writer fence changed while publishing %q: %v", ErrConflict, tenantID, key, err)
	}
	return meta, nil
}

func (s *TenantStore) prepareConditionalBeforeImage(ctx context.Context, key string, condition PutCondition) ([]byte, ObjectMeta, PutCondition, error) {
	var previous []byte
	var previousMeta ObjectMeta
	var err error
	if !condition.IfNoneMatch {
		if before := condition.BeforeImage(); before != nil && before.Meta.Exists && condition.IfMatch == before.Meta.ETag {
			previous, previousMeta = before.Data, before.Meta
		} else {
			previous, previousMeta, err = s.Objects.GetWithMeta(withExpectedObjectNotFound(ctx), key)
		}
		if err != nil && !errors.Is(err, ErrNotFound) {
			return nil, ObjectMeta{}, PutCondition{}, err
		}
	}
	if !condition.IfNoneMatch && condition.IfMatch == "" {
		if previousMeta.Exists {
			condition.IfMatch = previousMeta.ETag
		} else {
			condition.IfNoneMatch = true
		}
	}
	return previous, previousMeta, condition.ClearBeforeImage(), nil
}

func (s *TenantStore) putTenantGenerationConditional(ctx context.Context, tenantID string, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	if s.writerFenceBound(ctx, tenantID) {
		return s.putTenantConditional(ctx, tenantID, key, data, condition)
	}
	generation, err := s.currentTenantGeneration(ctx, tenantID)
	if err != nil {
		return ObjectMeta{}, err
	}
	previous, previousMeta, condition, err := s.prepareConditionalBeforeImage(ctx, key, condition)
	if err != nil {
		return ObjectMeta{}, err
	}
	meta, err := s.Objects.PutConditional(ctx, key, data, condition)
	if err != nil {
		return meta, err
	}
	checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := s.tenantGenerationStillCurrent(checkCtx, tenantID, generation); err != nil {
		if !errors.Is(err, ErrTenantDeleted) {
			return ObjectMeta{}, err
		}
		rollbackErr := s.rollbackTenantWrite(checkCtx, key, meta, previous, previousMeta)
		if rollbackErr != nil && !errors.Is(rollbackErr, ErrConflict) && !errors.Is(rollbackErr, ErrNotFound) {
			return ObjectMeta{}, errors.Join(err, fmt.Errorf("rollback stale tenant generation write %q: %w", key, rollbackErr))
		}
		return ObjectMeta{}, err
	}
	return meta, nil
}

func (s *TenantStore) currentTenantGeneration(ctx context.Context, tenantID string) (tenantGenerationRef, error) {
	if deleted, err := s.tenantPurgeTombstoneExists(ctx, tenantID); err != nil {
		return tenantGenerationRef{}, err
	} else if deleted {
		return tenantGenerationRef{}, ErrTenantDeleted
	}
	lifecycleGen, err := s.localIngestGeneration(ctx, tenantID)
	if err != nil {
		return tenantGenerationRef{}, err
	}
	_, meta, err := s.getManifest(ctx, tenantID)
	if err != nil {
		return tenantGenerationRef{}, err
	}
	return tenantGenerationRef{lifecycleGen: lifecycleGen, manifestExists: meta.Exists}, nil
}

func (s *TenantStore) tenantGenerationStillCurrent(ctx context.Context, tenantID string, expected tenantGenerationRef) error {
	if deleted, err := s.tenantPurgeTombstoneExists(ctx, tenantID); err != nil {
		return err
	} else if deleted {
		return ErrTenantDeleted
	}
	lifecycleGen, err := s.localIngestGeneration(ctx, tenantID)
	if err != nil {
		return err
	}
	if expected.lifecycleGen > 0 && lifecycleGen != expected.lifecycleGen {
		return ErrTenantDeleted
	}
	_, meta, err := s.getManifest(ctx, tenantID)
	if err != nil {
		return err
	}
	if expected.manifestExists && !meta.Exists {
		return ErrTenantDeleted
	}
	return nil
}

func (s *TenantStore) putTenantObject(ctx context.Context, tenantID string, key string, data []byte) error {
	_, err := s.putTenantConditional(ctx, tenantID, key, data, PutCondition{})
	return err
}

func (s *TenantStore) putTenantGenerationObject(ctx context.Context, tenantID string, key string, data []byte) error {
	_, err := s.putTenantGenerationConditional(ctx, tenantID, key, data, PutCondition{})
	return err
}

func (s *TenantStore) putTenantBytesWithMeta(ctx context.Context, tenantID string, key string, data []byte, meta ObjectMeta) error {
	_, err := s.putTenantBytesWithMetaResult(ctx, tenantID, key, data, meta)
	return err
}

func (s *TenantStore) putTenantBytesWithMetaResult(ctx context.Context, tenantID string, key string, data []byte, meta ObjectMeta) (ObjectMeta, error) {
	condition := PutCondition{IfNoneMatch: !meta.Exists}
	if meta.Exists {
		condition.IfMatch = meta.ETag
	}
	return s.putTenantConditional(ctx, tenantID, key, data, condition)
}

func (s *TenantStore) deleteTenantObject(ctx context.Context, tenantID string, key string) error {
	fence, err := s.prepareTenantWrite(ctx, tenantID)
	if err != nil {
		return err
	}
	if s.coordFencedControlKey(tenantID, key) {
		ctx = coord.WithFenceCheck(ctx, coord.FenceCheck{
			Namespace:  coord.TenantLeaseNamespace(s.Prefix, tenantID),
			OwnerID:    fence.ownerID,
			FenceToken: fence.token,
			FenceEpoch: fence.epoch,
		})
		err = s.Objects.DeleteConditional(withExpectedObjectNotFound(ctx), key, PutCondition{})
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if errors.Is(err, ErrLeaseHeld) {
			s.evictCachedWriterLeaseIfMatches(tenantID, fence)
		}
		return err
	}
	_, meta, err := s.Objects.GetWithMeta(withExpectedObjectNotFound(ctx), key)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := s.writerFenceStillCurrent(ctx, tenantID, fence); err != nil {
		return err
	}
	err = s.Objects.DeleteConditional(withExpectedObjectNotFound(ctx), key, PutCondition{IfMatch: meta.ETag})
	if errors.Is(err, ErrConditionalDeleteUnsupported) {
		if err := s.writerFenceStillCurrent(ctx, tenantID, fence); err != nil {
			return err
		}
		err = s.Objects.Delete(withExpectedObjectNotFound(ctx), key)
	}
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	return err
}

func (s *TenantStore) deleteTenantGenerationObject(ctx context.Context, tenantID string, key string) error {
	if s.writerFenceBound(ctx, tenantID) {
		return s.deleteTenantObject(ctx, tenantID, key)
	}
	generation, err := s.currentTenantGeneration(ctx, tenantID)
	if err != nil {
		return err
	}
	_, meta, err := s.Objects.GetWithMeta(withExpectedObjectNotFound(ctx), key)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := s.tenantGenerationStillCurrent(ctx, tenantID, generation); err != nil {
		return err
	}
	err = s.Objects.DeleteConditional(withExpectedObjectNotFound(ctx), key, PutCondition{IfMatch: meta.ETag})
	if errors.Is(err, ErrConditionalDeleteUnsupported) {
		if err := s.tenantGenerationStillCurrent(ctx, tenantID, generation); err != nil {
			return err
		}
		err = s.Objects.Delete(withExpectedObjectNotFound(ctx), key)
	}
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	return err
}

// conditionalWritesDisabledForKey returns true when key routes directly to an
// S3Store configured with disableConditionalWrites=true (ignoring IfMatch/IfNoneMatch).
func conditionalWritesDisabledForKey(store ObjectStore, key string) bool {
	if cs := FindCoordinatedObjectStore(store); cs != nil {
		if cs.isControlPlaneKey(key) {
			return false
		}
		store = cs.Blobs()
	}
	cur := store
	for cur != nil {
		if s3s, ok := cur.(*S3Store); ok {
			return s3s.disableConditionalWrites
		}
		wrapper, ok := cur.(interface{ UnwrapObjectStore() ObjectStore })
		if !ok {
			return false
		}
		next := wrapper.UnwrapObjectStore()
		if next == nil || next == cur {
			return false
		}
		cur = next
	}
	return false
}

func (s *TenantStore) rollbackTenantWrite(ctx context.Context, key string, published ObjectMeta, previous []byte, previousMeta ObjectMeta) error {
	// Never issue an unconditional PutObject rollback when conditional writes are
	// disabled on the target store: doing so could silently clobber a newer writer's
	// object after a fence/generation loss.
	if published.ETag == "" || conditionalWritesDisabledForKey(s.Objects, key) {
		return ErrConditionalDeleteUnsupported
	}
	condition := PutCondition{IfMatch: published.ETag}
	if previousMeta.Exists {
		_, err := s.Objects.PutConditional(ctx, key, previous, condition)
		return err
	}
	return s.Objects.DeleteConditional(ctx, key, condition)
}
