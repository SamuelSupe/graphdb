package storage

import (
	"context"
	"fmt"
	"strings"
)

func (s *TenantStore) prepareTenantCreateLease(ctx context.Context, tenantID string) error {
	metadata, exists, _, err := s.getTenantPurgeTombstone(ctx, tenantID)
	if err != nil {
		return err
	}
	phase, _ := tenantPurgeState(metadata, exists)
	switch phase {
	case tenantPurgePhaseRunning:
		return ErrTenantDeleted
	case tenantPurgePhaseComplete, "":
		residual, err := s.tenantResidualObjectsExist(ctx, tenantID)
		if err != nil {
			return err
		}
		if residual {
			return fmt.Errorf("%w: tenant %q still has objects after purge", ErrTenantDeleted, tenantID)
		}
		if err := s.acquireWriterLeaseForPurge(ctx, tenantID); err != nil {
			return err
		}
		boundCtx, err := s.rebindCurrentWriterFence(ctx, tenantID)
		if err != nil {
			return err
		}
		return s.clearTenantPurgeTombstone(boundCtx, tenantID)
	default:
		return s.acquireWriterLease(ctx, tenantID)
	}
}

func (s *TenantStore) tenantResidualObjectsExist(ctx context.Context, tenantID string) (bool, error) {
	leaseKey := s.writerLeaseKey(tenantID)
	tenantPrefix := s.tenantObjectPrefix(tenantID)
	return objectPrefixMatches(
		ctx, s.Objects, tenantPrefix,
		func(object ObjectInfo) bool {
			if object.Key == leaseKey {
				return false
			}
			if _, retained := s.retainedRestoreMetadata(ctx, tenantID); retained {
				rel := strings.TrimPrefix(object.Key, tenantPrefix)
				if object.Key == s.tenantMetadataKey(tenantID) || strings.HasPrefix(rel, "tasks/") || strings.HasPrefix(rel, "backups/") {
					return false
				}
			}
			return true
		},
	)
}
