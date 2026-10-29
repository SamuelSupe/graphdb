package storage

import (
	"context"
	"go.opentelemetry.io/otel/attribute"
)

// acquireTenantCreate only coordinates creates, not commits or maintenance.
// Entries live only while a create is active; canceled waiters retain no state.
func (s *TenantStore) acquireTenantCreate(ctx context.Context, tenantID string) (func(), error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.lockMu.Lock()
		if active := s.tenantCreates[tenantID]; active != nil {
			s.lockMu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-active:
				continue
			}
		}
		if s.tenantCreates == nil {
			s.tenantCreates = make(map[string]chan struct{})
		}
		active := make(chan struct{})
		s.tenantCreates[tenantID] = active
		s.lockMu.Unlock()
		return func() {
			s.lockMu.Lock()
			delete(s.tenantCreates, tenantID)
			close(active)
			s.lockMu.Unlock()
		}, nil
	}
}

// existingTenantForCreate is a read-only fast path for an already registered
// tenant with this writer's known fence. It never renews a lease or repairs the
// registry. Cold fences, missing metadata and lifecycle changes fall back to the
// original fenced, locked create path. Never trust cached lifecycle objects:
// another writer may have purged and recreated the tenant in the meantime.
func (s *TenantStore) existingTenantForCreate(ctx context.Context, tenantID string) (info TenantInfo, hit bool, err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.tenant.create.existing", tenantTraceAttr(tenantID))
	reason := "not_registered"
	defer func() {
		span.SetAttributes(
			attribute.Bool("graphdb.tenant.create.fast_path", hit),
			attribute.String("graphdb.tenant.create.fast_path_result", reason),
		)
		if !hit {
			s.logTenantMetadata(ctx, "tenant_create_fallback", tenantID, map[string]any{"reason": reason}, err)
		}
		endStorageSpan(span, err)
	}()
	if !s.isRegisteredTenantCached(tenantID) {
		return TenantInfo{}, false, nil
	}
	reason = "writer_fence_unavailable"
	// Maintenance can outlive the cached lease TTL. This path is read-only: it
	// may use an expired fence as an identity, but must validate it against the
	// fresh manifest below. It must not renew a lease behind a maintenance lock.
	lease, _, ok := s.getCachedWriterLeaseAny(tenantID)
	if !ok || lease.OwnerID != s.InstanceID || lease.FenceToken == "" || lease.FenceEpoch <= 0 {
		return TenantInfo{}, false, nil
	}
	reason = "purge_state"
	purge, exists, purgeMeta, err := s.getTenantPurgeTombstone(ctx, tenantID)
	if err != nil {
		return TenantInfo{}, false, err
	}
	if phase, _ := tenantPurgeState(purge, exists); phase != tenantPurgePhaseCleared || (exists && purgeMeta.ETag == "") {
		return TenantInfo{}, false, nil
	}
	reason = "metadata_read_error"
	metadata, configured, metadataMeta, err := s.getTenantMetadataWithMetaFresh(ctx, tenantID)
	if err != nil {
		return TenantInfo{}, false, err
	}
	if !configured {
		reason = "metadata_missing"
		return TenantInfo{}, false, nil
	}
	if metadata.Status == TenantStatusDeleted {
		reason = "metadata_deleted"
		return TenantInfo{}, false, nil
	}
	if metadataMeta.ETag == "" {
		reason = "metadata_etag_missing"
		return TenantInfo{}, false, nil
	}
	if metadata.Status == TenantStatusInitializing {
		reason = "metadata_initializing"
		return TenantInfo{}, false, nil
	}
	reason = "manifest_fence_changed"
	s.clearWriterObjectKey(s.manifestKey(tenantID))
	manifest, manifestMeta, err := s.getManifest(ctx, tenantID)
	if err != nil {
		return TenantInfo{}, false, err
	}
	if !manifestMeta.Exists || manifest.WriterFence != lease.FenceToken || manifest.WriterFenceEpoch != lease.FenceEpoch {
		return TenantInfo{}, false, nil
	}
	// Verify the metadata/manifest pair belongs to one stable lifecycle. Purge
	// markers are outside the deleted tenant prefix, so their ETags also detect
	// a complete purge/recreate cycle (including an ABA back to active status).
	reason = "metadata_changed"
	_, configured, currentMeta, err := s.getTenantMetadataWithMetaFresh(ctx, tenantID)
	if err != nil {
		return TenantInfo{}, false, err
	}
	if !configured || currentMeta.ETag != metadataMeta.ETag {
		return TenantInfo{}, false, nil
	}
	reason = "purge_state_changed"
	_, currentExists, currentPurgeMeta, err := s.getTenantPurgeTombstone(ctx, tenantID)
	if err != nil {
		return TenantInfo{}, false, err
	}
	if currentExists != exists || currentPurgeMeta.ETag != purgeMeta.ETag {
		return TenantInfo{}, false, nil
	}
	if err := ctx.Err(); err != nil {
		return TenantInfo{}, false, err
	}
	reason = "existing"
	return tenantInfoWithManifest(metadata, manifest, true), true, nil
}
