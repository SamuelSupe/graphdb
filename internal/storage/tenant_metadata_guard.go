package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/SamuelSupe/graphdb/v2/internal/storage/codec"
)

// Task admission checks must not create a tenant as a side effect.
type tenantMetadataAdmissionKey struct{}

// Only explicit lifecycle operations may build a tenant whose management
// record is missing or initializing. Scope the permission to one store/tenant.
type tenantInitializationKey struct {
	store  *TenantStore
	tenant string
}

func (s *TenantStore) initializingTenant(ctx context.Context, tenant string) context.Context {
	return context.WithValue(ctx, tenantInitializationKey{s, tenant}, true)
}

func (s *TenantStore) mayInitializeTenant(ctx context.Context, tenant string) bool {
	_, allowed := ctx.Value(tenantInitializationKey{s, tenant}).(bool)
	return allowed
}

// Repair may restore missing legacy metadata but cannot finish a partial
// create/clone/restore/migration without its original input.
func (s *TenantStore) repairingTenant(ctx context.Context, tenant string) context.Context {
	return context.WithValue(ctx, tenantInitializationKey{s, tenant}, false)
}

func initializingMetadata(metadata TenantMetadata, operation string) TenantMetadata {
	metadata.Status = TenantStatusInitializing
	metadata.InitializationOperation = operation
	return metadata
}

func tenantCreateRequestHash(options TenantCreateOptions) (string, error) {
	data, err := json.Marshal(options)
	if err != nil {
		return "", err
	}
	return codec.ContentHash(data), nil
}

func tenantWritableStatus(status string) error {
	switch status {
	case TenantStatusDisabled:
		return ErrTenantDisabled
	case TenantStatusDeleted:
		return ErrTenantDeleted
	case TenantStatusInitializing:
		return ErrTenantInitializing
	default:
		return nil
	}
}

func (s *TenantStore) ensureTenantManagementMetadata(ctx context.Context, tenant string) error {
	purged, err := s.tenantPurgeTombstoneExistsCached(ctx, tenant)
	if err != nil {
		return err
	}
	if purged {
		if _, restoring := s.retainedRestoreMetadata(ctx, tenant); !restoring {
			return ErrTenantDeleted
		}
	}
	for attempt := 0; attempt < s.retryCount(); attempt++ {
		metadata, configured, meta, err := s.getTenantMetadataForStatus(ctx, tenant)
		if err != nil {
			return err
		}
		if configured {
			resume, _ := ctx.Value(tenantInitializationKey{s, tenant}).(bool)
			if metadata.Status == TenantStatusInitializing && resume {
				return nil
			}
			return tenantWritableStatus(metadata.Status)
		}
		if s.mayInitializeTenant(ctx, tenant) {
			return nil
		}
		// Never infer active from a missing record on a published graph. This
		// also rejects interrupted object-store creation and legacy tenants.
		_, manifestMeta, err := s.getManifest(ctx, tenant)
		if err != nil {
			return err
		}
		if manifestMeta.Exists {
			// Recheck metadata once: a concurrent first commit may have created
			// both metadata and manifest between our metadata read and manifest read.
			if rechecked, ok, _, recheckErr := s.getTenantMetadataForStatus(ctx, tenant); recheckErr == nil && ok {
				resume, _ := ctx.Value(tenantInitializationKey{s, tenant}).(bool)
				if rechecked.Status == TenantStatusInitializing && resume {
					return nil
				}
				return tenantWritableStatus(rechecked.Status)
			}
			err := fmt.Errorf("%w: tenant %q; explicitly restore its lifecycle metadata before writing", ErrTenantMetadataMissing, tenant)
			s.logTenantMetadata(ctx, "tenant_write_rejected", tenant, map[string]any{"reason": "metadata_missing"}, err)
			return err
		}
		// Intake is read-only. The fenced write path rechecks under its tenant
		// lock and creates the record before publishing any graph data.
		if admission, _ := ctx.Value(tenantMetadataAdmissionKey{}).(bool); admission || !s.writerFenceBound(ctx, tenant) {
			return nil
		}
		writeCtx := withTenantMetadataOperation(ctx, "auto_initialize")
		if files := s.recoverableMetadataFiles(ctx); files != nil && files.Exclusive() {
			// A failed first publication may have only a pending/backup record.
			// Preserve its lifecycle state instead of overwriting it as active.
			err = s.ensureInitialTenantMetadata(writeCtx, tenant)
		} else {
			now := mutationTime(ctx)
			metadata = TenantMetadata{TenantID: tenant, Status: TenantStatusActive, CreatedAt: now, UpdatedAt: now}
			_, err = s.putTenantMetadataWithMeta(writeCtx, tenant, metadata, meta)
		}
		if errors.Is(err, ErrConflict) {
			s.deleteCachedTenantMetadata(tenant)
			s.clearWriterObjectKey(s.tenantMetadataKey(tenant))
			continue
		}
		return err
	}
	return fmt.Errorf("%w: tenant %q management metadata changed while initializing", ErrConflict, tenant)
}

// Restore clears graph objects while retaining a blocked management record.
// The exception exists only within the explicit restore's purge/recreate cycle.
type retainedRestoreMetadataKey struct {
	store  *TenantStore
	tenant string
}

func (s *TenantStore) retainedRestoreMetadata(ctx context.Context, tenant string) (TenantMetadata, bool) {
	metadata, ok := ctx.Value(retainedRestoreMetadataKey{s, tenant}).(TenantMetadata)
	return metadata, ok
}

// A failed overwrite may leave a running purge marker. Only an explicit
// restore with its retained pending record may resume that purge/recreate cycle.
func (s *TenantStore) resumeTenantRestoreAdmission(ctx context.Context, tenant string) (context.Context, error) {
	metadata, exists, _, err := s.getTenantMetadataWithMetaFresh(ctx, tenant)
	if err != nil {
		return nil, err
	}
	if !exists || metadata.Status != TenantStatusInitializing || metadata.InitializationOperation != "restore" {
		return ctx, nil
	}
	ctx = context.WithValue(ctx, retainedRestoreMetadataKey{s, tenant}, metadata)
	if err := s.acquireWriterLeaseForPurge(ctx, tenant); err != nil {
		return nil, err
	}
	return ctx, nil
}
