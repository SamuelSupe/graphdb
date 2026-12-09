package storage

import (
	"context"
	"errors"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func (s *TenantStore) putLocalLifecycleWriteContext(
	ctx context.Context,
	tenantID string,
	record TenantBackupRecord,
	graphVersion int64,
) error {
	if record.Config != nil {
		cfgKey := s.tenantConfigKey(tenantID)
		_, existingMeta, err := s.Objects.GetWithMeta(withExpectedObjectNotFound(ctx), cfgKey)
		if errors.Is(err, ErrNotFound) {
			existingMeta = ObjectMeta{Key: cfgKey}
		} else if err != nil {
			return err
		}
		meta, err := s.putTenantConfigRecordWithMeta(
			ctx,
			tenantID,
			tenantConfigRecord{TenantID: tenantID, Config: *record.Config},
			existingMeta,
		)
		if err != nil {
			return err
		}
		s.setCachedTenantConfig(tenantID, *record.Config, true, meta)
	}
	if record.SourcePolicy != nil {
		policy, err := graph.NormalizeSourcePolicy(*record.SourcePolicy)
		if err != nil {
			return err
		}
		policyKey := s.sourcePolicyKey(tenantID)
		_, existingMeta, err := s.Objects.GetWithMeta(withExpectedObjectNotFound(ctx), policyKey)
		if errors.Is(err, ErrNotFound) {
			existingMeta = ObjectMeta{Key: policyKey}
		} else if err != nil {
			return err
		}
		meta, err := s.putSourcePolicyRecordWithMeta(
			ctx,
			tenantID,
			sourcePolicyRecord{TenantID: tenantID, SourcePolicy: policy},
			existingMeta,
		)
		if err != nil {
			return err
		}
		s.setCachedSourcePolicy(tenantID, policy, true, meta)
	}
	return s.putRelationSchemasForLifecycle(
		ctx, tenantID, record.RelationSchemas, graphVersion,
	)
}
