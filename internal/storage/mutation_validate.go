package storage

import (
	"context"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

// ValidateMutationRelationReferences performs a lightweight, read-only
// admission check against the tenant's current relation-type schema. The
// authoritative commit path still performs full graph validation while
// holding the tenant write lock.
func (s *TenantStore) ValidateMutationRelationReferences(ctx context.Context, tenantID string, mutations graph.Mutations) (err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.validate_mutation_relation_references",
		tenantTraceAttr(tenantID),
	)
	defer func() { endStorageSpan(span, err) }()

	if err := ValidateTenantID(tenantID); err != nil {
		return err
	}
	unlock, err := s.lockTenantForeground(ctx, tenantID)
	if err != nil {
		return err
	}
	defer unlock()

	loaded, err := s.loadForWriteLocked(ctx, tenantID)
	if err != nil {
		return err
	}
	return loaded.Graph.ValidateMutationRelationReferences(mutations)
}
