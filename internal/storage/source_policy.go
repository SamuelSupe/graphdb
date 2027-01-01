package storage

import (
	"context"
	"errors"
	"fmt"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

const (
	GovernanceModeReconciliation = "reconciliation"
	GovernanceModeMinimal        = "minimal"
)

func (s *TenantStore) minimalGovernance() bool {
	return s != nil && s.GovernanceMode == GovernanceModeMinimal
}

type sourcePolicyRecord struct {
	TenantID string `json:"tenant_id,omitempty"`
	graph.SourcePolicy
}

func (s *TenantStore) GetSourcePolicy(ctx context.Context, tenantID string) (graph.SourcePolicy, bool, error) {
	policy, configured, _, err := s.getSourcePolicyWithMeta(ctx, tenantID)
	return policy, configured, err
}

func (s *TenantStore) getSourcePolicyWithMeta(ctx context.Context, tenantID string) (graph.SourcePolicy, bool, ObjectMeta, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return graph.SourcePolicy{}, false, ObjectMeta{}, err
	}
	if s.minimalGovernance() {
		return graph.SourcePolicy{}, false, ObjectMeta{Key: s.sourcePolicyKey(tenantID)}, nil
	}

	var record sourcePolicyRecord
	key := s.sourcePolicyKey(tenantID)
	data, meta, err := s.Objects.GetWithMeta(withExpectedObjectNotFound(ctx), key)
	if errors.Is(err, ErrNotFound) {
		return graph.SourcePolicy{}, false, ObjectMeta{Key: key}, nil
	}
	if err != nil {
		return graph.SourcePolicy{}, false, ObjectMeta{}, err
	}
	if !isParquetBytes(data) {
		return graph.SourcePolicy{}, false, ObjectMeta{}, fmt.Errorf("unsupported source policy: only parquet policies are readable")
	}
	record, err = decodeParquetSourcePolicy(ctx, data)
	if err != nil {
		return graph.SourcePolicy{}, false, ObjectMeta{}, err
	}
	if record.TenantID != "" && record.TenantID != tenantID {
		return graph.SourcePolicy{}, false, ObjectMeta{}, fmt.Errorf("source policy tenant mismatch: path tenant %q contains tenant %q", tenantID, record.TenantID)
	}
	normalized, err := graph.NormalizeSourcePolicy(record.SourcePolicy)
	if err != nil {
		return graph.SourcePolicy{}, false, ObjectMeta{}, err
	}
	return normalized, true, meta, nil
}

func (s *TenantStore) PutSourcePolicy(ctx context.Context, tenantID string, policy graph.SourcePolicy) (graph.SourcePolicy, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return graph.SourcePolicy{}, err
	}
	normalized, err := graph.NormalizeSourcePolicy(policy)
	if err != nil {
		return graph.SourcePolicy{}, fmt.Errorf("%w: %v", ErrInvalidArgument, err)
	}

	unlock, err := s.lockTenantForeground(ctx, tenantID)
	if err != nil {
		return graph.SourcePolicy{}, err
	}
	defer unlock()
	boundCtx, err := s.acquireAndBindWriterFence(ctx, tenantID)
	if err != nil {
		return graph.SourcePolicy{}, err
	}
	ctx = boundCtx
	if err := s.EnsureTenantWritable(ctx, tenantID); err != nil {
		return graph.SourcePolicy{}, err
	}
	_, _, meta, err := s.getSourcePolicyForWrite(ctx, tenantID)
	if err != nil {
		return graph.SourcePolicy{}, err
	}
	record := sourcePolicyRecord{TenantID: tenantID, SourcePolicy: normalized}
	nextMeta, err := s.putSourcePolicyRecordWithMeta(ctx, tenantID, record, meta)
	if err != nil {
		s.deleteCachedSourcePolicy(tenantID)
		if errors.Is(err, ErrConflict) {
			return graph.SourcePolicy{}, fmt.Errorf("%w: source policy for tenant %q changed while publishing", ErrConflict, tenantID)
		}
		return graph.SourcePolicy{}, err
	}
	s.setCachedSourcePolicy(tenantID, normalized, true, nextMeta)
	return normalized, nil
}

func (s *TenantStore) putSourcePolicyRecordWithMeta(ctx context.Context, tenantID string, record sourcePolicyRecord, meta ObjectMeta) (ObjectMeta, error) {
	record.TenantID = tenantID
	data, err := marshalParquetSourcePolicy(ctx, record)
	if err != nil {
		return ObjectMeta{}, err
	}
	return s.putTenantBytesWithMetaResult(ctx, tenantID, s.sourcePolicyKey(tenantID), data, meta)
}

func (s *TenantStore) resolveSourcePolicyWithGraph(ctx context.Context, tenantID string, mutations graph.Mutations, g *graph.Graph) (graph.Mutations, graph.ApplyReport, error) {
	var resolveKind func(string) string
	if g != nil {
		resolveKind = func(id string) string {
			resolved := g.ResolveEntityReference(id)
			if resolved == "" {
				return ""
			}
			if entity, found := g.GetEntity(resolved); found {
				return entity.Kind
			}
			return ""
		}
	}
	return s.resolveSourcePolicyWithResolver(ctx, tenantID, mutations, resolveKind)
}

func (s *TenantStore) resolveSourcePolicyWithResolver(ctx context.Context, tenantID string, mutations graph.Mutations, resolveKind func(string) string) (graph.Mutations, graph.ApplyReport, error) {
	policy, ok, _, err := s.getSourcePolicyForWrite(ctx, tenantID)
	if err != nil {
		return graph.Mutations{}, graph.ApplyReport{}, err
	}
	if !ok {
		prepared, err := graph.PrepareEntityFieldWrites(mutations)
		if err != nil {
			return graph.Mutations{}, graph.ApplyReport{}, err
		}
		return clearIncomingEntityFieldSources(prepared), graph.ApplyReport{}, nil
	}
	return graph.ApplySourcePolicyWithKindResolver(mutations, policy, resolveKind)
}

func (s *TenantStore) getSourcePolicyForWrite(ctx context.Context, tenantID string) (graph.SourcePolicy, bool, ObjectMeta, error) {
	if policy, configured, meta, ok := s.getCachedSourcePolicy(tenantID); ok {
		return policy, configured, meta, nil
	}
	policy, configured, meta, err := s.getSourcePolicyWithMeta(ctx, tenantID)
	if err != nil {
		return graph.SourcePolicy{}, false, ObjectMeta{}, err
	}
	s.setCachedSourcePolicy(tenantID, policy, configured, meta)
	return policy, configured, meta, nil
}

func clearIncomingEntityFieldSources(mutations graph.Mutations) graph.Mutations {
	mutations.UpsertEntities = append([]graph.Entity(nil), mutations.UpsertEntities...)
	for i := range mutations.UpsertEntities {
		mutations.UpsertEntities[i].FieldSources = nil
	}
	mutations.SplitEntities = append([]graph.SplitRequest(nil), mutations.SplitEntities...)
	for i := range mutations.SplitEntities {
		mutations.SplitEntities[i].Entities = append([]graph.Entity(nil), mutations.SplitEntities[i].Entities...)
		for j := range mutations.SplitEntities[i].Entities {
			mutations.SplitEntities[i].Entities[j].FieldSources = nil
		}
	}
	return mutations
}
