package codec

import (
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

// LegacyEntity has the 1.0 Entity fields and JSON tags without 1.1's
// API-only MarshalJSON method.
type LegacyEntity graph.Entity

type legacySplitRequest struct {
	SourceID string         `json:"source_id"`
	Entities []LegacyEntity `json:"entities"`
}

type legacyMutations struct {
	UpsertCITypes        []graph.CIType                    `json:"upsert_ci_types,omitempty"`
	DeleteCITypes        []string                          `json:"delete_ci_types,omitempty"`
	UpsertRelationTypes  []graph.RelationType              `json:"upsert_relation_types,omitempty"`
	DeleteRelationTypes  []string                          `json:"delete_relation_types,omitempty"`
	UpsertEntities       []LegacyEntity                    `json:"upsert_entities,omitempty"`
	ConditionalEntities  []storedConditionalEntityMutation `json:"conditional_entities,omitempty"`
	DeleteEntities       []string                          `json:"delete_entities,omitempty"`
	DeleteEntityRequests []graph.EntityDeleteRequest       `json:"delete_entity_requests,omitempty"`
	MarkSourceStale      []graph.SourceStaleRequest        `json:"mark_source_stale,omitempty"`
	UpsertEdges          []graph.Edge                      `json:"upsert_edges,omitempty"`
	DeleteEdges          []string                          `json:"delete_edges,omitempty"`
	DeleteEdgeRequests   []graph.EdgeDeleteRequest         `json:"delete_edge_requests,omitempty"`
	MergeEntities        []graph.MergeRequest              `json:"merge_entities,omitempty"`
	SplitEntities        []legacySplitRequest              `json:"split_entities,omitempty"`
}

type legacyCommit struct {
	IdentityEncoding int             `json:"identity_encoding,omitempty"`
	MergeSemantics   int             `json:"merge_semantics,omitempty"`
	LayoutVersion    int             `json:"layout_version,omitempty"`
	ID               string          `json:"id"`
	TenantID         string          `json:"tenant_id"`
	Version          int64           `json:"version"`
	CreatedAt        time.Time       `json:"created_at"`
	Mutations        legacyMutations `json:"mutations"`
}

func legacyCommitWire(commit graph.Commit) legacyCommit {
	return legacyCommit{
		IdentityEncoding: commit.IdentityEncoding,
		MergeSemantics:   commit.MergeSemantics,
		LayoutVersion:    commit.LayoutVersion,
		ID:               commit.ID,
		TenantID:         commit.TenantID,
		Version:          commit.Version,
		CreatedAt:        commit.CreatedAt.UTC(),
		Mutations:        legacyMutationWire(commit.Mutations),
	}
}

func legacyMutationWire(mutations graph.Mutations) legacyMutations {
	return legacyMutations{
		UpsertCITypes:        mutations.UpsertCITypes,
		DeleteCITypes:        mutations.DeleteCITypes,
		UpsertRelationTypes:  mutations.UpsertRelationTypes,
		DeleteRelationTypes:  mutations.DeleteRelationTypes,
		UpsertEntities:       LegacyEntities(mutations.UpsertEntities),
		ConditionalEntities:  storedConditionalEntities(mutations.ConditionalEntities),
		DeleteEntities:       mutations.DeleteEntities,
		DeleteEntityRequests: mutations.DeleteEntityRequests,
		MarkSourceStale:      mutations.MarkSourceStale,
		UpsertEdges:          EdgeSliceTimesUTC(mutations.UpsertEdges),
		DeleteEdges:          mutations.DeleteEdges,
		DeleteEdgeRequests:   mutations.DeleteEdgeRequests,
		MergeEntities:        mutations.MergeEntities,
		SplitEntities:        legacySplits(mutations.SplitEntities),
	}
}

func LegacyEntities(entities []graph.Entity) []LegacyEntity {
	if entities == nil {
		return nil
	}
	result := make([]LegacyEntity, len(entities))
	for i := range entities {
		result[i] = LegacyEntity(EntityTimesUTC(entities[i]))
	}
	return result
}

func legacySplits(splits []graph.SplitRequest) []legacySplitRequest {
	if splits == nil {
		return nil
	}
	result := make([]legacySplitRequest, len(splits))
	for i := range splits {
		result[i] = legacySplitRequest{
			SourceID: splits[i].SourceID,
			Entities: LegacyEntities(splits[i].Entities),
		}
	}
	return result
}

func storedConditionalEntities(items []graph.ConditionalEntityMutation) []storedConditionalEntityMutation {
	if items == nil {
		return nil
	}
	result := make([]storedConditionalEntityMutation, len(items))
	for i := range items {
		result[i] = storedConditionalEntityMutation{
			ConditionalEntityMutation: items[i],
			StoredFieldPriorities:     items[i].FieldPriorities,
		}
	}
	return result
}
