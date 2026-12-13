package storage

import (
	"context"
	"fmt"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func (s *TenantStore) prepareRelationSchemaMutations(ctx context.Context, tenantID string, mutations graph.Mutations) (graph.Mutations, RelationSchemaCatalog, ObjectMeta, error) {
	catalog, meta, err := s.getRelationSchemaCatalogWithMeta(ctx, tenantID)
	if err != nil {
		return mutations, catalog, meta, err
	}
	return applyRelationSchemaDefaults(mutations, catalog), catalog, meta, nil
}

func applyRelationSchemaDefaults(mutations graph.Mutations, catalog RelationSchemaCatalog) graph.Mutations {
	if len(catalog.RelationSchemas) == 0 {
		return mutations
	}
	mutations.UpsertEdges = append([]graph.Edge(nil), mutations.UpsertEdges...)
	for i, edge := range mutations.UpsertEdges {
		schema, ok := catalog.Schema(edge.Type)
		if !ok {
			continue
		}
		edge = graph.CopyEdge(edge)
		edge.Fields = graph.ApplyPropertyDefaults(edge.Fields, schema.Fields)
		mutations.UpsertEdges[i] = edge
	}
	return mutations
}

func (s *TenantStore) advanceRelationSchemaValidation(ctx context.Context, tenantID string, catalog RelationSchemaCatalog, meta ObjectMeta, graphVersion int64) error {
	if len(catalog.RelationSchemas) == 0 || catalog.GraphVersion == graphVersion {
		return nil
	}
	catalog.GraphVersion = graphVersion
	catalog.UpdatedAt = mutationTime(ctx)
	return s.putRelationSchemaCatalog(ctx, tenantID, catalog, meta)
}

func relationSchemaCommitCanValidateIncrementally(
	catalog RelationSchemaCatalog,
	currentGraphVersion int64,
) bool {
	return catalog.GraphVersion == currentGraphVersion
}

func validateRelationSchemaGraph(g *graph.Graph, catalog RelationSchemaCatalog) error {
	if g == nil || len(catalog.RelationSchemas) == 0 {
		return nil
	}
	if err := validateRelationSchemaReferences(g, catalog); err != nil {
		return err
	}
	for _, edge := range g.Edges.All() {
		if err := ValidateRelationSchemaEdge(edge, catalog); err != nil {
			return err
		}
	}
	return nil
}

func validateRelationSchemaCommit(g *graph.Graph, catalog RelationSchemaCatalog, affectedEdgeIDs []string) error {
	if g == nil || len(catalog.RelationSchemas) == 0 {
		return nil
	}
	if err := validateRelationSchemaReferences(g, catalog); err != nil {
		return err
	}
	for _, edgeID := range affectedEdgeIDs {
		edge, ok := g.Edges.Get(edgeID)
		if !ok {
			continue
		}
		if err := ValidateRelationSchemaEdge(edge, catalog); err != nil {
			return err
		}
	}
	return nil
}

func validateRelationSchemaReferences(g *graph.Graph, catalog RelationSchemaCatalog) error {
	for _, schema := range catalog.RelationSchemas {
		if _, ok := g.RelationTypes[schema.RelationType]; !ok {
			return fmt.Errorf("relation schema references missing relation type %q", schema.RelationType)
		}
	}
	return nil
}

// ValidateRelationSchemaEdge checks one authoritative edge, including when its
// endpoints and schema are read from separate distributed graph fragments.
func ValidateRelationSchemaEdge(edge graph.Edge, catalog RelationSchemaCatalog) error {
	schema, ok := catalog.Schema(edge.Type)
	if !ok {
		return nil
	}
	resource := fmt.Sprintf("edge %q relation %q", edge.ID, edge.Type)
	return graph.ValidatePropertyFields(resource, edge.Fields, schema.Fields, schema.Strict)
}
