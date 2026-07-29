package graph

import "fmt"

// ValidateMutationRelationReferences verifies that every edge upsert references
// a relation type that will exist when the mutation batch is applied. It only
// inspects relation-type dependencies, so callers can use it as a lightweight
// admission check without cloning the complete graph.
func (g *Graph) ValidateMutationRelationReferences(mutations Mutations) error {
	for _, mutation := range mutations.ConditionalEntities {
		if _, err := normalizeConditionalEntityMutation(mutation); err != nil {
			return err
		}
	}
	available := make(map[string]struct{}, len(g.RelationTypes)+len(mutations.UpsertRelationTypes))
	for name := range g.RelationTypes {
		available[name] = struct{}{}
	}
	for _, name := range mutations.DeleteRelationTypes {
		if name == "" {
			return fmt.Errorf("delete relation type name is required")
		}
		delete(available, name)
	}
	for _, relationType := range mutations.UpsertRelationTypes {
		normalized, err := normalizeRelationType(relationType)
		if err != nil {
			return err
		}
		available[normalized.Name] = struct{}{}
	}
	for _, edge := range mutations.UpsertEdges {
		normalized, err := normalizeEdge(edge)
		if err != nil {
			return err
		}
		if _, ok := available[normalized.Type]; ok {
			continue
		}
		return &MissingRelationTypeError{
			EdgeID:       CanonicalEdgeID(normalized),
			RelationType: normalized.Type,
		}
	}
	return nil
}
