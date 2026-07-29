package graph

import "fmt"

// RelationTypeCatalog is the minimal graph state required to validate relation
// references. It deliberately keeps only normalized relation type names.
type RelationTypeCatalog struct {
	names map[string]struct{}
}

func NewRelationTypeCatalog(relationTypes []RelationType) (RelationTypeCatalog, error) {
	catalog := RelationTypeCatalog{names: make(map[string]struct{}, len(relationTypes))}
	for _, relationType := range relationTypes {
		normalized, err := normalizeRelationType(relationType)
		if err != nil {
			return RelationTypeCatalog{}, err
		}
		catalog.names[normalized.Name] = struct{}{}
	}
	return catalog, nil
}

func (c RelationTypeCatalog) Clone() RelationTypeCatalog {
	cloned := RelationTypeCatalog{names: make(map[string]struct{}, len(c.names))}
	for name := range c.names {
		cloned.names[name] = struct{}{}
	}
	return cloned
}

func (c RelationTypeCatalog) Len() int {
	return len(c.names)
}

// ApplyMutations advances only the relation type portion of a commit.
func (c *RelationTypeCatalog) ApplyMutations(mutations Mutations) error {
	if c.names == nil {
		c.names = map[string]struct{}{}
	}
	for _, name := range mutations.DeleteRelationTypes {
		if name == "" {
			return fmt.Errorf("delete relation type name is required")
		}
		delete(c.names, name)
	}
	for _, relationType := range mutations.UpsertRelationTypes {
		normalized, err := normalizeRelationType(relationType)
		if err != nil {
			return err
		}
		c.names[normalized.Name] = struct{}{}
	}
	return nil
}

func (c RelationTypeCatalog) ValidateMutationReferences(mutations Mutations) error {
	for _, mutation := range mutations.ConditionalEntities {
		if _, err := normalizeConditionalEntityMutation(mutation); err != nil {
			return err
		}
	}
	available := c.Clone()
	if err := available.ApplyMutations(mutations); err != nil {
		return err
	}
	for _, edge := range mutations.UpsertEdges {
		normalized, err := normalizeEdge(edge)
		if err != nil {
			return err
		}
		if _, ok := available.names[normalized.Type]; ok {
			continue
		}
		return &MissingRelationTypeError{
			EdgeID:       CanonicalEdgeID(normalized),
			RelationType: normalized.Type,
		}
	}
	return nil
}

func MutationsNeedRelationValidation(mutations Mutations) bool {
	return len(mutations.ConditionalEntities) > 0 ||
		len(mutations.UpsertRelationTypes) > 0 ||
		len(mutations.DeleteRelationTypes) > 0 ||
		len(mutations.UpsertEdges) > 0
}

// ValidateMutationRelationReferences verifies that every edge upsert references
// a relation type that will exist when the mutation batch is applied. It only
// inspects relation-type dependencies, so callers can use it as a lightweight
// admission check without cloning the complete graph.
func (g *Graph) ValidateMutationRelationReferences(mutations Mutations) error {
	catalog := RelationTypeCatalog{names: make(map[string]struct{}, len(g.RelationTypes))}
	for name := range g.RelationTypes {
		catalog.names[name] = struct{}{}
	}
	return catalog.ValidateMutationReferences(mutations)
}
