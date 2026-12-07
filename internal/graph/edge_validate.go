package graph

import "fmt"

type MissingRelationTypeError struct {
	EdgeID       string
	RelationType string
}

func (e *MissingRelationTypeError) Error() string {
	return fmt.Sprintf("edge %q references missing relation type %q", e.EdgeID, e.RelationType)
}

func (g *Graph) validateAllEdges() error {
	for _, edge := range g.Edges.All() {
		if err := g.validateEdge(edge); err != nil {
			return err
		}
	}
	return g.validateAllCardinalities()
}

func (g *Graph) validateRelationTypeEdges(
	relationTypes map[string]struct{},
) error {
	outgoing := make(map[cardinalityEndpoint]struct{})
	incoming := make(map[cardinalityEndpoint]struct{})
	for relationType := range relationTypes {
		for edgeID := range g.edgeTypeIndex.At(relationType).Keys() {
			edge, ok := g.Edges.Get(edgeID)
			if !ok {
				continue
			}
			if err := g.validateEdge(edge); err != nil {
				return err
			}
			if err := g.checkEdgeCardinality(edge, outgoing, incoming); err != nil {
				return err
			}
		}
	}
	return nil
}

type cardinalityEndpoint struct {
	entityID     string
	relationType string
}

func (g *Graph) validateAllCardinalities() error {
	outgoing := make(map[cardinalityEndpoint]struct{})
	incoming := make(map[cardinalityEndpoint]struct{})
	for _, edge := range g.Edges.All() {
		if err := g.checkEdgeCardinality(edge, outgoing, incoming); err != nil {
			return err
		}
	}
	return nil
}

func (g *Graph) checkEdgeCardinality(edge Edge, outgoing, incoming map[cardinalityEndpoint]struct{}) error {
	relationType := g.RelationTypes[edge.Type]
	switch relationType.Cardinality {
	case "", ManyToMany:
		return nil
	case OneToOne:
		outKey := cardinalityEndpoint{entityID: edge.From, relationType: edge.Type}
		if _, exists := outgoing[outKey]; exists {
			return fmt.Errorf("edge %q violates one_to_one cardinality for relation %q", edge.ID, edge.Type)
		}
		inKey := cardinalityEndpoint{entityID: edge.To, relationType: edge.Type}
		if _, exists := incoming[inKey]; exists {
			return fmt.Errorf("edge %q violates one_to_one cardinality for relation %q", edge.ID, edge.Type)
		}
		outgoing[outKey] = struct{}{}
		incoming[inKey] = struct{}{}
	case OneToMany:
		inKey := cardinalityEndpoint{entityID: edge.To, relationType: edge.Type}
		if _, exists := incoming[inKey]; exists {
			return fmt.Errorf("edge %q violates one_to_many cardinality for relation %q", edge.ID, edge.Type)
		}
		incoming[inKey] = struct{}{}
	case ManyToOne:
		outKey := cardinalityEndpoint{entityID: edge.From, relationType: edge.Type}
		if _, exists := outgoing[outKey]; exists {
			return fmt.Errorf("edge %q violates many_to_one cardinality for relation %q", edge.ID, edge.Type)
		}
		outgoing[outKey] = struct{}{}
	}
	return nil
}

func (g *Graph) validateEdge(edge Edge) error {
	relationType, ok := g.RelationTypes[edge.Type]
	if !ok {
		return &MissingRelationTypeError{EdgeID: edge.ID, RelationType: edge.Type}
	}
	from, ok := g.Entities.Get(edge.From)
	if !ok {
		return fmt.Errorf("edge %q references missing from entity %q", edge.ID, edge.From)
	}
	to, ok := g.Entities.Get(edge.To)
	if !ok {
		return fmt.Errorf("edge %q references missing to entity %q", edge.ID, edge.To)
	}
	if !kindAllowed(from.Kind, relationType.FromKind, relationType.FromKinds, relationType.AllowCrossKind) {
		return fmt.Errorf("edge %q from entity kind %q is not allowed for relation %q", edge.ID, from.Kind, edge.Type)
	}
	if !kindAllowed(to.Kind, relationType.ToKind, relationType.ToKinds, relationType.AllowCrossKind) {
		return fmt.Errorf("edge %q to entity kind %q is not allowed for relation %q", edge.ID, to.Kind, edge.Type)
	}
	return nil
}

func (g *Graph) validateCardinality(edge Edge) error {
	relationType := g.RelationTypes[edge.Type]
	switch relationType.Cardinality {
	case "", ManyToMany:
		return nil
	case OneToOne:
		if g.hasCardinalityConflict(edge, g.out.At(edge.From)) || g.hasCardinalityConflict(edge, g.in.At(edge.To)) {
			return fmt.Errorf("edge %q violates one_to_one cardinality for relation %q", edge.ID, edge.Type)
		}
	case OneToMany:
		if g.hasCardinalityConflict(edge, g.in.At(edge.To)) {
			return fmt.Errorf("edge %q violates one_to_many cardinality for relation %q", edge.ID, edge.Type)
		}
	case ManyToOne:
		if g.hasCardinalityConflict(edge, g.out.At(edge.From)) {
			return fmt.Errorf("edge %q violates many_to_one cardinality for relation %q", edge.ID, edge.Type)
		}
	}
	return nil
}

func (g *Graph) hasCardinalityConflict(edge Edge, edgeIDs *ShardedMap[struct{}]) bool {
	for edgeID := range edgeIDs.Keys() {
		existing := g.Edges.At(edgeID)
		if existing.ID != edge.ID && existing.Type == edge.Type {
			return true
		}
	}
	return false
}

func kindAllowed(kind string, legacy string, allowed []string, allowCrossKind bool) bool {
	if len(allowed) == 0 && legacy == "" {
		return allowCrossKind
	}
	if legacy != "" && kind == legacy {
		return true
	}
	for _, candidate := range allowed {
		if candidate == kind {
			return true
		}
	}
	return false
}
