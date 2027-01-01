package graph

import (
	"slices"
	"sort"
)

func (g *Graph) MatchEntities(kind string, filters Fields) []Entity {
	results := make([]Entity, 0)
	candidates := g.matchCandidates(kind, filters)
	for _, entity := range candidates {
		if kind != "" && entity.Kind != kind {
			continue
		}
		if !fieldsMatch(entity.Fields, filters) {
			continue
		}
		results = append(results, copyEntity(entity))
	}
	sort.Slice(results, func(i, j int) bool {
		return results[i].ID < results[j].ID
	})
	return results
}

func (g *Graph) HasFieldIndex(kind string, field string) bool {
	if kind == "" || field == "" {
		return false
	}
	return g.fieldIndex[kind][field] != nil
}

func (g *Graph) FieldIndexCount(kind string, field string, values []any) int {
	if kind == "" || field == "" || len(values) == 0 {
		return 0
	}
	if len(values) == 1 {
		key, ok := ScalarIndexKey(values[0])
		if !ok {
			return 0
		}
		return g.fieldIndex[kind][field].At(key).Len()
	}
	count := 0
	// Each entity contributes one scalar key per field, so distinct value sets
	// cannot overlap. De-duplicating the small key list avoids an ID-sized map.
	for _, key := range distinctScalarKeys(values) {
		count += g.fieldIndex[kind][field].At(key).Len()
	}
	return count
}

func (g *Graph) MatchFieldIndex(kind string, field string, values []any) []Entity {
	ids := g.MatchFieldIndexIDs(kind, field, values)
	entities := make([]Entity, 0, len(ids))
	for _, id := range ids {
		if entity, ok := g.Entities.Get(id); ok {
			entities = append(entities, copyEntity(entity))
		}
	}
	return entities
}

func distinctScalarKeys(values []any) []string {
	seen := make(map[string]struct{}, len(values))
	keys := make([]string, 0, len(values))
	for _, value := range values {
		key, ok := ScalarIndexKey(value)
		if !ok {
			continue
		}
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		keys = append(keys, key)
	}
	return keys
}

func (g *Graph) KindCount(kind string) int {
	if kind == "" {
		return g.Entities.Len()
	}
	return g.kindCounts[kind]
}

func (g *Graph) HasKindIndex() bool {
	return g.kindEntityIDs.Len() > 0
}

func (g *Graph) matchCandidates(kind string, filters Fields) []Entity {
	if kind == "" {
		return g.allEntities()
	}
	var best *ShardedMap[struct{}]
	if g.kindEntityIDs.Len() > 0 {
		kindIDs := g.kindEntityIDs.At(kind)
		if kindIDs == nil {
			return nil
		}
		best = kindIDs
	}
	for field, value := range filters {
		key, ok := ScalarIndexKey(value)
		if !ok {
			continue
		}
		ids := g.fieldIndex[kind][field].At(key)
		if ids.Len() == 0 {
			return nil
		}
		if best == nil || ids.Len() < best.Len() {
			best = ids
		}
	}
	if best == nil {
		return g.allEntities()
	}
	entities := make([]Entity, 0, best.Len())
	for id := range best.Keys() {
		if entity, ok := g.Entities.Get(id); ok {
			entities = append(entities, entity)
		}
	}
	return entities
}

func (g *Graph) allEntities() []Entity {
	entities := make([]Entity, 0, g.Entities.Len())
	for _, entity := range g.Entities.All() {
		entities = append(entities, entity)
	}
	return entities
}

func (g *Graph) Neighbors(entityID, direction, relationType string) []Neighbor {
	allowed := map[string]struct{}{}
	if relationType != "" {
		allowed[relationType] = struct{}{}
	}
	neighbors, _ := g.FilteredNeighbors(entityID, direction, allowed, nil, false, nil)
	return neighbors
}

func (g *Graph) FilteredNeighbors(entityID, direction string, relationTypes map[string]struct{}, nodeKinds []string, impact bool, charge func() error) ([]Neighbor, error) {
	refs, err := g.filteredNeighborRefs(entityID, direction, relationTypes, nodeKinds, impact, charge)
	if err != nil {
		return nil, err
	}
	results := make([]Neighbor, 0, len(refs))
	for _, ref := range refs {
		edge := g.Edges.At(ref.edgeID)
		entity := g.Entities.At(ref.entityID)
		results = append(results, Neighbor{Entity: copyEntity(entity), Edge: copyEdge(edge), Direction: ref.direction})
	}
	return results, nil
}

// VisitFilteredNeighborIDs visits matching neighbors in deterministic
// (edgeID, entityID, direction) order without deep-copying entities or edges.
func (g *Graph) VisitFilteredNeighborIDs(entityID, direction string, relationTypes map[string]struct{}, nodeKinds []string, impact bool, charge func() error, visit func(entityID, edgeID string) (bool, error)) error {
	refs, err := g.filteredNeighborRefs(entityID, direction, relationTypes, nodeKinds, impact, charge)
	if err != nil {
		return err
	}
	for _, ref := range refs {
		more, err := visit(ref.entityID, ref.edgeID)
		if err != nil || !more {
			return err
		}
	}
	return nil
}

// VisitFilteredNeighborsBorrowed visits matching neighbors in deterministic
// (edgeID, entityID, direction) order without deep-copying entities or edges.
// Callers must treat the provided Entity and Edge as read-only and copy them
// before retaining or mutating them.
func (g *Graph) VisitFilteredNeighborsBorrowed(entityID, direction string, relationTypes map[string]struct{}, nodeKinds []string, impact bool, charge func() error, visit func(entity Entity, edge Edge, direction string) (bool, error)) error {
	refs, err := g.filteredNeighborRefs(entityID, direction, relationTypes, nodeKinds, impact, charge)
	if err != nil {
		return err
	}
	for _, ref := range refs {
		edge := g.Edges.At(ref.edgeID)
		entity := g.Entities.At(ref.entityID)
		more, err := visit(entity, edge, ref.direction)
		if err != nil || !more {
			return err
		}
	}
	return nil
}

func (g *Graph) filteredNeighborRefs(entityID, direction string, relationTypes map[string]struct{}, nodeKinds []string, impact bool, charge func() error) ([]neighborRef, error) {
	if direction == "" {
		direction = "both"
	}
	refs := make([]neighborRef, 0, min(g.NeighborScanSize(entityID, direction), 256))
	checkKind := len(nodeKinds) > 0
	if direction == "out" || direction == "both" {
		for edgeID := range g.out.At(entityID).Keys() {
			if charge != nil {
				if err := charge(); err != nil {
					return nil, err
				}
			}
			edge := g.Edges.At(edgeID)
			if !neighborRelationAllowed(edge.Type, relationTypes) || !neighborImpactAllowed(g, edge.Type, "out", impact) {
				continue
			}
			if checkKind {
				neighbor, ok := g.Entities.Get(edge.To)
				if !ok || !neighborKindAllowed(neighbor.Kind, nodeKinds) {
					continue
				}
			} else if !g.Entities.Has(edge.To) {
				continue
			}
			refs = append(refs, neighborRef{edgeID: edge.ID, entityID: edge.To, direction: "out"})
		}
	}
	if direction == "in" || direction == "both" {
		for edgeID := range g.in.At(entityID).Keys() {
			if charge != nil {
				if err := charge(); err != nil {
					return nil, err
				}
			}
			edge := g.Edges.At(edgeID)
			if !neighborRelationAllowed(edge.Type, relationTypes) || !neighborImpactAllowed(g, edge.Type, "in", impact) {
				continue
			}
			if checkKind {
				neighbor, ok := g.Entities.Get(edge.From)
				if !ok || !neighborKindAllowed(neighbor.Kind, nodeKinds) {
					continue
				}
			} else if !g.Entities.Has(edge.From) {
				continue
			}
			refs = append(refs, neighborRef{edgeID: edge.ID, entityID: edge.From, direction: "in"})
		}
	}
	slices.SortFunc(refs, compareNeighborRef)
	return refs, nil
}

type neighborRef struct {
	edgeID    string
	entityID  string
	direction string
}

func fieldsMatch(fields Fields, filters Fields) bool {
	for key, expected := range filters {
		actual, ok := fields[key]
		if !ok || !fieldValuesEqual(actual, expected) {
			return false
		}
	}
	return true
}

// VisitOutEdges visits the adjacency index without materializing neighboring entities.
// The caller must use an immutable query snapshot, like other graph read methods.
func (g *Graph) VisitOutEdges(id string, visit func(Edge) (bool, error)) error {
	for edgeID := range g.out.At(id).Keys() {
		edge, ok := g.Edges.Get(edgeID)
		if !ok {
			continue
		}
		more, err := visit(copyEdge(edge))
		if err != nil {
			return err
		}
		if !more {
			break
		}
	}
	return nil
}

// VisitInEdges visits incoming edges in the reverse adjacency index without
// materializing neighboring entities.
func (g *Graph) VisitInEdges(id string, visit func(Edge) (bool, error)) error {
	for edgeID := range g.in.At(id).Keys() {
		edge, ok := g.Edges.Get(edgeID)
		if !ok {
			continue
		}
		more, err := visit(copyEdge(edge))
		if err != nil {
			return err
		}
		if !more {
			break
		}
	}
	return nil
}
