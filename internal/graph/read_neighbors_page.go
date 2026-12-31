package graph

import (
	"cmp"
	"maps"
	"slices"
	"sort"
)

func (g *Graph) invalidateNeighborOrder(ids ...string) {
	g.neighborOrderMu.Lock()
	defer g.neighborOrderMu.Unlock()
	if len(g.neighborOrder) == 0 {
		return
	}
	for _, id := range ids {
		for _, direction := range [3]string{"out", "in", "both"} {
			key := id + "\x00" + direction
			if existing, ok := g.neighborOrder[key]; ok {
				if g.neighborOrderShared {
					g.neighborOrder = maps.Clone(g.neighborOrder)
					g.neighborOrderShared = false
				}
				g.neighborOrderBytes = max(0, g.neighborOrderBytes-int64(len(existing))*48)
				delete(g.neighborOrder, key)
			}
		}
	}
}

func (g *Graph) sortedNeighborRefs(id, selectedDirection string, charge func() error) ([]neighborRef, bool, error) {
	if selectedDirection == "" {
		selectedDirection = "both"
	}
	key := id + "\x00" + selectedDirection
	g.neighborOrderMu.Lock()
	if refs, ok := g.neighborOrder[key]; ok {
		g.neighborOrderMu.Unlock()
		return refs, false, nil
	}
	g.neighborOrderMu.Unlock()
	refs := make([]neighborRef, 0, min(g.NeighborScanSize(id, selectedDirection), 256))
	for _, direction := range [2]string{"out", "in"} {
		if selectedDirection != "both" && direction != selectedDirection {
			continue
		}
		adjacency := g.out
		if direction == "in" {
			adjacency = g.in
		}
		for edgeID := range adjacency.At(id).Keys() {
			if charge != nil {
				if err := charge(); err != nil {
					return nil, true, err
				}
			}
			edge := g.Edges.At(edgeID)
			endpoint := edge.To
			if direction == "in" {
				endpoint = edge.From
			}
			refs = append(refs, neighborRef{edgeID: edgeID, entityID: endpoint, direction: direction})
		}
	}
	slices.SortFunc(refs, compareNeighborRef)
	g.neighborOrderMu.Lock()
	defer g.neighborOrderMu.Unlock()
	if existing, ok := g.neighborOrder[key]; ok {
		return existing, true, nil
	}
	// Bound both retained adjacency memory and the map copied by a commit.
	bytes := int64(len(refs)) * 48
	cacheMax := ReadOrderCacheMaxBytes()
	if bytes > cacheMax {
		return refs, true, nil
	}
	if g.neighborOrder == nil {
		g.neighborOrder = map[string][]neighborRef{}
		g.neighborOrderShared = false
	} else if g.neighborOrderShared {
		g.neighborOrder = maps.Clone(g.neighborOrder)
		g.neighborOrderShared = false
	}
	for len(g.neighborOrder) > 0 && (len(g.neighborOrder) >= 256 || g.neighborOrderBytes+bytes > cacheMax) {
		for oldKey, old := range g.neighborOrder {
			g.neighborOrderBytes = max(0, g.neighborOrderBytes-int64(len(old))*48)
			delete(g.neighborOrder, oldKey)
			break
		}
	}
	g.neighborOrderBytes += bytes
	g.neighborOrder[key] = refs
	return refs, true, nil
}

func compareNeighborRef(a, b neighborRef) int {
	if c := cmp.Compare(a.edgeID, b.edgeID); c != 0 {
		return c
	}
	if c := cmp.Compare(a.entityID, b.entityID); c != 0 {
		return c
	}
	return cmp.Compare(a.direction, b.direction)
}

// VisitNeighborsByEdgeID seeks the immutable adjacency order. Building a cold
// order charges every edge once; subsequent pages charge only their candidates.
func (g *Graph) VisitNeighborsByEdgeID(id, direction string, types map[string]struct{}, kinds []string, impact bool, startEdgeID string, charge func() error, visit func(Neighbor) (bool, error)) error {
	return g.visitNeighborsByEdgeID(id, direction, types, kinds, impact, startEdgeID, charge, true, visit)
}

// VisitNeighborsByEdgeIDBorrowed visits neighbors in edge-ID order without
// deep-copying entities or edges. Callers must copy any retained values.
func (g *Graph) VisitNeighborsByEdgeIDBorrowed(id, direction string, types map[string]struct{}, kinds []string, impact bool, startEdgeID string, charge func() error, visit func(Neighbor) (bool, error)) error {
	return g.visitNeighborsByEdgeID(id, direction, types, kinds, impact, startEdgeID, charge, false, visit)
}

func (g *Graph) visitNeighborsByEdgeID(id, direction string, types map[string]struct{}, kinds []string, impact bool, startEdgeID string, charge func() error, copyItems bool, visit func(Neighbor) (bool, error)) error {
	refs, built, err := g.sortedNeighborRefs(id, direction, charge)
	if err != nil {
		return err
	}
	start := sort.Search(len(refs), func(i int) bool { return refs[i].edgeID >= startEdgeID })
	for _, ref := range refs[start:] {
		if !built && charge != nil {
			if err := charge(); err != nil {
				return err
			}
		}
		edge, ok := g.Edges.Get(ref.edgeID)
		if !ok || !neighborRelationAllowed(edge.Type, types) || !neighborImpactAllowed(g, edge.Type, ref.direction, impact) {
			continue
		}
		entity, ok := g.Entities.Get(ref.entityID)
		if !ok || !neighborKindAllowed(entity.Kind, kinds) {
			continue
		}
		if copyItems {
			entity = copyEntity(entity)
			edge = copyEdge(edge)
		}
		more, err := visit(Neighbor{Entity: entity, Edge: edge, Direction: ref.direction})
		if err != nil || !more {
			return err
		}
	}
	return nil
}
