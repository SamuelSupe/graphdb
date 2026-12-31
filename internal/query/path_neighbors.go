package query

import (
	"sort"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

func neighborsForBudget(g *graph.Graph, entityID string, request Request, budget *budget) ([]graph.Neighbor, error) {
	if indexed, ok, err := shardNeighbors(g, entityID, request, budget); ok || err != nil {
		return indexed, err
	}
	charge := func() error {
		if budget == nil {
			return nil
		}
		return budget.add(1)
	}
	var neighbors []graph.Neighbor
	var err error
	if request.DirectionStrategy == "impact" {
		neighbors, err = g.FilteredNeighbors(entityID, "both", relationTypeSet(request), request.Path.NodeKinds, true, charge)
	} else if resolver, custom := resolveDirectionStrategy(request.DirectionStrategy); custom {
		neighbors, err = g.FilteredNeighbors(entityID, "both", relationTypeSet(request), request.Path.NodeKinds, false, charge)
		if err == nil {
			neighbors = filterNeighborsByDirectionStrategy(g, neighbors, resolver)
		}
	} else {
		neighbors, err = g.FilteredNeighbors(entityID, request.Direction, relationTypeSet(request), request.Path.NodeKinds, false, charge)
	}
	filtered := filterRequestEdges(request, neighbors)
	if budget != nil && budget.entityPredicate != nil {
		allowed := filtered[:0]
		for _, neighbor := range filtered {
			if budget.allowsEntity(neighbor.Entity) {
				allowed = append(allowed, neighbor)
			}
		}
		filtered = allowed
	}
	return filtered, err
}

// visitNeighborsForBudget visits neighbors in deterministic order without
// deep-copying entities/edges on materialized graphs. Callers must copy any
// entity or edge they retain in emitted results.
func visitNeighborsForBudget(
	g *graph.Graph,
	entityID string,
	request Request,
	allowed map[string]struct{},
	budget *budget,
	visit func(graph.Neighbor) (bool, error),
) error {
	if budget != nil && budget.lookup != nil {
		neighbors, ok, err := shardNeighbors(g, entityID, request, budget)
		if err != nil {
			return err
		}
		if ok {
			for _, neighbor := range neighbors {
				more, err := visit(neighbor)
				if err != nil || !more {
					return err
				}
			}
			return nil
		}
	}
	var charge func() error
	if budget != nil {
		charge = func() error { return budget.add(1) }
	}
	dir := request.Direction
	impact := request.DirectionStrategy == "impact"
	customResolver, hasCustomStrategy := DirectionStrategyFunc(nil), false
	if impact {
		dir = "both"
	} else if request.DirectionStrategy != "" {
		customResolver, hasCustomStrategy = resolveDirectionStrategy(request.DirectionStrategy)
		if hasCustomStrategy {
			dir = "both"
		}
	}
	checkEdges := len(request.EdgeWhere) > 0 || request.EdgeWhereExpr != nil
	checkPred := budget != nil && budget.entityPredicate != nil
	return g.VisitFilteredNeighborsBorrowed(entityID, dir, allowed, request.Path.NodeKinds, impact, charge, func(entity graph.Entity, edge graph.Edge, direction string) (bool, error) {
		if hasCustomStrategy && !directionStrategyAllowsEdge(g, edge.Type, direction, customResolver) {
			return true, nil
		}
		if checkEdges && !requestEdgeMatches(request, edge) {
			return true, nil
		}
		if checkPred && !budget.allowsEntity(entity) {
			return true, nil
		}
		return visit(graph.Neighbor{Entity: entity, Edge: edge, Direction: direction})
	})
}

func shardNeighbors(g *graph.Graph, entityID string, request Request, budget *budget) ([]graph.Neighbor, bool, error) {
	if budget == nil || budget.lookup == nil {
		return nil, false, nil
	}
	allowed := relationTypeSet(request)
	var edges []directedNeighborEdge
	if request.DirectionStrategy == "impact" {
		directions, ok := impactDirectionsForRequest(request, budget.planner)
		if !ok {
			return shardUnavailable(g, budget, false, nil)
		}
		outAllowed, inAllowed := impactIndexRelations(directions)
		if len(outAllowed) > 0 {
			out, found, err := budget.lookup.OutEdges(
				budget.ctx, entityID, outAllowed,
			)
			if err != nil || !found {
				return shardUnavailable(g, budget, found, err)
			}
			edges = appendDirectedNeighborEdges(edges, out, "out")
		}
		if len(inAllowed) > 0 {
			reverse, reverseOK := budget.lookup.(ReverseIndexLookup)
			if !reverseOK {
				return shardUnavailable(g, budget, false, nil)
			}
			incoming, found, err := reverse.InEdges(
				budget.ctx, entityID, inAllowed,
			)
			if err != nil || !found {
				return shardUnavailable(g, budget, found, err)
			}
			edges = appendDirectedNeighborEdges(edges, incoming, "in")
		}
	} else {
		switch request.Direction {
		case "out":
			out, ok, err := budget.lookup.OutEdges(budget.ctx, entityID, allowed)
			if err != nil || !ok {
				return shardUnavailable(g, budget, ok, err)
			}
			edges = appendDirectedNeighborEdges(edges, out, "out")
		case "in":
			reverse, ok := budget.lookup.(ReverseIndexLookup)
			if !ok {
				return shardUnavailable(g, budget, false, nil)
			}
			incoming, found, err := reverse.InEdges(budget.ctx, entityID, allowed)
			if err != nil || !found {
				return shardUnavailable(g, budget, found, err)
			}
			edges = appendDirectedNeighborEdges(edges, incoming, "in")
		case "both", "":
			reverse, ok := budget.lookup.(ReverseIndexLookup)
			if !ok {
				return shardUnavailable(g, budget, false, nil)
			}
			out, outOK, err := budget.lookup.OutEdges(budget.ctx, entityID, allowed)
			if err != nil || !outOK {
				return shardUnavailable(g, budget, outOK, err)
			}
			incoming, inOK, err := reverse.InEdges(budget.ctx, entityID, allowed)
			if err != nil || !inOK {
				return shardUnavailable(g, budget, inOK, err)
			}
			edges = appendDirectedNeighborEdges(edges, out, "out")
			edges = appendDirectedNeighborEdges(edges, incoming, "in")
		default:
			return nil, false, nil
		}
	}
	edges = uniqueDirectedNeighborEdges(edges)
	sort.Slice(edges, func(left, right int) bool {
		if edges[left].edge.ID != edges[right].edge.ID {
			return edges[left].edge.ID < edges[right].edge.ID
		}
		leftEntity := directedNeighborID(
			edges[left].edge, edges[left].direction,
		)
		rightEntity := directedNeighborID(
			edges[right].edge, edges[right].direction,
		)
		if leftEntity != rightEntity {
			return leftEntity < rightEntity
		}
		return edges[left].direction < edges[right].direction
	})
	matched := make([]directedNeighborEdge, 0, len(edges))
	neighborIDs := make([]string, 0, len(edges))
	seenNeighbor := make(map[string]struct{}, len(edges))
	for _, candidate := range edges {
		if err := budget.add(1); err != nil {
			return nil, false, err
		}
		if !requestEdgeMatches(request, candidate.edge) {
			continue
		}
		matched = append(matched, candidate)
		neighborID := directedNeighborID(candidate.edge, candidate.direction)
		if _, ok := seenNeighbor[neighborID]; !ok {
			seenNeighbor[neighborID] = struct{}{}
			neighborIDs = append(neighborIDs, neighborID)
		}
	}
	var batchEntities map[string]graph.Entity
	if len(neighborIDs) > 1 && lazyExecution(g, budget) {
		if batch, ok := budget.entities.(EntityBatchLookup); ok {
			fetched, ok, err := batch.GetEntities(budget.ctx, neighborIDs, materializeFieldsForBudget(request, budget))
			if err != nil {
				return nil, false, err
			}
			if ok {
				batchEntities = fetched
			}
		}
	}
	neighbors := make([]graph.Neighbor, 0, len(matched))
	for _, candidate := range matched {
		edge := candidate.edge
		neighborID := directedNeighborID(edge, candidate.direction)
		var (
			entity graph.Entity
			ok     bool
			err    error
		)
		if batchEntities != nil {
			entity, ok = batchEntities[neighborID]
		} else {
			entity, ok, err = materializeEntity(g, neighborID, request, budget)
			if err != nil {
				return nil, false, err
			}
		}
		if !ok {
			if lazyExecution(g, budget) {
				return nil, false, ErrIndexUnavailable
			}
			continue
		}
		if !budget.allowsEntity(entity) || !pathAllowsKind(entity.Kind, request.Path) {
			continue
		}
		neighbors = append(neighbors, graph.Neighbor{
			Entity: entity, Edge: edge, Direction: candidate.direction,
		})
	}
	return neighbors, true, nil
}

func shardUnavailable(g *graph.Graph, budget *budget, ok bool, err error) ([]graph.Neighbor, bool, error) {
	if err == nil && !ok && lazyExecution(g, budget) {
		return nil, false, ErrIndexUnavailable
	}
	return nil, false, err
}

type directedNeighborEdge struct {
	edge      graph.Edge
	direction string
}

func appendDirectedNeighborEdges(
	target []directedNeighborEdge,
	edges []graph.Edge,
	direction string,
) []directedNeighborEdge {
	for _, edge := range edges {
		target = append(target, directedNeighborEdge{
			edge: edge, direction: direction,
		})
	}
	return target
}

func uniqueDirectedNeighborEdges(
	edges []directedNeighborEdge,
) []directedNeighborEdge {
	seen := make(map[string]struct{}, len(edges))
	out := edges[:0]
	for _, edge := range edges {
		key := edge.direction + "\x00" + edge.edge.ID
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, edge)
	}
	return out
}

func filterRequestEdges(request Request, neighbors []graph.Neighbor) []graph.Neighbor {
	if len(request.EdgeWhere) == 0 && request.EdgeWhereExpr == nil {
		return neighbors
	}
	out := make([]graph.Neighbor, 0, len(neighbors))
	for _, neighbor := range neighbors {
		if requestEdgeMatches(request, neighbor.Edge) {
			out = append(out, neighbor)
		}
	}
	return out
}

func relationAllowed(relationType string, allowed map[string]struct{}) bool {
	if len(allowed) == 0 {
		return true
	}
	_, ok := allowed[relationType]
	return ok
}
