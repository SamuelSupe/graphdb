package query

import (
	"fmt"
	"slices"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

func executeShortestPath(g *graph.Graph, request Request, cursor cursorState, budget *budget) (Response, error) {
	if request.ID == "" || request.TargetID == "" {
		return Response{}, fmt.Errorf("%w: shortest_path requires id and target_id", ErrInvalid)
	}
	if err := validateDirection(request.Direction); err != nil {
		return Response{}, err
	}
	start, ok, err := materializeEntity(g, request.ID, request, budget)
	if err != nil {
		return Response{}, err
	}
	if !ok {
		if lazyExecution(g, budget) && !budget.authoritativeEntities {
			return Response{}, ErrMaterializedFallback
		}
		return Response{}, fmt.Errorf("%w: entity %q not found", ErrInvalid, request.ID)
	}
	if !budget.allowsEntity(start) {
		return Response{}, fmt.Errorf("%w: entity %q not found", ErrInvalid, request.ID)
	}
	target, ok, err := materializeEntity(g, request.TargetID, request, budget)
	if err != nil {
		return Response{}, err
	}
	if !ok {
		if lazyExecution(g, budget) && !budget.authoritativeEntities {
			return Response{}, ErrMaterializedFallback
		}
		return Response{}, fmt.Errorf("%w: entity %q not found", ErrInvalid, request.TargetID)
	}
	if !budget.allowsEntity(target) {
		return Response{}, fmt.Errorf("%w: entity %q not found", ErrInvalid, request.TargetID)
	}
	request.Depth = normalizedDepth(request.Depth)
	var path graph.Path
	var found bool
	if err := budget.measure("shortest-bfs", fmt.Sprintf("depth=%d", request.Depth), 0, func() (int, error) {
		var err error
		path, found, err = shortestPath(g, start, target, request, budget)
		if found {
			return len(path.Edges), err
		}
		return 0, err
	}); err != nil {
		return Response{}, err
	}
	results := []Result{}
	if found {
		results = pathResults([]graph.Path{path}, request.Project)
	}
	return buildResponse(g.Version, results, request, cursor, budget)
}

func shortestPath(g *graph.Graph, start graph.Entity, target graph.Entity, request Request, budget *budget) (graph.Path, bool, error) {
	depth := normalizedDepth(request.Depth)
	if !pathAllowsKind(start.Kind, request.Path) {
		return graph.Path{}, false, nil
	}
	if start.ID == target.ID &&
		shortestTargetAllows(start, 0, request.Path) {
		return graph.Path{Entities: []graph.Entity{start}}, true, nil
	}
	if depth > 1 && len(request.Path.Steps) == 0 && request.DirectionStrategy != "impact" &&
		budget.lookup == nil && budget.entities == nil {
		if !pathAllowsKind(target.Kind, request.Path) || !shortestTargetAllows(target, 0, request.Path) {
			return graph.Path{}, false, nil
		}
		request.Depth = depth
		return materializedShortestPath(g, start.ID, target.ID, request, budget)
	}
	return shortestPathBFS(g, start, target, request, budget)
}

func shortestPathBFS(g *graph.Graph, start graph.Entity, target graph.Entity, request Request, budget *budget) (graph.Path, bool, error) {
	depth := normalizedDepth(request.Depth)
	stepped := len(request.Path.Steps) > 0
	if stepped {
		if depth < len(request.Path.Steps) {
			return graph.Path{}, false, nil
		}
		depth = len(request.Path.Steps)
	}
	startState := shortestState{id: start.ID}
	queue := []shortestState{startState}
	seen := map[string]struct{}{start.ID: {}}
	frontiers := map[shortestLevel][]shortestState{}
	nextSerial := 1
	previous := map[shortestState]shortestPredecessor{}
	entities := map[string]graph.Entity{start.ID: start}
	levelRequests := make([]Request, depth)
	levelAllowed := make([]map[string]struct{}, depth)
	for i := 0; i < depth; i++ {
		levelRequests[i] = requestForPathLevel(request, i)
		levelAllowed[i] = relationTypeSet(levelRequests[i])
	}
	for head := 0; head < len(queue); head++ {
		if err := budget.check(); err != nil {
			return graph.Path{}, false, err
		}
		current := queue[head]
		if current.depth >= depth {
			continue
		}
		levelRequest := levelRequests[current.depth]
		allowed := levelAllowed[current.depth]
		var result graph.Path
		targetFound := false
		processNeighbor := func(
			neighbor graph.Neighbor,
		) (bool, error) {
			budget.visited++
			if !budget.allowsEntity(neighbor.Entity) {
				return true, nil
			}
			_, visited := seen[neighbor.Entity.ID]
			if (!stepped && visited) || (stepped && shortestPathContains(current, neighbor.Entity.ID, previous)) ||
				!bfsStepMatches(neighbor.Edge, neighbor.Entity, request.Path, current.depth) {
				return true, nil
			}
			next := shortestState{id: neighbor.Entity.ID, depth: current.depth + 1, serial: nextSerial}
			nextSerial++
			isTarget := neighbor.Entity.ID == target.ID
			if isTarget && !shortestTargetAllows(neighbor.Entity, next.depth, request.Path) {
				return true, nil
			}
			previous[next] = shortestPredecessor{state: current, edge: neighbor.Edge}
			if _, ok := entities[next.id]; !ok {
				entities[next.id] = neighbor.Entity
			}
			if isTarget {
				result = rebuildShortestPath(
					startState, next, previous, entities,
				)
				targetFound = true
				return false, nil
			}
			if next.depth >= depth {
				delete(previous, next)
				return true, nil
			}
			if stepped {
				retained, err := retainSteppedShortestState(next, current, previous, frontiers, budget)
				if err != nil {
					delete(previous, next)
					return false, err
				}
				if !retained {
					delete(previous, next)
					return true, nil
				}
			} else {
				seen[next.id] = struct{}{}
			}
			frontierLimit := ActiveLimits().MaxTraverseFrontier
			if len(queue)-head >= frontierLimit {
				delete(previous, next)
				return false, fmt.Errorf("%w: shortest path frontier limit %d exceeded", ErrLimitExceeded, frontierLimit)
			}
			queue = append(queue, next)
			return true, nil
		}
		used, err := visitIndexedPathNeighbors(
			g, current.id, levelRequest, budget, processNeighbor,
		)
		if err != nil {
			return graph.Path{}, false, err
		}
		if !used {
			if err := visitNeighborsForBudget(g, current.id, levelRequest, allowed, budget, processNeighbor); err != nil {
				return graph.Path{}, false, err
			}
		}
		if targetFound {
			return result, true, nil
		}
	}
	return graph.Path{}, false, nil
}

type shortestState struct {
	id     string
	depth  int
	serial int
}

type shortestLevel struct {
	id    string
	depth int
}

type shortestPredecessor struct {
	state shortestState
	edge  graph.Edge
}

func shortestPathContains(state shortestState, id string, previous map[shortestState]shortestPredecessor) bool {
	for {
		if state.id == id {
			return true
		}
		item, ok := previous[state]
		if !ok {
			return false
		}
		state = item.state
	}
}

func retainSteppedShortestState(candidate shortestState, parent shortestState, previous map[shortestState]shortestPredecessor, frontiers map[shortestLevel][]shortestState, budget *budget) (bool, error) {
	level := shortestLevel{id: candidate.id, depth: candidate.depth}
	existing := frontiers[level]
	// All states at the same (id, depth) are simple paths with identical vertex-set
	// cardinality (depth+1), so subset equality is symmetric: a single pass suffices.
	for _, state := range existing {
		if err := budget.add(1); err != nil {
			return false, err
		}
		if shortestStateSubsetOfCandidate(state, parent, candidate.id, previous) {
			return false, nil
		}
	}
	frontiers[level] = append(existing, candidate)
	return true, nil
}

func shortestStateSubsetOfCandidate(state shortestState, parent shortestState, candidateID string, previous map[shortestState]shortestPredecessor) bool {
	for {
		if !shortestCandidateContains(parent, candidateID, state.id, previous) {
			return false
		}
		item, ok := previous[state]
		if !ok {
			return true
		}
		state = item.state
	}
}

func shortestCandidateContains(parent shortestState, candidateID string, id string, previous map[shortestState]shortestPredecessor) bool {
	return candidateID == id || shortestPathContains(parent, id, previous)
}

func shortestTargetAllows(target graph.Entity, depth int, filter PathFilter) bool {
	if len(filter.Steps) > 0 && depth != len(filter.Steps) {
		return false
	}
	if filter.EndKind != "" && target.Kind != filter.EndKind {
		return false
	}
	return entityMatches(&target, filter.EndWhere) && entityExprMatches(&target, filter.EndWhereExpr)
}

func rebuildShortestPath(start shortestState, target shortestState, previous map[shortestState]shortestPredecessor, entities map[string]graph.Entity) graph.Path {
	path := graph.Path{}
	for current := target; ; {
		path.Entities = append(path.Entities, graph.CopyEntity(entities[current.id]))
		if current == start {
			break
		}
		item := previous[current]
		path.Edges = append(path.Edges, graph.CopyEdge(item.edge))
		current = item.state
	}
	slices.Reverse(path.Entities)
	slices.Reverse(path.Edges)
	return path
}
