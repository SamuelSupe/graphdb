package query

import "gitlab.jiagouyun.com/guance/graphdb/internal/graph"

// visitPathsInIdentityOrder walks depth first so a path is emitted immediately
// before its extensions. With edge neighbors ordered by ID, this is the same
// order used by resultIdentity and lets stable cursors stop at a page boundary.
func visitPathsInIdentityOrder(
	g *graph.Graph,
	start graph.Entity,
	request Request,
	maxResults int,
	budget *budget,
	visit func(graph.Path) error,
) (int, error) {
	if len(request.Path.NodeKinds) > 0 && !pathAllowsKind(start.Kind, request.Path) {
		return 0, nil
	}
	depth := normalizedDepth(request.Depth)
	if len(request.Path.Steps) > 0 {
		if depth < len(request.Path.Steps) {
			return 0, nil
		}
		depth = len(request.Path.Steps)
	}
	levelRequests := make([]Request, depth)
	levelAllowed := make([]map[string]struct{}, depth)
	for i := 0; i < depth; i++ {
		levelRequests[i] = requestForPathLevel(request, i)
		levelAllowed[i] = relationTypeSet(levelRequests[i])
	}
	stack := graph.Path{
		Entities: make([]graph.Entity, 1, depth+1),
		Edges:    make([]graph.Edge, 0, depth),
	}
	copied := make([]bool, 1, depth+1)
	stack.Entities[0] = start
	copied[0] = true
	matched := 0
	var walk func(string, int) (bool, error)
	walk = func(entityID string, level int) (bool, error) {
		if err := budget.check(); err != nil {
			return false, err
		}
		finalLevel := level+1 == depth
		levelRequest := levelRequests[level]
		allowed := levelAllowed[level]
		processNeighbor := func(neighbor graph.Neighbor) (bool, error) {
			budget.visited++
			if pathContainsEntity(stack, neighbor.Entity.ID) {
				return true, nil
			}
			if !bfsStepMatches(neighbor.Edge, neighbor.Entity, request.Path, level) {
				return true, nil
			}
			endMatches := (len(request.Path.Steps) == 0 || level+1 == len(request.Path.Steps)) &&
				(request.Path.EndKind == "" || neighbor.Entity.Kind == request.Path.EndKind) &&
				(len(request.Path.EndWhere) == 0 || entityMatches(&neighbor.Entity, request.Path.EndWhere)) &&
				entityExprMatches(&neighbor.Entity, request.Path.EndWhereExpr)
			if finalLevel && !endMatches {
				return true, nil
			}
			stack.Entities = append(stack.Entities, neighbor.Entity)
			stack.Edges = append(stack.Edges, neighbor.Edge)
			copied = append(copied, false)
			keepGoing := true
			var stepErr error
			if endMatches {
				for idx := 1; idx < len(stack.Entities); idx++ {
					if !copied[idx] {
						stack.Entities[idx] = graph.CopyEntity(stack.Entities[idx])
						stack.Edges[idx-1] = graph.CopyEdge(stack.Edges[idx-1])
						copied[idx] = true
					}
				}
				if err := visit(clonePath(stack)); err != nil {
					keepGoing = false
					stepErr = err
				} else {
					matched++
					if maxResults > 0 && matched >= maxResults {
						keepGoing = false
					}
				}
			}
			if keepGoing && stepErr == nil && !finalLevel {
				keepGoing, stepErr = walk(neighbor.Entity.ID, level+1)
			}
			stack.Entities = stack.Entities[:len(stack.Entities)-1]
			stack.Edges = stack.Edges[:len(stack.Edges)-1]
			copied = copied[:len(copied)-1]
			return keepGoing, stepErr
		}
		used, err := visitIndexedPathNeighbors(
			g,
			entityID,
			levelRequest,
			budget,
			processNeighbor,
		)
		if err != nil {
			return false, err
		}
		if used {
			return maxResults <= 0 || matched < maxResults, nil
		}
		if err := visitNeighborsForBudget(
			g, entityID, levelRequest, allowed, budget, processNeighbor,
		); err != nil {
			return false, err
		}
		return maxResults <= 0 || matched < maxResults, nil
	}
	_, err := walk(start.ID, 0)
	return matched, err
}
