package query

import (
	"fmt"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func executeTraverse(g *graph.Graph, request Request, cursor cursorState, budget *budget) (Response, error) {
	if request.ID == "" {
		return Response{}, fmt.Errorf("%w: traverse requires id", ErrInvalid)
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
	if err := validateDirection(request.Direction); err != nil {
		return Response{}, err
	}
	if requiresCompletePathScan(request) {
		return executeCompleteTraverse(
			g, start, request, cursor, budget,
		)
	}
	var paths []graph.Path
	if err := budget.measure("bounded-bfs", fmt.Sprintf("depth=%d", normalizedDepth(request.Depth)), 0, func() (int, error) {
		var err error
		paths, err = collectPaths(g, start, request, maxPathResultsForVersion(g.Version, request), budget)
		return len(paths), err
	}); err != nil {
		return Response{}, err
	}
	results := pathResults(paths, request.Project)
	if err := budget.measure("sort", "", len(results), func() (int, error) {
		sortResults(results, request.Sort)
		return len(results), nil
	}); err != nil {
		return Response{}, err
	}
	return buildResponse(g.Version, results, request, cursor, budget)
}

func executeCompleteTraverse(
	g *graph.Graph,
	start graph.Entity,
	request Request,
	cursor cursorState,
	budget *budget,
) (Response, error) {
	collector := newPathResultCollectorForVersion(g.Version, request)
	if err := budget.measure(
		"bounded-bfs",
		fmt.Sprintf("depth=%d", normalizedDepth(request.Depth)),
		0,
		func() (int, error) {
			if request.Path.MaxPaths > 0 {
				return visitPathsInIdentityOrder(
					g, start, request, request.Path.MaxPaths,
					budget, collector.add,
				)
			}
			return visitPaths(
				g, start, request, 0,
				budget, collector.add,
			)
		},
	); err != nil {
		return Response{}, err
	}
	var results []Result
	if err := budget.measure(
		"sort", "", collector.count,
		func() (int, error) {
			results = collector.results()
			return len(results), nil
		},
	); err != nil {
		return Response{}, err
	}
	return buildResponseWithAggregatesAndGroups(
		g.Version,
		results,
		request,
		cursor,
		budget,
		collector.aggregates(),
		collector.aggregateGroups(),
	)
}

func executeImpact(g *graph.Graph, request Request, cursor cursorState, budget *budget) (Response, error) {
	request.DirectionStrategy = "impact"
	if request.Depth <= 0 {
		request.Depth = ActiveLimits().DefaultImpactDepth
	}
	return executeTraverse(g, request, cursor, budget)
}

func collectPaths(g *graph.Graph, start graph.Entity, request Request, maxResults int, budget *budget) ([]graph.Path, error) {
	results := make([]graph.Path, 0, min(maxResults, ActiveLimits().MaxLimit+1))
	_, err := visitPathsInIdentityOrder(
		g, start, request, maxResults, budget,
		func(path graph.Path) error {
			results = append(results, path)
			return nil
		},
	)
	return results, err
}

const maxTraverseFrontier = 65536

type bfsPathNode struct {
	parent *bfsPathNode
	entity graph.Entity
	edge   graph.Edge
	depth  int
	copied bool
}

func (n *bfsPathNode) contains(id string) bool {
	for cur := n; cur != nil; cur = cur.parent {
		if cur.entity.ID == id {
			return true
		}
	}
	return false
}

func (n *bfsPathNode) toPath() graph.Path {
	entities := make([]graph.Entity, n.depth+1)
	var edges []graph.Edge
	if n.depth > 0 {
		edges = make([]graph.Edge, n.depth)
	}
	for cur := n; cur != nil; cur = cur.parent {
		if !cur.copied {
			cur.entity = graph.CopyEntity(cur.entity)
			if cur.depth > 0 {
				cur.edge = graph.CopyEdge(cur.edge)
			}
			cur.copied = true
		}
		entities[cur.depth] = cur.entity
		if cur.depth > 0 {
			edges[cur.depth-1] = cur.edge
		}
	}
	return graph.Path{Entities: entities, Edges: edges}
}

func bfsStepMatches(edge graph.Edge, entity graph.Entity, filter PathFilter, stepIdx int) bool {
	if len(filter.NodeKinds) > 0 && !pathAllowsKind(entity.Kind, filter) {
		return false
	}
	if len(filter.Steps) == 0 {
		return true
	}
	if stepIdx >= len(filter.Steps) {
		return false
	}
	step := filter.Steps[stepIdx]
	if !stringSliceAllows(edge.Type, step.RelationTypes) {
		return false
	}
	if !edgeMatches(edge, step.EdgeWhere) || !edgeExprMatches(edge, step.EdgeWhereExpr) {
		return false
	}
	if !stringSliceAllows(entity.Kind, step.NodeKinds) {
		return false
	}
	if len(step.Where) > 0 && !entityMatches(&entity, step.Where) {
		return false
	}
	if !entityExprMatches(&entity, step.WhereExpr) {
		return false
	}
	return true
}

func visitPaths(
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
	queue := []*bfsPathNode{{entity: start, depth: 0, copied: true}}
	matched := 0
	depth := normalizedDepth(request.Depth)
	if len(request.Path.Steps) > 0 {
		if depth < len(request.Path.Steps) {
			return 0, nil
		}
		depth = len(request.Path.Steps)
	}
	levels, possible := pathLevels(request, depth)
	if !possible {
		return 0, nil
	}
	for level := 0; level < depth && len(queue) > 0; level++ {
		if err := budget.check(); err != nil {
			return matched, err
		}
		next := make([]*bfsPathNode, 0)
		finalLevel := level+1 == depth
		levelRequest := levels[level].request
		allowed := levels[level].allowed
		for _, current := range queue {
			limitReached := false
			processNeighbor := func(
				neighbor graph.Neighbor,
			) (bool, error) {
				budget.visited++
				if current.contains(neighbor.Entity.ID) {
					return true, nil
				}
				if !budget.allowsEntity(neighbor.Entity) {
					return true, nil
				}
				if !bfsStepMatches(neighbor.Edge, neighbor.Entity, request.Path, level) {
					return true, nil
				}
				depthNext := current.depth + 1
				endMatches := (len(request.Path.Steps) == 0 || depthNext == len(request.Path.Steps)) &&
					(request.Path.EndKind == "" || neighbor.Entity.Kind == request.Path.EndKind) &&
					(len(request.Path.EndWhere) == 0 || entityMatches(&neighbor.Entity, request.Path.EndWhere)) &&
					entityExprMatches(&neighbor.Entity, request.Path.EndWhereExpr)
				if finalLevel && !endMatches {
					return true, nil
				}
				node := &bfsPathNode{
					parent: current,
					entity: neighbor.Entity,
					edge:   neighbor.Edge,
					depth:  depthNext,
				}
				if endMatches {
					if err := visit(node.toPath()); err != nil {
						return false, err
					}
					matched++
					if maxResults > 0 && matched >= maxResults {
						limitReached = true
						return false, nil
					}
				}
				if finalLevel {
					return true, nil
				}
				frontierLimit := ActiveLimits().MaxTraverseFrontier
				if len(next) >= frontierLimit {
					return false, fmt.Errorf("%w: traversal frontier limit %d exceeded", ErrLimitExceeded, frontierLimit)
				}
				next = append(next, node)
				return true, nil
			}
			used, err := visitIndexedPathNeighbors(
				g,
				current.entity.ID,
				levelRequest,
				budget,
				processNeighbor,
			)
			if err != nil {
				return matched, err
			}
			if !used {
				if err := visitNeighborsForBudget(
					g, current.entity.ID, levelRequest, allowed, budget, processNeighbor,
				); err != nil {
					return matched, err
				}
			}
			if limitReached {
				return matched, nil
			}
		}
		queue = next
	}
	return matched, nil
}

type pathLevel struct {
	request Request
	allowed map[string]struct{}
}

func pathLevels(request Request, depth int) ([]pathLevel, bool) {
	levels := make([]pathLevel, depth)
	for i := range levels {
		r, possible := requestForPathLevel(request, i)
		if !possible {
			return nil, false
		}
		levels[i] = pathLevel{request: r, allowed: relationTypeSet(r)}
	}
	return levels, true
}

// An empty intersection makes a required step impossible. It cannot be
// encoded as a name, since even NUL is a legal relation type.
func requestForPathLevel(request Request, level int) (Request, bool) {
	if level >= len(request.Path.Steps) {
		return request, true
	}
	step := request.Path.Steps[level]
	if step.Direction != "" {
		request.Direction = step.Direction
	}
	if len(step.RelationTypes) == 0 {
		return request, true
	}
	allowed := relationTypeSet(request)
	relations := make([]string, 0, len(step.RelationTypes))
	for _, relation := range step.RelationTypes {
		if len(allowed) == 0 {
			relations = append(relations, relation)
			continue
		}
		if _, ok := allowed[relation]; ok {
			relations = append(relations, relation)
		}
	}
	if len(relations) == 0 {
		return request, false
	}
	request.RelationType = ""
	request.RelationTypes = relations
	request.Path.RelationTypes = nil
	return request, true
}
