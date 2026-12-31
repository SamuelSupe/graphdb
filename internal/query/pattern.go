package query

import (
	"fmt"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

func executePattern(g *graph.Graph, request Request, plan Plan, cursor cursorState, budget *budget) (Response, error) {
	traversal := request
	traversal.Depth = len(request.Path.Steps)
	if traversal.Direction == "" {
		traversal.Direction = "out"
	}
	complete := requiresCompletePathScan(request) ||
		plan.Strategy != "entity-id"
	// A bounded prefix is sufficient only for one start in default path order.
	collectionLimit := 0
	if !complete {
		collectionLimit = maxPathResultsForVersion(g.Version, request, cursor)
	}
	paths := make([]graph.Path, 0, min(collectionLimit, ActiveLimits().MaxLimit+1))
	var collector *pathResultCollector
	if complete {
		collector = newPathResultCollectorForVersion(g.Version, request, cursor)
	}
	borrowStart := plan.Strategy == "kind-scan" && !lazyExecution(g, budget)
	emit := func(path graph.Path) error {
		if borrowStart {
			path.Entities[0] = graph.CopyEntity(path.Entities[0])
		}
		if collector != nil {
			return collector.add(path)
		}
		paths = append(paths, path)
		return nil
	}
	matchedTotal := 0
	processStart := func(entity graph.Entity) (bool, error) {
		remaining := 0
		if collectionLimit > 0 {
			remaining = collectionLimit - matchedTotal
		}
		if collectionLimit > 0 && remaining <= 0 {
			return false, nil
		}
		matched, err := visitPaths(
			g, entity, traversal, remaining, budget, emit,
		)
		if err != nil {
			return false, err
		}
		matchedTotal += matched
		return collectionLimit == 0 || matchedTotal < collectionLimit, nil
	}

	if err := scanSourceEntities(g, request, plan, budget, "", borrowStart, processStart); err != nil {
		return Response{}, err
	}

	var results []Result
	sortCost := len(paths)
	if collector != nil {
		sortCost = collector.count
	}
	if err := budget.measure("sort", "", sortCost, func() (int, error) {
		if collector != nil {
			results = collector.results()
		} else {
			results = pathResults(paths, request.Project)
			sortResults(results, request.Sort)
		}
		return len(results), nil
	}); err != nil {
		return Response{}, err
	}
	var response Response
	var err error
	if collector != nil {
		response, err = buildResponseWithAggregatesAndGroups(
			g.Version,
			results,
			request,
			cursor,
			budget,
			collector.aggregates(),
			collector.aggregateGroups(),
		)
	} else {
		response, err = buildResponse(
			g.Version, results, request, cursor, budget,
		)
	}
	if err != nil {
		return Response{}, fmt.Errorf("build pattern response: %w", err)
	}
	return response, nil
}
