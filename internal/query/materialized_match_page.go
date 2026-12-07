package query

import "gitlab.jiagouyun.com/guance/graphdb/internal/graph"

func materializedKindPageAvailable(
	g *graph.Graph,
	request Request,
	plan Plan,
) bool {
	return g.Entities.Len() > 0 &&
		plan.Strategy == "kind-scan" &&
		canPageMatchEarly(request)
}

func executeMaterializedKindPage(
	g *graph.Graph,
	request Request,
	plan Plan,
	cursor cursorState,
	budget *budget,
) (Response, error) {
	afterID, err := validateMaterializedMatchCursor(g, request, cursor, budget)
	if err != nil {
		return Response{}, err
	}
	order := matchPageOrder(cursor, EntityPageOrderIdentity)
	if !cursor.Legacy && order == EntityPageOrderIdentity {
		return executeMaterializedIdentityPage(
			g, request, plan, afterID, order, budget,
		)
	}
	keep, start := materializedMatchWindow(request, cursor)
	ids := newBoundedShardItems[struct{}](keep, order)
	var afterShard byte
	if afterID != "" && order == EntityPageOrderShard {
		afterShard = entityPageShard(afterID)
	}
	err = budget.measure(
		matchOperatorName(plan),
		plan.Index,
		plan.EstimatedCost,
		func() (int, error) {
			err := budget.measure(
				"filter-project",
				"",
				g.Entities.Len(),
				func() (int, error) {
					err := g.VisitEntitiesByID(request.Kind, "", func(entity graph.Entity) (bool, error) {
						if err := budget.add(1); err != nil {
							return false, err
						}
						budget.scanned++
						if !requestEntityMatches(&request, &entity) || !budget.allowsEntity(entity) {
							return true, nil
						}
						item := makeOrderedShardItem(entity.ID, struct{}{}, order)
						if afterID != "" {
							if order == EntityPageOrderShard {
								if item.shard < afterShard || (item.shard == afterShard && item.id <= afterID) {
									return true, nil
								}
							} else if item.id <= afterID {
								return true, nil
							}
						}
						ids.Add(item)
						return true, nil
					})
					if err != nil {
						return ids.Len(), err
					}

					return ids.Len(), nil
				},
			)
			if err != nil {
				return ids.Len(), err
			}
			return ids.Len(), nil
		},
	)
	if err != nil {
		return Response{}, err
	}
	sortedIDs := ids.Sorted()
	start = min(start, len(sortedIDs))
	end := min(start+normalizedLimit(request.Limit), len(sortedIDs))
	results := make([]Result, 0, end-start)
	for _, entry := range sortedIDs[start:end] {
		entity, ok := g.GetEntity(entry.id)
		if !ok {
			continue
		}
		result := Result{Entity: &entity}
		applyProjection(&result, request.Project)
		results = append(results, result)
	}
	return pageResponseWithOrder(
		g.Version, results, end < len(sortedIDs), request, budget, order,
	), nil
}

func executeMaterializedIdentityPage(
	g *graph.Graph,
	request Request,
	plan Plan,
	afterID string,
	order string,
	budget *budget,
) (Response, error) {
	keep := normalizedLimit(request.Limit) + 1
	matched := make([]graph.Entity, 0, keep)
	err := budget.measure(
		matchOperatorName(plan),
		plan.Index,
		plan.EstimatedCost,
		func() (int, error) {
			err := budget.measure(
				"filter-project",
				"",
				g.KindCount(request.Kind),
				func() (int, error) {
					startScanned := budget.scanned
					err := g.VisitEntitiesByID(request.Kind, afterID, func(entity graph.Entity) (bool, error) {
						if err := budget.add(1); err != nil {
							return false, err
						}
						budget.scanned++
						if !requestEntityMatches(&request, &entity) || !budget.allowsEntity(entity) {
							return true, nil
						}
						matched = append(matched, graph.CopyEntity(entity))
						return len(matched) < keep, nil
					})
					return budget.scanned - startScanned, err
				},
			)
			return len(matched), err
		},
	)
	if err != nil {
		return Response{}, err
	}
	hasNext := len(matched) > normalizedLimit(request.Limit)
	if hasNext {
		matched = matched[:normalizedLimit(request.Limit)]
	}
	results := make([]Result, 0, len(matched))
	for i := range matched {
		result := Result{Entity: &matched[i]}
		applyProjection(&result, request.Project)
		results = append(results, result)
	}
	return pageResponseWithOrder(
		g.Version, results, hasNext, request, budget, order,
	), nil
}

func validateMaterializedMatchCursor(
	g *graph.Graph,
	request Request,
	cursor cursorState,
	budget *budget,
) (string, error) {
	if cursor.Legacy || cursor.After == "" {
		return "", nil
	}
	id, ok := cursorEntityID(cursor)
	if !ok {
		return "", invalidCursorAfter(cursor)
	}
	entity, ok := g.Entities.Get(id)
	if !ok ||
		(request.Kind != "" && entity.Kind != request.Kind) ||
		!requestEntityMatches(&request, &entity) ||
		!budget.allowsEntity(entity) {
		return "", invalidCursorAfter(cursor)
	}
	return id, nil
}

func materializedMatchWindow(request Request, cursor cursorState) (keep int, start int) {
	keep = normalizedLimit(request.Limit) + 1
	if !cursor.Legacy {
		return keep, 0
	}
	start = cursor.Offset
	required := start + keep
	if required < start || required > costResultLimit(request) {
		required = costResultLimit(request)
	}
	return required, start
}
