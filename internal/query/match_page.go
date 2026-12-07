package query

import "gitlab.jiagouyun.com/guance/graphdb/internal/graph"

type matchPageState struct {
	pastCursor    bool
	legacySkipped int
	hasNext       bool
}

func canPageMatchEarly(request Request) bool {
	return len(request.Sort) == 0 && len(request.Aggregate) == 0 && len(request.GroupBy) == 0
}

func executeMatchPage(g *graph.Graph, request Request, plan Plan, cursor cursorState, budget *budget) (Response, error) {
	if response, used, err := executeFieldIndexPage(g, request, plan, cursor, budget); used || err != nil {
		return response, err
	}
	ids, ok, err := measuredCandidateIDs(g, request, plan, budget)
	if err != nil {
		return Response{}, err
	}
	if ok {
		return pageMatchedIDs(g, request, cursor, budget, ids)
	}
	entities, err := measuredCandidateEntities(g, request, plan, budget)
	if err != nil {
		return Response{}, err
	}
	return pageMatchedEntities(g, request, cursor, budget, entities)
}

func executeFieldIndexPage(g *graph.Graph, request Request, plan Plan, cursor cursorState, budget *budget) (Response, bool, error) {
	if (plan.Strategy != "field-index" && plan.Strategy != "field-index-scan") || cursor.Legacy || matchPageOrder(cursor, EntityPageOrderIdentity) != EntityPageOrderIdentity {
		return Response{}, false, nil
	}
	visitor, supported := budget.lookup.(FieldIndexVisitLookup)
	scanner, scanSupported := budget.lookup.(FilteredFieldIndexVisitLookup)
	if plan.Strategy == "field-index-scan" {
		supported = scanSupported
	}
	if budget.lookup != nil && !supported {
		return Response{}, false, nil
	}
	results := make([]Result, 0, normalizedLimit(request.Limit))
	state := newMatchPageState(cursor)
	startID, _ := cursorEntityID(cursor)
	used := true
	lazy := lazyExecution(g, budget)
	err := budget.measure(matchOperatorName(plan), plan.Index, plan.EstimatedCost, func() (int, error) {
		err := budget.measure("filter-project", "", plan.EstimatedRows, func() (int, error) {
			visit := func(id string) (bool, error) {
				if cursor.After != "" && !state.pastCursor && id != startID {
					return false, invalidCursorAfter(cursor)
				}
				var (
					entity graph.Entity
					ok     bool
					err    error
				)
				if lazy {
					entity, ok, err = materializeEntity(g, id, request, budget)
					if err != nil {
						return false, err
					}
				} else {
					entity, ok = g.Entities.Get(id)
				}
				if !ok {
					if lazy && !budget.authoritativeEntities {
						return false, ErrIndexUnavailable
					}
					return true, nil
				}
				stop, err := appendPageMatch(&results, entity, !lazy, request, cursor, state, budget)
				return !stop, err
			}
			var err error
			if plan.Strategy == "field-index-scan" {
				filters := filtersForIndexField(plan.IndexField, requestIndexFilters(request))
				if budget.lookup == nil {
					match := IndexScanKeyMatcher(filters)
					err = g.VisitFilteredFieldIDs(request.Kind, plan.IndexField, runtimeIndexBounds(filters), startID, func(key string) (bool, error) {
						if err := budget.add(1); err != nil {
							return false, err
						}
						budget.scanned++
						return match(key), nil
					}, visit)
				} else {
					used, err = scanner.VisitFilteredFieldIndex(budget.ctx, request.Kind, plan.IndexField, filters, startID, visit)
				}
			} else if budget.lookup == nil {
				err = g.VisitMatchingFieldIDs(request.Kind, plan.IndexField, plan.IndexValues, startID, visit)
			} else {
				used, err = visitor.VisitFieldIndex(budget.ctx, request.Kind, plan.IndexField, plan.IndexValues, startID, visit)
			}
			return len(results), err
		})
		return len(results), err
	})
	if err != nil || !used {
		return Response{}, used, err
	}
	if err := validatePageCursor(cursor, state); err != nil {
		return Response{}, true, err
	}
	return pageResponseWithOrder(g.Version, results, state.hasNext, request, budget, EntityPageOrderIdentity), true, nil
}

func measuredCandidateIDs(g *graph.Graph, request Request, plan Plan, budget *budget) ([]string, bool, error) {
	var ids []string
	var ok bool
	err := budget.measure(matchOperatorName(plan), plan.Index, plan.EstimatedCost, func() (int, error) {
		var err error
		ids, ok, err = candidateIDsForPlan(request, plan, budget)
		if ok || err != nil {
			return len(ids), err
		}
		if lazyExecution(g, budget) {
			return 0, ErrIndexUnavailable
		}
		ids, ok, err = runtimeCandidateIDs(g, request, plan, budget)
		return len(ids), err
	})
	return ids, ok, err
}

func measuredCandidateEntities(g *graph.Graph, request Request, plan Plan, budget *budget) ([]graph.Entity, error) {
	var entities []graph.Entity
	err := budget.measure(matchOperatorName(plan), plan.Index, plan.EstimatedCost, func() (int, error) {
		var err error
		entities, err = matchCandidatesForPlan(g, request, plan, budget)
		return len(entities), err
	})
	return entities, err
}

func runtimeCandidateIDs(
	g *graph.Graph,
	request Request,
	plan Plan,
	budget *budget,
) ([]string, bool, error) {
	switch plan.Strategy {
	case "field-index":
		return g.MatchFieldIndexIDs(request.Kind, plan.IndexField, plan.IndexValues), true, nil
	case "field-index-scan":
		ids, err := scanRuntimeFieldIndexIDs(
			budget.ctx,
			g,
			request.Kind,
			plan.IndexField,
			requestIndexFilters(request),
		)
		return ids, true, err
	case "kind-scan":
		return g.MatchEntityIDs(request.Kind), true, nil
	default:
		return nil, false, nil
	}
}

func pageMatchedIDs(g *graph.Graph, request Request, cursor cursorState, budget *budget, ids []string) (Response, error) {
	order := matchPageOrder(cursor, EntityPageOrderIdentity)
	ids = orderEntityIDs(ids, order)
	results := make([]Result, 0, normalizedLimit(request.Limit))
	state := newMatchPageState(cursor)
	cursorID, skipByID := cursorEntityID(cursor)
	if !cursor.Legacy && cursor.After != "" && !skipByID {
		return Response{}, invalidCursorAfter(cursor)
	}
	lazy := lazyExecution(g, budget)
	err := budget.measure("filter-project", "", len(ids), func() (int, error) {
		startScanned := budget.scanned
		for _, id := range ids {
			if skipByID && !state.pastCursor {
				if id != cursorID {
					continue
				}
				if err := confirmCursorEntity(g, id, request, cursor, budget); err != nil {
					return budget.scanned - startScanned, err
				}
				state.pastCursor = true
				continue
			}
			var (
				entity graph.Entity
				ok     bool
				err    error
			)
			if lazy {
				entity, ok, err = materializeEntity(g, id, request, budget)
				if err != nil {
					return budget.scanned - startScanned, err
				}
			} else {
				entity, ok = g.Entities.Get(id)
			}
			if !ok {
				if lazy && !budget.authoritativeEntities {
					return budget.scanned - startScanned, ErrMaterializedFallback
				}
				continue
			}
			stop, err := appendPageMatch(&results, entity, !lazy, request, cursor, state, budget)
			if err != nil || stop {
				return budget.scanned - startScanned, err
			}
		}
		return budget.scanned - startScanned, nil
	})
	if err != nil {
		return Response{}, err
	}
	if err := validatePageCursor(cursor, state); err != nil {
		return Response{}, err
	}
	return pageResponseWithOrder(
		g.Version, results, state.hasNext, request, budget, order,
	), nil
}

func confirmCursorEntity(g *graph.Graph, id string, request Request, cursor cursorState, budget *budget) error {
	var (
		entity graph.Entity
		ok     bool
		err    error
	)
	lazy := lazyExecution(g, budget)
	if lazy {
		entity, ok, err = materializeEntity(g, id, request, budget)
		if err != nil {
			return err
		}
	} else {
		entity, ok = g.Entities.Get(id)
	}
	if !ok {
		if lazy && !budget.authoritativeEntities {
			return ErrMaterializedFallback
		}
		return invalidCursorAfter(cursor)
	}
	if err := budget.add(1); err != nil {
		return err
	}
	budget.scanned++
	if !requestEntityMatches(&request, &entity) || !budget.allowsEntity(entity) {
		return invalidCursorAfter(cursor)
	}
	return nil
}

func pageMatchedEntities(g *graph.Graph, request Request, cursor cursorState, budget *budget, entities []graph.Entity) (Response, error) {
	order := matchPageOrder(cursor, EntityPageOrderIdentity)
	entities = orderEntities(entities, order)
	results := make([]Result, 0, normalizedLimit(request.Limit))
	state := newMatchPageState(cursor)
	err := budget.measure("filter-project", "", len(entities), func() (int, error) {
		startScanned := budget.scanned
		for _, entity := range entities {
			stop, err := appendPageMatch(&results, entity, false, request, cursor, state, budget)
			if err != nil || stop {
				return budget.scanned - startScanned, err
			}
		}
		return budget.scanned - startScanned, nil
	})
	if err != nil {
		return Response{}, err
	}
	if err := validatePageCursor(cursor, state); err != nil {
		return Response{}, err
	}
	return pageResponseWithOrder(
		g.Version, results, state.hasNext, request, budget, order,
	), nil
}

func newMatchPageState(cursor cursorState) *matchPageState {
	return &matchPageState{pastCursor: cursor.After == ""}
}

func appendPageMatch(results *[]Result, entity graph.Entity, borrowed bool, request Request, cursor cursorState, state *matchPageState, budget *budget) (bool, error) {
	if err := budget.add(1); err != nil {
		return true, err
	}
	budget.scanned++
	if !requestEntityMatches(&request, &entity) {
		return false, nil
	}
	if budget.entityPredicate != nil && !budget.entityPredicate(entity) {
		return false, nil
	}
	if skipCursorEntityID(entity.ID, cursor, state) {
		return false, nil
	}
	if len(*results) >= normalizedLimit(request.Limit) {
		state.hasNext = true
		return true, nil
	}
	if borrowed {
		entity = graph.CopyEntity(entity)
	}
	result := Result{Entity: &entity}
	applyProjection(&result, request.Project)
	*results = append(*results, result)
	return false, nil
}

func skipCursorResult(identity string, cursor cursorState, state *matchPageState) bool {
	if cursor.Legacy && state.legacySkipped < cursor.Offset {
		state.legacySkipped++
		return true
	}
	if !cursor.Legacy && !state.pastCursor {
		if identity == cursor.After {
			state.pastCursor = true
		}
		return true
	}
	return false
}

func skipCursorEntityID(entityID string, cursor cursorState, state *matchPageState) bool {
	if cursor.Legacy && state.legacySkipped < cursor.Offset {
		state.legacySkipped++
		return true
	}
	if !cursor.Legacy && !state.pastCursor {
		if len(cursor.After) == len("entity:")+len(entityID) &&
			cursor.After[:len("entity:")] == "entity:" &&
			cursor.After[len("entity:"):] == entityID {
			state.pastCursor = true
		}
		return true
	}
	return false
}

func validatePageCursor(cursor cursorState, state *matchPageState) error {
	if cursor.Legacy || cursor.After == "" || state.pastCursor {
		return nil
	}
	return invalidCursorAfter(cursor)
}

func pageResponse(version int64, results []Result, hasNext bool, request Request, budget *budget) Response {
	return pageResponseWithOrder(
		version, results, hasNext, request, budget, "",
	)
}

func pageResponseWithOrder(
	version int64,
	results []Result,
	hasNext bool,
	request Request,
	budget *budget,
	order string,
) Response {
	next := ""
	if hasNext && len(results) > 0 {
		next = encodeCursor(cursorState{
			Version: version,
			After:   resultIdentity(results[len(results)-1]),
			Query:   budget.queryHash(request),
			Order:   order,
		})
	}
	budget.returned = len(results)
	budget.truncated = next != ""
	return Response{
		Version:    version,
		Results:    results,
		NextCursor: next,
		Stats:      budget.stats(),
		Profile:    budget.profile(),
	}
}
