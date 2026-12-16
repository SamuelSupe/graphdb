package query

import "github.com/SamuelSupe/graphdb/v3/internal/graph"

func (b *budget) allowsEntity(entity graph.Entity) bool {
	return b == nil || b.entityPredicate == nil || b.entityPredicate(entity)
}

func executeMatch(g *graph.Graph, request Request, plan Plan, cursor cursorState, budget *budget) (Response, error) {
	if lazyKindScanAvailable(g, request, plan, budget) {
		if canPageMatchEarly(request) &&
			cursor.Order != "" &&
			cursor.Order != lazyEntityPageOrder(budget) {
			return Response{}, ErrMaterializedFallback
		}
		return executeLazyKindScan(g, request, plan, cursor, budget)
	}
	if materializedKindPageAvailable(g, request, plan) {
		return executeMaterializedKindPage(g, request, plan, cursor, budget)
	}
	if canPageMatchEarly(request) {
		return executeMatchPage(g, request, plan, cursor, budget)
	}
	bounded := canBuildBoundedMatchPage(g.Version, request, cursor)
	if bounded && plan.Strategy == "kind-scan" && !lazyExecution(g, budget) {
		return executeBoundedMatchPageByKindScan(g, request, plan, cursor, budget)
	}
	if bounded && budget.lookup == nil && plan.Strategy == "field-index" {
		return executeBoundedMatchPageByFieldIndex(g, request, plan, cursor, budget)
	}
	if bounded && budget.lookup == nil && plan.Strategy == "field-index-scan" {
		ids, ok, err := measuredCandidateIDs(g, request, plan, budget)
		if err != nil {
			return Response{}, err
		}
		if ok {
			return executeBoundedMatchPageByID(g, request, ids, cursor, budget)
		}
	}
	var entities []graph.Entity
	if err := budget.measure(matchOperatorName(plan), plan.Index, plan.EstimatedCost, func() (int, error) {
		var err error
		keep := 0
		if bounded && len(request.Sort) == 1 && len(request.Aggregate) == 0 && len(request.GroupBy) == 0 {
			keep = boundedMatchPageLimit(request, cursor)
		}
		entities, err = matchCandidatesForPage(g, request, plan, budget, keep)
		return len(entities), err
	}); err != nil {
		return Response{}, err
	}
	if bounded {
		return executeBoundedMatchPage(g, request, entities, cursor, budget)
	}
	results := make([]Result, 0, len(entities))
	if err := budget.measure("filter-project", "", len(entities), func() (int, error) {
		for _, entity := range entities {
			if err := budget.add(1); err != nil {
				return len(results), err
			}
			budget.scanned++
			if !requestEntityMatches(&request, &entity) || !budget.allowsEntity(entity) {
				continue
			}
			result := Result{Entity: &entity}
			results = append(results, result)
		}
		return len(results), nil
	}); err != nil {
		return Response{}, err
	}
	if err := budget.check(); err != nil {
		return Response{}, err
	}
	if err := budget.measure("sort", "", len(results), func() (int, error) {
		if len(request.Sort) == 0 && cursor.Order == EntityPageOrderShard {
			results = orderResults(results, cursor.Order)
		} else {
			sortResults(results, request.Sort)
		}
		return len(results), nil
	}); err != nil {
		return Response{}, err
	}
	return buildResponse(g.Version, results, request, cursor, budget)
}

func canBuildBoundedMatchPage(version int64, request Request, cursor cursorState) bool {
	// Bounded top-K keeping (cursor.Offset + limit + 1) rows is only exact when
	// there is no After cursor or the graph version matches the version that
	// emitted the cursor (immutable snapshot -> zero concurrent shifts).
	hasBoundedCursor := cursor.After == "" ||
		(cursor.Offset > 0 && cursor.Version > 0 && cursor.Version == version)
	return !cursor.Legacy && hasBoundedCursor &&
		(len(request.Sort) > 0 ||
			len(request.Aggregate) > 0 ||
			len(request.GroupBy) > 0)
}

func boundedMatchPageLimit(request Request, cursor cursorState) int {
	required := cursor.Offset + normalizedLimit(request.Limit) + 1
	if required < cursor.Offset || required > costResultLimit(request) {
		return costResultLimit(request)
	}
	return required
}

func executeBoundedMatchPage(g *graph.Graph, request Request, entities []graph.Entity, cursor cursorState, budget *budget) (Response, error) {
	if len(request.Sort) == 0 {
		cursor.Order = matchPageOrder(cursor, EntityPageOrderIdentity)
		entities = orderEntities(entities, cursor.Order)
	}
	acc, groupAcc := newQueryAggregators(request)
	keep := boundedMatchPageLimit(request, cursor)
	var results []Result
	var sorted *boundedEntities
	if len(request.Sort) > 0 {
		sorted = newBoundedSelection(request.Sort, min(keep, len(entities)), entities)
	} else {
		results = make([]Result, 0, boundedInitialCap(keep))
	}
	if err := budget.measure("filter-project", "", len(entities), func() (int, error) {
		for i := range entities {
			entity := &entities[i]
			if err := budget.add(1); err != nil {
				return len(results) + sorted.Len(), err
			}
			budget.scanned++
			if !requestEntityMatches(&request, entity) || !budget.allowsEntity(*entity) {
				continue
			}
			result := Result{Entity: entity}
			if err := acc.add(result); err != nil {
				return len(results) + sorted.Len(), err
			}
			if err := groupAcc.add(result); err != nil {
				return len(results) + sorted.Len(), err
			}
			if sorted != nil {
				sorted.addAt(i)
				continue
			}
			if len(results) < keep {
				results = append(results, result)
			}
		}
		return len(results) + sorted.Len(), nil
	}); err != nil {
		return Response{}, err
	}
	if err := budget.check(); err != nil {
		return Response{}, err
	}
	if sorted != nil {
		slots := sorted.sortedSlots()
		results = make([]Result, len(slots))
		for i, slot := range slots {
			results[i].Entity = &entities[slot.idx]
		}
	}
	page, next, err := paginateWithBudget(g.Version, results, request, cursor, budget)
	if err != nil {
		return Response{}, err
	}
	projectSelectedEntities(page, request.Project, budget.borrowReadOnlyResults)
	return responseFromPage(g.Version, page, next, budget, acc.results(), groupAcc.results(request.Having, request.HavingExpr)), nil
}

func executeBoundedMatchPageByID(g *graph.Graph, request Request, ids []string, cursor cursorState, budget *budget) (Response, error) {
	if len(request.Sort) == 0 {
		cursor.Order = matchPageOrder(cursor, EntityPageOrderIdentity)
		ids = orderEntityIDs(ids, cursor.Order)
	}
	acc, groupAcc := newQueryAggregators(request)
	keep := boundedMatchPageLimit(request, cursor)
	var matched []graph.Entity
	var sorted *boundedEntities
	if len(request.Sort) > 0 {
		sorted = newBoundedEntities(request.Sort, keep)
	} else {
		matched = make([]graph.Entity, 0, boundedInitialCap(keep))
	}
	if err := budget.measure("filter-project", "", len(ids), func() (int, error) {
		for _, id := range ids {
			entity, ok := g.Entities.Get(id)
			if !ok {
				continue
			}
			if err := budget.add(1); err != nil {
				return len(matched) + sorted.Len(), err
			}
			budget.scanned++
			if !requestEntityMatches(&request, &entity) || !budget.allowsEntity(entity) {
				continue
			}
			if err := acc.addEntity(&entity); err != nil {
				return len(matched) + sorted.Len(), err
			}
			if err := groupAcc.addEntity(&entity); err != nil {
				return len(matched) + sorted.Len(), err
			}
			if sorted != nil {
				sorted.Add(&entity)
				continue
			}
			if len(matched) < keep {
				matched = append(matched, entity)
			}
		}
		return len(matched) + sorted.Len(), nil
	}); err != nil {
		return Response{}, err
	}
	if err := budget.check(); err != nil {
		return Response{}, err
	}
	if sorted != nil {
		matched = sorted.Sorted()
	}
	return buildBorrowedEntityResponse(g.Version, matched, request, cursor, budget, acc.results(), groupAcc.results(request.Having, request.HavingExpr))
}

func executeBoundedMatchPageByKindScan(g *graph.Graph, request Request, plan Plan, cursor cursorState, budget *budget) (Response, error) {
	if len(request.Sort) == 0 {
		cursor.Order = matchPageOrder(cursor, EntityPageOrderIdentity)
	}
	shardOrder := len(request.Sort) == 0 && cursor.Order == EntityPageOrderShard
	acc, groupAcc := newQueryAggregators(request)
	keep := boundedMatchPageLimit(request, cursor)
	var matched []graph.Entity
	var sorted *boundedEntities
	var shardIDs *topKHeap[orderedShardItem[struct{}]]
	if len(request.Sort) > 0 {
		sorted = newBoundedEntities(request.Sort, keep)
	} else if shardOrder {
		shardIDs = newBoundedShardItems[struct{}](keep, cursor.Order)
	} else {
		matched = make([]graph.Entity, 0, boundedInitialCap(keep))
	}
	if err := budget.measure("entity-scan", "", plan.EstimatedCost, func() (int, error) {
		candidateCount := 0
		err := budget.measure("filter-project", "", plan.EstimatedCost, func() (int, error) {
			err := g.VisitEntitiesByID(request.Kind, "", func(entity graph.Entity) (bool, error) {
				candidateCount++
				if err := budget.add(1); err != nil {
					return false, err
				}
				budget.scanned++
				if !requestEntityMatches(&request, &entity) || !budget.allowsEntity(entity) {
					return true, nil
				}
				if err := acc.addEntity(&entity); err != nil {
					return false, err
				}
				if err := groupAcc.addEntity(&entity); err != nil {
					return false, err
				}
				if sorted != nil {
					sorted.Add(&entity)
					return true, nil
				}
				if shardIDs != nil {
					shardIDs.Add(makeOrderedShardItem(entity.ID, struct{}{}, cursor.Order))
					return true, nil
				}
				if len(matched) < keep {
					matched = append(matched, entity)
				}
				return true, nil
			})
			return len(matched) + sorted.Len() + shardIDs.Len(), err
		})
		return candidateCount, err
	}); err != nil {
		return Response{}, err
	}
	if err := budget.check(); err != nil {
		return Response{}, err
	}
	if sorted != nil {
		matched = sorted.Sorted()
	} else if shardIDs != nil {
		ordered := shardIDs.Sorted()
		matched = make([]graph.Entity, 0, len(ordered))
		for _, entry := range ordered {
			if entity, ok := g.Entities.Get(entry.id); ok {
				matched = append(matched, entity)
			}
		}
	}
	return buildBorrowedEntityResponse(g.Version, matched, request, cursor, budget, acc.results(), groupAcc.results(request.Having, request.HavingExpr))
}

func executeBoundedMatchPageByFieldIndex(g *graph.Graph, request Request, plan Plan, cursor cursorState, budget *budget) (Response, error) {
	if len(request.Sort) == 0 {
		cursor.Order = matchPageOrder(cursor, EntityPageOrderIdentity)
	}
	shardOrder := len(request.Sort) == 0 && cursor.Order == EntityPageOrderShard
	acc, groupAcc := newQueryAggregators(request)
	keep := boundedMatchPageLimit(request, cursor)
	var matched []graph.Entity
	skipEntityMatch := fieldIndexFullySatisfiesRequest(request, plan)
	if skipEntityMatch && len(request.Sort) == 1 && !request.Sort[0].Desc &&
		len(request.Aggregate) == 0 && len(request.GroupBy) == 0 && len(plan.IndexValues) == 1 {
		if sfKind, sfName := classifySortField(request.Sort[0].Field); sfKind == sortFieldPlain {
			if sortedIDs, ok := g.SortedFieldIndexIDsByStringField(request.Kind, plan.IndexField, plan.IndexValues[0], sfName); ok {
				matched = make([]graph.Entity, 0, boundedInitialCap(keep))
				if err := budget.measure(matchOperatorName(plan), plan.Index, plan.EstimatedCost, func() (int, error) {
					candidateCount := 0
					err := budget.measure("filter-project", "", min(len(sortedIDs), keep), func() (int, error) {
						for _, id := range sortedIDs {
							candidateCount++
							entity, exists := g.Entities.Get(id)
							if !exists {
								continue
							}
							if err := budget.add(1); err != nil {
								return len(matched), err
							}
							budget.scanned++
							if !budget.allowsEntity(entity) {
								continue
							}
							matched = append(matched, entity)
							if len(matched) >= keep {
								break
							}
						}
						return len(matched), nil
					})
					return candidateCount, err
				}); err != nil {
					return Response{}, err
				}
				if err := budget.check(); err != nil {
					return Response{}, err
				}
				return buildBorrowedEntityResponse(g.Version, matched, request, cursor, budget, nil, nil)
			}
		}
	}
	var sorted *boundedEntities
	var shardIDs *topKHeap[orderedShardItem[struct{}]]
	if len(request.Sort) > 0 {
		sorted = newBoundedEntities(request.Sort, keep)
	} else if shardOrder {
		shardIDs = newBoundedShardItems[struct{}](keep, cursor.Order)
	} else {
		matched = make([]graph.Entity, 0, boundedInitialCap(keep))
	}
	useUnordered := (len(request.Sort) > 0 || shardOrder) &&
		len(request.Aggregate) == 0 && len(request.GroupBy) == 0 && len(plan.IndexValues) == 1
	if err := budget.measure(matchOperatorName(plan), plan.Index, plan.EstimatedCost, func() (int, error) {
		candidateCount := 0
		err := budget.measure("filter-project", "", plan.EstimatedRows, func() (int, error) {
			visitID := func(id string) error {
				entity, ok := g.Entities.Get(id)
				if !ok {
					return nil
				}
				if err := budget.add(1); err != nil {
					return err
				}
				budget.scanned++
				if (!skipEntityMatch && !requestEntityMatches(&request, &entity)) || !budget.allowsEntity(entity) {
					return nil
				}
				if err := acc.addEntity(&entity); err != nil {
					return err
				}
				if err := groupAcc.addEntity(&entity); err != nil {
					return err
				}
				if sorted != nil {
					sorted.Add(&entity)
					return nil
				}
				if shardIDs != nil {
					shardIDs.Add(makeOrderedShardItem(entity.ID, struct{}{}, cursor.Order))
					return nil
				}
				if len(matched) < keep {
					matched = append(matched, entity)
				}
				return nil
			}
			var err error
			if useUnordered {
				candidateCount, err = g.VisitFieldIndexIDsUnordered(request.Kind, plan.IndexField, plan.IndexValues, visitID)
			} else {
				candidateCount, err = g.VisitFieldIndexIDs(request.Kind, plan.IndexField, plan.IndexValues, visitID)
			}
			count := len(matched) + sorted.Len() + shardIDs.Len()
			return count, err
		})
		return candidateCount, err
	}); err != nil {
		return Response{}, err
	}
	if err := budget.check(); err != nil {
		return Response{}, err
	}
	if sorted != nil {
		matched = sorted.Sorted()
	} else if shardIDs != nil {
		ordered := shardIDs.Sorted()
		matched = make([]graph.Entity, 0, len(ordered))
		for _, entry := range ordered {
			if entity, ok := g.Entities.Get(entry.id); ok {
				matched = append(matched, entity)
			}
		}
	}
	return buildBorrowedEntityResponse(g.Version, matched, request, cursor, budget, acc.results(), groupAcc.results(request.Having, request.HavingExpr))
}

func fieldIndexFullySatisfiesRequest(request Request, plan Plan) bool {
	if plan.Strategy != "field-index" || request.Kind == "" || plan.IndexField == "" ||
		plan.IndexField == graph.ReservedLabelsField || request.WhereExpr != nil || len(plan.IndexValues) != 1 {
		return false
	}
	if len(request.Where) == 0 && len(request.Filters) == 1 {
		for field, expected := range request.Filters {
			idxField, ok := indexedField(field)
			if !ok || idxField != plan.IndexField || expected == nil {
				return false
			}
			if _, scalarOK := graph.ScalarIndexKey(expected); !scalarOK {
				return false
			}
			return valuesEqual(plan.IndexValues[0], expected)
		}
		return false
	}
	if len(request.Filters) == 0 && len(request.Where) == 1 {
		f := request.Where[0]
		op := f.Op
		if op == "" {
			op = "eq"
		}
		if op != "eq" || f.Value == nil {
			return false
		}
		idxField, ok := indexedField(f.Field)
		if !ok || idxField != plan.IndexField {
			return false
		}
		if _, scalarOK := graph.ScalarIndexKey(f.Value); !scalarOK {
			return false
		}
		return valuesEqual(plan.IndexValues[0], f.Value)
	}
	return false
}

// Detach only the selected rows from the graph or pooled candidate buffer.
// Previous-row metadata may be shared only in immutable HTTP results.
func projectSelectedEntities(page []Result, fields []string, readOnly bool) {
	var previous *graph.Entity
	rows := make([]graph.Entity, len(page))
	for i := range page {
		rows[i] = *page[i].Entity
		page[i].Entity = &rows[i]
		projectResult(&page[i], fields, previous)
		if readOnly {
			previous = page[i].Entity
		}
	}
}

func buildBorrowedEntityResponse(version int64, entities []graph.Entity, request Request, cursor cursorState, budget *budget, aggregates map[string]any, groups []AggregateGroup) (Response, error) {
	results := make([]Result, len(entities))
	for i := range entities {
		results[i] = Result{Entity: &entities[i]}
	}
	page, next, err := paginateWithBudget(version, results, request, cursor, budget)
	if err != nil {
		return Response{}, err
	}
	if budget != nil && budget.borrowReadOnlyResults {
		if len(request.Project) != 0 {
			projectSelectedEntities(page, request.Project, true)
		}
		return responseFromPage(version, page, next, budget, aggregates, groups), nil
	}
	projectSelectedEntities(page, request.Project, false)
	for i := range page {
		entity := page[i].Entity
		*entity = graph.CopyEntity(*entity)
		// Scalars are immutable. Rebind containers to avoid exposing borrowed maps
		// and slices through the projected values.
		for field, value := range page[i].Fields {
			switch value.(type) {
			case nil, bool, string, int, int64, float64:
				continue
			}
			page[i].Fields[field] = entityValue(entity, field)
		}
	}
	return responseFromPage(version, page, next, budget, aggregates, groups), nil
}

func matchOperatorName(plan Plan) string {
	switch plan.Strategy {
	case "entity-id":
		return "id-lookup"
	case "field-index":
		return "index-seek"
	case "field-index-scan":
		return "index-scan"
	default:
		return "entity-scan"
	}
}

func matchCandidatesForPlan(g *graph.Graph, request Request, plan Plan, budget *budget) ([]graph.Entity, error) {
	return matchCandidatesForPage(g, request, plan, budget, 0)
}

func matchCandidatesForPage(g *graph.Graph, request Request, plan Plan, budget *budget, keep int) ([]graph.Entity, error) {
	switch plan.Strategy {
	case "entity-id":
		if len(plan.IndexValues) != 1 {
			return nil, nil
		}
		id, ok := plan.IndexValues[0].(string)
		if !ok {
			return nil, nil
		}
		entity, ok, err := materializeEntity(g, id, request, budget)
		if err != nil {
			return nil, err
		}
		if !ok {
			if lazyExecution(g, budget) && !budget.authoritativeEntities {
				return nil, ErrMaterializedFallback
			}
			return nil, nil
		}
		return []graph.Entity{entity}, nil
	case "field-index":
		if budget.lookup != nil {
			match := budget.lookup.MatchFieldIndex
			if reader, ok := budget.lookup.(ReadOnlyFieldIndexLookup); ok && lazyExecution(g, budget) && budget.readOnlyMatchReader(request) != nil {
				match = reader.BorrowFieldIndex
			}
			ids, ok, err := match(budget.ctx, request.Kind, plan.IndexField, plan.IndexValues)
			if err != nil {
				return nil, err
			}
			if ok {
				if keep > 0 && lazyExecution(g, budget) {
					return budget.materializeOrderedMatch(g, request, plan, ids, keep)
				}
				return materializeEntities(g, ids, request, budget)
			}
			if lazyExecution(g, budget) {
				return nil, ErrIndexUnavailable
			}
		}
		return g.MatchFieldIndex(request.Kind, plan.IndexField, plan.IndexValues), nil
	case "field-index-scan":
		if budget.lookup != nil {
			if scanner, ok := budget.lookup.(FieldIndexScanLookup); ok {
				ids, ok, err := scanFieldIndexIDs(budget.ctx, scanner, request.Kind, plan.IndexField, requestIndexFilters(request))
				if err != nil {
					return nil, err
				}
				if ok {
					return materializeEntities(g, ids, request, budget)
				}
			}
			if lazyExecution(g, budget) {
				return nil, ErrIndexUnavailable
			}
		}
		ids, err := scanRuntimeFieldIndexIDs(
			budget,
			g,
			request.Kind,
			plan.IndexField,
			requestIndexFilters(request),
		)
		if err != nil {
			return nil, err
		}
		return materializeEntities(g, ids, request, budget)
	default:
		if lazyExecution(g, budget) {
			return nil, ErrIndexUnavailable
		}
		return g.MatchEntities(request.Kind, nil), nil
	}
}
