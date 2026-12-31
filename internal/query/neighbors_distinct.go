package query

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

// These operations page distinct, existing targets rather than raw edges.
// They use the snapshot selected by the ordinary query handler. Success always
// carries an exact count; budget/index failures return errors, never partial data.
func distinctNeighborParents(request Request) ([]string, error) {
	invalid := func(reason string) ([]string, error) { return nil, fmt.Errorf("%w: %s", ErrInvalid, reason) }
	if (request.Direction != "out" && request.Direction != "in" && request.Direction != "both") ||
		request.DirectionStrategy != "" || request.TargetID != "" || request.Depth != 0 ||
		len(request.Sort) != 0 || len(request.Aggregate) != 0 || len(request.GroupBy) != 0 || len(request.Having) != 0 || request.HavingExpr != nil ||
		len(request.Path.Steps) != 0 || len(request.Path.NodeKinds) != 0 || request.Path.EndKind != "" || len(request.Path.EndWhere) != 0 || request.Path.EndWhereExpr != nil || len(request.Path.RelationTypes) != 0 || request.Path.MaxPaths != 0 {
		return invalid("distinct neighbor queries require direction out|in|both and fixed ID order; unsupported query controls")
	}
	limits := ActiveLimits()
	if request.Op == "neighbors_page" {
		if request.ID == "" || strings.TrimSpace(request.ID) != request.ID {
			return invalid("neighbors_page requires one canonical id")
		}
		if request.Cursor != "" {
			offset, err := strconv.Atoi(request.Cursor)
			if err != nil || offset < 0 || offset > limits.MaxDistinctNeighborOffset {
				return invalid(fmt.Sprintf("neighbors_page cursor must be a nonnegative offset up to %d", limits.MaxDistinctNeighborOffset))
			}
		}
		return []string{request.ID}, nil
	}
	if request.ID != "" || request.Cursor != "" || request.Limit != 0 || len(request.Project) != 0 || len(request.Where) != 1 || request.Where[0].Field != "id" || request.Where[0].Op != "in" {
		return invalid("neighbors_count requires where: id in [parent IDs], without pagination")
	}
	values := anySlice(request.Where[0].Value)
	if len(values) < 1 || len(values) > limits.MaxDistinctNeighborParents {
		return invalid(fmt.Sprintf("neighbors_count requires 1 to %d parent IDs", limits.MaxDistinctNeighborParents))
	}
	ids := make([]string, 0, len(values))
	seen := map[string]bool{}
	for _, value := range values {
		id, ok := value.(string)
		if !ok || id == "" || strings.TrimSpace(id) != id {
			return invalid("parent IDs must be nonempty canonical strings")
		}
		if !seen[id] {
			ids = append(ids, id)
			seen[id] = true
		}
	}
	return ids, nil
}

func executeDistinctNeighbors(g *graph.Graph, request Request, cursor cursorState, budget *budget) (Response, error) {
	parents, err := distinctNeighborParents(request)
	if err != nil {
		return Response{}, err
	}
	parentEntities, err := distinctNeighborEntities(g, parents, []string{"id"}, true, budget)
	if err != nil {
		return Response{}, err
	}
	byParent := make(map[string]map[string]struct{}, len(parents))
	allTargets := map[string]struct{}{}
	err = budget.measure("distinct-neighbor-targets", "outgoing existing targets", len(parents), func() (int, error) {
		for _, parent := range parents {
			if _, exists := parentEntities[parent]; !exists {
				continue
			}
			targets := map[string]struct{}{}
			byParent[parent] = targets
			err := visitDistinctNeighborEdges(g, parent, request, budget, func(edge graph.Edge, neighborID string) error {
				if neighborID == "" || !requestEdgeMatches(request, edge) {
					return nil
				}
				targets[neighborID] = struct{}{}
				allTargets[neighborID] = struct{}{}
				return nil
			})
			if err != nil {
				return 0, err
			}
		}
		return len(allTargets), nil
	})
	if err != nil {
		return Response{}, err
	}
	ids := make([]string, 0, len(allTargets))
	for id := range allTargets {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	needEntityFilter := distinctTargetFilterNeeded(request)
	existenceFields := []string{"id"}
	existenceOnly := true
	if needEntityFilter {
		existenceFields = nil
		existenceOnly = false
	}
	existing := make(map[string]struct{}, len(ids))
	err = budget.measure("distinct-neighbor-existence", "batched target identities", len(ids), func() (int, error) {
		for start := 0; start < len(ids); start += 256 {
			end := min(start+256, len(ids))
			entities, err := distinctNeighborEntities(g, ids[start:end], existenceFields, existenceOnly, budget)
			if err != nil {
				return 0, err
			}
			for id, entity := range entities {
				if needEntityFilter && !distinctTargetMatches(request, &entity) {
					continue
				}
				existing[id] = struct{}{}
			}
		}
		return len(existing), nil
	})
	if err != nil {
		return Response{}, err
	}
	response := Response{Version: g.Version, Results: []Result{}, Aggregates: map[string]any{"neighbors_contract": 1, "complete": true}}
	if request.Op == "neighbors_count" {
		response.Groups = make([]AggregateGroup, 0, len(parents))
		for _, parent := range parents {
			count := 0
			for target := range byParent[parent] {
				if _, ok := existing[target]; ok {
					count++
				}
			}
			response.Groups = append(response.Groups, AggregateGroup{Key: map[string]any{"id": parent}, Aggregates: map[string]any{"count": count}})
		}
		budget.returned = len(response.Groups)
	} else {
		_, parentExists := parentEntities[parents[0]]
		response.Aggregates["parent_exists"] = parentExists
		valid := ids[:0]
		for _, id := range ids {
			if _, ok := existing[id]; ok {
				valid = append(valid, id)
			}
		}
		response.Aggregates["total_count"] = len(valid)
		start := min(cursor.Offset, len(valid))
		end := min(start+normalizedLimit(request.Limit), len(valid))
		if end < len(valid) {
			response.NextCursor = strconv.Itoa(end)
		}
		err = budget.measure("distinct-neighbor-page", "page entity projection", end-start, func() (int, error) {
			entities, err := distinctNeighborEntities(g, valid[start:end], materializeFields(request), false, budget)
			if err != nil {
				return 0, err
			}
			for _, id := range valid[start:end] {
				entity, ok := entities[id]
				if !ok {
					return 0, ErrIndexUnavailable
				}
				if len(entity.Identity) == 0 {
					entity.Identity = nil
				}
				response.Results = append(response.Results, Result{Entity: &entity})
			}
			applyProjectionToResults(response.Results, request.Project)
			return len(response.Results), nil
		})
		if err != nil {
			return Response{}, err
		}
		budget.returned = len(response.Results)
	}
	if err := budget.check(); err != nil {
		return Response{}, err
	}
	// A complete page with a continuation is not an incomplete/truncated query.
	response.Stats = budget.stats()
	response.Profile = budget.profile()
	return response, nil
}

func distinctNeighborEntities(g *graph.Graph, ids, fields []string, existenceOnly bool, budget *budget) (map[string]graph.Entity, error) {
	if err := budget.add(len(ids)); err != nil {
		return nil, err
	}
	budget.visited += len(ids)
	if budget.entityPredicate != nil {
		// Visibility may depend on fields outside the requested projection.
		fields = nil
	}
	if lazyExecution(g, budget) {
		if batch, ok := budget.entities.(EntityExistingBatchLookup); ok {
			entities, available, err := batch.GetExistingEntities(budget.ctx, ids, fields)
			if err != nil {
				return nil, err
			}
			if !available {
				return nil, ErrIndexUnavailable
			}
			return visibleDistinctEntities(entities, budget), nil
		}
		if batch, ok := budget.entities.(EntityBatchLookup); ok {
			entities, available, err := batch.GetEntities(budget.ctx, ids, fields)
			if err != nil {
				return nil, err
			}
			if !available {
				return nil, ErrIndexUnavailable
			}
			return visibleDistinctEntities(entities, budget), nil
		}
		if !budget.authoritativeEntities {
			return nil, ErrIndexUnavailable
		}
	}
	result := make(map[string]graph.Entity, len(ids))
	for _, id := range ids {
		if err := budget.check(); err != nil {
			return nil, err
		}
		if entity, ok := g.Entities.Get(id); ok {
			if existenceOnly && len(fields) == 1 && fields[0] == "id" {
				result[id] = graph.Entity{ID: entity.ID, Kind: entity.Kind}
			} else {
				entity, _ = g.GetEntity(id)
				result[id] = entity
			}
		} else if budget.entities != nil {
			entity, found, err := budget.entities.GetEntity(budget.ctx, id, fields)
			if err != nil {
				return nil, err
			}
			if found {
				result[id] = entity
			}
		}
	}
	return visibleDistinctEntities(result, budget), nil
}

func visibleDistinctEntities(entities map[string]graph.Entity, budget *budget) map[string]graph.Entity {
	if budget.entityPredicate == nil {
		return entities
	}
	visible := make(map[string]graph.Entity, len(entities))
	for id, entity := range entities {
		if budget.allowsEntity(entity) {
			visible[id] = entity
		}
	}
	return visible
}

func distinctTargetFilterNeeded(request Request) bool {
	if request.Kind != "" || len(request.Filters) > 0 || request.WhereExpr != nil {
		return true
	}
	return request.Op == "neighbors_page" && len(request.Where) > 0
}

func distinctTargetMatches(request Request, entity *graph.Entity) bool {
	if request.Kind != "" && entity.Kind != request.Kind {
		return false
	}
	if request.Op == "neighbors_page" && !entityMatches(entity, request.Where) {
		return false
	}
	for field, expected := range request.Filters {
		actual, exists := entityFilterValue(entity, field)
		if !exists || !valuesEqual(actual, expected) {
			return false
		}
	}
	return entityExprMatches(entity, request.WhereExpr)
}

func visitDistinctNeighborEdges(g *graph.Graph, parent string, request Request, budget *budget, visit func(graph.Edge, string) error) error {
	allowed := relationTypeSet(request)
	visitOut := func() error {
		consume := func(edge graph.Edge) (bool, error) {
			if err := budget.add(1); err != nil {
				return false, err
			}
			budget.scanned++
			if edge.From != parent {
				return true, nil
			}
			if len(allowed) > 0 {
				if _, ok := allowed[edge.Type]; !ok {
					return true, nil
				}
			}
			return true, visit(edge, edge.To)
		}
		if visitor, ok := budget.lookup.(OutEdgeVisitLookup); ok {
			available, err := visitor.VisitOutEdges(budget.ctx, parent, allowed, "", consume)
			if err != nil {
				return err
			}
			if available {
				return nil
			}
			if lazyExecution(g, budget) {
				return ErrIndexUnavailable
			}
		}
		if budget.lookup != nil {
			edges, available, err := budget.lookup.OutEdges(budget.ctx, parent, allowed)
			if err != nil {
				return err
			}
			if available {
				for _, edge := range edges {
					if _, err := consume(edge); err != nil {
						return err
					}
				}
				return nil
			}
			if lazyExecution(g, budget) {
				return ErrIndexUnavailable
			}
		}
		if lazyExecution(g, budget) {
			return ErrIndexUnavailable
		}
		return g.VisitOutEdges(parent, consume)
	}
	visitIn := func() error {
		consume := func(edge graph.Edge) (bool, error) {
			if err := budget.add(1); err != nil {
				return false, err
			}
			budget.scanned++
			if edge.To != parent {
				return true, nil
			}
			if len(allowed) > 0 {
				if _, ok := allowed[edge.Type]; !ok {
					return true, nil
				}
			}
			return true, visit(edge, edge.From)
		}
		if visitor, ok := budget.lookup.(InEdgeVisitLookup); ok {
			available, err := visitor.VisitInEdges(budget.ctx, parent, allowed, "", consume)
			if err != nil {
				return err
			}
			if available {
				return nil
			}
			if lazyExecution(g, budget) {
				return ErrIndexUnavailable
			}
		}
		if reverse, ok := budget.lookup.(ReverseIndexLookup); ok {
			edges, available, err := reverse.InEdges(budget.ctx, parent, allowed)
			if err != nil {
				return err
			}
			if available {
				for _, edge := range edges {
					if _, err := consume(edge); err != nil {
						return err
					}
				}
				return nil
			}
			if lazyExecution(g, budget) {
				return ErrIndexUnavailable
			}
		}
		if lazyExecution(g, budget) {
			return ErrIndexUnavailable
		}
		return g.VisitInEdges(parent, consume)
	}
	switch request.Direction {
	case "in":
		return visitIn()
	case "both":
		if err := visitOut(); err != nil {
			return err
		}
		return visitIn()
	default:
		return visitOut()
	}
}
