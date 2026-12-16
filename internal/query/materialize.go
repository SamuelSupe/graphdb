package query

import (
	"sort"
	"sync"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

// Indexed matches can sort thousands of candidates to return a short
// page. Keep only reusable header space, never references into another
// request's pages. Oversized batches are left to the garbage collector.
type matchCandidateBuffer struct{ rows []graph.Entity }

var matchCandidateBuffers sync.Pool

func (b *budget) allocateMatchRows(n int) []graph.Entity {
	if n > 2048 || b.matchRows != nil {
		return make([]graph.Entity, n)
	}
	buf, _ := matchCandidateBuffers.Get().(*matchCandidateBuffer)
	if buf == nil {
		buf = &matchCandidateBuffer{}
	}
	if cap(buf.rows) < n {
		buf.rows = make([]graph.Entity, n)
	}
	buf.rows = buf.rows[:n]
	b.matchRows = buf
	return buf.rows
}

func (b *budget) releaseMatchRows() {
	if buf := b.matchRows; buf != nil {
		clear(buf.rows)
		b.matchRows = nil
		matchCandidateBuffers.Put(buf)
	}
}

func materializeEntity(g *graph.Graph, id string, request Request, budget *budget) (graph.Entity, bool, error) {
	if entity, ok := g.GetEntity(id); ok {
		return entity, true, nil
	}
	if budget == nil || budget.entities == nil {
		return graph.Entity{}, false, nil
	}
	return budget.entities.GetEntity(budget.ctx, id, materializeFieldsForBudget(request, budget))
}

func (b *budget) readOnlyMatchReader(request Request) ReadOnlyEntityBatchLookup {
	if !b.borrowReadOnlyResults || request.Op != "match" || b.entityPredicate != nil {
		return nil
	}
	reader, _ := b.entities.(interface {
		EntityBatchLookup
		ReadOnlyEntityBatchLookup
	})
	return reader
}

func materializeEntities(g *graph.Graph, ids []string, request Request, budget *budget) ([]graph.Entity, error) {
	if budget != nil {
		if err := budget.checkAdditionalCost(len(ids)); err != nil {
			return nil, err
		}
	}
	if lazyExecution(g, budget) {
		if batch, ok := budget.entities.(EntityBatchLookup); ok {
			// A sorted match can materialize thousands of candidates for a
			// small page. Delay copies and projection until selection is done.
			if reader := budget.readOnlyMatchReader(request); reader != nil {
				rows := budget.allocateMatchRows(len(ids))
				found, err := reader.BorrowEntities(budget.ctx, ids, rows)
				if err != nil {
					return nil, err
				}
				if !found {
					return nil, ErrIndexUnavailable
				}
				return rows, nil
			}
			entities, ok, err := batch.GetEntities(budget.ctx, ids, materializeFieldsForBudget(request, budget))
			if err != nil {
				return nil, err
			}
			if ok {
				out := make([]graph.Entity, 0, len(ids))
				for _, id := range ids {
					if entity, ok := entities[id]; ok {
						out = append(out, entity)
					}
				}
				return out, nil
			}
			return nil, ErrIndexUnavailable
		}
	}
	entities := make([]graph.Entity, 0, len(ids))
	for _, id := range ids {
		if budget != nil {
			if err := budget.check(); err != nil {
				return nil, err
			}
		}
		entity, ok, err := materializeEntity(g, id, request, budget)
		if err != nil {
			return nil, err
		}
		if ok {
			entities = append(entities, entity)
		} else if lazyExecution(g, budget) && !budget.authoritativeEntities {
			return nil, ErrIndexUnavailable
		}
	}
	return entities, nil
}

func lazyExecution(g *graph.Graph, budget *budget) bool {
	if g == nil || g.Entities.Len() != 0 || budget == nil || budget.entities == nil {
		return false
	}
	// A matching empty catalog can accompany a fully materialized empty graph.
	// Missing statistics (or evidence of indexed data) must not silently turn
	// an external lookup into an empty result.
	if budget.entityPredicate != nil || budget.authoritativeEntities || budget.planner.Version <= 0 || budget.planner.Version != g.Version || len(budget.planner.EntityPages) > 0 {
		return true
	}
	for _, index := range budget.planner.Indexes {
		if index.EntryCount > 0 {
			return true
		}
	}
	for _, shards := range [][]PlannerEdgeStat{budget.planner.EdgeShards, budget.planner.ReverseEdgeShards} {
		for _, shard := range shards {
			if shard.EdgeCount > 0 {
				return true
			}
		}
	}
	return false
}

func materializeFieldsForBudget(request Request, budget *budget) []string {
	if budget != nil && budget.entityPredicate != nil {
		// An entity predicate may inspect arbitrary fields (e.g., RBAC/ABAC
		// labels, owner, or tags) not listed in request.Project. Disable
		// projection pushdown so visibility checks cannot be bypassed.
		return nil
	}
	if budget != nil {
		if budget.materializeReady {
			return budget.materializeFields
		}
		budget.materializeFields = materializeFields(request)
		budget.materializeReady = true
		return budget.materializeFields
	}
	return materializeFields(request)
}

func materializeFields(request Request) []string {
	if pathResultQuery(request) {
		return nil
	}
	if len(request.Project) == 0 {
		return nil
	}
	seen := map[string]struct{}{}
	for _, field := range request.Project {
		addMaterializeField(seen, field)
	}
	for _, filter := range requestFilters(request) {
		addMaterializeField(seen, filter.Field)
	}
	addFilterExprFields(seen, request.WhereExpr)
	for _, filter := range request.Path.EndWhere {
		addMaterializeField(seen, filter.Field)
	}
	addFilterExprFields(seen, request.Path.EndWhereExpr)
	for _, step := range request.Path.Steps {
		for _, filter := range step.Where {
			addMaterializeField(seen, filter.Field)
		}
		addFilterExprFields(seen, step.WhereExpr)
	}
	for _, sortSpec := range request.Sort {
		addMaterializeField(seen, sortSpec.Field)
	}
	for _, aggregation := range request.Aggregate {
		if aggregation.Field != "" {
			addMaterializeField(seen, aggregation.Field)
		}
	}
	for _, field := range request.GroupBy {
		addMaterializeField(seen, field)
	}
	for _, filter := range request.Having {
		addMaterializeField(seen, filter.Field)
	}
	addFilterExprFields(seen, request.HavingExpr)
	fields := make([]string, 0, len(seen))
	for field := range seen {
		if field != "" {
			fields = append(fields, field)
		}
	}
	sort.Strings(fields)
	return fields
}

func addFilterExprFields(seen map[string]struct{}, expr *FilterExpr) {
	if expr == nil {
		return
	}
	if expr.Field != "" {
		addMaterializeField(seen, expr.Field)
	}
	for i := range expr.Children {
		addFilterExprFields(seen, &expr.Children[i])
	}
}

func addMaterializeField(seen map[string]struct{}, field string) {
	if field == "labels" {
		seen[graph.ReservedLabelsField] = struct{}{}
		seen["labels"] = struct{}{}
		return
	}
	seen[field] = struct{}{}
}

func pathResultQuery(request Request) bool {
	switch request.Op {
	case "pattern", "traverse", "impact", "shortest_path":
		return true
	default:
		return false
	}
}
