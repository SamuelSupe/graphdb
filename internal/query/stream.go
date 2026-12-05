package query

import (
	"context"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

type StreamMeta struct {
	Version    int64            `json:"version,omitempty"`
	NextCursor string           `json:"next_cursor,omitempty"`
	Stats      *Stats           `json:"stats,omitempty"`
	Aggregates map[string]any   `json:"aggregates,omitempty"`
	Groups     []AggregateGroup `json:"groups,omitempty"`
	Plan       *Plan            `json:"plan,omitempty"`
	Profile    []OperatorStat   `json:"profile,omitempty"`
	Stream     bool             `json:"stream,omitempty"`
	Done       bool             `json:"done,omitempty"`
}

// StreamMeta keeps pagination and aggregation metadata available at stream completion.
func (r *Response) StreamMeta(done bool) StreamMeta {
	meta := StreamMeta{
		Version: r.Version, NextCursor: r.NextCursor, Stats: &r.Stats,
		Aggregates: r.Aggregates, Groups: r.Groups, Profile: r.Profile, Done: done,
	}
	if !done {
		meta.Plan = r.Plan
	}
	return meta
}

func StreamContextWithOptions(ctx context.Context, g *graph.Graph, request Request, options ExecuteOptions, emit func(any) error) (bool, error) {
	if !canStreamLazyMatch(g, request, options) {
		return false, nil
	}
	compiled, err := CompileRequest(request)
	if err != nil {
		return true, err
	}
	request = compiled.Normalized
	profiler := newProfiler(request.Profile)
	plan := measureQueryPlan(ctx, g, request, options.PlannerStats, profiler)
	budget, cancel := newBudget(
		ctx, request, profiler, options.IndexLookup, options.EntityLookup,
		options.PlannerStats,
	)
	budget.authoritativeEntities = options.AuthoritativeEntityLookup
	budget.entityPredicate = options.EntityPredicate
	defer cancel()
	if err := budget.measure("admission", "", plan.EstimatedCost, func() (int, error) {
		return 0, admitQuery(plan, budget)
	}); err != nil {
		return true, err
	}
	var cursor cursorState
	if err := budget.measure("cursor", "", 0, func() (int, error) {
		var parseErr error
		cursor, parseErr = parseCursor(request.Cursor)
		if parseErr != nil {
			return 0, parseErr
		}
		return 0, validateCursor(cursor, g.Version, request)
	}); err != nil {
		return true, err
	}
	response, err := executeStreamLazyPage(g, request, plan, cursor, budget)
	if err != nil {
		return true, err
	}
	if err := emit(StreamMeta{Version: g.Version, Plan: streamPlan(plan, request), Stream: true}); err != nil {
		return true, err
	}
	for _, result := range response.Results {
		if err := emit(result); err != nil {
			return true, err
		}
	}
	stats := budget.stats()
	return true, emit(StreamMeta{
		Version:    g.Version,
		NextCursor: response.NextCursor,
		Stats:      &stats,
		Profile:    budget.profile(),
		Done:       true,
	})
}

func executeStreamLazyPage(g *graph.Graph, request Request, plan Plan, cursor cursorState, budget *budget) (Response, error) {
	if page, paged, err := executeFieldIndexPage(g, request, plan, cursor, budget); paged || err != nil {
		return page, err
	}
	var ids []string
	var ok bool
	var err error
	if err := budget.measure(matchOperatorName(plan), plan.Index, plan.EstimatedCost, func() (int, error) {
		ids, ok, err = candidateIDsForPlan(request, plan, budget)
		return len(ids), err
	}); err != nil {
		return Response{}, err
	}
	if ok {
		return pageMatchedIDs(g, request, cursor, budget, ids)
	}
	if lazyKindScanAvailable(g, request, plan, budget) {
		if cursor.Order != "" && cursor.Order != lazyEntityPageOrder(budget) {
			return Response{}, ErrMaterializedFallback
		}
		return executeLazyKindPage(g, request, plan, cursor, budget)
	}
	return Response{}, ErrIndexUnavailable
}

func canStreamLazyMatch(g *graph.Graph, request Request, options ExecuteOptions) bool {
	if request.Op == "explain" {
		return false
	}
	if g != nil && g.Entities.Len() > 0 {
		return false
	}
	target := lazyTarget(request)
	return target.Op == "match" &&
		len(target.Sort) == 0 &&
		len(target.Aggregate) == 0 &&
		len(target.GroupBy) == 0 &&
		options.IndexLookup != nil &&
		options.EntityLookup != nil &&
		SupportsLazyRead(request, options.PlannerStats)
}

func candidateIDsForPlan(request Request, plan Plan, budget *budget) ([]string, bool, error) {
	switch plan.Strategy {
	case "entity-id":
		if len(plan.IndexValues) != 1 {
			return nil, true, nil
		}
		id, ok := plan.IndexValues[0].(string)
		if !ok {
			return nil, true, nil
		}
		return []string{id}, true, nil
	case "field-index":
		if budget.lookup == nil {
			return nil, false, nil
		}
		return budget.lookup.MatchFieldIndex(budget.ctx, request.Kind, plan.IndexField, plan.IndexValues)
	case "field-index-scan":
		if scanner, ok := budget.lookup.(FieldIndexScanLookup); ok {
			return scanFieldIndexIDs(budget.ctx, scanner, request.Kind, plan.IndexField, requestIndexFilters(request))
		}
		return nil, false, nil
	default:
		return nil, false, nil
	}
}

func streamPlan(plan Plan, request Request) *Plan {
	if request.Profile {
		return &plan
	}
	return nil
}
