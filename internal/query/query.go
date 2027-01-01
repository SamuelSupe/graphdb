package query

import (
	"context"
	"fmt"
	"sort"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"

	"go.opentelemetry.io/otel/attribute"
)

func Execute(g *graph.Graph, request Request) (Response, error) {
	return ExecuteContext(context.Background(), g, request)
}

func ExecuteContext(ctx context.Context, g *graph.Graph, request Request) (Response, error) {
	return ExecuteContextWithOptions(ctx, g, request, ExecuteOptions{})
}

func ValidateRequest(request Request) error {
	_, err := CompileRequest(request)
	return err
}

func ExecuteContextWithOptions(ctx context.Context, g *graph.Graph, request Request, options ExecuteOptions) (Response, error) {
	compiled, err := CompileRequest(request)
	if err != nil {
		return Response{}, err
	}
	if compiled.WrapperOp == "explain" {
		plan := measureQueryPlan(ctx, g, compiled.Normalized, options.PlannerStats, newProfiler(false))
		return Response{Version: g.Version, Results: []Result{}, Plan: &plan}, nil
	}
	request = compiled.Normalized
	profiler := newProfiler(request.Profile)
	plan := measureQueryPlan(ctx, g, request, options.PlannerStats, profiler)
	budget, cancel := newBudget(
		ctx, request, profiler, options.IndexLookup, options.EntityLookup,
		options.PlannerStats,
	)
	budget.authoritativeEntities = options.AuthoritativeEntityLookup
	budget.borrowReadOnlyResults = options.BorrowReadOnlyResults
	budget.entityPredicate = options.EntityPredicate
	defer cancel()
	if err := budget.measure("admission", "", plan.EstimatedCost, func() (int, error) {
		return 0, admitQuery(plan, budget)
	}); err != nil {
		return Response{}, err
	}
	var cursor cursorState
	if err := budget.measure("cursor", "", 0, func() (int, error) {
		var err error
		cursor, err = parseCursor(request.Cursor)
		if err != nil {
			return 0, err
		}
		return 0, validateCursorWithBudget(cursor, request, budget)
	}); err != nil {
		return Response{}, err
	}
	run := func(response Response, err error) (Response, error) {
		return withPlan(response, err, plan, request)
	}
	switch request.Op {
	case "match":
		if budget.borrowReadOnlyResults {
			defer budget.releaseMatchRows()
		}
		return run(executeMatch(g, request, plan, cursor, budget))
	case "pattern":
		return run(executePattern(g, request, plan, cursor, budget))
	case "neighbors_page", "neighbors_count":
		return run(executeDistinctNeighbors(g, request, cursor, budget))
	case "neighbors":
		return run(executeNeighbors(g, request, cursor, budget))
	case "traverse":
		return run(executeTraverse(g, request, cursor, budget))
	case "impact":
		return run(executeImpact(g, request, cursor, budget))
	case "shortest_path":
		return run(executeShortestPath(g, request, cursor, budget))
	default:
		return Response{}, fmt.Errorf("%w: unsupported op %q", ErrInvalid, request.Op)
	}
}

func measureQueryPlan(ctx context.Context, g *graph.Graph, request Request, stats PlannerStats, profiler *profiler) Plan {
	_, span := startQueryOperatorSpan(ctx, "plan", request.Op, 0)
	var plan Plan
	_ = profiler.measure("plan", request.Op, 0, func() (int, error) {
		plan = PlanQueryWithStats(g, request, stats)
		return len(plan.Steps), nil
	})
	if span != nil {
		span.SetAttributes(
			attribute.String("graphdb.query.kind", request.Kind),
			attribute.String("graphdb.query.plan.strategy", plan.Strategy),
			attribute.String("graphdb.query.plan.index", plan.Index),
			attribute.String("graphdb.query.plan.stats_source", plan.StatsSource),
			attribute.Int("graphdb.query.plan.steps", len(plan.Steps)),
			attribute.Int("graphdb.query.plan.estimated_rows", plan.EstimatedRows),
			attribute.Int("graphdb.query.plan.estimated_cost", plan.EstimatedCost),
			attribute.Int("graphdb.query.plan.warnings", len(plan.Warnings)),
		)
	}
	endQueryOperatorSpan(span, nil)
	return plan
}

func targetRequest(request Request) (Request, error) {
	if request.TargetOp == "" {
		return Request{}, fmt.Errorf("%w: %s requires target_op", ErrInvalid, request.Op)
	}
	target := request
	target.Op = request.TargetOp
	target.TargetOp = ""
	return target, nil
}

func withPlan(response Response, err error, plan Plan, request Request) (Response, error) {
	if err != nil {
		return response, err
	}
	if request.Profile {
		response.Plan = &plan
	}
	return response, nil
}

func buildResponse(version int64, results []Result, request Request, cursor cursorState, budget *budget) (Response, error) {
	acc, groups := newQueryAggregators(request)
	for _, result := range results {
		if err := acc.add(result); err != nil {
			return Response{}, err
		}
		if err := groups.add(result); err != nil {
			return Response{}, err
		}
	}
	return buildResponseWithAggregatesAndGroups(version, results, request, cursor, budget, acc.results(), groups.results(request.Having, request.HavingExpr))
}

func buildResponseWithAggregatesAndGroups(version int64, results []Result, request Request, cursor cursorState, budget *budget, aggregates map[string]any, groups []AggregateGroup) (Response, error) {
	page, next, err := paginateWithBudget(version, results, request, cursor, budget)
	if err != nil {
		return Response{}, err
	}
	applyProjectionToResults(page, request.Project)
	return responseFromPage(version, page, next, budget, aggregates, groups), nil
}

func responseFromPage(version int64, page []Result, next string, budget *budget, aggregates map[string]any, groups []AggregateGroup) Response {
	budget.returned = len(page)
	budget.truncated = next != ""
	return Response{
		Version:    version,
		Results:    page,
		NextCursor: next,
		Stats:      budget.stats(),
		Aggregates: aggregates,
		Groups:     groups,
		Profile:    budget.profile(),
	}
}

func applyProjectionToResults(results []Result, fields []string) {
	for i := range results {
		applyProjection(&results[i], fields)
	}
}

func validateDirection(direction string) error {
	switch direction {
	case "", "out", "in", "both":
		return nil
	default:
		return fmt.Errorf("%w: unsupported direction %q", ErrInvalid, direction)
	}
}

const (
	defaultQueryLimit = 100
	maxQueryLimit     = 1000
)

func normalizedLimit(limit int) int {
	limits := ActiveLimits()
	if limit <= 0 {
		return limits.DefaultLimit
	}
	if limit > limits.MaxLimit {
		return limits.MaxLimit
	}
	return limit
}

func relationTypeSet(request Request) map[string]struct{} {
	total := len(request.RelationTypes) + len(request.Path.RelationTypes)
	if request.RelationType != "" {
		total++
	}
	if total == 0 {
		return nil
	}
	out := make(map[string]struct{}, total)
	if request.RelationType != "" {
		out[request.RelationType] = struct{}{}
	}
	for _, value := range request.RelationTypes {
		if value != "" {
			out[value] = struct{}{}
		}
	}
	for _, value := range request.Path.RelationTypes {
		if value != "" {
			out[value] = struct{}{}
		}
	}
	return out
}

func sortResults(results []Result, specs []SortSpec) {
	if len(specs) > 0 && len(results) > 1 {
		for i := range results {
			if results[i].Path != nil && results[i].identity == "" {
				results[i].identity = resultIdentity(results[i])
			}
		}
	}
	sort.SliceStable(results, func(i, j int) bool {
		return compareResults(results[i], results[j], specs) < 0
	})
}
