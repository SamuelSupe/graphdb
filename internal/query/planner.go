package query

import (
	"fmt"
	"math"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func PlanQuery(g *graph.Graph, request Request) Plan {
	return PlanQueryWithStats(g, request, PlannerStats{})
}

func PlanQueryWithStats(g *graph.Graph, request Request, stats PlannerStats) Plan {
	request = normalizeCompiledRequest(request)
	plan := Plan{Op: request.Op, Strategy: "scan"}
	if stats.Version != 0 && stats.Version != g.Version {
		plan.Warnings = append(plan.Warnings, "index catalog version does not match snapshot")
	}
	switch request.Op {
	case "match":
		planMatch(&plan, g, request, stats)
	case "pattern":
		planPattern(&plan, g, request, stats)
	case "neighbors_page", "neighbors_count":
		plan.Strategy = "distinct-adjacency"
		plan.Index = "edge_adjacency+entity_id"
		parents, _ := distinctNeighborParents(request)
		for _, parent := range parents {
			part := request
			part.ID = parent
			plan.EstimatedRows += estimateFanout(g, part, stats)
		}
		plan.EstimatedCost = len(parents) + 2*plan.EstimatedRows
		plan.Steps = append(plan.Steps, PlanStep{Name: "distinct-neighbor-targets", Detail: "existing targets; exact count before offset", Cost: plan.EstimatedCost})
	case "neighbors":
		plan.Strategy = "adjacency"
		plan.Index = "edge_adjacency"
		plan.Steps = append(plan.Steps, PlanStep{Name: "load-start", Detail: request.ID, Cost: 1})
		cost := estimateFanout(g, request, stats)
		if (request.Direction == "out" || request.Direction == "in" ||
			request.Direction == "both" || request.Direction == "") &&
			request.DirectionStrategy != "impact" &&
			canPageNeighborsEarly(request) {
			cost = min(cost, normalizedLimit(request.Limit)+1)
		}
		plan.Steps = append(plan.Steps, PlanStep{Name: "expand-neighbors", Detail: directionDetail(request), Cost: cost})
		plan.EstimatedRows = cost
		plan.EstimatedCost = addIntClamped(cost, 1)
	case "traverse", "shortest_path":
		plan.Strategy = "bounded-bfs"
		plan.Index = "edge_adjacency"
		cost := estimateTraversalCost(g, request, stats)
		plan.Steps = append(plan.Steps, PlanStep{Name: "bounded-expand", Detail: fmt.Sprintf("depth=%d", normalizedDepth(request.Depth)), Cost: cost})
		plan.EstimatedRows = cost
		plan.EstimatedCost = cost
	case "impact":
		plan.Strategy = "impact-bfs"
		plan.Index = "edge_adjacency+relation_semantics"
		cost := estimateTraversalCost(g, request, stats)
		plan.Steps = append(plan.Steps, PlanStep{Name: "impact-expand", Detail: "uses relation impact_direction", Cost: cost})
		plan.EstimatedRows = cost
		plan.EstimatedCost = cost
	default:
		plan.Warnings = append(plan.Warnings, "unsupported op")
	}
	if len(request.Sort) > 0 {
		cost := max(plan.EstimatedRows, 1)
		if ActiveLimits().SortCostModel == "nlogn" && cost > 1 {
			cost = mulIntClamped(cost, int(math.Ceil(math.Log2(float64(cost)))))
		}
		plan.Steps = append(plan.Steps, PlanStep{Name: "sort", Cost: cost})
		plan.EstimatedCost = addIntClamped(plan.EstimatedCost, cost)
	}
	if len(request.Aggregate) > 0 {
		cost := max(plan.EstimatedRows, 1)
		plan.Steps = append(plan.Steps, PlanStep{Name: "aggregate", Cost: cost})
		plan.EstimatedCost = addIntClamped(plan.EstimatedCost, cost)
	}
	if request.CostLimit > 0 && plan.EstimatedCost > request.CostLimit {
		plan.Warnings = append(plan.Warnings, "estimated cost exceeds cost_limit")
	}
	return plan
}

func planPattern(plan *Plan, g *graph.Graph, request Request, stats PlannerStats) {
	planMatch(plan, g, request, stats)
	if plan.EstimatedRows == 0 && (g.Version == 0 || g.Entities.Len() > 0 || g.HasKindIndex() || stats.Version == g.Version || plan.Strategy == "field-index" || plan.Strategy == "field-index-scan") {
		plan.Steps = append(plan.Steps, PlanStep{Name: "bounded-pattern-expand", Detail: fmt.Sprintf("steps=%d", len(request.Path.Steps)), Cost: 0})
		return
	}
	startRows := max(plan.EstimatedRows, 1)
	edges := estimateEdgeShardTotal(stats, relationTypeSet(request))
	entities := 0
	for _, page := range stats.EntityPages {
		entities += max(page.EntityCount, 0)
	}
	if edges == 0 {
		edges = g.Edges.Len()
	}
	if entities == 0 {
		entities = g.Entities.Len()
	}
	fanout := 1
	if entities > 0 && edges > entities {
		fanout = (edges + entities - 1) / entities
	}
	paths := startRows
	maxEstimatedPaths := max(ActiveLimits().MaxCostLimit+1, request.CostLimit+1)
	for range request.Path.Steps {
		if paths > maxEstimatedPaths/fanout {
			paths = maxEstimatedPaths
			break
		}
		paths *= fanout
	}
	plan.Steps = append(plan.Steps, PlanStep{Name: "bounded-pattern-expand", Detail: fmt.Sprintf("steps=%d", len(request.Path.Steps)), Cost: paths})
	plan.EstimatedRows = paths
	plan.EstimatedCost = addIntClamped(plan.EstimatedCost, paths)
}

func addIntClamped(a, b int) int {
	if a < 0 {
		a = 0
	}
	if b <= 0 {
		return a
	}
	if a > math.MaxInt-b {
		return math.MaxInt
	}
	return a + b
}

func mulIntClamped(a, b int) int {
	if a <= 0 || b <= 0 {
		return 0
	}
	if a > math.MaxInt/b {
		return math.MaxInt
	}
	return a * b
}

func planMatch(plan *Plan, g *graph.Graph, request Request, stats PlannerStats) {
	filters := requestIndexFilters(request)
	if id, ok := idEquality(filters); ok {
		plan.Strategy = "entity-id"
		plan.Index = "entity_id"
		plan.IndexField = "id"
		plan.IndexOp = "eq"
		plan.IndexValues = []any{id}
		plan.EstimatedRows = 1
		plan.EstimatedCost = 1
		plan.Steps = append(plan.Steps, PlanStep{Name: "id-lookup", Detail: id, Cost: 1})
		return
	}
	best := indexChoice{count: math.MaxInt}
	bestScan := indexChoice{count: math.MaxInt}
	for _, filter := range filters {
		op := filter.Op
		if op == "" {
			op = "eq"
		}
		field, ok := indexedField(filter.Field)
		if !ok {
			continue
		}
		if request.Kind == "" || (!g.HasFieldIndex(request.Kind, field) && !statsHasField(stats, request.Kind, field)) {
			continue
		}
		if op == "eq" || op == "in" {
			values := filterValues(filter)
			if !indexableFilterValues(values) {
				continue
			}
			count, source := estimateIndexCount(g, request.Kind, field, values, stats)
			if count < best.count || (count == best.count && (best.field == "" || field < best.field)) {
				best = indexChoice{field: field, op: op, values: values, count: count, source: source}
			}
			continue
		}
		if indexScanFilterSupported(filter) && scalarIndexCoversField(g, request.Kind, field) {
			count, source := estimateIndexScanCount(g, request.Kind, field, stats)
			if count < bestScan.count || (count == bestScan.count && (bestScan.field == "" || field < bestScan.field)) {
				bestScan = indexChoice{field: field, op: "scan", count: count, source: source}
			}
		}
	}
	if best.field != "" {
		plan.Strategy = "field-index"
		plan.Index = "field:" + request.Kind + "." + best.field
		plan.IndexField = best.field
		plan.IndexOp = best.op
		plan.IndexValues = best.values
		plan.StatsSource = best.source
		plan.EstimatedRows = best.count
		plan.Steps = append(plan.Steps, PlanStep{Name: "index-seek", Detail: plan.Index, Cost: 1})
		plan.EstimatedCost = max(best.count, 1)
		return
	}
	if bestScan.field != "" {
		plan.Strategy = "field-index-scan"
		plan.Index = "field:" + request.Kind + "." + bestScan.field
		plan.IndexField = bestScan.field
		plan.IndexOp = bestScan.op
		plan.StatsSource = bestScan.source
		plan.EstimatedRows = bestScan.count
		plan.Steps = append(plan.Steps, PlanStep{Name: "index-scan", Detail: plan.Index, Cost: 1})
		plan.EstimatedCost = max(bestScan.count, 1)
		return
	}
	plan.Strategy = "kind-scan"
	plan.EstimatedRows = estimatedKindScanRows(g, request, stats)
	if g.Entities.Len() == 0 && stats.Version == g.Version && len(stats.EntityPages) > 0 {
		plan.StatsSource = "persisted-catalog"
	}
	plan.Steps = append(plan.Steps, PlanStep{Name: "scan-entities", Detail: request.Kind, Cost: plan.EstimatedRows})
	plan.EstimatedCost = plan.EstimatedRows
	if request.Kind == "" {
		plan.Warnings = append(plan.Warnings, "match without kind scans all entities")
	}
}

func estimatedKindScanRows(g *graph.Graph, request Request, stats PlannerStats) int {
	rows := g.Entities.Len()
	if request.Kind != "" && g.HasKindIndex() {
		rows = g.KindCount(request.Kind)
	}
	lazyPageScan := g.Entities.Len() == 0 && stats.Version == g.Version
	if lazyPageScan {
		rows = estimateEntityPageTotal(stats)
	}
	cachedPageScan := false
	if g.HasEntityOrder(request.Kind) {
		cursor, err := parseCursor(request.Cursor)
		cachedPageScan = err == nil && !cursor.Legacy && matchPageOrder(cursor, EntityPageOrderIdentity) == EntityPageOrderIdentity
	}
	if (lazyPageScan || cachedPageScan) &&
		request.Op == "match" &&
		canPageMatchEarly(request) &&
		len(requestFilters(request)) == 0 &&
		request.WhereExpr == nil {
		rows = min(rows, normalizedLimit(request.Limit)+1)
	}
	return rows
}

func estimateEntityPageTotal(stats PlannerStats) int {
	total := 0
	for _, page := range stats.EntityPages {
		count := max(page.EntityCount, 0)
		if count > math.MaxInt-total {
			return math.MaxInt
		}
		total += count
	}
	return total
}

type indexChoice struct {
	field  string
	op     string
	values []any
	count  int
	source string
}

func estimateIndexCount(g *graph.Graph, kind string, field string, values []any, stats PlannerStats) (int, string) {
	if stats.Version == g.Version {
		if stat, ok := stats.field(kind, field); ok {
			return estimateFromIndexStat(stat, values), "persisted-catalog"
		}
	}
	return g.FieldIndexCount(kind, field, values), "runtime-index"
}

func estimateIndexScanCount(g *graph.Graph, kind string, field string, stats PlannerStats) (int, string) {
	selectivity := ActiveLimits().RangeScanSelectivity
	scale := func(count int) int {
		if count <= 1 || selectivity >= 1.0 {
			return max(count, 1)
		}
		return max(int(math.Ceil(float64(count)*selectivity)), 1)
	}
	if stats.Version == g.Version {
		if stat, ok := stats.field(kind, field); ok {
			return scale(stat.EntryCount), "persisted-catalog"
		}
	}
	return scale(g.KindCount(kind)), "runtime-index"
}

func indexScanFilterSupported(filter Filter) bool {
	op := filter.Op
	if op == "" {
		op = "eq"
	}
	switch op {
	case "gt", "gte", "lt", "lte", "prefix":
		return len(filterValues(filter)) == 1 && indexKeyComparableValue(filter.Value)
	default:
		return false
	}
}

func statsHasField(stats PlannerStats, kind string, field string) bool {
	if stats.Version == 0 {
		return false
	}
	_, ok := stats.field(kind, field)
	return ok
}

func idEquality(filters []Filter) (string, bool) {
	for _, filter := range filters {
		op := filter.Op
		if op == "" {
			op = "eq"
		}
		if filter.Field == "id" && op == "eq" {
			value, ok := filter.Value.(string)
			return value, ok && value != ""
		}
	}
	return "", false
}

func filterValues(filter Filter) []any {
	if filter.Op == "in" {
		return anySlice(filter.Value)
	}
	return []any{filter.Value}
}

func estimateFanout(g *graph.Graph, request Request, stats PlannerStats) int {
	if count, ok := estimateFanoutFromStats(g, request, stats); ok {
		return count
	}
	if request.ID == "" {
		return g.Edges.Len()
	}
	return g.NeighborCount(request.ID, request.Direction, relationTypeSet(request), request.Path.NodeKinds, request.Op == "impact" || request.DirectionStrategy == "impact")
}

func estimateTraversalCost(g *graph.Graph, request Request, stats PlannerStats) int {
	depth := normalizedDepth(request.Depth)
	edgeCap := estimateEdgeCap(
		g, stats, traversalEdgeDirection(request, depth),
	)
	if request.Op == "impact" ||
		request.DirectionStrategy == "impact" {
		if impactCap, ok := estimateImpactEdgeCap(request, stats); ok {
			edgeCap = max(impactCap, 1)
		}
	}
	cost := 0
	level := 1
	if len(request.Path.Steps) == 0 {
		fanout := estimateFanout(g, request, stats)
		if fanout >= 1 {
			for i := 0; i < depth; i++ {
				if level > edgeCap/fanout {
					return edgeCap
				}
				level *= fanout
				if cost > edgeCap-level {
					return edgeCap
				}
				cost += level
			}
		}
		return max(cost, 1)
	}
	fanouts := map[string]int{}
	for i := 0; i < depth; i++ {
		levelRequest, possible := requestForPathLevel(request, i)
		if !possible {
			return 1
		}
		fanout, known := estimateFanoutFromStats(g, levelRequest, stats)
		if !known {
			key := fmt.Sprint(levelRequest.Direction, relationTypeSet(levelRequest), levelRequest.Path.NodeKinds, levelRequest.Op, levelRequest.DirectionStrategy)
			var exists bool
			fanout, exists = fanouts[key]
			if !exists {
				fanout = estimateFanout(g, levelRequest, stats)
				fanouts[key] = fanout
			}
		}
		if fanout < 1 {
			break
		}
		if level > edgeCap/fanout {
			return edgeCap
		}
		level *= fanout
		if cost > edgeCap-level {
			return edgeCap
		}
		cost += level
	}
	return max(cost, 1)
}

func traversalEdgeDirection(request Request, depth int) string {
	if request.Op == "impact" ||
		request.DirectionStrategy == "impact" {
		return "both"
	}
	out := false
	in := false
	for level := 0; level < depth; level++ {
		r, _ := requestForPathLevel(request, level)
		switch r.Direction {
		case "out":
			out = true
		case "in":
			in = true
		case "both", "":
			out = true
			in = true
		}
	}
	switch {
	case out && in:
		return "both"
	case in:
		return "in"
	default:
		return "out"
	}
}

func estimateFanoutFromStats(g *graph.Graph, request Request, stats PlannerStats) (int, bool) {
	if stats.Version == 0 || stats.Version != g.Version {
		return 0, false
	}
	if request.Op == "impact" || request.DirectionStrategy == "impact" {
		return estimateImpactFanoutFromStats(request, stats)
	}
	shardID := ""
	if request.ID != "" {
		shardID = plannerEdgeShardID(request.ID)
	}
	allowed := relationTypeSet(request)
	switch request.Direction {
	case "out":
		count, ok, usedGlobal := estimateDirectionalFanout(
			stats.EdgeShards, shardID, allowed,
		)
		if !ok && stats.ForwardEdgeIndexAvailable {
			count, ok = 0, true
		}
		if !ok {
			return 0, false
		}
		return scaleShardFanoutToNodeDegree(count, stats, shardID, usedGlobal), true
	case "in":
		count, ok, usedGlobal := estimateDirectionalFanout(
			stats.ReverseEdgeShards, shardID, allowed,
		)
		if !ok && stats.ReverseEdgeIndexAvailable {
			count, ok = 0, true
		}
		if !ok {
			return 0, false
		}
		return scaleShardFanoutToNodeDegree(count, stats, shardID, usedGlobal), true
	case "both", "":
		out, outOK, outGlobal := estimateDirectionalFanout(
			stats.EdgeShards, shardID, allowed,
		)
		if !outOK && stats.ForwardEdgeIndexAvailable {
			out, outOK = 0, true
		}
		in, inOK, inGlobal := estimateDirectionalFanout(
			stats.ReverseEdgeShards, shardID, allowed,
		)
		if !inOK && stats.ReverseEdgeIndexAvailable {
			in, inOK = 0, true
		}
		if !outOK || !inOK {
			return 0, false
		}
		total := addIntClamped(out, in)
		return scaleShardFanoutToNodeDegree(total, stats, shardID, outGlobal || inGlobal), true
	default:
		return 0, false
	}
}

// scaleShardFanoutToNodeDegree converts an entire edge shard's total edge count
// into an estimated average per-node degree when entity-page cardinality stats
// are available, avoiding catastrophic false admission rejections on large graphs.
func scaleShardFanoutToNodeDegree(shardEdges int, stats PlannerStats, shardID string, useGlobalTotal bool) int {
	if shardID == "" || shardEdges <= 0 || len(stats.EntityPages) == 0 {
		return shardEdges
	}
	nodesInShard := 0
	if useGlobalTotal {
		nodesInShard = estimateEntityPageTotal(stats)
	} else {
		for _, page := range stats.EntityPages {
			if page.Shard == shardID {
				nodesInShard = max(page.EntityCount, 0)
				break
			}
		}
	}
	if nodesInShard <= 1 {
		return shardEdges
	}
	return max((shardEdges+nodesInShard-1)/nodesInShard, 1)
}

func estimateDirectionalFanout(
	shards []PlannerEdgeStat,
	shardID string,
	allowed map[string]struct{},
) (int, bool, bool) {
	if len(shards) == 0 {
		return 0, false, false
	}
	count := 0
	matched := false
	globalCount := 0
	matchedGlobal := false
	for _, shard := range shards {
		if !relationAllowed(shard.RelationType, allowed) {
			continue
		}
		if shardID == "" || shard.Shard == shardID {
			matched = true
			count = addIntClamped(count, max(shard.EdgeCount, 0))
		} else if shard.Shard == "" {
			matchedGlobal = true
			globalCount = addIntClamped(globalCount, max(shard.EdgeCount, 0))
		}
	}
	if !matched && shardID != "" && matchedGlobal {
		return globalCount, true, true
	}
	if shardID == "" {
		matched = true
	}
	return count, matched, false
}

func estimateEdgeCap(
	g *graph.Graph,
	stats PlannerStats,
	direction string,
) int {
	if stats.Version != 0 && stats.Version == g.Version {
		switch direction {
		case "in":
			if count, ok, _ := estimateDirectionalFanout(
				stats.ReverseEdgeShards, "", nil,
			); ok {
				return max(count, 1)
			}
		case "both", "":
			out, outOK, _ := estimateDirectionalFanout(
				stats.EdgeShards, "", nil,
			)
			in, inOK, _ := estimateDirectionalFanout(
				stats.ReverseEdgeShards, "", nil,
			)
			if outOK && inOK {
				return max(addIntClamped(out, in), 1)
			}
		default:
			if count, ok, _ := estimateDirectionalFanout(
				stats.EdgeShards, "", nil,
			); ok {
				return max(count, 1)
			}
		}
	}
	return max(g.Edges.Len(), 1)
}

func estimateEdgeShardTotal(stats PlannerStats, allowed map[string]struct{}) int {
	total := 0
	for _, shard := range stats.EdgeShards {
		if !relationAllowed(shard.RelationType, allowed) {
			continue
		}
		total += max(shard.EdgeCount, 0)
	}
	return total
}

func plannerEdgeShardID(from string) string {
	return graph.EntityStorageShard(from)
}

func directionDetail(request Request) string {
	direction := request.Direction
	if direction == "" {
		direction = "both"
	}
	return "direction=" + direction
}

// Scalar postings omit arrays and objects, while range predicates can compare
// their textual form. Without the graph's schema or values, use entity pages.
func scalarIndexCoversField(g *graph.Graph, kind, field string) bool {
	if fieldType, ok := g.FieldType(kind, field); ok {
		switch fieldType {
		case "string", "number", "bool":
			return true
		}
	}
	return g.ScalarIndexCoversField(kind, field)
}
