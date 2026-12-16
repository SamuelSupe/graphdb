package query

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

type oversizedIndexBatchLookup struct {
	ids             []string
	batchCalls      int
	materializedIDs int
}

type seekingFieldLookup struct {
	oversizedIndexBatchLookup
	fullCalls int
	visited   int
}

func (l *seekingFieldLookup) MatchFieldIndex(ctx context.Context, kind, field string, values []any) ([]string, bool, error) {
	l.fullCalls++
	return l.oversizedIndexBatchLookup.MatchFieldIndex(ctx, kind, field, values)
}

func (l *seekingFieldLookup) VisitFieldIndex(ctx context.Context, _, _ string, _ []any, afterID string, visit func(string) (bool, error)) (bool, error) {
	for _, id := range l.ids[sort.SearchStrings(l.ids, afterID):] {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		l.visited++
		more, err := visit(id)
		if err != nil || !more {
			return true, err
		}
	}
	return true, nil
}

func TestIndexedMatchCursorUsesSeekingVisitor(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprint("stream=", stream), func(t *testing.T) {
			g := graph.New()
			g.Version = 1
			lookup := &seekingFieldLookup{}
			for i := range 10000 {
				lookup.ids = append(lookup.ids, fmt.Sprintf("host:%05d", i))
			}
			request := Request{Op: "match", Kind: "host", Where: []Filter{{Field: "hostname", Op: "eq", Value: "shared"}}, Limit: 3}
			request.Cursor = encodeCursor(cursorState{Version: 1, After: "entity:host:09000", Query: cursorQueryHash(request), Order: EntityPageOrderIdentity})
			options := ExecuteOptions{IndexLookup: lookup, EntityLookup: lookup, PlannerStats: PlannerStats{Version: 1, Indexes: []PlannerIndexStat{{Kind: "host", Field: "hostname", Status: "ready", EntryCount: 10000, DistinctValues: 1}}, EntityPages: []PlannerEntityPageStat{{Shard: "00", EntityCount: 10000}}}}
			var results []Result
			if stream {
				used, err := StreamContextWithOptions(context.Background(), g, request, options, func(value any) error {
					if result, ok := value.(Result); ok {
						results = append(results, result)
					}
					return nil
				})
				if err != nil || !used {
					t.Fatalf("stream used=%v err=%v", used, err)
				}
			} else {
				response, err := ExecuteContextWithOptions(context.Background(), g, request, options)
				if err != nil {
					t.Fatal(err)
				}
				results = response.Results
			}
			if len(results) != 3 || results[0].Entity.ID != "host:09001" {
				t.Fatalf("page: %+v", results)
			}
			if lookup.fullCalls != 0 || lookup.visited > 5 || lookup.visited == 0 {
				t.Fatalf("deep page materialized complete matches: full=%d visited=%d", lookup.fullCalls, lookup.visited)
			}
		})
	}
}

func (l *oversizedIndexBatchLookup) MatchFieldIndex(
	context.Context,
	string,
	string,
	[]any,
) ([]string, bool, error) {
	return append([]string(nil), l.ids...), true, nil
}

func (*oversizedIndexBatchLookup) OutEdges(
	context.Context,
	string,
	map[string]struct{},
) ([]graph.Edge, bool, error) {
	return nil, false, nil
}

func (l *oversizedIndexBatchLookup) GetEntity(
	_ context.Context,
	id string,
	_ []string,
) (graph.Entity, bool, error) {
	return indexedBudgetEntity(id), true, nil
}

func (l *oversizedIndexBatchLookup) GetEntities(
	_ context.Context,
	ids []string,
	_ []string,
) (map[string]graph.Entity, bool, error) {
	l.batchCalls++
	l.materializedIDs += len(ids)
	entities := make(map[string]graph.Entity, len(ids))
	for _, id := range ids {
		entities[id] = indexedBudgetEntity(id)
	}
	return entities, true, nil
}

func indexedBudgetEntity(id string) graph.Entity {
	return graph.Entity{
		ID:     id,
		Kind:   "host",
		Fields: graph.Fields{"hostname": "shared"},
	}
}

func TestCompleteIndexQueryChecksActualCardinalityBeforeBatchMaterialization(
	t *testing.T,
) {
	g := graph.New()
	g.Version = 1
	lookup := &oversizedIndexBatchLookup{}
	for i := 0; i < 8; i++ {
		lookup.ids = append(lookup.ids, fmt.Sprintf("host:%02d", i))
	}
	_, err := ExecuteContextWithOptions(
		context.Background(),
		g,
		Request{
			Op:        "match",
			Kind:      "host",
			Where:     []Filter{{Field: "hostname", Op: "eq", Value: "shared"}},
			Aggregate: []Aggregation{{Op: "count"}},
			CostLimit: 3,
		},
		ExecuteOptions{
			PlannerStats: PlannerStats{
				Version: 1,
				Indexes: []PlannerIndexStat{{
					Kind:           "host",
					Field:          "hostname",
					Status:         "ready",
					EntryCount:     100,
					DistinctValues: 100,
				}},
				EntityPages: []PlannerEntityPageStat{{
					Shard:       "00",
					EntityCount: 100,
				}},
			},
			IndexLookup:  lookup,
			EntityLookup: lookup,
		},
	)
	if !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("err = %v, want ErrLimitExceeded", err)
	}
	if lookup.batchCalls != 0 || lookup.materializedIDs != 0 {
		t.Fatalf(
			"batch calls=%d materialized=%d, want no entity batch read",
			lookup.batchCalls,
			lookup.materializedIDs,
		)
	}
}

func TestLazyCompleteKindScanUsesEntityPageCardinalityForAdmission(
	t *testing.T,
) {
	g := graph.New()
	g.Version = 7
	lookup := &pageScanLookup{}
	stats := PlannerStats{
		Version: 7,
		EntityPages: []PlannerEntityPageStat{
			{Shard: "00", EntityCount: 80},
			{Shard: "01", EntityCount: 70},
		},
	}
	request := Request{
		Op:        "match",
		Kind:      "host",
		Aggregate: []Aggregation{{Op: "count"}},
		CostLimit: 100,
	}

	plan := PlanQueryWithStats(g, request, stats)
	if plan.EstimatedRows != 150 || plan.EstimatedCost != 300 {
		t.Fatalf(
			"plan rows/cost = %d/%d, want 150/300",
			plan.EstimatedRows,
			plan.EstimatedCost,
		)
	}
	_, err := ExecuteContextWithOptions(
		context.Background(),
		g,
		request,
		ExecuteOptions{
			PlannerStats: stats,
			IndexLookup:  lookup,
			EntityLookup: lookup,
		},
	)
	if !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("admission err = %v, want ErrLimitExceeded", err)
	}
	if lookup.calls != 0 {
		t.Fatalf("entity page scans = %d, want none before admission", lookup.calls)
	}
}

func TestLazyUnfilteredKindPageEstimatesOnlyLimitLookahead(t *testing.T) {
	g := graph.New()
	g.Version = 7
	stats := PlannerStats{
		Version: 7,
		EntityPages: []PlannerEntityPageStat{{
			Shard:       "00",
			EntityCount: 250000,
		}},
	}

	plan := PlanQueryWithStats(g, Request{
		Op:    "match",
		Kind:  "host",
		Limit: 10,
	}, stats)
	if plan.EstimatedRows != 11 || plan.EstimatedCost != 11 {
		t.Fatalf(
			"plan rows/cost = %d/%d, want 11/11",
			plan.EstimatedRows,
			plan.EstimatedCost,
		)
	}
}

func TestMaterializedRangeScanChargesIndexKeysForGroupedQueries(t *testing.T) {
	g := graph.New()
	entities := []graph.Entity{
		{ID: "host:a", Kind: "host", Fields: graph.Fields{"score": 1}},
		{ID: "host:b", Kind: "host", Fields: graph.Fields{"score": 2}},
		{ID: "host:c", Kind: "host", Fields: graph.Fields{"score": 2}},
	}
	if err := g.ApplyCommit(graph.Commit{ID: "seed", Version: 1, Mutations: graph.Mutations{UpsertEntities: entities}}); err != nil {
		t.Fatal(err)
	}
	request := Request{Op: "match", Kind: "host", Where: []Filter{{Field: "score", Op: "gte", Value: 1}}}
	page, err := Execute(g, request)
	if err != nil {
		t.Fatal(err)
	}
	request.GroupBy = []string{"score"}
	grouped, err := Execute(g, request)
	if err != nil {
		t.Fatal(err)
	}
	if len(grouped.Groups) != 2 || grouped.Stats.Cost != page.Stats.Cost || grouped.Stats.Scanned != page.Stats.Scanned {
		t.Fatalf("range full page %+v, grouped %+v, groups %+v", page.Stats, grouped.Stats, grouped.Groups)
	}
	request.CostLimit = 4 // Two distinct index keys and three entity reads require five units.
	if _, err := Execute(g, request); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("grouped range with insufficient budget: %v", err)
	}
}

type pagedBatchLookup struct {
	seekingFieldLookup
	borrowedIDs int
	miss        bool
}

func (l *pagedBatchLookup) BorrowFieldIndex(context.Context, string, string, []any) ([]string, bool, error) {
	l.borrowedIDs++
	return l.ids, true, nil
}

func (l *pagedBatchLookup) BorrowEntities(ctx context.Context, ids []string, out []graph.Entity) (bool, error) {
	l.batchCalls++
	l.materializedIDs += len(ids)
	if l.miss {
		return false, nil
	}
	for i, id := range ids {
		out[i], _, _ = l.GetEntity(ctx, id, nil)
	}
	return true, nil
}

func TestLazyIndexedPageBoundsBatchLookahead(t *testing.T) {
	g := graph.New()
	g.Version = 1
	lookup := &pagedBatchLookup{}
	for i := range 21 {
		lookup.ids = append(lookup.ids, fmt.Sprintf("host:%02d", i))
	}
	req := Request{Op: "match", Kind: "host", Where: []Filter{{Field: "hostname", Op: "eq", Value: "shared"}, {Field: "visible", Op: "eq", Value: true}}, Limit: 3, Project: []string{"hostname"}}
	opts := ExecuteOptions{BorrowReadOnlyResults: true, IndexLookup: lookup, EntityLookup: lookup,
		PlannerStats: PlannerStats{Version: 1,
			Indexes:     []PlannerIndexStat{{Kind: "host", Field: "hostname", Status: "ready", EntryCount: 21, DistinctValues: 1}},
			EntityPages: []PlannerEntityPageStat{{Shard: "00", EntityCount: 21}},
		},
	}
	first, err := ExecuteContextWithOptions(t.Context(), g, req, opts)
	if err != nil || len(first.Results) != 3 || first.NextCursor == "" || lookup.visited != 4 || lookup.materializedIDs != 4 || lookup.batchCalls != 1 {
		t.Fatalf("unbounded first page: %v %#v visited %d materialized %d calls %d", err, first, lookup.visited, lookup.materializedIDs, lookup.batchCalls)
	}
	for i, r := range first.Results {
		if r.Entity.ID != lookup.ids[i] || r.Fields["hostname"] != "shared" || len(r.Entity.Fields) != 1 {
			t.Fatalf("projection %d: %+v", i, r)
		}
	}
	req.Cursor = encodeCursor(cursorState{Version: 1, After: "entity:host:10", Query: cursorQueryHash(req), Order: EntityPageOrderIdentity})
	lookup.visited, lookup.materializedIDs = 0, 0
	page, err := ExecuteContextWithOptions(t.Context(), g, req, opts)
	if err != nil || len(page.Results) != 3 || page.NextCursor == "" || lookup.visited != 6 || page.Stats.Scanned != 6 {
		t.Fatalf("filtered page: %+v visited %d err %v", page, lookup.visited, err)
	}
	for i, want := range []string{"host:11", "host:13", "host:14"} {
		if page.Results[i].Entity.ID != want {
			t.Fatalf("row %d: %+v", i, page.Results[i].Entity)
		}
	}
	req.Cursor = encodeCursor(cursorState{Version: 1, After: "entity:host:19", Query: cursorQueryHash(req), Order: EntityPageOrderIdentity})
	last, err := ExecuteContextWithOptions(t.Context(), g, req, opts)
	if err != nil || len(last.Results) != 1 || last.Results[0].Entity.ID != "host:20" || last.NextCursor != "" {
		t.Fatalf("partial tail: %+v err %v", last, err)
	}
	req.Cursor = ""
	lookup.materializedIDs = 0
	req.CostLimit = 2
	b, cancel := newBudget(t.Context(), req, nil, lookup, lookup, opts.PlannerStats)
	defer cancel()
	b.borrowReadOnlyResults = true
	plan := Plan{Strategy: "field-index", IndexField: "hostname", IndexValues: []any{"shared"}}
	if _, used, err := executeFieldIndexPage(g, req, plan, cursorState{}, b); !used || !errors.Is(err, ErrLimitExceeded) || lookup.materializedIDs != 2 {
		t.Fatalf("query budget: fetched %d candidates, used=%v, err=%v", lookup.materializedIDs, used, err)
	}
	lookup.miss = true
	req.CostLimit = 0
	if _, err := ExecuteContextWithOptions(t.Context(), g, req, opts); !errors.Is(err, ErrIndexUnavailable) {
		t.Fatalf("broken index returned %v", err)
	}
}

func TestSortedIndexMatchBorrowsOnlyForReadOnlyBatches(t *testing.T) {
	g := graph.New()
	g.Version = 1
	plan := Plan{Strategy: "field-index", IndexField: "hostname", IndexValues: []any{"shared"}}
	req := Request{Op: "match", Kind: "host", Where: []Filter{{Field: "hostname", Op: "eq", Value: "shared"}}, Sort: []SortSpec{{Field: "id", Desc: true}}, Limit: 2, CostLimit: 4}
	for _, mode := range []string{"borrow", "owned", "predicate", "budget"} {
		t.Run(mode, func(t *testing.T) {
			lookup := &pagedBatchLookup{}
			lookup.ids = []string{"host:01", "host:02", "host:03", "host:04"}
			b, cancel := newBudget(t.Context(), req, nil, lookup, lookup, PlannerStats{})
			defer cancel()
			defer b.releaseMatchRows()
			b.borrowReadOnlyResults = mode != "owned"
			if mode == "predicate" {
				b.entityPredicate = func(e graph.Entity) bool { return e.ID != "host:04" }
			}
			if mode == "budget" {
				b.limit = 3
			}
			res, err := executeMatch(g, req, plan, cursorState{}, b)
			if mode == "budget" {
				if !errors.Is(err, ErrLimitExceeded) || lookup.materializedIDs != 0 {
					t.Fatalf("cost check: %v, fetched %d", err, lookup.materializedIDs)
				}
				return
			}
			want := "host:04"
			if mode == "predicate" {
				want = "host:03"
			}
			if err != nil || len(res.Results) != 2 || res.Results[0].Entity.ID != want || !sort.StringsAreSorted(lookup.ids) {
				t.Fatalf("sorted match: %v %+v, posting order %v", err, res, lookup.ids)
			}
			wantReads := 4
			if mode == "borrow" {
				wantReads = 3
			}
			if lookup.materializedIDs != wantReads || res.Stats.Cost != 4 || res.Stats.Scanned != 4 {
				t.Fatalf("materialized %d rows, want %d; stats %+v", lookup.materializedIDs, wantReads, res.Stats)
			}
			if (lookup.borrowedIDs > 0) != (mode == "borrow") {
				t.Fatalf("borrowed index %d times in %s", lookup.borrowedIDs, mode)
			}
		})
	}
}

type orderedBatchLookup struct {
	pagedBatchLookup
	rank    map[string]string
	missing bool
}

func (l *orderedBatchLookup) StringSortKeys(_ context.Context, kind, field string, ids []string, _, _ int) ([]string, bool, error) {
	if kind != "host" || field != "rank" || l.missing {
		return nil, false, nil
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = l.rank[id]
	}
	return keys, true, nil
}

func (l *orderedBatchLookup) BorrowEntities(ctx context.Context, ids []string, out []graph.Entity) (bool, error) {
	ok, err := l.pagedBatchLookup.BorrowEntities(ctx, ids, out)
	for i, id := range ids {
		out[i].Fields["rank"] = l.rank[id]
	}
	return ok, err
}

func TestSortedIndexPageMatchesFullSelection(t *testing.T) {
	g := graph.New()
	g.Version = 7
	lookup := &orderedBatchLookup{rank: map[string]string{}}
	for i := range 300 {
		id := fmt.Sprintf("host:%03d", i)
		lookup.ids = append(lookup.ids, id)
		lookup.rank[id] = []string{"a", "A", "ä", "B", "b", ""}[i%6]
	}
	opts := ExecuteOptions{IndexLookup: lookup, EntityLookup: lookup, BorrowReadOnlyResults: true,
		PlannerStats: PlannerStats{Version: 7, Indexes: []PlannerIndexStat{{Kind: "host", Field: "hostname", Status: "ready", EntryCount: 300, DistinctValues: 1}}, EntityPages: []PlannerEntityPageStat{{Shard: "00", EntityCount: 300}}}}
	for _, desc := range []bool{true, false} {
		req := Request{Op: "match", Kind: "host", Where: []Filter{{Field: "hostname", Op: "eq", Value: "shared"}}, Sort: []SortSpec{{Field: "fields.rank", Desc: desc}}, Limit: 7}
		for page := 1; page <= 3; page++ {
			lookup.missing = true
			want, err := ExecuteContextWithOptions(t.Context(), g, req, opts)
			if err != nil || len(want.Results) != 7 || want.NextCursor == "" {
				t.Fatalf("reference page %d: %v %+v", page, err, want)
			}
			lookup.missing = false
			lookup.materializedIDs = 0
			got, err := ExecuteContextWithOptions(t.Context(), g, req, opts)
			if err != nil || len(got.Results) != len(want.Results) || got.NextCursor != want.NextCursor || got.Stats.Cost != want.Stats.Cost || got.Stats.Scanned != want.Stats.Scanned {
				t.Fatalf("page %d: %v, got %+v, want %+v", page, err, got, want)
			}
			for i, r := range got.Results {
				if r.Entity.ID != want.Results[i].Entity.ID {
					t.Fatalf("desc=%v page %d row %d: %q, want %q", desc, page, i, r.Entity.ID, want.Results[i].Entity.ID)
				}
			}
			if lookup.materializedIDs > page*req.Limit+1 {
				t.Fatalf("page %d materialized %d of %d", page, lookup.materializedIDs, len(lookup.ids))
			}
			req.Cursor = got.NextCursor
		}
	}
}

func (l *pagedBatchLookup) GetEntity(ctx context.Context, id string, fields []string) (graph.Entity, bool, error) {
	entity := indexedBudgetEntity(id)
	entity.Fields["visible"] = id != "host:12"
	return entity, true, nil
}
