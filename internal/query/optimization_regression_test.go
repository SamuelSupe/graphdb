package query

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestPlanMatchIsDeterministicWithTiedFilterCounts(t *testing.T) {
	g := graph.New()
	if err := g.ApplyCommit(graph.Commit{
		ID:      "seed",
		Version: 1,
		Mutations: graph.Mutations{
			UpsertCITypes: []graph.CIType{{
				Name: "host",
				Fields: map[string]graph.FieldSpec{
					"alpha": {Type: "string", Indexed: true},
					"beta":  {Type: "string", Indexed: true},
					"gamma": {Type: "string", Indexed: true},
				},
			}},
			UpsertEntities: []graph.Entity{
				{ID: "h:1", Kind: "host", Fields: graph.Fields{"alpha": "x", "beta": "x", "gamma": "x"}},
				{ID: "h:2", Kind: "host", Fields: graph.Fields{"alpha": "y", "beta": "y", "gamma": "y"}},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	req := Request{
		Op:   "match",
		Kind: "host",
		Filters: map[string]any{
			"gamma": "x",
			"beta":  "x",
			"alpha": "x",
		},
	}
	first := PlanQuery(g, req)
	for i := 0; i < 50; i++ {
		got := PlanQuery(g, req)
		if got.IndexField != first.IndexField || got.Index != first.Index {
			t.Fatalf("nondeterministic plan at iter %d: got %q (%q), want %q (%q)", i, got.IndexField, got.Index, first.IndexField, first.Index)
		}
	}
	if first.IndexField != "alpha" {
		t.Fatalf("expected deterministic tie-break to pick alpha, got %q", first.IndexField)
	}
}

func TestContainsFoldASCIIAndUnicode(t *testing.T) {
	cases := []struct {
		s, sub string
		want   bool
	}{
		{"HelloWorld", "world", true},
		{"HelloWorld", "HELLO", true},
		{"HelloWorld", "xyz", false},
		{"HelloWorld", "", true},
		{"ab", "abc", false},
		{"Café-SERVER", "café", true},
		{"München", "MÜN", true},
	}
	for _, tc := range cases {
		if got := containsFold(tc.s, tc.sub); got != tc.want {
			t.Fatalf("containsFold(%q, %q) = %v, want %v", tc.s, tc.sub, got, tc.want)
		}
	}
}

type noopStreamLookup struct {
	IndexLookup
}

func (noopStreamLookup) GetEntity(context.Context, string, []string) (graph.Entity, bool, error) {
	return graph.Entity{}, false, nil
}

func TestStreamLazyMatchDeclinesMaterializedGraph(t *testing.T) {
	g := graph.New()
	if err := g.ApplyCommit(graph.Commit{
		ID:      "seed",
		Version: 1,
		Mutations: graph.Mutations{
			UpsertRelationTypes: []graph.RelationType{
				{Name: "uses", AllowCrossKind: true},
				{Name: "runs_on", AllowCrossKind: true},
			},
			UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	var lookup noopStreamLookup
	handled, err := StreamContextWithOptions(context.Background(), g, Request{
		Op:   "match",
		Kind: "host",
	}, ExecuteOptions{
		IndexLookup:  lookup,
		EntityLookup: lookup,
	}, func(any) error { return nil })
	if handled || err != nil {
		t.Fatalf("expected handled=false, err=nil on materialized graph, got handled=%v err=%v", handled, err)
	}
}

func TestShortestPathSteppedDoesNotDoubleChargeBudget(t *testing.T) {
	g := graph.New()
	if err := g.ApplyCommit(graph.Commit{
		ID:      "seed",
		Version: 1,
		Mutations: graph.Mutations{
			UpsertRelationTypes: []graph.RelationType{
				{Name: "uses", AllowCrossKind: true},
				{Name: "runs_on", AllowCrossKind: true},
			},
			UpsertEntities: []graph.Entity{
				{ID: "a", Kind: "svc"},
				{ID: "b", Kind: "db"},
				{ID: "c", Kind: "host"},
			},
			UpsertEdges: []graph.Edge{
				{ID: "e1", Type: "uses", From: "a", To: "b"},
				{ID: "e2", Type: "runs_on", From: "b", To: "c"},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	resp, err := Execute(g, Request{
		Op:       "shortest_path",
		ID:       "a",
		TargetID: "c",
		Depth:    2,
		Path: PathFilter{
			Steps: []PathStep{
				{RelationTypes: []string{"uses"}, NodeKinds: []string{"db"}},
				{RelationTypes: []string{"runs_on"}, NodeKinds: []string{"host"}},
			},
		},
	})
	if err != nil {
		t.Fatalf("shortest_path failed: %v", err)
	}
	if len(resp.Results) != 1 || resp.Results[0].Path == nil || len(resp.Results[0].Path.Edges) != 2 {
		t.Fatalf("expected 1 2-hop path, got %+v", resp.Results)
	}
	if resp.Stats.Visited != 2 {
		t.Fatalf("expected exactly 2 visited edges (no second pass), got %d", resp.Stats.Visited)
	}
	// Mutating returned path entity must not mutate the underlying graph.
	resp.Results[0].Path.Entities[1].Kind = "mutated"
	if got, ok := g.GetEntity("b"); !ok || got.Kind != "db" {
		t.Fatalf("graph entity mutated through returned path: %+v", got)
	}
}

func TestEmptyResultsSerializeAsJSONArrayNotNull(t *testing.T) {
	g := graph.New()
	if err := g.ApplyCommit(graph.Commit{
		ID:      "seed",
		Version: 1,
		Mutations: graph.Mutations{
			UpsertRelationTypes: []graph.RelationType{
				{Name: "uses", AllowCrossKind: true},
				{Name: "runs_on", AllowCrossKind: true},
			},
			UpsertEntities: []graph.Entity{{ID: "h:1", Kind: "host"}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	explainResp, err := Execute(g, Request{Op: "explain", TargetOp: "match", Kind: "host"})
	if err != nil {
		t.Fatal(err)
	}
	rawExplain, err := json.Marshal(explainResp)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(rawExplain), `"results":[]`) {
		t.Fatalf("explain response did not serialize empty results as []: %s", rawExplain)
	}

	emptyResp, err := Execute(g, Request{Op: "match", Kind: "missing"})
	if err != nil {
		t.Fatal(err)
	}
	rawEmpty, err := json.Marshal(emptyResp)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(rawEmpty), `"results":[]`) {
		t.Fatalf("empty match response did not serialize results as []: %s", rawEmpty)
	}

	gqlPlan, errs := ParseGraphQL(GraphQLRequest{
		Query: `{ graph(request: { op: "match", kind: "missing" }) { results } }`,
	})
	if len(errs) > 0 {
		t.Fatalf("ParseGraphQL failed: %v", errs)
	}
	gqlData := gqlPlan.Data(Response{Version: g.Version, Results: nil})
	rawGQL, err := json.Marshal(gqlData)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(rawGQL), `"results":[]`) {
		t.Fatalf("graphql empty response did not serialize results as []: %s", rawGQL)
	}
}

func TestValuesEqualFieldsAndCanonicalScalarFilters(t *testing.T) {
	if !valuesEqual(graph.Fields{"a": 1, "b": "x"}, map[string]any{"a": float64(1), "b": "x"}) {
		t.Fatalf("expected graph.Fields and map[string]any with equal contents to match")
	}
	if !filterMatches(float64(1000000), true, Filter{Field: "n", Op: "contains", Value: "1000000"}) {
		t.Fatalf("expected contains filter on float64(1000000) to match 1000000, not scientific notation")
	}
	if !filterMatches(uint64(42), true, Filter{Field: "n", Op: "gt", Value: int32(41)}) {
		t.Fatalf("expected uint64(42) > int32(41) to match")
	}
}

func TestGQLNumberRejectsGoSpecificLiterals(t *testing.T) {
	for _, literal := range []string{"1_000", "0x1p4", "+Inf", "NaN"} {
		if isNum, err := classifyGQLNumber(literal); isNum || err != nil {
			t.Fatalf("classifyGQLNumber(%q) = (%v, %v), want (false, nil)", literal, isNum, err)
		}
	}
	for _, literal := range []string{"1_000", "0x1p4", "NaN"} {
		req, err := ParseGQL("FIND host WHERE port = " + literal)
		if err != nil {
			t.Fatalf("ParseGQL(%q): %v", literal, err)
		}
		if len(req.Where) != 1 {
			t.Fatalf("expected 1 where clause for %q, got %d", literal, len(req.Where))
		}
		if _, ok := req.Where[0].Value.(string); !ok {
			t.Fatalf("expected %q to parse as string identifier rather than numeric literal, got %T (%v)", literal, req.Where[0].Value, req.Where[0].Value)
		}
	}
}

func TestGraphQLShortestPathAcceptsTargetIdCamelCase(t *testing.T) {
	plan, errs := ParseGraphQL(GraphQLRequest{
		Query: `{ graph(request: { op: "shortest_path", id: "a", targetId: "c", depth: 3 }) { results } }`,
	})
	if len(errs) > 0 {
		t.Fatalf("ParseGraphQL failed: %v", errs)
	}
	if plan.Request.TargetID != "c" {
		t.Fatalf("expected targetId to map to TargetID=%q, got %q", "c", plan.Request.TargetID)
	}
}
