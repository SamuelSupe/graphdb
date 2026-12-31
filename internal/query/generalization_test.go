package query

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

func TestQueryLimitsClampToggleAndPatternPlannerCeiling(t *testing.T) {
	defer ResetLimits()

	clampOff := false
	cfg := DefaultLimitsConfig()
	cfg.MaxLimit = 50
	cfg.MaxDepth = 4
	cfg.ClampOversizedRequests = &clampOff
	if err := ConfigureLimits(cfg); err != nil {
		t.Fatal(err)
	}
	if err := ValidateRequest(Request{Op: "match", Limit: 51}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized limit with clamp=false err = %v, want ErrInvalid", err)
	}
	if err := ValidateRequest(Request{Op: "traverse", ID: "n:1", Depth: 5}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized depth with clamp=false err = %v, want ErrInvalid", err)
	}

	// Verify planPattern is no longer capped at hardcoded 100000 when CostLimit > 100000.
	ResetLimits()
	g := graph.New()
	stats := PlannerStats{
		Version:     g.Version,
		EntityPages: []PlannerEntityPageStat{{Shard: "00", EntityCount: 100}},
		EdgeShards:  []PlannerEdgeStat{{RelationType: "depends_on", Shard: "00", EdgeCount: 5000}},
	}
	plan := PlanQueryWithStats(g, Request{
		Op:        "pattern",
		Kind:      "service",
		CostLimit: 250000,
		Path: PathFilter{Steps: []PathStep{
			{Direction: "out"}, {Direction: "out"}, {Direction: "out"}, {Direction: "out"},
		}},
	}, stats)
	if plan.EstimatedCost <= 100000 {
		t.Fatalf("planPattern cost = %d, expected > 100000 without hardcoded ceiling", plan.EstimatedCost)
	}
}

func TestGeneralizedDistinctNeighborsDirectionsAndFilter(t *testing.T) {
	g := graph.New()
	err := g.ApplyCommit(graph.Commit{
		Version: 1,
		Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{
				{ID: "hub", Kind: "service"},
				{ID: "up:1", Kind: "host", Fields: graph.Fields{"env": "prod"}},
				{ID: "down:1", Kind: "db", Fields: graph.Fields{"env": "prod"}},
				{ID: "down:2", Kind: "db", Fields: graph.Fields{"env": "dev"}},
			},
			UpsertEdges: []graph.Edge{
				{ID: "e:in", Type: "depends_on", From: "up:1", To: "hub"},
				{ID: "e:out1", Type: "depends_on", From: "hub", To: "down:1"},
				{ID: "e:out2", Type: "depends_on", From: "hub", To: "down:2"},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	inResp, err := ExecuteContext(context.Background(), g, Request{
		Op:        "neighbors_page",
		ID:        "hub",
		Direction: "in",
		Limit:     10,
	})
	if err != nil {
		t.Fatalf("neighbors_page direction=in failed: %v", err)
	}
	if len(inResp.Results) != 1 || inResp.Results[0].Entity.ID != "up:1" {
		t.Fatalf("direction=in results = %#v", inResp.Results)
	}

	bothResp, err := ExecuteContext(context.Background(), g, Request{
		Op:        "neighbors_page",
		ID:        "hub",
		Direction: "both",
		Filters:   graph.Fields{"env": "prod"},
		Limit:     10,
	})
	if err != nil {
		t.Fatalf("neighbors_page direction=both with filter failed: %v", err)
	}
	if bothResp.Aggregates["total_count"] != 2 || len(bothResp.Results) != 2 {
		t.Fatalf("direction=both filtered total=%v len=%d", bothResp.Aggregates["total_count"], len(bothResp.Results))
	}
}

func TestCustomDirectionStrategyAndTypedGraphQL(t *testing.T) {
	if err := RegisterDirectionStrategy("reverse_only", func(rel graph.RelationType) string {
		return "in"
	}); err != nil {
		t.Fatal(err)
	}
	g := graph.New()
	err := g.ApplyCommit(graph.Commit{
		Version: 1,
		Mutations: graph.Mutations{
			UpsertCITypes: []graph.CIType{{Name: "service"}},
			UpsertEntities: []graph.Entity{
				{ID: "svc:a", Kind: "service"},
				{ID: "svc:b", Kind: "service"},
			},
			UpsertEdges: []graph.Edge{
				{ID: "e:1", Type: "depends_on", From: "svc:b", To: "svc:a"},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	resp, err := ExecuteContext(context.Background(), g, Request{
		Op:                "neighbors",
		ID:                "svc:a",
		DirectionStrategy: "reverse_only",
	})
	if err != nil {
		t.Fatalf("custom DirectionStrategy failed: %v", err)
	}
	if len(resp.Results) != 1 || resp.Results[0].Entity.ID != "svc:b" {
		t.Fatalf("custom strategy results = %#v", resp.Results)
	}

	sdl := BuildTypedGraphQLSDL(g)
	if !strings.Contains(sdl, "service(id: ID!") || !strings.Contains(sdl, "serviceList(") {
		t.Fatalf("unexpected typed SDL:\n%s", sdl)
	}
	plan, errs := ParseTypedGraphQL(g, GraphQLRequest{
		Query: `{ service(id: "svc:a") { version results } }`,
	})
	if len(errs) > 0 {
		t.Fatalf("ParseTypedGraphQL errors: %v", errs)
	}
	if plan.Request.Op != "match" || plan.Request.Kind != "service" || plan.Request.ID != "svc:a" {
		t.Fatalf("unexpected typed plan request: %+v", plan.Request)
	}
}
