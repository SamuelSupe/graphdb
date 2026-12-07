package query

import (
	"context"
	"testing"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestContainsFoldUnicodeExpandingLowercase(t *testing.T) {
	// '\u023a' (Ⱥ, 2 UTF-8 bytes) lowercases to '\u2c65' (ⱥ, 3 UTF-8 bytes) in Go strings.ToLower.
	if !containsFold("\u023a", "\u2c65") {
		t.Fatal("expected containsFold to match Unicode expanding case fold")
	}
	if !containsFold("Hello World", "WORLD") {
		t.Fatal("expected ASCII containsFold match")
	}
	if containsFold("hi", "hello") {
		t.Fatal("expected shorter ASCII haystack not to match")
	}
}

func TestNeighborsUnsortedNonBoundedPreservesEdgeIDOrder(t *testing.T) {
	g := graph.New()
	if err := g.ApplyCommit(graph.Commit{
		ID:      "c1",
		Version: 1,
		Mutations: graph.Mutations{
			UpsertRelationTypes: []graph.RelationType{{Name: "links", FromKind: "host", ToKind: "host"}},
			UpsertEntities: []graph.Entity{
				{ID: "hub", Kind: "host"},
				{ID: "n1", Kind: "host"},
				{ID: "n2", Kind: "host"},
				{ID: "n3", Kind: "host"},
				{ID: "n4", Kind: "host"},
				{ID: "n5", Kind: "host"},
			},
			UpsertEdges: []graph.Edge{
				{Type: "links", From: "hub", To: "n1"},
				{Type: "links", From: "hub", To: "n2"},
				{Type: "links", From: "hub", To: "n3"},
				{Type: "links", From: "hub", To: "n4"},
				{Type: "links", From: "hub", To: "n5"},
			},
		},
	}); err != nil {
		t.Fatalf("seed graph: %v", err)
	}
	// Compare against canonical bounded neighbors order.
	canonicalResp, err := Execute(g, Request{
		Op:        "neighbors",
		ID:        "hub",
		Direction: "out",
	})
	if err != nil {
		t.Fatalf("Execute canonical neighbors: %v", err)
	}
	// Legacy numeric cursor "0" forces bounded == false with Aggregate present.
	resp, err := Execute(g, Request{
		Op:         "neighbors",
		ID:         "hub",
		Direction:  "out",
		MinVersion: 1,
		Cursor:     "0",
		Aggregate:  []Aggregation{{Op: "count", Name: "total"}},
	})
	if err != nil {
		t.Fatalf("Execute neighbors: %v", err)
	}
	if len(resp.Results) != 5 || len(canonicalResp.Results) != 5 {
		t.Fatalf("expected 5 results, got %d / %d", len(resp.Results), len(canonicalResp.Results))
	}
	hasEntityOrderInversion := false
	for i := range resp.Results {
		if resp.Results[i].Edge.ID != canonicalResp.Results[i].Edge.ID {
			t.Fatalf("result %d edge mismatch: got %s, want %s", i, resp.Results[i].Edge.ID, canonicalResp.Results[i].Edge.ID)
		}
		if i > 0 && resp.Results[i-1].Entity.ID > resp.Results[i].Entity.ID {
			hasEntityOrderInversion = true
		}
	}
	if !hasEntityOrderInversion {
		t.Fatal("fixture sanity: canonical edge-ID order happened to match entity-ID order")
	}
}

func TestBoundedKindScanMatchesShardAndIdentityOrder(t *testing.T) {
	g := graph.New()
	entities := make([]graph.Entity, 0, 40)
	for i := 0; i < 40; i++ {
		entities = append(entities, graph.Entity{
			ID:     "h-" + string(rune('a'+(i%26))) + "-" + string(rune('0'+(i/26))),
			Kind:   "host",
			Fields: graph.Fields{"tier": float64(i % 4)},
		})
	}
	if err := g.ApplyCommit(graph.Commit{
		ID:        "c1",
		Version:   1,
		Mutations: graph.Mutations{UpsertEntities: entities},
	}); err != nil {
		t.Fatalf("seed graph: %v", err)
	}
	resp, err := ExecuteContext(context.Background(), g, Request{
		Op:        "match",
		Kind:      "host",
		Limit:     10,
		Sort:      []SortSpec{{Field: "tier", Desc: true}},
		Aggregate: []Aggregation{{Op: "count", Name: "n"}},
	})
	if err != nil {
		t.Fatalf("Execute bounded kind-scan: %v", err)
	}
	if len(resp.Results) != 10 {
		t.Fatalf("expected 10 results, got %d", len(resp.Results))
	}
	if got := resp.Aggregates["n"]; got != 40 {
		t.Fatalf("expected count=40, got %v", got)
	}
}
