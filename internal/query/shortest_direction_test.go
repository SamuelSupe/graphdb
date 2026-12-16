package query

import (
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestShortestPathAppliesDirectionForEachStep(t *testing.T) {
	g := graph.New()
	err := g.ApplyCommit(graph.Commit{
		ID:      "mixed-direction-path",
		Version: 1,
		Mutations: graph.Mutations{
			UpsertRelationTypes: []graph.RelationType{{
				Name:        "links",
				FromKind:    "node",
				ToKind:      "node",
				Directed:    true,
				Cardinality: graph.ManyToMany,
			}},
			UpsertEntities: []graph.Entity{
				{ID: "node:start", Kind: "node"},
				{ID: "node:middle", Kind: "node"},
				{ID: "node:target", Kind: "node"},
			},
			UpsertEdges: []graph.Edge{
				{
					ID:   "edge:start-middle",
					Type: "links",
					From: "node:start",
					To:   "node:middle",
				},
				{
					ID:   "edge:target-middle",
					Type: "links",
					From: "node:target",
					To:   "node:middle",
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("seed graph: %v", err)
	}

	response, err := Execute(g, Request{
		Op:        "shortest_path",
		ID:        "node:start",
		TargetID:  "node:target",
		Direction: "out",
		Depth:     2,
		Path: PathFilter{Steps: []PathStep{
			{Direction: "out", RelationTypes: []string{"links"}},
			{Direction: "in", RelationTypes: []string{"links"}},
		}},
	})
	if err != nil {
		t.Fatalf("shortest path: %v", err)
	}
	if len(response.Results) != 1 || response.Results[0].Path == nil {
		t.Fatalf("results = %#v, want one mixed-direction path", response.Results)
	}
	path := response.Results[0].Path
	if len(path.Entities) != 3 ||
		path.Entities[0].ID != "node:start" ||
		path.Entities[1].ID != "node:middle" ||
		path.Entities[2].ID != "node:target" {
		t.Fatalf("path entities = %#v", path.Entities)
	}
}

func TestPathLevelWithDisjointFiltersNeverSelectsARealRelation(t *testing.T) {
	g := graph.New()
	if err := g.ApplyCommit(graph.Commit{ID: "one", Version: 1, Mutations: graph.Mutations{
		UpsertEntities:      []graph.Entity{{ID: "a", Kind: "node"}, {ID: "b", Kind: "node"}},
		UpsertRelationTypes: []graph.RelationType{{Name: "other", FromKind: "node", ToKind: "node"}, {Name: "\x00", FromKind: "node", ToKind: "node"}},
		UpsertEdges:         []graph.Edge{{From: "a", To: "b", Type: "\x00"}},
	}}); err != nil {
		t.Fatal(err)
	}
	lazy := graph.New()
	lazy.Version = g.Version
	lookup := newDifferentialLookup(g, EntityPageOrderIdentity)
	opts := ExecuteOptions{PlannerStats: buildDifferentialStats(g), IndexLookup: lookup, EntityLookup: lookup, AuthoritativeEntityLookup: true}
	for _, op := range []string{"traverse", "shortest_path", "pattern"} {
		for _, global := range []string{"other", "\x00"} {
			req := Request{Op: op, ID: "a", Direction: "out", RelationType: global, Depth: 1, Limit: 5,
				Path: PathFilter{Steps: []PathStep{{RelationTypes: []string{"\x00"}}}},
			}
			if op == "pattern" {
				req.ID = ""
				req.Kind = "node"
			}
			if op == "shortest_path" {
				req.TargetID = "b"
			}
			assertDifferentialParity(t, op, g, lazy, req, ExecuteOptions{}, opts)
			res, err := Execute(g, req)
			if err != nil {
				t.Fatal(err)
			}
			want := 0
			if global == "\x00" {
				want = 1
			}
			if len(res.Results) != want {
				t.Errorf("%s global=%q returned %d paths, want %d", op, global, len(res.Results), want)
			}
		}
	}
}
