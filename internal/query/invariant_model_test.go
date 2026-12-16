//go:build invariants

package query

import (
	"fmt"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"math"
	"slices"
	"testing"
)

func TestInvariantPagedMatchAgainstFullFilter(t *testing.T) {
	input := []any{nil, true, false, "", "<nil>", "2", "100", "ab", "a", "A", "中", "🫧", "a\u0000x", "x\u00ff", float64(1.25), float64(2), float64(10), float64(-20), float64(0), math.Copysign(0, -1), 1e-5, 1e+20, 1e21, math.SmallestNonzeroFloat64, math.MaxFloat64, []any{"a", 1}, map[string]any{"x": "a"}}
	for _, n := range []int{len(input) - 2, len(input)} {
		g := graph.New()
		var ents []graph.Entity
		for i := 0; i < n+1; i++ {
			f := graph.Fields{"aux": fmt.Sprint(i % 7)}
			if i < n {
				f["v"] = input[i]
			}
			ents = append(ents, graph.Entity{Kind: "item", ID: fmt.Sprintf("i%d", i), Fields: f})
		}
		if err := g.ApplyCommit(graph.Commit{ID: "mix", Version: 1, Mutations: graph.Mutations{UpsertEntities: ents}}); err != nil {
			t.Fatal(err)
		}
		for _, op := range []string{"eq", "neq", "gt", "gte", "lt", "lte", "in", "exists", "prefix", "contains", "fuzzy"} {
			for j, v := range input {
				if op == "in" {
					v = []any{v, input[(j+1)%len(input)], v}
				}
				if op == "exists" {
					if j > 1 {
						break
					}
					v = j == 1
				}
				for _, field := range []string{"v", "fields.v"} {
					f := Filter{Field: field, Op: op, Value: v}
					var expected []Result
					for _, ent := range g.Entities.All() {
						if entityMatches(&ent, []Filter{f}) {
							e := ent
							expected = append(expected, Result{Entity: &e})
						}
					}
					for _, order := range [][]SortSpec{nil, {{Field: "v"}}, {{Field: "v", Desc: true}}, {{Field: "id", Desc: true}}, {{Field: "aux", Desc: true}, {Field: "v"}}} {
						req := Request{Op: "match", Kind: "item", Where: []Filter{f}, Limit: 3, Sort: order}
						label := fmt.Sprintf("n=%d %s %#v sort %#v", n, field, f, order)
						sortResults(expected, order)
						results, _ := collectAllPages(t, label, g, req, ExecuteOptions{})
						if !slices.EqualFunc(expected, results, func(a, b Result) bool { return a.Entity.ID == b.Entity.ID }) {
							ids := func(r []Result) []string {
								a := []string{}
								for _, v := range r {
									a = append(a, v.Entity.ID)
								}
								return a
							}
							t.Fatalf("%s got %+v want %+v", label, ids(results), ids(expected))
						}
					}
				}
			}
		}
	}
}

func TestInvariantLazyMaterializedStreaming(t *testing.T) {
	for i := 0; i < 600; i++ {
		seed := int64(i)*65537 + 97
		t.Run(fmt.Sprint(seed), func(t *testing.T) { t.Parallel(); runDifferentialSeed(t, seed) })
	}
}
