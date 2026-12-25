package query

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"testing"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

type distinctLookup struct {
	entities    map[string]graph.Entity
	edges       map[string][]graph.Edge
	fullReads   []string
	batchReads  int
	edgeReads   int
	fail        error
	unavailable bool
}

func (l *distinctLookup) MatchFieldIndex(context.Context, string, string, []any) ([]string, bool, error) {
	panic("unexpected field scan")
}
func (l *distinctLookup) OutEdges(context.Context, string, map[string]struct{}) ([]graph.Edge, bool, error) {
	panic("must use edge visitor")
}
func (l *distinctLookup) GetEntity(context.Context, string, []string) (graph.Entity, bool, error) {
	panic("must batch entity lookups")
}
func (l *distinctLookup) GetEntities(_ context.Context, ids, fields []string) (map[string]graph.Entity, bool, error) {
	l.batchReads++
	if l.unavailable {
		return nil, false, nil
	}
	out := map[string]graph.Entity{}
	for _, id := range ids {
		entity, ok := l.entities[id]
		if !ok {
			continue
		}
		if reflect.DeepEqual(fields, []string{"id"}) {
			entity.Fields = nil
		} else {
			l.fullReads = append(l.fullReads, id)
		}
		out[id] = entity
	}
	return out, true, nil
}
func (l *distinctLookup) VisitOutEdges(_ context.Context, parent string, _ map[string]struct{}, after string, visit func(graph.Edge) (bool, error)) (bool, error) {
	l.edgeReads++
	if after != "" {
		panic("must not replay raw cursors")
	}
	for _, edge := range l.edges[parent] {
		more, err := visit(edge)
		if err != nil {
			return true, err
		}
		if !more {
			break
		}
	}
	return true, l.fail
}

func distinctFixture(n int) *distinctLookup {
	l := &distinctLookup{entities: map[string]graph.Entity{"parent": {ID: "parent", Kind: "service"}, "other": {ID: "other", Kind: "service"}}, edges: map[string][]graph.Edge{}}
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("urn:host:default:%06d", i)
		l.entities[id] = graph.Entity{ID: id, Kind: "host", Fields: graph.Fields{"payload": "details"}}
		relation := any("component")
		if i%3 == 0 {
			relation = ""
		}
		if i%3 == 1 {
			relation = nil
		}
		l.edges["parent"] = append(l.edges["parent"], graph.Edge{ID: "edge:" + id, From: "parent", To: id, Type: "contains", Fields: graph.Fields{"relation": relation}})
		if i%10 == 0 {
			l.edges["parent"] = append(l.edges["parent"], graph.Edge{ID: "duplicate:" + id, From: "parent", To: id, Type: "contains", Fields: graph.Fields{"relation": "component"}})
		}
	}
	l.edges["parent"] = append(l.edges["parent"], graph.Edge{ID: "dangling", From: "parent", To: "absent", Type: "contains"}, graph.Edge{ID: "wrong-relation", From: "parent", To: "other", Type: "contains", Fields: graph.Fields{"relation": "dependency"}}, graph.Edge{ID: "wrong-type", From: "parent", To: "other", Type: "depends_on"})
	l.edges["other"] = []graph.Edge{{ID: "shared", From: "other", To: "urn:host:default:000000", Type: "contains"}}
	// A nonexistent parent with stale outgoing edges must still count as zero.
	l.edges["missing"] = l.edges["other"]
	return l
}

func distinctRequest(op string) Request {
	return Request{Op: op, Direction: "out", RelationType: "contains", EdgeWhereExpr: &FilterExpr{Op: "or", Children: []FilterExpr{
		{Field: "relation", Op: "exists", Value: false}, {Field: "relation", Op: "eq", Value: nil}, {Field: "relation", Op: "in", Value: []string{"", "component"}},
	}}}
}
func distinctOptions(l *distinctLookup) ExecuteOptions {
	return ExecuteOptions{IndexLookup: l, EntityLookup: l, PlannerStats: PlannerStats{ForwardEdgeIndexAvailable: true, EntityPages: []PlannerEntityPageStat{{Shard: "host", EntityCount: len(l.entities)}}}}
}

func TestDistinctNeighborsLargePagesAndCounts(t *testing.T) {
	for _, n := range []int{5001, 20000} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			l := distinctFixture(n)
			request := distinctRequest("neighbors_page")
			request.ID = "parent"
			request.Limit = 20
			request.Profile = true
			for _, offset := range []int{0, 4980, 5000, n - 1, n, n + 100} {
				request.Cursor = strconv.Itoa(offset)
				l.fullReads = nil
				l.edgeReads = 0
				result, err := ExecuteContextWithOptions(context.Background(), graph.New(), request, distinctOptions(l))
				if err != nil {
					t.Fatal(err)
				}
				want := max(0, min(20, n-offset))
				if len(result.Results) != want || result.Aggregates["total_count"] != n || result.Aggregates["parent_exists"] != true || result.Stats.Truncated || result.Aggregates["complete"] != true {
					t.Fatalf("offset %d: %#v", offset, result)
				}
				if len(l.fullReads) != want || l.edgeReads != 1 {
					t.Fatalf("full entity reads=%d edge queries=%d", len(l.fullReads), l.edgeReads)
				}
				for i, row := range result.Results {
					if row.Entity.ID != fmt.Sprintf("urn:host:default:%06d", offset+i) {
						t.Fatalf("wrong target: %#v", row)
					}
				}
				if (result.NextCursor != "") != (offset+20 < n) {
					t.Fatalf("cursor %q offset %d", result.NextCursor, offset)
				}
				if len(result.Profile) == 0 {
					t.Fatal("missing operator profile")
				}
			}
			request = distinctRequest("neighbors_count")
			request.Where = []Filter{{Field: "id", Op: "in", Value: []string{"parent", "missing", "other", "parent"}}}
			l.fullReads = nil
			l.edgeReads = 0
			result, err := ExecuteContextWithOptions(context.Background(), graph.New(), request, distinctOptions(l))
			if err != nil {
				t.Fatal(err)
			}
			if len(result.Groups) != 3 || result.Groups[0].Aggregates["count"] != n || result.Groups[1].Aggregates["count"] != 0 || result.Groups[2].Aggregates["count"] != 1 {
				t.Fatalf("groups=%#v", result.Groups)
			}
			if len(l.fullReads) != 0 || l.edgeReads != 2 {
				t.Fatalf("count fetched details or missing-parent edges: %#v %d", l.fullReads, l.edgeReads)
			}
		})
	}
}

func TestDistinctNeighborsMaterializedParityAndMissingParent(t *testing.T) {
	l := distinctFixture(45)
	g := graph.New()
	entities := []graph.Entity{}
	edges := []graph.Edge{}
	for _, entity := range l.entities {
		entities = append(entities, entity)
	}
	for _, edge := range l.edges["parent"] {
		if _, exists := l.entities[edge.To]; exists {
			edges = append(edges, edge)
		}
	}
	if err := g.ApplyCommit(graph.Commit{ID: "seed", Version: 1, Mutations: graph.Mutations{UpsertEntities: entities, UpsertEdges: edges}}); err != nil {
		t.Fatal(err)
	}
	for id, entity := range g.Entities.All() {
		l.entities[id] = entity
	} // Compare the same committed entity metadata in both paths.
	request := distinctRequest("neighbors_page")
	request.ID = "parent"
	request.Limit = 20
	request.Cursor = "20"
	got, err := Execute(g, request)
	if err != nil {
		t.Fatal(err)
	}
	lazy, err := ExecuteContextWithOptions(context.Background(), graph.New(), request, distinctOptions(l))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Results, lazy.Results) || !reflect.DeepEqual(got.Aggregates, lazy.Aggregates) {
		t.Fatalf("materialized/lazy differ: %#v %#v", got, lazy)
	}
	request.ID = "missing"
	got, err = Execute(g, request)
	if err != nil {
		t.Fatal(err)
	}
	if got.Aggregates["parent_exists"] != false || got.Aggregates["total_count"] != 0 || len(got.Results) != 0 {
		t.Fatalf("missing parent: %#v", got)
	}
}

func TestDistinctNeighborsErrorsNeverReturnPartialSuccess(t *testing.T) {
	l := distinctFixture(10)
	r := distinctRequest("neighbors_page")
	r.ID = "parent"
	r.Limit = 1
	l.fail = errors.New("edge read failed")
	if _, err := ExecuteContextWithOptions(context.Background(), graph.New(), r, distinctOptions(l)); !errors.Is(err, l.fail) {
		t.Fatalf("edge failure=%v", err)
	}
	l.fail = nil
	l.unavailable = true
	if _, err := ExecuteContextWithOptions(context.Background(), graph.New(), r, distinctOptions(l)); !errors.Is(err, ErrIndexUnavailable) {
		t.Fatalf("index failure=%v", err)
	}
	l.unavailable = false
	r.CostLimit = 2
	if _, err := ExecuteContextWithOptions(context.Background(), graph.New(), r, distinctOptions(l)); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("budget failure=%v", err)
	}
	r.CostLimit = 0
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ExecuteContextWithOptions(ctx, graph.New(), r, distinctOptions(l)); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel failure=%v", err)
	}
	for _, cursor := range []string{"-1", "opaque", "10000001"} {
		r.Cursor = cursor
		if err := ValidateRequest(r); err == nil {
			t.Fatalf("accepted cursor %q", cursor)
		}
	}
	r = distinctRequest("neighbors_count")
	r.Where = []Filter{{Field: "id", Op: "in", Value: make([]string, 201)}}
	if err := ValidateRequest(r); err == nil {
		t.Fatal("accepted oversized parent list")
	}
}

func TestDistinctNeighborsAppliesVisibilityBeforeCountingAndPaging(t *testing.T) {
	lookup := distinctFixture(3)
	options := distinctOptions(lookup)
	first := "urn:host:default:000000"
	entity := lookup.entities[first]
	entity.Fields["visible"] = true
	lookup.entities[first] = entity
	options.EntityPredicate = func(e graph.Entity) bool { return e.ID == "parent" || e.Fields["visible"] == true }
	request := distinctRequest("neighbors_page")
	request.ID = "parent"
	response, err := ExecuteContextWithOptions(context.Background(), graph.New(), request, options)
	if err != nil || response.Aggregates["total_count"] != 1 || len(response.Results) != 1 || response.Results[0].Entity.ID != first {
		t.Fatalf("visible page: %+v, %v", response, err)
	}
	request = distinctRequest("neighbors_count")
	request.Where = []Filter{{Field: "id", Op: "in", Value: []string{"parent", "other"}}}
	response, err = ExecuteContextWithOptions(context.Background(), graph.New(), request, options)
	if err != nil || len(response.Groups) != 2 || response.Groups[0].Aggregates["count"] != 1 || response.Groups[1].Aggregates["count"] != 0 {
		t.Fatalf("visible counts: %+v, %v", response, err)
	}
}

type nonBatchEntityLookup struct {
	entities map[string]graph.Entity
}

func (l *nonBatchEntityLookup) GetEntity(_ context.Context, id string, _ []string) (graph.Entity, bool, error) {
	e, ok := l.entities[id]
	return e, ok, nil
}

func TestDistinctNeighborsLazyNonAuthoritativeNonBatchReturnsUnavailable(t *testing.T) {
	lookup := distinctFixture(3)
	// Non-batch, non-authoritative entity lookup cannot prove absence in lazy mode.
	opts := ExecuteOptions{
		IndexLookup:  lookup,
		EntityLookup: &nonBatchEntityLookup{entities: lookup.entities},
		PlannerStats: PlannerStats{
			ForwardEdgeIndexAvailable: true,
			EntityPages:               []PlannerEntityPageStat{{Shard: "host", EntityCount: len(lookup.entities)}},
		},
	}
	pageReq := distinctRequest("neighbors_page")
	pageReq.ID = "parent"
	if _, err := ExecuteContextWithOptions(context.Background(), graph.New(), pageReq, opts); !errors.Is(err, ErrIndexUnavailable) {
		t.Fatalf("neighbors_page err = %v, want ErrIndexUnavailable", err)
	}
	countReq := distinctRequest("neighbors_count")
	countReq.Where = []Filter{{Field: "id", Op: "in", Value: []string{"parent"}}}
	if _, err := ExecuteContextWithOptions(context.Background(), graph.New(), countReq, opts); !errors.Is(err, ErrIndexUnavailable) {
		t.Fatalf("neighbors_count err = %v, want ErrIndexUnavailable", err)
	}
	// Missing edge index lookup in lazy mode must also return ErrIndexUnavailable.
	optsNoEdgeIndex := distinctOptions(lookup)
	optsNoEdgeIndex.IndexLookup = nil
	if _, err := ExecuteContextWithOptions(context.Background(), graph.New(), pageReq, optsNoEdgeIndex); !errors.Is(err, ErrIndexUnavailable) {
		t.Fatalf("neighbors_page without edge lookup err = %v, want ErrIndexUnavailable", err)
	}
}
