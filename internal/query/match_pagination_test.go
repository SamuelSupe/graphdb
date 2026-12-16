package query

import (
	"fmt"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestMatchSortedSecondPageKeepsBoundedTopK(t *testing.T) {
	g := graph.New()
	g.Version = 1
	for i := 0; i < 50; i++ {
		id := fmt.Sprintf("host:%02d", i)
		g.Entities.Set(id, graph.Entity{
			ID:     id,
			Kind:   "host",
			Fields: graph.Fields{"score": float64(i)},
		})
	}

	request := Request{
		Op:      "match",
		Kind:    "host",
		Limit:   2,
		Sort:    []SortSpec{{Field: "score", Desc: true}},
		Profile: true,
		Aggregate: []Aggregation{{
			Name: "total",
			Op:   "count",
		}},
	}
	first, err := Execute(g, request)
	if err != nil {
		t.Fatalf("first page: %v", err)
	}
	if first.NextCursor == "" {
		t.Fatal("first page is missing a cursor")
	}

	request.Cursor = first.NextCursor
	second, err := Execute(g, request)
	if err != nil {
		t.Fatalf("second page: %v", err)
	}
	if len(second.Results) != 2 ||
		second.Results[0].Entity.ID != "host:47" ||
		second.Results[1].Entity.ID != "host:46" {
		t.Fatalf("second page results = %#v", second.Results)
	}
	if second.Aggregates["total"] != 50 {
		t.Fatalf("second page total = %#v, want 50", second.Aggregates["total"])
	}
	if rows := profileRows(second.Profile, "filter-project"); rows != 5 {
		t.Fatalf("second page retained rows = %d, want offset + limit + lookahead = 5", rows)
	}
}

func TestSortedMatchPageOwnsHeadersAfterCandidateReuse(t *testing.T) {
	req := Request{Op: "match", Kind: "host", Sort: []SortSpec{{Field: "score", Desc: true}, {Field: "id"}}, Limit: 1, Project: []string{"name"}, Aggregate: []Aggregation{{Name: "count", Op: "count"}}}
	g := graph.New()
	g.Version = 17
	cursor := cursorState{}
	for page, id := range []string{"host:3", "host:4", "host:2", "host:1"} {
		budget := &budget{ctx: t.Context(), limit: 100, borrowReadOnlyResults: true}
		rows := budget.allocateMatchRows(4)
		for i, score := range []int{0, 1, 2, 2} {
			name := fmt.Sprintf("host:%d", i+1)
			rows[i] = graph.Entity{ID: name, Kind: "host", Fields: graph.Fields{"score": score, "name": name}}
		}
		result, err := executeBoundedMatchPage(g, req, rows, cursor, budget)
		if err != nil {
			t.Fatal(err)
		}
		for i, row := range rows {
			if row.ID != fmt.Sprintf("host:%d", i+1) || row.Fields["score"] == nil {
				t.Fatalf("selection modified candidate %d: %+v", i, row)
			}
		}
		budget.releaseMatchRows()
		if len(result.Results) != 1 || result.Results[0].Entity.ID != id || result.Results[0].Fields["name"] != id || len(result.Results[0].Entity.Fields) != 1 || result.Aggregates["count"] != 4 || (result.NextCursor == "") != (page == 3) {
			t.Fatalf("page %d after buffer reuse: %+v", page, result)
		}
		cursor, err = parseCursor(result.NextCursor)
		if err != nil {
			t.Fatal(err)
		}
	}
}

func profileRows(profile []OperatorStat, name string) int {
	for _, stat := range profile {
		if stat.Name == name {
			return stat.Rows
		}
	}
	return -1
}
