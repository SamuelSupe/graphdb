package query

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"testing"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

func TestEncodedCursorRejectsNegativeOffset(t *testing.T) {
	g := seedGraph(t)
	_, err := Execute(g, Request{
		Op:     "match",
		Kind:   "person",
		Limit:  1,
		Cursor: rawTestCursor(t, map[string]any{"offset": -1}),
	})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("err = %v, want ErrInvalid", err)
	}
}

func TestEncodedCursorRejectsMissingVersionForAfter(t *testing.T) {
	g := seedGraph(t)
	_, err := Execute(g, Request{
		Op:     "match",
		Kind:   "person",
		Limit:  1,
		Cursor: rawTestCursor(t, map[string]any{"after": "person:alice"}),
	})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("err = %v, want ErrInvalid", err)
	}
}

func TestQueryAcceptsLegacyOffsetPagination(t *testing.T) {
	for _, cursor := range []string{"1"} {
		if _, err := Execute(seedGraph(t), Request{Op: "match", Kind: "person", Limit: 1, Cursor: cursor}); err != nil {
			t.Fatalf("legacy cursor %q rejected: %v", cursor, err)
		}
	}
}

func rawTestCursor(t *testing.T, value any) string {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal cursor: %v", err)
	}
	return base64.RawURLEncoding.EncodeToString(data)
}

func TestCursorPaginationAcrossVersions(t *testing.T) {
	for _, sorted := range []bool{false, true} {
		name := "default_order"
		if sorted {
			name = "explicit_sort"
		}
		t.Run(name, func(t *testing.T) {
			g := seedGraph(t)
			request := Request{Op: "match", Kind: "person", Limit: 1}
			if sorted {
				request.Sort = []SortSpec{{Field: "name"}}
			}
			first, err := Execute(g, request)
			if err != nil {
				t.Fatal(err)
			}
			if first.NextCursor == "" {
				t.Fatal("expected first page cursor")
			}
			if err := g.ApplyCommit(graph.Commit{ID: "next", Version: 2, Mutations: graph.Mutations{
				UpsertEntities: []graph.Entity{{ID: "person:carol", Kind: "person", Fields: graph.Fields{"name": "Carol"}}},
			}}); err != nil {
				t.Fatal(err)
			}
			request.Cursor = first.NextCursor
			second, err := Execute(g, request)
			if err != nil {
				t.Fatalf("continue across versions: %v", err)
			}
			if second.Version != 2 || len(second.Results) != 1 || second.Results[0].Entity.ID != "person:bob" {
				t.Fatalf("unexpected second page: %#v", second)
			}
			cursor, err := parseCursor(second.NextCursor)
			if err != nil || cursor.Version != 2 {
				t.Fatalf("next cursor = %#v, err = %v", cursor, err)
			}
			request.Cursor = second.NextCursor
			third, err := Execute(g, request)
			if err != nil || len(third.Results) != 1 || third.Results[0].Entity.ID != "person:carol" || third.NextCursor != "" {
				t.Fatalf("unexpected third page: %#v, err = %v", third, err)
			}
			request.Cursor = first.NextCursor
			request.Kind = "company"
			if _, err := Execute(g, request); !errors.Is(err, ErrInvalid) {
				t.Fatalf("changed query error = %v, want ErrInvalid", err)
			}
		})
	}
}

func TestStreamCursorPaginationAcrossVersions(t *testing.T) {
	g := graph.New()
	g.Version = 2
	lookup := &countingLazyMatchLookup{ids: []string{"host:00", "host:01", "host:02", "host:03", "host:04", "host:05"}}
	request := Request{Op: "match", Kind: "host", Where: []Filter{{Field: "hostname", Op: "eq", Value: "app"}}, Limit: 1}
	request.Cursor = encodeCursor(cursorState{Version: 1, After: "entity:host:03", Query: cursorQueryHash(request)})
	options := lazyMatchExecuteOptions(lookup)
	options.PlannerStats.Version = g.Version
	var rows []any
	ok, err := StreamContextWithOptions(context.Background(), g, request, options, func(row any) error {
		rows = append(rows, row)
		return nil
	})
	if !ok || err != nil {
		t.Fatalf("stream ok=%v err=%v", ok, err)
	}
	if len(rows) != 3 {
		t.Fatalf("rows = %d, want meta/result/done", len(rows))
	}
	result, ok := rows[1].(Result)
	if !ok || result.Entity == nil || result.Entity.ID != "host:04" {
		t.Fatalf("unexpected result: %#v", rows[1])
	}
	done, ok := rows[2].(StreamMeta)
	if !ok || !done.Done || done.Version != 2 {
		t.Fatalf("unexpected done: %#v", rows[2])
	}
	cursor, err := parseCursor(done.NextCursor)
	if err != nil || cursor.Version != 2 {
		t.Fatalf("next cursor = %#v, err = %v", cursor, err)
	}
}

func TestBoundedPaginationAcrossVersionsWithPriorInserts(t *testing.T) {
	t.Run("match_sorted_and_aggregated", func(t *testing.T) {
		g := graph.New()
		if err := g.ApplyCommit(graph.Commit{ID: "v1", Version: 1, Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{
				{ID: "person:d", Kind: "person", Fields: graph.Fields{"name": "D"}},
				{ID: "person:e", Kind: "person", Fields: graph.Fields{"name": "E"}},
				{ID: "person:f", Kind: "person", Fields: graph.Fields{"name": "F"}},
				{ID: "person:g", Kind: "person", Fields: graph.Fields{"name": "G"}},
			},
		}}); err != nil {
			t.Fatal(err)
		}
		request := Request{
			Op:        "match",
			Kind:      "person",
			Limit:     1,
			Sort:      []SortSpec{{Field: "name"}},
			Aggregate: []Aggregation{{Op: "count"}},
		}
		first, err := Execute(g, request)
		if err != nil || len(first.Results) != 1 || first.Results[0].Entity.ID != "person:d" || first.NextCursor == "" {
			t.Fatalf("first page = %+v, err=%v", first, err)
		}
		// Insert 3 entities sorting before person:d so cursor.After shifts past offset+limit+1.
		if err := g.ApplyCommit(graph.Commit{ID: "v2", Version: 2, Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{
				{ID: "person:a", Kind: "person", Fields: graph.Fields{"name": "A"}},
				{ID: "person:b", Kind: "person", Fields: graph.Fields{"name": "B"}},
				{ID: "person:c", Kind: "person", Fields: graph.Fields{"name": "C"}},
			},
		}}); err != nil {
			t.Fatal(err)
		}
		request.Cursor = first.NextCursor
		var got []string
		for {
			page, err := Execute(g, request)
			if err != nil {
				t.Fatalf("cross-version page: %v", err)
			}
			for _, row := range page.Results {
				got = append(got, row.Entity.ID)
			}
			if page.NextCursor == "" {
				break
			}
			request.Cursor = page.NextCursor
		}
		want := []string{"person:e", "person:f", "person:g"}
		if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
			t.Fatalf("remaining pages = %v, want %v", got, want)
		}
	})

	t.Run("neighbors_sorted", func(t *testing.T) {
		g := graph.New()
		if err := g.ApplyCommit(graph.Commit{ID: "v1", Version: 1, Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{
				{ID: "service:root", Kind: "service"},
				{ID: "host:d", Kind: "host", Fields: graph.Fields{"name": "D"}},
				{ID: "host:e", Kind: "host", Fields: graph.Fields{"name": "E"}},
				{ID: "host:f", Kind: "host", Fields: graph.Fields{"name": "F"}},
			},
			UpsertEdges: []graph.Edge{
				{ID: "e:d", Type: "runs_on", From: "service:root", To: "host:d"},
				{ID: "e:e", Type: "runs_on", From: "service:root", To: "host:e"},
				{ID: "e:f", Type: "runs_on", From: "service:root", To: "host:f"},
			},
		}}); err != nil {
			t.Fatal(err)
		}
		request := Request{
			Op: "neighbors", ID: "service:root", Direction: "out", Limit: 1,
			Sort: []SortSpec{{Field: "name"}},
		}
		first, err := Execute(g, request)
		if err != nil || len(first.Results) != 1 || first.Results[0].Entity.ID != "host:d" || first.NextCursor == "" {
			t.Fatalf("first neighbors page = %+v, err=%v", first, err)
		}
		if err := g.ApplyCommit(graph.Commit{ID: "v2", Version: 2, Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{
				{ID: "host:a", Kind: "host", Fields: graph.Fields{"name": "A"}},
				{ID: "host:b", Kind: "host", Fields: graph.Fields{"name": "B"}},
				{ID: "host:c", Kind: "host", Fields: graph.Fields{"name": "C"}},
			},
			UpsertEdges: []graph.Edge{
				{ID: "e:a", Type: "runs_on", From: "service:root", To: "host:a"},
				{ID: "e:b", Type: "runs_on", From: "service:root", To: "host:b"},
				{ID: "e:c", Type: "runs_on", From: "service:root", To: "host:c"},
			},
		}}); err != nil {
			t.Fatal(err)
		}
		request.Cursor = first.NextCursor
		var got []string
		for {
			page, err := Execute(g, request)
			if err != nil {
				t.Fatalf("cross-version neighbors page: %v", err)
			}
			for _, row := range page.Results {
				got = append(got, row.Entity.ID)
			}
			if page.NextCursor == "" {
				break
			}
			request.Cursor = page.NextCursor
		}
		if len(got) != 2 || got[0] != "host:e" || got[1] != "host:f" {
			t.Fatalf("remaining neighbors = %v, want [host:e host:f]", got)
		}
	})

	t.Run("traverse_and_pattern_sorted", func(t *testing.T) {
		g := graph.New()
		if err := g.ApplyCommit(graph.Commit{ID: "v1", Version: 1, Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{
				{ID: "service:root", Kind: "service"},
				{ID: "host:d", Kind: "host"},
				{ID: "host:e", Kind: "host"},
				{ID: "host:f", Kind: "host"},
			},
			UpsertEdges: []graph.Edge{
				{ID: "e:d", Type: "runs_on", From: "service:root", To: "host:d"},
				{ID: "e:e", Type: "runs_on", From: "service:root", To: "host:e"},
				{ID: "e:f", Type: "runs_on", From: "service:root", To: "host:f"},
			},
		}}); err != nil {
			t.Fatal(err)
		}
		cases := []Request{
			{Op: "traverse", ID: "service:root", Direction: "out", Depth: 1, Limit: 1, Sort: []SortSpec{{Field: "end_id"}}},
			{Op: "pattern", Kind: "service", Where: []Filter{{Field: "id", Op: "eq", Value: "service:root"}}, Limit: 1, Sort: []SortSpec{{Field: "end_id"}}, Path: PathFilter{Steps: []PathStep{{Direction: "out", RelationTypes: []string{"runs_on"}}}}},
		}
		firstCursors := make([]string, len(cases))
		for i, req := range cases {
			first, err := Execute(g, req)
			if err != nil || len(first.Results) != 1 || pathEnd(*first.Results[0].Path).ID != "host:d" || first.NextCursor == "" {
				t.Fatalf("case %d first page = %+v, err=%v", i, first, err)
			}
			firstCursors[i] = first.NextCursor
		}
		if err := g.ApplyCommit(graph.Commit{ID: "v2", Version: 2, Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{
				{ID: "host:a", Kind: "host"},
				{ID: "host:b", Kind: "host"},
				{ID: "host:c", Kind: "host"},
			},
			UpsertEdges: []graph.Edge{
				{ID: "e:a", Type: "runs_on", From: "service:root", To: "host:a"},
				{ID: "e:b", Type: "runs_on", From: "service:root", To: "host:b"},
				{ID: "e:c", Type: "runs_on", From: "service:root", To: "host:c"},
			},
		}}); err != nil {
			t.Fatal(err)
		}
		for i, req := range cases {
			req.Cursor = firstCursors[i]
			var got []string
			for {
				page, err := Execute(g, req)
				if err != nil {
					t.Fatalf("case %d cross-version page: %v", i, err)
				}
				for _, row := range page.Results {
					got = append(got, pathEnd(*row.Path).ID)
				}
				if page.NextCursor == "" {
					break
				}
				req.Cursor = page.NextCursor
			}
			if len(got) != 2 || got[0] != "host:e" || got[1] != "host:f" {
				t.Fatalf("case %d remaining paths = %v, want [host:e host:f]", i, got)
			}
		}
	})
}
