package query

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"testing"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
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
