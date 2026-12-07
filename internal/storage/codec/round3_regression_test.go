package codec

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestNormalizeCommitForParquetDirectMatchesJSONRoundTrip(t *testing.T) {
	loc := time.FixedZone("UTC+8", 8*3600)
	ts := time.Date(2026, 5, 1, 12, 30, 0, 123, loc)
	commits := []graph.Commit{
		{
			ID:        "c1",
			TenantID:  "t1",
			Version:   1,
			CreatedAt: ts,
			Mutations: graph.Mutations{
				UpsertEntities: []graph.Entity{
					{
						ID:         "e1",
						Kind:       "host",
						Fields:     graph.Fields{"env": "prod", "cpu": float64(8), "tags": []any{"a", "b"}, "empty_list": []any{}, "meta": map[string]any{"k": "v"}},
						Identity:   map[string]any{},
						Sources:    []graph.EntitySource{{Source: "s1", ExternalID: "x1", ObservedAt: ts}},
						MergedFrom: []string{},
						Version:    1,
						CreatedAt:  ts,
						UpdatedAt:  ts,
					},
				},
				UpsertEdges: []graph.Edge{
					{
						ID:        "edge1",
						Type:      "runs_on",
						From:      "e1",
						To:        "e2",
						Fields:    graph.Fields{"weight": float64(2)},
						Version:   1,
						CreatedAt: ts,
						UpdatedAt: ts,
					},
				},
				DeleteEntities: []string{},
			},
		},
		{
			ID:        "c2",
			TenantID:  "t1",
			Version:   2,
			CreatedAt: ts,
			Mutations: graph.Mutations{
				UpsertEntities: []graph.Entity{
					{
						ID:     "e2",
						Kind:   "host",
						Fields: graph.Fields{"int_val": 42, "nil_slice": []any(nil)},
					},
				},
			},
		},
	}

	for _, commit := range commits {
		gotCommit, gotHash, err := NormalizeCommitForParquet(commit)
		if err != nil {
			t.Fatalf("NormalizeCommitForParquet(%s): %v", commit.ID, err)
		}
		payload, err := CommitPayloadJSON(commit)
		if err != nil {
			t.Fatalf("CommitPayloadJSON(%s): %v", commit.ID, err)
		}
		var wantCommit graph.Commit
		if err := json.Unmarshal(payload, &wantCommit); err != nil {
			t.Fatalf("Unmarshal(%s): %v", commit.ID, err)
		}
		wantHash := ContentHash(payload)
		if gotHash != wantHash {
			t.Fatalf("%s hash = %s, want %s", commit.ID, gotHash, wantHash)
		}
		if !reflect.DeepEqual(gotCommit, wantCommit) {
			t.Fatalf("%s commit mismatch:\n got=%#v\nwant=%#v", commit.ID, gotCommit, wantCommit)
		}
	}
}
