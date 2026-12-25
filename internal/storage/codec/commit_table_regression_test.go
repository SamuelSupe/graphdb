package codec

import (
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

func TestNormalizeCommitDirectDoesNotMutateCallerOrRace(t *testing.T) {
	// Use time.Now().UTC() so Location() == time.UTC (causing EntityTimesUTC /
	// edgeTimesUTC to reuse the caller's map/slice) while still carrying a
	// monotonic clock reading that normalizeTimeUTC strips via Round(0).
	nowUTC := time.Now().UTC()
	origFieldSources := map[string]graph.FieldSource{
		"name": {Source: "cmdb", UpdatedAt: nowUTC, Confidence: 1},
	}
	origEntitySources := []graph.EntitySource{
		{Source: "cmdb", ObservedAt: nowUTC, StaleAt: nowUTC, Confidence: 1},
	}
	origEdgeFieldSources := map[string]graph.FieldSource{
		"weight": {Source: "cmdb", UpdatedAt: nowUTC, Confidence: 1},
	}
	origEdgeSources := []graph.EdgeSource{
		{Source: "cmdb", ObservedAt: nowUTC, Confidence: 1},
	}
	commit := graph.Commit{
		TenantID:  "tenant-a",
		ID:        "c-1",
		Version:   1,
		CreatedAt: nowUTC,
		Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{{
				ID:           "host:1",
				Kind:         "host",
				Fields:       map[string]any{"name": "a"},
				FieldSources: origFieldSources,
				Sources:      origEntitySources,
				CreatedAt:    nowUTC,
				UpdatedAt:    nowUTC,
			}},
			UpsertEdges: []graph.Edge{{
				ID:           "edge:1",
				Type:         "runs_on",
				From:         "svc:1",
				To:           "host:1",
				Fields:       map[string]any{"weight": float64(1)},
				FieldSources: origEdgeFieldSources,
				Sources:      origEdgeSources,
				CreatedAt:    nowUTC,
				UpdatedAt:    nowUTC,
			}},
		},
	}

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				norm, hash, err := NormalizeCommitForParquet(commit)
				if err != nil {
					errs <- err
					return
				}
				if hash == "" || len(norm.Mutations.UpsertEntities) != 1 || len(norm.Mutations.UpsertEdges) != 1 {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent NormalizeCommitForParquet failed: %v", err)
		}
	}

	// Verify caller-owned collections retained their original timestamps
	// (including monotonic reading) and were never mutated in place.
	if origFieldSources["name"].UpdatedAt != nowUTC {
		t.Fatal("caller entity FieldSources was mutated in place")
	}
	if origEntitySources[0].ObservedAt != nowUTC || origEntitySources[0].StaleAt != nowUTC {
		t.Fatal("caller entity Sources was mutated in place")
	}
	if origEdgeFieldSources["weight"].UpdatedAt != nowUTC {
		t.Fatal("caller edge FieldSources was mutated in place")
	}
	if origEdgeSources[0].ObservedAt != nowUTC {
		t.Fatal("caller edge Sources was mutated in place")
	}
}
