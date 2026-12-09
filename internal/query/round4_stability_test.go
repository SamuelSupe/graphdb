package query

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

// TestProp_Round4_LabelsFilterFindsLegacyFieldEvenWithScalarReservedIndex proves
// that filtering on "labels" does not route to a scalar index on __graphdb_labels
// that would miss entities storing legacy labels in fields.labels.
func TestProp_Round4_LabelsFilterFindsLegacyFieldEvenWithScalarReservedIndex(t *testing.T) {
	g := graph.New()
	if err := g.ApplyCommit(graph.Commit{
		ID:      "seed",
		Version: 1,
		Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{
				{ID: "doc:scalar-reserved", Kind: "document", Fields: graph.Fields{graph.ReservedLabelsField: "other"}},
				{ID: "doc:legacy-labels", Kind: "document", Fields: graph.Fields{"labels": "legacy"}},
			},
		},
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	req := Request{
		Op:    "match",
		Kind:  "document",
		Where: []Filter{{Field: "labels", Op: "eq", Value: "legacy"}},
		Limit: 10,
	}
	resp, err := Execute(g, req)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if len(resp.Results) != 1 || resp.Results[0].Entity.ID != "doc:legacy-labels" {
		t.Fatalf("results = %+v, want [doc:legacy-labels]", resp.Results)
	}
}

// TestProp_Round4_ContainsFoldLinearTimeNoDoS proves that pathological repeated-prefix
// ASCII needles execute in linear time rather than quadratic O(N*M) CPU DoS.
func TestProp_Round4_ContainsFoldLinearTimeNoDoS(t *testing.T) {
	haystack := strings.Repeat("a", 100_000)
	needle := strings.Repeat("A", 40_000) + "B"

	start := time.Now()
	if containsFold(haystack, needle) {
		t.Fatal("containsFold unexpectedly matched non-present needle")
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("containsFold took %v on 100KB pathological input (quadratic regression)", elapsed)
	}

	needleMatch := strings.Repeat("A", 40_000)
	if !containsFold(haystack, needleMatch) {
		t.Fatal("containsFold failed to match long case-insensitive ASCII needle")
	}
}

// TestProp_Round4_SortedPaginationSurvivesConcurrentInsertsBeforeCursor proves
// that when concurrent writes insert rows sorting before cursor.After between
// pages (advancing g.Version), match, neighbors, and traverse pagination do not
// drop remaining pages or return spurious invalidCursorAfter errors.
func TestProp_Round4_SortedPaginationSurvivesConcurrentInsertsBeforeCursor(t *testing.T) {
	g := graph.New()
	var seedEntities []graph.Entity
	var seedEdges []graph.Edge
	seedEntities = append(seedEntities, graph.Entity{ID: "hub:0", Kind: "hub"})
	for i := 10; i < 16; i++ {
		id := fmt.Sprintf("host:%03d", i)
		seedEntities = append(seedEntities, graph.Entity{
			ID:     id,
			Kind:   "host",
			Fields: graph.Fields{"rank": i},
		})
		seedEdges = append(seedEdges, graph.Edge{
			ID:   fmt.Sprintf("edge:%03d", i),
			From: "hub:0",
			To:   id,
			Type: "connects",
		})
	}
	if err := g.ApplyCommit(graph.Commit{
		ID:      "v1",
		Version: 1,
		Mutations: graph.Mutations{
			UpsertRelationTypes: []graph.RelationType{{Name: "connects", FromKind: "hub", ToKind: "host"}},
			UpsertEntities:      seedEntities,
			UpsertEdges:         seedEdges,
		},
	}); err != nil {
		t.Fatalf("commit v1: %v", err)
	}

	// Page 1 for sorted match, sorted neighbors, and sorted traverse (Limit=2).
	matchReq := Request{Op: "match", Kind: "host", Sort: []SortSpec{{Field: "rank"}}, Limit: 2}
	m1, err := Execute(g, matchReq)
	if err != nil || len(m1.Results) != 2 || m1.NextCursor == "" {
		t.Fatalf("match p1: len=%d cursor=%q err=%v", len(m1.Results), m1.NextCursor, err)
	}

	nbrReq := Request{Op: "neighbors", ID: "hub:0", Direction: "out", Sort: []SortSpec{{Field: "rank"}}, Limit: 2}
	n1, err := Execute(g, nbrReq)
	if err != nil || len(n1.Results) != 2 || n1.NextCursor == "" {
		t.Fatalf("neighbors p1: len=%d cursor=%q err=%v", len(n1.Results), n1.NextCursor, err)
	}

	travReq := Request{Op: "traverse", ID: "hub:0", Direction: "out", Depth: 1, Sort: []SortSpec{{Field: "end_id"}}, Limit: 2}
	t1, err := Execute(g, travReq)
	if err != nil || len(t1.Results) != 2 || t1.NextCursor == "" {
		t.Fatalf("traverse p1: len=%d cursor=%q err=%v", len(t1.Results), t1.NextCursor, err)
	}

	// Now commit 8 NEW entities & edges sorting BEFORE page 1's cursor.After!
	var newEntities []graph.Entity
	var newEdges []graph.Edge
	for i := 0; i < 8; i++ {
		id := fmt.Sprintf("host:%03d", i)
		newEntities = append(newEntities, graph.Entity{
			ID:     id,
			Kind:   "host",
			Fields: graph.Fields{"rank": i},
		})
		newEdges = append(newEdges, graph.Edge{
			ID:   fmt.Sprintf("edge:%03d", i),
			From: "hub:0",
			To:   id,
			Type: "connects",
		})
	}
	if err := g.ApplyCommit(graph.Commit{
		ID:        "v2",
		Version:   2,
		Mutations: graph.Mutations{UpsertEntities: newEntities, UpsertEdges: newEdges},
	}); err != nil {
		t.Fatalf("commit v2: %v", err)
	}

	// Page 2 MUST return the next 2 rows (host:012, host:013) with a non-empty NextCursor!
	matchReq.Cursor = m1.NextCursor
	m2, err := Execute(g, matchReq)
	if err != nil || len(m2.Results) != 2 || m2.Results[0].Entity.ID != "host:012" || m2.Results[1].Entity.ID != "host:013" || m2.NextCursor == "" {
		t.Fatalf("match p2 after concurrent inserts = %+v next=%q err=%v", m2.Results, m2.NextCursor, err)
	}

	nbrReq.Cursor = n1.NextCursor
	n2, err := Execute(g, nbrReq)
	if err != nil || len(n2.Results) != 2 || n2.Results[0].Entity.ID != "host:012" || n2.Results[1].Entity.ID != "host:013" || n2.NextCursor == "" {
		t.Fatalf("neighbors p2 after concurrent inserts = %+v next=%q err=%v", n2.Results, n2.NextCursor, err)
	}

	travReq.Cursor = t1.NextCursor
	t2, err := Execute(g, travReq)
	if err != nil || len(t2.Results) != 2 || pathEnd(*t2.Results[0].Path).ID != "host:012" || pathEnd(*t2.Results[1].Path).ID != "host:013" || t2.NextCursor == "" {
		t.Fatalf("traverse p2 after concurrent inserts = %+v next=%q err=%v", t2.Results, t2.NextCursor, err)
	}
}
