package graph

import "testing"

// TestProp_Round7_DeletingStandardRelationTypesSurvivesSnapshotRoundTrip verifies P0-R7-22:
//  1. Deleting 1 or ALL 5 standard relation types and taking Snapshot() -> FromSnapshot()
//     MUST NOT resurrect deleted standard relation types and MUST preserve ContentHash().
//  2. Shorthand callers passing Snapshot{RelationTypes: nil} still receive StandardRelationTypes().
func TestProp_Round7_DeletingStandardRelationTypesSurvivesSnapshotRoundTrip(t *testing.T) {
	// Subcase 1: delete a single standard relation type ("connects_to").
	g1 := New()
	if err := g1.ApplyCommit(Commit{
		Version: 1,
		Mutations: Mutations{
			DeleteRelationTypes: []string{"connects_to"},
			UpsertEntities:      []Entity{{ID: "host:1", Kind: "host"}},
		},
	}); err != nil {
		t.Fatalf("ApplyCommit delete connects_to: %v", err)
	}
	h1Before, err := g1.ContentHash()
	if err != nil {
		t.Fatalf("ContentHash before: %v", err)
	}
	snap1 := g1.Snapshot()
	if snap1.RelationTypes == nil {
		t.Fatal("Snapshot().RelationTypes should be non-nil")
	}
	rebuilt1, err := FromSnapshot(snap1)
	if err != nil {
		t.Fatalf("FromSnapshot(snap1): %v", err)
	}
	if _, resurrected := rebuilt1.RelationTypes["connects_to"]; resurrected {
		t.Fatal("deleted standard relation type connects_to was resurrected by FromSnapshot")
	}
	h1After, err := rebuilt1.ContentHash()
	if err != nil {
		t.Fatalf("ContentHash after: %v", err)
	}
	if h1Before != h1After {
		t.Fatalf("ContentHash mismatch after snapshot round-trip: before=%s after=%s", h1Before, h1After)
	}

	// Subcase 2: delete ALL 5 standard relation types -> empty non-nil RelationTypes slice.
	g2 := New()
	allStd := make([]string, 0, len(StandardRelationTypes()))
	for _, rt := range StandardRelationTypes() {
		allStd = append(allStd, rt.Name)
	}
	if err := g2.ApplyCommit(Commit{
		Version:   1,
		Mutations: Mutations{DeleteRelationTypes: allStd},
	}); err != nil {
		t.Fatalf("ApplyCommit delete all standard relation types: %v", err)
	}
	if len(g2.RelationTypes) != 0 {
		t.Fatalf("expected 0 relation types after deleting all standard types, got %d", len(g2.RelationTypes))
	}
	h2Before, err := g2.ContentHash()
	if err != nil {
		t.Fatalf("ContentHash g2 before: %v", err)
	}
	snap2 := g2.Snapshot()
	if snap2.RelationTypes == nil || len(snap2.RelationTypes) != 0 {
		t.Fatalf("expected non-nil empty RelationTypes in snap2, got %#v", snap2.RelationTypes)
	}
	rebuilt2, err := FromSnapshot(snap2)
	if err != nil {
		t.Fatalf("FromSnapshot(snap2): %v", err)
	}
	if len(rebuilt2.RelationTypes) != 0 {
		t.Fatalf("expected 0 relation types after FromSnapshot(empty non-nil), got %d: %v", len(rebuilt2.RelationTypes), rebuilt2.RelationTypes)
	}
	h2After, err := rebuilt2.ContentHash()
	if err != nil {
		t.Fatalf("ContentHash g2 after: %v", err)
	}
	if h2Before != h2After {
		t.Fatalf("ContentHash mismatch for zero-relation-type snapshot: before=%s after=%s", h2Before, h2After)
	}

	// Subcase 3: shorthand nil RelationTypes still seeds StandardRelationTypes().
	shorthand, err := FromSnapshot(Snapshot{
		Version:  1,
		Entities: []Entity{{ID: "host:a", Kind: "host"}, {ID: "host:b", Kind: "host"}},
		Edges:    []Edge{{ID: "e1", Type: "connects_to", From: "host:a", To: "host:b"}},
	})
	if err != nil {
		t.Fatalf("FromSnapshot(nil RelationTypes): %v", err)
	}
	if _, ok := shorthand.RelationTypes["connects_to"]; !ok {
		t.Fatal("expected nil RelationTypes shorthand to preserve StandardRelationTypes()")
	}
}
