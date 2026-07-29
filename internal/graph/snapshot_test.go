package graph

import (
	"errors"
	"testing"
)

func TestSnapshotPersistsIndexes(t *testing.T) {
	g := New()
	if err := g.ApplyCommit(Commit{
		ID:      "seed",
		Version: 1,
		Mutations: Mutations{
			UpsertCITypes: []CIType{{
				Name: "host",
				Fields: map[string]FieldSpec{
					"hostname": {Type: "string", Indexed: true},
				},
				IdentityKeys: []IdentityKey{{Name: "hostname", Fields: []string{"hostname"}}},
			}},
			UpsertEntities: []Entity{{ID: "host:a", Kind: "host", Fields: Fields{"hostname": "app-01"}}},
		},
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	snapshot := g.Snapshot()
	if snapshot.Index == nil {
		t.Fatal("snapshot missing persistent index")
	}
	loaded, err := FromSnapshot(snapshot)
	if err != nil {
		t.Fatalf("from snapshot: %v", err)
	}
	matches := loaded.MatchEntities("host", Fields{"hostname": "app-01"})
	if len(matches) != 1 || matches[0].ID != "host:a" {
		t.Fatalf("indexed snapshot match = %#v", matches)
	}
}

func TestFromSnapshotRejectsCardinalityViolations(t *testing.T) {
	_, err := FromSnapshot(Snapshot{
		Version: 1,
		RelationTypes: []RelationType{{
			Name:        "works_at",
			FromKind:    "person",
			ToKind:      "company",
			Directed:    true,
			Cardinality: ManyToOne,
		}},
		Entities: []Entity{
			{ID: "person:alice", Kind: "person"},
			{ID: "company:one", Kind: "company"},
			{ID: "company:two", Kind: "company"},
		},
		Edges: []Edge{
			{Type: "works_at", From: "person:alice", To: "company:one"},
			{Type: "works_at", From: "person:alice", To: "company:two"},
		},
	})
	if err == nil {
		t.Fatal("expected snapshot cardinality violation")
	}
}

func TestFromSnapshotRebuildsAuthoritativeIndexes(t *testing.T) {
	loaded, err := FromSnapshot(Snapshot{
		Version: 1,
		CITypes: []CIType{{
			Name:   "host",
			Fields: map[string]FieldSpec{"hostname": {Type: "string", Indexed: true}},
		}},
		Entities: []Entity{{
			ID: "host:app-01", Kind: "host", Fields: Fields{"hostname": "app-01"},
		}},
		Index: &IndexSnapshot{
			Version: 1,
			Field: map[string]map[string]map[string][]string{
				"host": {"hostname": {"s:stale": {"host:app-01"}}},
			},
			Out:      map[string][]string{},
			In:       map[string][]string{},
			Identity: map[string]map[string]string{},
		},
	})
	if err != nil {
		t.Fatalf("from snapshot: %v", err)
	}
	matches := loaded.MatchEntities("host", Fields{"hostname": "app-01"})
	if len(matches) != 1 || matches[0].ID != "host:app-01" {
		t.Fatalf("snapshot loaded stale embedded index: %#v", matches)
	}
}

func TestFromSnapshotRepairDropsOnlyEdgesWithMissingRelationTypes(t *testing.T) {
	snapshot := Snapshot{
		Version: 4,
		Entities: []Entity{
			{ID: "host:a", Kind: "host"},
			{ID: "host:b", Kind: "host"},
		},
		Edges: []Edge{
			{Type: "links", From: "host:a", To: "host:b"},
			{Type: "runs_on", From: "host:a", To: "host:b"},
		},
	}
	if _, err := FromSnapshot(snapshot); err == nil {
		t.Fatal("invalid snapshot loaded successfully")
	} else {
		var missingRelationType *MissingRelationTypeError
		if !errors.As(err, &missingRelationType) || missingRelationType.RelationType != "links" {
			t.Fatalf("error = %v, want missing links relation type", err)
		}
	}

	repaired, dropped, err := FromSnapshotDroppingMissingRelationTypeEdges(snapshot)
	if err != nil {
		t.Fatalf("repair snapshot: %v", err)
	}
	if repaired.Version != 4 || len(repaired.Entities) != 2 || len(repaired.Edges) != 1 {
		t.Fatalf("repaired graph = %#v", repaired)
	}
	if len(dropped) != 1 || dropped[0].Type != "links" {
		t.Fatalf("dropped edges = %#v", dropped)
	}
	for _, edge := range repaired.Edges {
		if edge.Type != "runs_on" {
			t.Fatalf("unexpected retained edge = %#v", edge)
		}
	}
}
