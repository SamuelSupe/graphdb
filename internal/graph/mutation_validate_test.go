package graph

import (
	"errors"
	"testing"
)

func TestValidateMutationRelationReferences(t *testing.T) {
	g := New()
	g.RelationTypes["existing"] = RelationType{
		Name:           "existing",
		Directed:       true,
		AllowCrossKind: true,
	}

	tests := []struct {
		name      string
		mutations Mutations
		wantType  string
	}{
		{
			name: "existing relation",
			mutations: Mutations{UpsertEdges: []Edge{{
				ID: "existing-edge", Type: "existing", From: "host:a", To: "host:b",
			}}},
		},
		{
			name: "relation declared in same batch",
			mutations: Mutations{
				UpsertRelationTypes: []RelationType{{
					Name: "links", Directed: true, AllowCrossKind: true,
				}},
				UpsertEdges: []Edge{{
					ID: "new-edge", Type: "links", From: "host:a", To: "host:b",
				}},
			},
		},
		{
			name: "relation deleted then recreated",
			mutations: Mutations{
				DeleteRelationTypes: []string{"existing"},
				UpsertRelationTypes: []RelationType{{
					Name: "existing", Directed: true, AllowCrossKind: true,
				}},
				UpsertEdges: []Edge{{
					ID: "recreated-edge", Type: "existing", From: "host:a", To: "host:b",
				}},
			},
		},
		{
			name: "missing relation",
			mutations: Mutations{UpsertEdges: []Edge{{
				ID: "missing-edge", Type: "links", From: "host:a", To: "host:b",
			}}},
			wantType: "links",
		},
		{
			name: "relation deleted",
			mutations: Mutations{
				DeleteRelationTypes: []string{"existing"},
				UpsertEdges: []Edge{{
					ID: "deleted-edge", Type: "existing", From: "host:a", To: "host:b",
				}},
			},
			wantType: "existing",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := g.ValidateMutationRelationReferences(test.mutations)
			if test.wantType == "" {
				if err != nil {
					t.Fatalf("validate relation references: %v", err)
				}
				return
			}
			var missing *MissingRelationTypeError
			if !errors.As(err, &missing) {
				t.Fatalf("error = %v, want MissingRelationTypeError", err)
			}
			if missing.RelationType != test.wantType {
				t.Fatalf("missing relation type = %q, want %q", missing.RelationType, test.wantType)
			}
		})
	}
}

func TestRelationTypeCatalogCanAdvanceWithoutGraphData(t *testing.T) {
	catalog, err := NewRelationTypeCatalog([]RelationType{{
		Name: "existing", Directed: true, AllowCrossKind: true,
	}})
	if err != nil {
		t.Fatalf("new relation type catalog: %v", err)
	}
	clone := catalog.Clone()
	if err := clone.ApplyMutations(Mutations{
		DeleteRelationTypes: []string{"existing"},
		UpsertRelationTypes: []RelationType{{
			Name: "replacement", Directed: true, AllowCrossKind: true,
		}},
	}); err != nil {
		t.Fatalf("apply catalog mutations: %v", err)
	}
	if catalog.Len() != 1 || clone.Len() != 1 {
		t.Fatalf("catalog sizes = original %d clone %d, want 1 and 1", catalog.Len(), clone.Len())
	}
	if err := clone.ValidateMutationReferences(Mutations{UpsertEdges: []Edge{{
		ID: "edge:new", Type: "replacement", From: "host:a", To: "host:b",
	}}}); err != nil {
		t.Fatalf("validate replacement relation: %v", err)
	}
	var missing *MissingRelationTypeError
	err = clone.ValidateMutationReferences(Mutations{UpsertEdges: []Edge{{
		ID: "edge:old", Type: "existing", From: "host:a", To: "host:b",
	}}})
	if !errors.As(err, &missing) || missing.RelationType != "existing" {
		t.Fatalf("validate removed relation error = %v", err)
	}
}

func TestMutationsNeedRelationValidation(t *testing.T) {
	if MutationsNeedRelationValidation(Mutations{UpsertEntities: []Entity{{ID: "host:a", Kind: "host"}}}) {
		t.Fatal("entity-only mutation unexpectedly requires relation validation")
	}
	if !MutationsNeedRelationValidation(Mutations{UpsertEdges: []Edge{{ID: "edge:a"}}}) {
		t.Fatal("edge mutation should require relation validation")
	}
}
