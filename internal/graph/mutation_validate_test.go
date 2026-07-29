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
