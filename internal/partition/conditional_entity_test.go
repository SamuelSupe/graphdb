package partition

import (
	"context"
	"testing"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

func TestPartitionConditionalEntityPatchAndDeleteWithIncidentEdges(t *testing.T) {
	ctx := context.Background()
	engine, remote := newLocalGraph(t)

	// Seed schema + two entities across partitions connected by an edge.
	if _, err := engine.Submit(ctx, CommitRequest{
		IdempotencyKey: "schema",
		Mutations: graph.Mutations{
			UpsertCITypes:       []graph.CIType{{Name: "host"}, {Name: "service"}},
			UpsertRelationTypes: []graph.RelationType{{Name: "runs", FromKind: "host", ToKind: "service", Directed: true}},
		},
	}); err != nil {
		t.Fatalf("seed schema: %v", err)
	}
	if _, err := engine.Submit(ctx, CommitRequest{
		IdempotencyKey: "seed",
		Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{
				{ID: "host:alpha", Kind: "host", Fields: graph.Fields{"status": "online", "rev": 1}},
				{ID: "service:web", Kind: "service", Fields: graph.Fields{"tier": "frontend"}},
			},
			UpsertEdges: []graph.Edge{
				{Type: "runs", From: "host:alpha", To: "service:web"},
			},
		},
	}); err != nil {
		t.Fatalf("seed partitioned graph: %v", err)
	}

	// Standalone conditional patch on partitioned tenant must load and mutate the entity.
	if _, err := engine.Submit(ctx, CommitRequest{
		IdempotencyKey: "patch-alpha",
		Mutations: graph.Mutations{
			ConditionalEntities: []graph.ConditionalEntityMutation{{
				ID:        "host:alpha",
				Condition: &graph.EntityCondition{Field: "status", Op: "eq", Value: "online"},
				SetFields: graph.Fields{"status": "draining", "rev": 2},
			}},
		},
	}); err != nil {
		t.Fatalf("conditional patch on partitioned tenant: %v", err)
	}

	desc, err := remote.Describe(ctx, engine.Home, engine.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	lookup := &Lookup{View: View{Remote: remote, Graph: desc}}
	patched, found, err := lookup.GetEntity(ctx, "host:alpha", nil)
	if err != nil || !found || patched.Fields["status"] != "draining" {
		t.Fatalf("patched entity = %+v, found=%v, err=%v", patched, found, err)
	}

	// Conditional delete must remove both the entity and its cross-partition incident edges.
	if _, err := engine.Submit(ctx, CommitRequest{
		IdempotencyKey: "delete-alpha",
		Mutations: graph.Mutations{
			ConditionalEntities: []graph.ConditionalEntityMutation{{
				ID:        "host:alpha",
				Condition: &graph.EntityCondition{Field: "status", Op: "eq", Value: "draining"},
				Delete:    true,
			}},
		},
	}); err != nil {
		t.Fatalf("conditional delete on partitioned tenant: %v", err)
	}

	afterDesc, err := remote.Describe(ctx, engine.Home, engine.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	if afterDesc.EntityCount != 1 || afterDesc.EdgeCount != 0 {
		t.Fatalf("after conditional delete: entities=%d edges=%d, want 1 and 0", afterDesc.EntityCount, afterDesc.EdgeCount)
	}
	afterLookup := &Lookup{View: View{Remote: remote, Graph: afterDesc}}
	if _, found, err := afterLookup.GetEntity(ctx, "host:alpha", nil); err != nil || found {
		t.Fatalf("deleted entity still found=%v err=%v", found, err)
	}
	inEdges, ok, err := afterLookup.InEdges(ctx, "service:web", nil)
	if err != nil || !ok || len(inEdges) != 0 {
		t.Fatalf("dangling incident edges remained on target partition: edges=%+v ok=%v err=%v", inEdges, ok, err)
	}
}
