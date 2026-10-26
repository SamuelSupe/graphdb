package storage

import (
	"context"
	"testing"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestConditionalEntityCommitSkipsFalseConditionWithoutAdvancingVersion(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	first, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{
			ID: "service:api", Kind: "service", Fields: graph.Fields{"last_report_at": 200.0, "entity_status": "online"},
		}},
	}, CommitOptions{})
	if err != nil {
		t.Fatalf("seed entity: %v", err)
	}

	result, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{
		ConditionalEntities: []graph.ConditionalEntityMutation{{
			ID:        "service:api",
			Condition: &graph.EntityCondition{Field: "last_report_at", Op: "lte", Value: 100},
			SetFields: graph.Fields{"entity_status": "offline"},
			Source:    "kodo",
		}},
	}, CommitOptions{})
	if err != nil {
		t.Fatalf("conditional commit: %v", err)
	}
	if !result.Skipped || result.Version != first.Version {
		t.Fatalf("result = %#v, want skipped at version %d", result, first.Version)
	}
	entityGraph, _, err := store.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("load graph: %v", err)
	}
	if status := entityGraph.Entities.At("service:api").Fields["entity_status"]; status != "online" {
		t.Fatalf("false condition changed entity status to %#v", status)
	}
}

func TestConditionalEntityCommitReplaysFromCommitObject(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	writer := NewTenantStore(objects, "test")
	if _, err := writer.CommitWithReport(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{
			ID: "service:api", Kind: "service", Fields: graph.Fields{"last_report_at": 100.0, "entity_status": "online", "delete_at": 150.0},
		}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("seed entity: %v", err)
	}
	result, err := writer.CommitWithReport(ctx, "tenant-a", graph.Mutations{
		ConditionalEntities: []graph.ConditionalEntityMutation{{
			ID: "service:api",
			Condition: &graph.EntityCondition{Op: "and", Children: []graph.EntityCondition{
				{Field: "entity_status", Op: "eq", Value: "online"},
				{Field: "last_report_at", Op: "lte", Value: 100},
			}},
			SetFields:   graph.Fields{"entity_status": "offline", "delete_at": 200},
			UnsetFields: []string{"last_report_at"},
			Source:      "kodo",
		}},
	}, CommitOptions{})
	if err != nil {
		t.Fatalf("conditional commit: %v", err)
	}
	if result.Skipped || result.Version != 2 {
		t.Fatalf("result = %#v, want committed version 2", result)
	}

	cold := NewTenantStore(objects, "test")
	cold.InstanceID = writer.InstanceID
	replayed, manifest, err := cold.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("cold load: %v", err)
	}
	if manifest.Version != 2 {
		t.Fatalf("manifest version = %d, want 2", manifest.Version)
	}
	entity := replayed.Entities.At("service:api")
	if entity.Fields["entity_status"] != "offline" || entity.Fields["delete_at"] != float64(200) {
		t.Fatalf("replayed fields = %#v", entity.Fields)
	}
	if _, ok := entity.Fields["last_report_at"]; ok {
		t.Fatalf("replayed mutation did not unset last_report_at: %#v", entity.Fields)
	}
}
