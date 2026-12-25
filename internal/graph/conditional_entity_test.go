package graph

import (
	"strings"
	"testing"
	"time"
)

func TestConditionalEntityLifecycleMutations(t *testing.T) {
	g := lifecycleTestGraph(t)

	touch := ConditionalEntityMutation{
		ID:   "service:api",
		Kind: "service",
		Condition: &EntityCondition{Op: "or", Children: []EntityCondition{
			{Field: "last_report_at", Op: "exists", Value: false},
			{Field: "last_report_at", Op: "lt", Value: 200},
		}},
		SetFields: Fields{
			"last_report_at": 200,
			"entity_status":  "online",
		},
		UnsetFields: []string{"offline_at", "delete_at"},
		Source:      "kodo",
		SourceRank:  100,
		Confidence:  1,
	}
	if err := g.ApplyCommit(Commit{ID: "touch", Version: 2, CreatedAt: time.Unix(200, 0), Mutations: Mutations{
		ConditionalEntities: []ConditionalEntityMutation{touch},
	}}); err != nil {
		t.Fatalf("touch lifecycle: %v", err)
	}
	entity := g.Entities.At("service:api")
	if entity.Fields["last_report_at"] != float64(200) || entity.Fields["entity_status"] != "online" {
		t.Fatalf("touched lifecycle fields = %#v", entity.Fields)
	}
	if _, ok := entity.Fields["offline_at"]; ok {
		t.Fatalf("offline_at was not unset: %#v", entity.Fields)
	}
	if _, ok := entity.Fields["delete_at"]; ok {
		t.Fatalf("delete_at was not unset: %#v", entity.Fields)
	}

	staleOffline := ConditionalEntityMutation{
		ID: "service:api",
		Condition: &EntityCondition{Op: "and", Children: []EntityCondition{
			{Field: "entity_status", Op: "eq", Value: "online"},
			{Field: "last_report_at", Op: "lte", Value: 150},
			{Field: "lifecycle_managed", Op: "eq", Value: true},
		}},
		SetFields: Fields{"entity_status": "offline", "offline_at": 300, "delete_at": 500},
		Source:    "kodo",
	}
	if err := g.ApplyCommit(Commit{ID: "stale-offline", Version: 3, Mutations: Mutations{
		ConditionalEntities: []ConditionalEntityMutation{staleOffline},
	}}); err != nil {
		t.Fatalf("stale offline mutation: %v", err)
	}
	if status := g.Entities.At("service:api").Fields["entity_status"]; status != "online" {
		t.Fatalf("stale offline mutation changed status to %#v", status)
	}

	offline := staleOffline
	offline.Condition = &EntityCondition{Op: "and", Children: []EntityCondition{
		{Field: "entity_status", Op: "eq", Value: "online"},
		{Field: "last_report_at", Op: "lte", Value: 200},
		{Field: "lifecycle_managed", Op: "eq", Value: true},
	}}
	if err := g.ApplyCommit(Commit{ID: "offline", Version: 4, Mutations: Mutations{
		ConditionalEntities: []ConditionalEntityMutation{offline},
	}}); err != nil {
		t.Fatalf("offline mutation: %v", err)
	}
	entity = g.Entities.At("service:api")
	if entity.Fields["entity_status"] != "offline" || entity.Fields["delete_at"] != float64(500) {
		t.Fatalf("offline lifecycle fields = %#v", entity.Fields)
	}

	deleteExpired := ConditionalEntityMutation{
		ID:     "service:api",
		Delete: true,
		Condition: &EntityCondition{Op: "and", Children: []EntityCondition{
			{Field: "entity_status", Op: "eq", Value: "offline"},
			{Field: "delete_at", Op: "lte", Value: 500},
			{Field: "lifecycle_managed", Op: "eq", Value: true},
		}},
	}
	if err := g.ApplyCommit(Commit{ID: "delete", Version: 5, Mutations: Mutations{
		ConditionalEntities: []ConditionalEntityMutation{deleteExpired},
	}}); err != nil {
		t.Fatalf("delete expired entity: %v", err)
	}
	if _, ok := g.Entities.Get("service:api"); ok {
		t.Fatal("expired service was not deleted")
	}
	if g.Edges.Len() != 0 {
		t.Fatalf("incident edges were not deleted: %#v", g.Edges)
	}
}

func TestConditionalEntityMutationUsesCurrentStateWithinCommit(t *testing.T) {
	g := lifecycleTestGraph(t)
	err := g.ApplyCommit(Commit{ID: "race", Version: 2, Mutations: Mutations{
		ConditionalEntities: []ConditionalEntityMutation{
			{
				ID:        "service:api",
				Condition: &EntityCondition{Field: "last_report_at", Op: "lt", Value: 200},
				SetFields: Fields{"last_report_at": 200, "entity_status": "online"},
				Source:    "kodo",
			},
			{
				ID: "service:api",
				Condition: &EntityCondition{Op: "and", Children: []EntityCondition{
					{Field: "entity_status", Op: "eq", Value: "online"},
					{Field: "last_report_at", Op: "lte", Value: 150},
				}},
				SetFields: Fields{"entity_status": "offline"},
				Source:    "kodo",
			},
		},
	}})
	if err != nil {
		t.Fatalf("apply ordered conditional mutations: %v", err)
	}
	entity := g.Entities.At("service:api")
	if entity.Fields["last_report_at"] != float64(200) || entity.Fields["entity_status"] != "online" {
		t.Fatalf("later condition did not observe current state: %#v", entity.Fields)
	}
}

func TestConditionalEntityPatchRunsBeforeDeleteSoNewReportWins(t *testing.T) {
	g := lifecycleTestGraph(t)
	err := g.ApplyCommit(Commit{ID: "delete-touch-race", Version: 2, Mutations: Mutations{
		ConditionalEntities: []ConditionalEntityMutation{
			{
				ID:     "service:api",
				Delete: true,
				Condition: &EntityCondition{Op: "and", Children: []EntityCondition{
					{Field: "entity_status", Op: "eq", Value: "offline"},
					{Field: "delete_at", Op: "lte", Value: 180},
				}},
			},
			{
				ID:        "service:api",
				Condition: &EntityCondition{Field: "last_report_at", Op: "lt", Value: 200},
				SetFields: Fields{"last_report_at": 200, "entity_status": "online"},
				UnsetFields: []string{
					"offline_at",
					"delete_at",
				},
				Source: "kodo",
			},
		},
	}})
	if err != nil {
		t.Fatalf("apply delete/touch race: %v", err)
	}
	entity, ok := g.Entities.Get("service:api")
	if !ok {
		t.Fatal("newer report lost to conditional delete")
	}
	if entity.Fields["entity_status"] != "online" || entity.Fields["last_report_at"] != float64(200) {
		t.Fatalf("lifecycle fields = %#v", entity.Fields)
	}
}

func TestConditionalEntityMutationValidationIsAtomic(t *testing.T) {
	g := lifecycleTestGraph(t)
	err := g.ApplyCommit(Commit{ID: "invalid", Version: 2, Mutations: Mutations{
		ConditionalEntities: []ConditionalEntityMutation{
			{
				ID:        "service:api",
				Condition: &EntityCondition{Field: "entity_status", Op: "eq", Value: "offline"},
				SetFields: Fields{"entity_status": "online"},
			},
			{
				ID:        "service:api",
				Condition: &EntityCondition{Field: "entity_status", Op: "unsupported", Value: "online"},
				SetFields: Fields{"entity_status": "offline"},
			},
		},
	}})
	if err == nil || !strings.Contains(err.Error(), "unsupported operator") {
		t.Fatalf("error = %v, want unsupported operator", err)
	}
	if g.Version != 1 || g.Entities.At("service:api").Fields["entity_status"] != "offline" {
		t.Fatalf("invalid commit changed graph: version=%d entity=%#v", g.Version, g.Entities.At("service:api"))
	}
}

func lifecycleTestGraph(t *testing.T) *Graph {
	t.Helper()
	g := New()
	err := g.ApplyCommit(Commit{ID: "seed", Version: 1, Mutations: Mutations{
		UpsertCITypes: []CIType{{
			Name: "service",
			Fields: map[string]FieldSpec{
				"entity_status":     {Type: "string", Indexed: true},
				"lifecycle_managed": {Type: "bool", Indexed: true},
				"last_report_at":    {Type: "number", Indexed: true},
				"offline_at":        {Type: "number"},
				"delete_at":         {Type: "number", Indexed: true},
			},
		}, {Name: "host"}},
		UpsertRelationTypes: []RelationType{{
			Name: "contains", FromKind: "host", ToKind: "service", Directed: true, Cardinality: ManyToMany,
		}},
		UpsertEntities: []Entity{
			{ID: "host:a", Kind: "host"},
			{ID: "service:api", Kind: "service", Fields: Fields{
				"entity_status": "offline", "lifecycle_managed": true, "last_report_at": 100,
				"offline_at": 120, "delete_at": 180,
			}},
		},
		UpsertEdges: []Edge{{Type: "contains", From: "host:a", To: "service:api"}},
	}})
	if err != nil {
		t.Fatalf("seed lifecycle graph: %v", err)
	}
	return g
}

func TestConditionalEntityChronologicalTimestampsAndTypeSafety(t *testing.T) {
	if !compareConditionalValues("2026-07-25T10:00:00.500Z", "2026-07-25T10:00:00Z", "gt") {
		t.Fatal("expected fractional-second RFC3339 timestamp after whole-second timestamp")
	}
	if compareConditionalValues("2026-07-25T10:00:00Z", "2026-07-25T10:00:00.500Z", "gt") {
		t.Fatal("whole-second RFC3339 timestamp falsely ordered after sub-second timestamp")
	}
	if compareConditionalValues(10, "2", "lt") {
		t.Fatal("mismatched int vs string comparison must not fall back to lexicographical fmt.Sprint")
	}
	mutations, _, err := ApplySourcePolicy(Mutations{
		ConditionalEntities: []ConditionalEntityMutation{{
			ID:        "service:api",
			Kind:      "service",
			Source:    "cmdb",
			Condition: &EntityCondition{Field: "entity_status", Op: "eq", Value: "offline"},
			SetFields: Fields{"alias_status": "retired"},
		}},
	}, SourcePolicy{
		Sources:         []SourcePolicyItem{{Name: "cmdb", Priority: 50}},
		FieldAliases:    []FieldAliasRule{{Source: "cmdb", Kind: "service", Aliases: map[string]string{"alias_status": "entity_status"}}},
		FieldPriorities: []FieldPriorityRule{{Source: "cmdb", Kind: "service", Fields: map[string]int{"entity_status": 90}}},
	})
	if err != nil {
		t.Fatalf("ApplySourcePolicy: %v", err)
	}
	got := mutations.ConditionalEntities[0]
	if got.SetFields["entity_status"] != "retired" || got.FieldPriorities["entity_status"] != 90 {
		t.Fatalf("source policy aliases/field priorities not applied: %+v", got)
	}
}

func TestApplySourcePolicyConditionalEntityAliasesDeterministic(t *testing.T) {
	policy := SourcePolicy{
		Sources: []SourcePolicyItem{{Name: "cmdb", Priority: 50}},
		FieldAliases: []FieldAliasRule{{
			Source: "cmdb",
			Kind:   "service",
			Aliases: map[string]string{
				"a_status": "entity_status",
				"z_status": "entity_status",
				"a_unset":  "offline_at",
				"z_unset":  "offline_at",
			},
		}},
		FieldPriorities: []FieldPriorityRule{{
			Source: "cmdb",
			Kind:   "service",
			Fields: map[string]int{"entity_status": 90},
		}},
	}
	for i := 0; i < 100; i++ {
		mutations, _, err := ApplySourcePolicy(Mutations{
			ConditionalEntities: []ConditionalEntityMutation{{
				ID:        "service:api",
				Kind:      "service",
				Source:    "cmdb",
				Condition: &EntityCondition{Field: "entity_status", Op: "eq", Value: "offline"},
				SetFields: Fields{
					"z_status": "from_z",
					"a_status": "from_a",
				},
				UnsetFields: []string{" a_unset ", "z_unset"},
			}},
		}, policy)
		if err != nil {
			t.Fatalf("iteration %d ApplySourcePolicy: %v", i, err)
		}
		got := mutations.ConditionalEntities[0]
		if got.SetFields["entity_status"] != "from_a" || len(got.SetFields) != 1 {
			t.Fatalf("iteration %d non-deterministic alias resolution: %+v", i, got.SetFields)
		}
		if got.FieldPriorities["entity_status"] != 90 {
			t.Fatalf("iteration %d missing field priority: %+v", i, got.FieldPriorities)
		}
		if len(got.UnsetFields) != 1 || got.UnsetFields[0] != "offline_at" {
			t.Fatalf("iteration %d unset_fields = %#v, want [offline_at]", i, got.UnsetFields)
		}
	}

	// Explicit canonical field must win over aliases regardless of map order.
	for i := 0; i < 50; i++ {
		mutations, _, err := ApplySourcePolicy(Mutations{
			ConditionalEntities: []ConditionalEntityMutation{{
				ID:        "service:api",
				Kind:      "service",
				Source:    "cmdb",
				Condition: &EntityCondition{Field: "entity_status", Op: "eq", Value: "offline"},
				SetFields: Fields{
					"a_status":      "from_a",
					"entity_status": "canonical",
					"z_status":      "from_z",
				},
			}},
		}, policy)
		if err != nil {
			t.Fatalf("iteration %d canonical ApplySourcePolicy: %v", i, err)
		}
		got := mutations.ConditionalEntities[0]
		if got.SetFields["entity_status"] != "canonical" || len(got.SetFields) != 1 {
			t.Fatalf("iteration %d canonical lost to alias: %+v", i, got.SetFields)
		}
	}
}
