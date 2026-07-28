package graphdb

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestConditionalEntityMutationJSONContract(t *testing.T) {
	mutations := Mutations{ConditionalEntities: []ConditionalEntityMutation{{
		ID:   "urn:service:default:api",
		Kind: "service",
		Condition: &EntityCondition{Op: "or", Children: []EntityCondition{
			{Field: "last_report_at", Op: "exists", Value: false},
			{Field: "last_report_at", Op: "lt", Value: int64(200)},
		}},
		SetFields:      Fields{"last_report_at": int64(200), "entity_status": "online"},
		UnsetFields:    []string{"offline_at", "delete_at"},
		Source:         "kodo",
		SourcePriority: 100,
		Confidence:     1,
	}}}
	data, err := json.Marshal(mutations)
	if err != nil {
		t.Fatalf("marshal mutations: %v", err)
	}
	for _, expected := range []string{`"conditional_entities"`, `"condition"`, `"set_fields"`, `"unset_fields"`} {
		if !strings.Contains(string(data), expected) {
			t.Fatalf("payload %s does not contain %s", data, expected)
		}
	}
	var decoded Mutations
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal mutations: %v", err)
	}
	if len(decoded.ConditionalEntities) != 1 || decoded.ConditionalEntities[0].ID != "urn:service:default:api" {
		t.Fatalf("decoded mutations = %#v", decoded)
	}
}
