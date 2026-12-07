package graph

import (
	"encoding/json"
	"math"
	"reflect"
	"testing"
)

func TestPartitionEntityReferencesAllowsPartialUpsertWithRequiredFields(t *testing.T) {
	g := New()
	if err := g.ApplyCommit(Commit{
		ID:      "c1",
		Version: 1,
		Mutations: Mutations{
			UpsertCITypes: []CIType{{
				Name: "host",
				Fields: map[string]FieldSpec{
					"hostname": {Type: "string", Required: true, Unique: true},
					"env":      {Type: "string", Default: "prod", Unique: true},
				},
			}},
		},
	}); err != nil {
		t.Fatalf("seed ci type: %v", err)
	}
	// Partial update omitting already-populated required "hostname" must succeed during planning.
	entity, refs, err := g.PartitionEntityReferences(Entity{
		ID:     "h1",
		Kind:   "host",
		Fields: Fields{"owner": "sre"},
	}, true)
	if err != nil {
		t.Fatalf("PartitionEntityReferences partial upsert failed: %v", err)
	}
	if entity.Fields["env"] != "prod" {
		t.Fatalf("expected default env=prod during reference planning, got %#v", entity.Fields["env"])
	}
	if len(refs) == 0 {
		t.Fatalf("expected default unique field reference to be discovered, got none")
	}
}

func TestNormalizeFieldsFloat32MatchesJSONShortestDecimal(t *testing.T) {
	in := Fields{
		"f": float32(0.1),
		"s": []float32{0.1, 1.5},
	}
	got, err := normalizeFields(in)
	if err != nil {
		t.Fatalf("normalizeFields: %v", err)
	}
	want, err := normalizeFieldsWithJSON(in)
	if err != nil {
		t.Fatalf("normalizeFieldsWithJSON: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("float32 normalizeFields mismatch: got=%#v want=%#v", got, want)
	}
}

func TestSchemaValidationRejectsBadJSONNumberAndNonJSONTypes(t *testing.T) {
	cases := []FieldSpec{
		{Type: "number", Default: json.Number("NaN")},
		{Type: "number", Default: json.Number("bad")},
		{Type: "number", Enum: []any{json.Number("Inf")}},
		{Type: "any", Default: make(chan int)},
		{Type: "any", Default: map[string]float64{"x": math.NaN()}},
	}
	for i, spec := range cases {
		_, err := normalizeCIType(CIType{
			Name:   "host",
			Fields: map[string]FieldSpec{"bad": spec},
		})
		if err == nil {
			t.Fatalf("case %d: expected schema validation error for %#v", i, spec)
		}
	}
	if _, ok := ScalarIndexKey(json.Number("NaN")); ok {
		t.Fatal("ScalarIndexKey accepted json.Number(NaN)")
	}
	if valueMatchesType(json.Number("bad"), "number") {
		t.Fatal("valueMatchesType accepted invalid json.Number")
	}
}

func TestEntityUnmarshalJSONTreatsNullLabelsAsAbsent(t *testing.T) {
	var e Entity
	if err := json.Unmarshal([]byte(`{"id":"e1","kind":"host","labels":null}`), &e); err != nil {
		t.Fatalf("UnmarshalJSON with null labels: %v", err)
	}
	if _, exists := e.Fields[ReservedLabelsField]; exists {
		t.Fatalf("null labels unexpectedly created fields.%s: %#v", ReservedLabelsField, e.Fields)
	}
	var e2 Entity
	if err := json.Unmarshal([]byte(`{"id":"e2","kind":"host","fields":{"__graphdb_labels":["prod"]},"labels":null}`), &e2); err != nil {
		t.Fatalf("UnmarshalJSON with null labels and existing reserved field: %v", err)
	}
	if labels := EntityLabels(e2); !reflect.DeepEqual(labels, []string{"prod"}) {
		t.Fatalf("expected existing labels [prod], got %v", labels)
	}
}
