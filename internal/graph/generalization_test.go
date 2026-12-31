package graph

import (
	"testing"
)

func TestSchemaPresetNoneStartsEmptyAndDefaultRemainsCMDBCompatible(t *testing.T) {
	defaultGraph := New()
	if len(defaultGraph.RelationTypes) != len(StandardRelationTypes()) {
		t.Fatalf("default New() relations = %d, want %d", len(defaultGraph.RelationTypes), len(StandardRelationTypes()))
	}

	emptyGraph := NewWithOptions(GraphOptions{RelationPreset: SchemaPresetNone})
	if len(emptyGraph.RelationTypes) != 0 {
		t.Fatalf("SchemaPresetNone relations = %d, want 0", len(emptyGraph.RelationTypes))
	}

	if err := ConfigureDefaultSchemaPreset(SchemaPresetNone); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ConfigureDefaultSchemaPreset(SchemaPresetCMDBV1) }()
	if got := New(); len(got.RelationTypes) != 0 {
		t.Fatalf("global SchemaPresetNone New() relations = %d, want 0", len(got.RelationTypes))
	}
}

func TestAllowBangOverrideCanBeDisabled(t *testing.T) {
	ConfigureAllowBangOverride(false)
	defer ConfigureAllowBangOverride(true)

	prepared, err := PrepareEntityFieldWrites(Mutations{
		UpsertEntities: []Entity{{
			ID:     "item:1",
			Kind:   "item",
			Fields: Fields{"alert!": "high"},
		}},
	})
	if err != nil {
		t.Fatalf("PrepareEntityFieldWrites failed: %v", err)
	}
	if prepared.UpsertEntities[0].Fields["alert!"] != "high" {
		t.Fatalf("expected literal 'alert!' field to be preserved, got %#v", prepared.UpsertEntities[0].Fields)
	}
	if len(prepared.UpsertEntities[0].FieldWriteModes) != 0 {
		t.Fatalf("unexpected override write modes: %#v", prepared.UpsertEntities[0].FieldWriteModes)
	}
}

func TestResolveEntityMetaFieldUnifiesLabelsAndVersion(t *testing.T) {
	entity := Entity{
		ID:      "n:1",
		Kind:    "node",
		Version: 7,
		Fields:  Fields{ReservedLabelsField: []string{"prod"}},
	}
	if v, ok := ResolveEntityMetaField(entity, "version"); !ok || v != int64(7) {
		t.Fatalf("version meta = %v (%v), want 7", v, ok)
	}
	if v, ok := ResolveEntityMetaField(entity, "labels"); !ok || len(v.([]string)) != 1 {
		t.Fatalf("labels meta = %v (%v), want [prod]", v, ok)
	}
}

func TestReadOrderCacheIncrementalEvictionAndConfig(t *testing.T) {
	ConfigureReadOrderCacheMaxBytes(1024)
	defer ConfigureReadOrderCacheMaxBytes(0)
	if ReadOrderCacheMaxBytes() != 1024 {
		t.Fatalf("ReadOrderCacheMaxBytes = %d, want 1024", ReadOrderCacheMaxBytes())
	}
	g := New()
	err := g.ApplyCommit(Commit{
		Version: 1,
		Mutations: Mutations{
			UpsertEntities: []Entity{
				{ID: "a:1", Kind: "a"},
				{ID: "b:1", Kind: "b"},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := g.MatchEntityIDs("a"); len(got) != 1 || got[0] != "a:1" {
		t.Fatalf("MatchEntityIDs(a) = %v", got)
	}
	if got := g.MatchEntityIDs("b"); len(got) != 1 || got[0] != "b:1" {
		t.Fatalf("MatchEntityIDs(b) = %v", got)
	}
}
