package graph

import "testing"

func TestCITypeCatalogAppliesMutationsWithoutEntityState(t *testing.T) {
	catalog, err := NewCITypeCatalog([]CIType{{Name: "asset"}, {Name: "host", Extends: []string{"asset"}}})
	if err != nil {
		t.Fatalf("new catalog: %v", err)
	}
	if err := catalog.ApplyMutations(Mutations{
		DeleteCITypes: []string{"host"},
		UpsertCITypes: []CIType{{Name: "service", Fields: map[string]FieldSpec{"name": {Type: "string"}}}},
	}); err != nil {
		t.Fatalf("apply catalog mutations: %v", err)
	}
	items := catalog.List()
	if len(items) != 2 || items[0].Name != "asset" || items[1].Name != "service" {
		t.Fatalf("catalog items = %#v", items)
	}
	items[1].Fields["name"] = FieldSpec{Type: "number"}
	if got := catalog.List()[1].Fields["name"].Type; got != "string" {
		t.Fatalf("catalog returned shared field data: %q", got)
	}
}

func TestCITypeCatalogRejectsInvalidInheritanceTransactionally(t *testing.T) {
	catalog, err := NewCITypeCatalog([]CIType{{Name: "asset"}})
	if err != nil {
		t.Fatalf("new catalog: %v", err)
	}
	if err := catalog.ApplyMutations(Mutations{UpsertCITypes: []CIType{{Name: "host", Extends: []string{"missing"}}}}); err == nil {
		t.Fatal("invalid inheritance was accepted")
	}
	items := catalog.List()
	if len(items) != 1 || items[0].Name != "asset" {
		t.Fatalf("catalog changed after rejected mutation: %#v", items)
	}
}
