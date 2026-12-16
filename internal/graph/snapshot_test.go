package graph

import (
	"errors"
	"testing"
)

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
		}, {ID: "host:db-01", Kind: "host", Fields: Fields{"hostname": "db-01"}}},
		RelationTypes: []RelationType{{Name: "links", FromKind: "host", ToKind: "host", Directed: true}},
		Edges:         []Edge{{ID: "app-to-db", Type: "links", From: "host:app-01", To: "host:db-01"}},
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
	if out := loaded.Neighbors("host:app-01", "out", "links"); len(out) != 1 || out[0].Entity.ID != "host:db-01" {
		t.Fatalf("snapshot outgoing index = %#v", out)
	}
	if in := loaded.Neighbors("host:db-01", "in", "links"); len(in) != 1 || in[0].Entity.ID != "host:app-01" {
		t.Fatalf("snapshot incoming index = %#v", in)
	}
}

func TestFromSnapshotPreservesExplicitSourceIdentities(t *testing.T) {
	owner := FieldSource{Source: "manual", Priority: 1000}
	t.Run("entities", func(t *testing.T) {
		g, err := FromSnapshot(Snapshot{Version: 3, Entities: []Entity{
			{ID: "host:aws", Kind: "host", Source: "manual", ExternalID: "host-1", SourceRank: 1000, ExistenceSource: &owner,
				Sources: []EntitySource{{Source: "aws", ExternalID: "host-1", Priority: 50}}},
			{ID: "host:manual", Kind: "host", Source: "manual", ExternalID: "host-1", SourceRank: 1000, ExistenceSource: &owner,
				Sources: []EntitySource{{Source: "manual", ExternalID: "host-1", Priority: 1000}}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		if g.Entities.Len() != 2 {
			t.Fatalf("snapshot invented an identity shared by independent sources: entities=%+v", g.Snapshot().Entities)
		}
		entity, ok := g.Entities.Get("host:aws")
		if !ok || len(entity.Sources) != 1 || entity.Sources[0].Source != "aws" {
			t.Fatalf("explicit AWS identity changed: %+v", entity)
		}
	})
	t.Run("edges", func(t *testing.T) {
		edge := Edge{Type: "calls", From: "host:left", To: "host:right", Source: "manual", ExternalID: "cloud-edge", SourceRank: 1000,
			ExistenceSource: &owner, Sources: []EdgeSource{{Source: "aws", ExternalID: "cloud-edge", EdgeID: "aws-edge-id", Priority: 50}}}
		edge.ID = CanonicalEdgeID(edge)
		g, err := FromSnapshot(Snapshot{Version: 3,
			Entities:      []Entity{{ID: "host:left", Kind: "host"}, {ID: "host:right", Kind: "host"}},
			RelationTypes: []RelationType{{Name: "calls", FromKind: "host", ToKind: "host", Directed: true, Cardinality: ManyToMany}},
			Edges:         []Edge{edge},
		})
		if err != nil {
			t.Fatal(err)
		}
		got, ok := g.Edges.Get(edge.ID)
		if !ok || len(got.Sources) != 1 || got.Sources[0].Source != "aws" || got.Sources[0].EdgeID != "aws-edge-id" {
			t.Fatalf("snapshot invented a source alias for the edge: %+v", got)
		}
	})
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
	if repaired.Version != 4 || repaired.Entities.Len() != 2 || repaired.Edges.Len() != 1 {
		t.Fatalf("repaired graph = %#v", repaired)
	}
	if len(dropped) != 1 || dropped[0].Type != "links" {
		t.Fatalf("dropped edges = %#v", dropped)
	}
	for _, edge := range repaired.Edges.All() {
		if edge.Type != "runs_on" {
			t.Fatalf("unexpected retained edge = %#v", edge)
		}
	}
}

func TestSnapshotValidatesEntitiesBeforePublication(t *testing.T) {
	host := CIType{Name: "host", Fields: map[string]FieldSpec{"serial": {Type: "string", Required: true, Unique: true}}}
	a := Entity{ID: "a", Kind: "host", Fields: Fields{"serial": "one"}}
	b := Entity{ID: "b", Kind: "host", Fields: Fields{"serial": "one"}}
	relation := RelationType{Name: "uses", AllowCrossKind: true}
	for name, snapshot := range map[string]Snapshot{
		"negative graph version":  {Version: -1},
		"negative entity version": {Version: 1, Entities: []Entity{{ID: "a", Kind: "host", Version: -1}}},
		"future entity":           {Version: 1, Entities: []Entity{{ID: "a", Kind: "host", Version: 2}}},
		"future edge":             {Version: 1, Entities: []Entity{a, b}, RelationTypes: []RelationType{relation}, Edges: []Edge{{Type: relation.Name, From: a.ID, To: b.ID, Version: 2}}},
		"normalized entity id":    {Entities: []Entity{a, {ID: " a ", Kind: "host", Fields: Fields{"serial": "other"}}}},
		"normalized CI type":      {CITypes: []CIType{host, {Name: " host "}}},
		"normalized relation":     {RelationTypes: []RelationType{relation, relation}},
		"cyclic inheritance":      {CITypes: []CIType{{Name: "a", Extends: []string{"b"}}, {Name: "b", Extends: []string{"a"}}}},
		"required":                {CITypes: []CIType{host}, Entities: []Entity{{ID: "a", Kind: "host"}}},
		"unique":                  {CITypes: []CIType{host}, Entities: []Entity{a, b}},
		"identity":                {CITypes: []CIType{{Name: "host", IdentityKeys: []IdentityKey{{Name: "serial", Fields: []string{"serial"}}}}}, Entities: []Entity{a, b}},
		"conflicting source owners": {Entities: []Entity{
			{ID: "a", Kind: "host", Source: "left", ExternalID: "one"},
			{ID: "b", Kind: "host", Source: "right", ExternalID: "two"},
			{ID: "c", Kind: "host", Sources: []EntitySource{{Source: "left", ExternalID: "one"}, {Source: "right", ExternalID: "two"}}},
		}},
	} {
		t.Run(name, func(t *testing.T) {
			if g, err := FromSnapshot(snapshot); err == nil || g != nil {
				t.Fatal("invalid snapshot became readable")
			}
			if g, _, err := FromSnapshotDroppingMissingRelationTypeEdges(snapshot); err == nil || g != nil {
				t.Fatal("relation repair admitted invalid entity state")
			}
		})
	}
}

func TestSnapshotResolvesSourceOnlyIDsAndOwnsItsMetadata(t *testing.T) {
	owner := FieldSource{Source: "inventory"}
	src := Snapshot{Version: 3, Entities: []Entity{
		{Kind: "host", Source: "inventory", ExternalID: "one", ExistenceSource: &owner, MergedFrom: []string{"old"}},
		{Kind: "host", Source: "inventory", ExternalID: "two"},
	}}
	g, err := FromSnapshot(src)
	if err != nil {
		t.Fatal(err)
	}
	owner.Source = "other"
	src.Entities[0].MergedFrom[0] = "changed"
	id := CanonicalEntityIDParts("host", "inventory", "one")
	e, ok := g.GetEntity(id)
	if !ok || g.Entities.Len() != 2 || e.ExistenceSource.Source != "inventory" || e.MergedFrom[0] != "old" || g.ResolveEntityReference("old") != id {
		t.Fatalf("snapshot lost an entity or borrowed caller metadata, count=%d entity=%+v", g.Entities.Len(), e)
	}
}

func TestSnapshotPreservesStoredFieldNamesAndOwners(t *testing.T) {
	g := New()
	if err := g.ApplyCommit(Commit{ID: "fields", Version: 1, Mutations: Mutations{
		UpsertCITypes:  []CIType{{Name: "host", Fields: map[string]FieldSpec{"note!": {Type: "string", Default: "literal"}}}},
		UpsertEntities: []Entity{{ID: "a", Kind: "host", Fields: Fields{" note ": "spaced", "note": "plain"}}},
	}}); err != nil {
		t.Fatal(err)
	}
	want, err := g.ContentHash()
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := FromSnapshot(g.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	got, err := loaded.ContentHash()
	if err != nil || got != want {
		t.Fatalf("stored field or ownership changed on reload, before=%+v after=%+v err=%v", g.Entities.At("a"), loaded.Entities.At("a"), err)
	}
}
