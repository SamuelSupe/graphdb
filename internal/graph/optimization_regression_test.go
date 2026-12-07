package graph

import (
	"bytes"
	"encoding/json"
	"math"
	"sort"
	"sync"
	"testing"
	"time"
)

func testLogicalEntityForHash(entity Entity) logicalEntity {
	mergedFrom := append([]string(nil), entity.MergedFrom...)
	sort.Strings(mergedFrom)
	return logicalEntity{
		ID:              entity.ID,
		Kind:            entity.Kind,
		Fields:          entity.Fields,
		FieldSources:    logicalFieldSources(entity.FieldSources),
		ExistenceSource: logicalOwnerPtr(entity.ExistenceSource),
		Source:          entity.Source,
		ExternalID:      entity.ExternalID,
		Identity:        entity.Identity,
		Confidence:      entity.Confidence,
		SourceRank:      entity.SourceRank,
		Sources:         logicalEntitySources(entity.Sources),
		MergedFrom:      mergedFrom,
		SplitFrom:       entity.SplitFrom,
	}
}

func testLogicalEdgeForHash(edge Edge) logicalEdge {
	return logicalEdge{
		ID:              edge.ID,
		Type:            edge.Type,
		From:            edge.From,
		To:              edge.To,
		Fields:          edge.Fields,
		FieldSources:    logicalFieldSources(edge.FieldSources),
		Source:          edge.Source,
		ExternalID:      edge.ExternalID,
		Confidence:      edge.Confidence,
		SourceRank:      edge.SourceRank,
		Sources:         logicalEdgeSources(edge.Sources),
		ExistenceSource: logicalOwnerPtr(edge.ExistenceSource),
	}
}

func TestLogicalJSONEncoderMatchesEncodingJSON(t *testing.T) {
	enc := newLogicalJSONEncoder()
	owner := &FieldSource{Source: "cmdb<1>&\"\\", Priority: 7, Confidence: 0.75}
	zeroOwner := &FieldSource{Priority: 0}
	entities := []Entity{
		{ID: "e:empty", Kind: "host"},
		{
			ID:         "e:rich\"<>&\n\t\x00\u2028\u2029中文",
			Kind:       "host",
			Source:     "scanner",
			ExternalID: "ext-1",
			Confidence: 1e-7,
			SourceRank: 10,
			SplitFrom:  "e:parent",
			MergedFrom: []string{"e:z", "e:a", "e:m"},
			Fields: Fields{
				"str":      "hello <world> & \"quotes\" \\ \n\t\r\x01\x1f\u2028\u2029",
				"zero":     float64(0),
				"neg_zero": math.Copysign(0, -1),
				"small":    1e-7,
				"edge_low": 1e-6,
				"edge_hi":  1e20,
				"big":      1e21,
				"very_big": 1.25e25,
				"int":      int(42),
				"bool_t":   true,
				"bool_f":   false,
				"nil_val":  nil,
				"empty_m":  map[string]any{},
				"empty_a":  []any{},
				"nested":   map[string]any{"b": []any{1, "x", nil, map[string]any{"k": 3.14}}, "a": Fields{"inner": "ok"}},
			},
			FieldSources: map[string]FieldSource{
				"z": {Source: "s2", Priority: 2, Confidence: 0.5},
				"a": {Priority: 0},
			},
			ExistenceSource: owner,
			Identity:        map[string]any{"serial": "SN-1", "mac": "aa:bb"},
			Sources: []EntitySource{
				{Source: "b", ExternalID: "2", Confidence: 0.9, Priority: 5, Stale: true},
				{Source: "a", ExternalID: "1"},
				{Source: "a", ExternalID: "0", Priority: 1},
			},
		},
		{
			ID:              "e:zero-owner",
			Kind:            "host",
			ExistenceSource: zeroOwner,
			Fields:          Fields{},
			Sources:         []EntitySource{{Source: "only", ExternalID: "1"}},
		},
	}
	for _, entity := range entities {
		want, err := json.Marshal(testLogicalEntityForHash(entity))
		if err != nil {
			t.Fatalf("json.Marshal(%q): %v", entity.ID, err)
		}
		got, err := enc.encodeEntity(entity)
		if err != nil {
			t.Fatalf("encodeEntity(%q): %v", entity.ID, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("entity %q mismatch:\ngot:  %s\nwant: %s", entity.ID, got, want)
		}
	}

	edges := []Edge{
		{ID: "edge:1", Type: "links", From: "a", To: "b"},
		{
			ID:              "edge:rich\"<>&",
			Type:            "depends_on",
			From:            "a",
			To:              "b",
			Source:          "k8s",
			ExternalID:      "ext",
			Confidence:      1e-8,
			SourceRank:      3,
			Fields:          Fields{"weight": 1.5, "tags": []any{"p0", "prod"}},
			FieldSources:    map[string]FieldSource{"weight": {Source: "k8s", Priority: 3}},
			ExistenceSource: owner,
			Sources: []EdgeSource{
				{Source: "z", ExternalID: "2", EdgeID: "e2", Confidence: 0.5, Priority: 1},
				{Source: "a", ExternalID: "1", EdgeID: "e1"},
			},
		},
	}
	for _, edge := range edges {
		want, err := json.Marshal(testLogicalEdgeForHash(edge))
		if err != nil {
			t.Fatalf("json.Marshal(%q): %v", edge.ID, err)
		}
		got, err := enc.encodeEdge(edge)
		if err != nil {
			t.Fatalf("encodeEdge(%q): %v", edge.ID, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("edge %q mismatch:\ngot:  %s\nwant: %s", edge.ID, got, want)
		}
	}
}

func TestOverrideConflictsPreservedWithSourcePolicyAndSplit(t *testing.T) {
	g := New()
	policy := SourcePolicy{DefaultPriority: 10}
	report, err := g.ApplyCommitWithOptions(Commit{
		ID:      "c1",
		Version: 1,
		Mutations: Mutations{
			UpsertEntities: []Entity{{
				ID:     "host:1",
				Kind:   "host",
				Source: "cmdb",
				Fields: Fields{"env": "dev", "env!": "prod"},
			}},
		},
	}, ApplyOptions{SourcePolicy: &policy})
	if err != nil {
		t.Fatalf("apply commit with source policy: %v", err)
	}
	if len(report.Suppressed) != 1 || report.Suppressed[0].Field != "env" {
		t.Fatalf("expected 1 preserved override conflict for env, got %+v", report.Suppressed)
	}

	splitReport, err := g.ApplyCommitWithOptions(Commit{
		ID:      "c2",
		Version: 2,
		Mutations: Mutations{
			SplitEntities: []SplitRequest{{
				SourceID: "host:1",
				Entities: []Entity{{
					ID:     "host:2",
					Kind:   "host",
					Source: "cmdb",
					Fields: Fields{"env": "staging", "env!": "prod"},
				}},
			}},
		},
	}, ApplyOptions{SourcePolicy: &policy})
	if err != nil {
		t.Fatalf("apply split with override conflict: %v", err)
	}
	if len(splitReport.Suppressed) != 1 || splitReport.Suppressed[0].EntityID != "host:2" {
		t.Fatalf("expected 1 split override conflict for host:2, got %+v", splitReport.Suppressed)
	}
}

func TestSchemaRejectsNonFiniteNestedFieldsAndFloatSlices(t *testing.T) {
	g := New()
	for name, def := range map[string]any{
		"Fields":    Fields{"x": math.NaN()},
		"float64[]": []float64{1, math.Inf(1)},
		"float32[]": []float32{float32(math.NaN())},
	} {
		err := g.ApplyCommit(Commit{
			ID:      name,
			Version: 1,
			Mutations: Mutations{
				UpsertCITypes: []CIType{{
					Name:   "bad",
					Fields: map[string]FieldSpec{"f": {Type: "any", Default: def}},
				}},
			},
		})
		if err == nil {
			t.Fatalf("expected error for non-finite default in %s", name)
		}
	}
}

func TestVisitNeighborsByEdgeIDChargesOnceOnColdOrder(t *testing.T) {
	g := New()
	entities := []Entity{{ID: "hub", Kind: "host"}}
	edges := make([]Edge, 0, 5)
	for i := 0; i < 5; i++ {
		id := "leaf:" + string(rune('a'+i))
		entities = append(entities, Entity{ID: id, Kind: "host"})
		edges = append(edges, Edge{ID: "e:" + id, Type: "rel", From: "hub", To: id})
	}
	if err := g.ApplyCommit(Commit{
		ID:      "seed",
		Version: 1,
		Mutations: Mutations{
			UpsertRelationTypes: []RelationType{{Name: "rel", FromKind: "host", ToKind: "host"}},
			UpsertEntities:      entities,
			UpsertEdges:         edges,
		},
	}); err != nil {
		t.Fatal(err)
	}
	charges := 0
	visited := 0
	err := g.VisitNeighborsByEdgeID("hub", "out", nil, nil, false, "", func() error {
		charges++
		return nil
	}, func(n Neighbor) (bool, error) {
		visited++
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if visited != 5 || charges != 5 {
		t.Fatalf("cold neighbor scan visited=%d charges=%d, want 5 and 5", visited, charges)
	}
}

func TestApplySourceStaleRejectsInvalidActionWithoutMatchingEntities(t *testing.T) {
	g := New()
	err := g.ApplyCommit(Commit{
		ID:        "stale-invalid",
		Version:   1,
		CreatedAt: time.Now().UTC(),
		Mutations: Mutations{
			MarkSourceStale: []SourceStaleRequest{{
				Source: "cmdb",
				Action: "remove",
			}},
		},
	})
	if err == nil {
		t.Fatalf("expected error for unsupported stale action even with empty graph")
	}
}

func TestAppendJSONStringMatchesEncodingJSONByteForByte(t *testing.T) {
	cases := []string{
		"",
		"plain-ascii_123",
		`quotes"backslash\slash/html<>&`,
		"controls\x00\x01\x08\x09\x0a\x0b\x0c\x0d\x0e\x1f",
		"unicode-中文-🚀-\u2028-\u2029-end",
		string([]byte{'a', 0xff, 0xfe, 'b', 0xc3, 0x28, 'c'}),
	}
	allASCII := make([]byte, 128)
	for i := range allASCII {
		allASCII[i] = byte(i)
	}
	cases = append(cases, string(allASCII))
	for _, s := range cases {
		want, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		got, err := appendJSONString(nil, s)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("appendJSONString(%q) = %s, want %s", s, got, want)
		}
	}
}

func TestOverrideCanonicalFieldTakesPrecedenceOverOverrideAlias(t *testing.T) {
	g := New()
	policy := SourcePolicy{
		DefaultPriority: 10,
		FieldAliases: []FieldAliasRule{{
			Source:  "cmdb",
			Kind:    "host",
			Aliases: map[string]string{"alias_tags": "tags"},
		}},
	}
	_, err := g.ApplyCommitWithOptions(Commit{
		ID:      "c-alias-override",
		Version: 1,
		Mutations: Mutations{
			UpsertEntities: []Entity{{
				ID:     "h1",
				Kind:   "host",
				Source: "cmdb",
				Fields: Fields{
					"tags!":       []any{"from_canonical"},
					"alias_tags!": []any{"from_alias"},
				},
			}},
		},
	}, ApplyOptions{SourcePolicy: &policy})
	if err != nil {
		t.Fatal(err)
	}
	got, ok := g.GetEntity("h1")
	if !ok {
		t.Fatal("missing entity h1")
	}
	tags, _ := got.Fields["tags"].([]any)
	if len(tags) != 1 || tags[0] != "from_canonical" {
		t.Fatalf("override alias overwrote override canonical field: got %#v", got.Fields["tags"])
	}
}

func TestComplexUniqueFieldValidationChecksEntityKind(t *testing.T) {
	g := New()
	if err := g.ApplyCommit(Commit{
		ID:      "c1",
		Version: 1,
		Mutations: Mutations{
			UpsertCITypes: []CIType{
				{Name: "TypeA", Fields: map[string]FieldSpec{"tags": {Type: "array", Unique: true}}},
				{Name: "TypeB", Fields: map[string]FieldSpec{"tags": {Type: "array"}}},
			},
			UpsertEntities: []Entity{
				{
					ID:         "e1",
					Kind:       "TypeA",
					Source:     "cmdb",
					ExternalID: "ext-1",
					Fields:     Fields{"tags": []any{"x"}},
				},
				{ID: "parent", Kind: "TypeB"},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	// Delete e1 via MarkSourceStale, then SplitEntities reuses e1 as TypeB and creates e2 as TypeA with same tags.
	err := g.ApplyCommit(Commit{
		ID:      "c2",
		Version: 2,
		Mutations: Mutations{
			MarkSourceStale: []SourceStaleRequest{{
				Source: "cmdb",
				Kind:   "TypeA",
				Action: "delete",
			}},
			SplitEntities: []SplitRequest{{
				SourceID: "parent",
				Entities: []Entity{
					{ID: "e1", Kind: "TypeB", Fields: Fields{"tags": []any{"x"}}},
					{ID: "e2", Kind: "TypeA", Fields: Fields{"tags": []any{"x"}}},
				},
			}},
		},
	})
	if err != nil {
		t.Fatalf("cross-kind unique validation falsely rejected valid commit: %v", err)
	}
}

func TestNormalizeRelationTypeRejectsPartialEmptyKinds(t *testing.T) {
	if _, err := normalizeRelationType(RelationType{Name: "calls", FromKind: "service"}); err == nil {
		t.Fatal("expected error when ToKind/ToKinds are empty with AllowCrossKind=false")
	}
	if _, err := normalizeRelationType(RelationType{Name: "calls", FromKinds: []string{"  "}, ToKind: "host"}); err == nil {
		t.Fatal("expected error when FromKinds contains blank entry")
	}
	if !valueMatchesType(uint16(80), "number") || !valueMatchesType(float32(1.5), "number") {
		t.Fatal("expected Go integer/float types to match number field type")
	}
	if k, ok := ScalarIndexKey(uint16(80)); !ok || k != "n:80" {
		t.Fatalf("ScalarIndexKey(uint16(80)) = %q, %v; want n:80, true", k, ok)
	}
}

func TestCOWReadOrderCacheConcurrentSafety(t *testing.T) {
	g := New()
	if err := g.ApplyCommit(Commit{
		ID:      "seed",
		Version: 1,
		Mutations: Mutations{
			UpsertRelationTypes: []RelationType{{Name: "links", FromKind: "host", ToKind: "host", Directed: true}},
			UpsertEntities: []Entity{
				{ID: "h1", Kind: "host", Fields: Fields{"env": "prod"}},
				{ID: "h2", Kind: "host", Fields: Fields{"env": "prod"}},
			},
			UpsertEdges: []Edge{{ID: "e1", Type: "links", From: "h1", To: "h2"}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	// Populate read-order caches on base graph.
	_ = g.MatchEntityIDs("host")
	_ = g.VisitNeighborsByEdgeID("h1", "out", nil, nil, false, "", nil, func(Neighbor) (bool, error) { return true, nil })

	clone := g.Clone()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 50 {
			_ = g.MatchEntityIDs("host")
			_ = g.VisitNeighborsByEdgeID("h1", "out", nil, nil, false, "", nil, func(Neighbor) (bool, error) { return true, nil })
		}
	}()
	go func() {
		defer wg.Done()
		_ = clone.ApplyCommit(Commit{
			ID:      "mut",
			Version: 2,
			Mutations: Mutations{
				UpsertEntities: []Entity{{ID: "h3", Kind: "host", Fields: Fields{"env": "dev"}}},
				UpsertEdges:    []Edge{{ID: "e2", Type: "links", From: "h1", To: "h3"}},
			},
		})
		_ = clone.MatchEntityIDs("host")
	}()
	wg.Wait()
}
