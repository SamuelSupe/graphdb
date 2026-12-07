package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage/codec"
)

// Keep the pre-optimization algorithm independent of the production fast path.
func legacyEntityPageHashForTest(page EntityPageData) string {
	entities := page.Entities
	data, err := json.Marshal(entities)
	if err == nil {
		var normalized []graph.Entity
		if json.Unmarshal(data, &normalized) == nil {
			if normalized == nil {
				normalized = []graph.Entity{}
			}
			entities = normalized
		}
	}
	return indexContentHash(struct {
		Shard    string         `json:"shard"`
		Entities []legacyEntity `json:"entities"`
	}{page.Shard, codec.LegacyEntities(entities)})
}

func TestEntityPageHashNormalizationCompatibility(t *testing.T) {
	at := time.Date(2026, 11, 13, 12, 1, 2, 123456789, time.FixedZone("CST", 8*3600))
	cases := []struct {
		name string
		edit func(*graph.Entity)
		fast bool
	}{
		{"decoded-values", func(e *graph.Entity) {
			e.Fields = graph.Fields{"nested": map[string]any{"count": float64(2), "values": []any{nil, true, "<>&\u2028中文", float64(-0.5)}}}
			e.Identity = map[string]any{"ip": "127.0.0.1"}
		}, true},
		{"empty-maps", func(e *graph.Entity) { e.Fields, e.Identity = graph.Fields{}, map[string]any{} }, true},
		{"typed-nil", func(e *graph.Entity) { e.Fields = graph.Fields{"list": []any(nil), "map": map[string]any(nil)} }, true},
		{"sorted-labels", func(e *graph.Entity) { e.Fields = graph.Fields{graph.ReservedLabelsField: []any{"a", "b"}} }, true},
		{"empty-labels", func(e *graph.Entity) { e.Fields = graph.Fields{graph.ReservedLabelsField: []any{}} }, true},
		{"nil-labels", func(e *graph.Entity) { e.Fields = graph.Fields{graph.ReservedLabelsField: []any(nil)} }, true},
		{"unsorted-labels", func(e *graph.Entity) { e.Fields = graph.Fields{graph.ReservedLabelsField: []any{"b", " a ", "b"}} }, false},
		{"invalid-labels", func(e *graph.Entity) { e.Fields = graph.Fields{graph.ReservedLabelsField: []any{true, "a"}} }, false},
		{"integer-precision", func(e *graph.Entity) { e.Fields = graph.Fields{"n": int64(9007199254740993)} }, false},
		{"json-number", func(e *graph.Entity) { e.Identity = map[string]any{"n": json.Number("1.00")} }, false},
		{"float32", func(e *graph.Entity) { e.Fields = graph.Fields{"n": float32(0.1)} }, false},
		{"negative-zero", func(e *graph.Entity) { e.Fields = graph.Fields{"n": math.Copysign(0, -1)} }, true},
		{"typed-collection", func(e *graph.Entity) { e.Fields = graph.Fields{"list": []string{"a", "b"}} }, false},
		{"raw-json", func(e *graph.Entity) { e.Fields = graph.Fields{"value": json.RawMessage(`{"n":1.00}`)} }, false},
		{"custom-marshaler", func(e *graph.Entity) { e.Fields = graph.Fields{"at": at} }, false},
		{"invalid-utf8-value", func(e *graph.Entity) { e.Fields = graph.Fields{"value": "a\xffb"} }, false},
		{"invalid-utf8-id", func(e *graph.Entity) { e.ID = "a\xffb" }, false},
		{"invalid-utf8-key", func(e *graph.Entity) { e.Identity = map[string]any{"\xff": true, "\ufffd": false} }, false},
		{"invalid-source-key", func(e *graph.Entity) { e.FieldSources = map[string]graph.FieldSource{"\xff": {Source: "a"}} }, false},
		{"invalid-write-mode", func(e *graph.Entity) { e.FieldWriteModes = map[string]string{"a": "\xff"} }, false},
		{"offset-seconds", func(e *graph.Entity) { e.CreatedAt = at.In(time.FixedZone("seconds", 31)) }, false},
		{"source-offset-seconds", func(e *graph.Entity) {
			e.Sources = []graph.EntitySource{{ObservedAt: at.In(time.FixedZone("seconds", 31))}}
		}, false},
		{"non-finite", func(e *graph.Entity) { e.Fields = graph.Fields{"n": math.Inf(1)} }, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			entity := graph.Entity{ID: "host:a", Kind: "host", CreatedAt: at, UpdatedAt: at,
				FieldSources:    map[string]graph.FieldSource{"name": {Source: "agent", UpdatedAt: at}},
				ExistenceSource: &graph.FieldSource{Source: "agent", UpdatedAt: at},
				Sources:         []graph.EntitySource{{Source: "agent", ExternalID: "a", ObservedAt: at}}, MergedFrom: []string{"old:a"}}
			tc.edit(&entity)
			page := EntityPageData{Shard: "01", Entities: []graph.Entity{entity}}
			before, _ := json.Marshal(page)
			if got := entityPageHashJSONStable(page.Entities); got != tc.fast {
				t.Fatalf("fast path=%t, want %t", got, tc.fast)
			}
			if got, want := entityPageContentHash(page), legacyEntityPageHashForTest(page); got != want {
				t.Fatalf("hash changed: got=%q want=%q", got, want)
			}
			after, _ := json.Marshal(page)
			if string(before) != string(after) {
				t.Fatal("hashing mutated the input page")
			}
		})
	}
	for _, entities := range [][]graph.Entity{nil, {}, {{ID: "a"}, {ID: "b", Fields: graph.Fields{"n": 123}}}} {
		page := EntityPageData{Entities: entities}
		if got, want := entityPageContentHash(page), legacyEntityPageHashForTest(page); got != want {
			t.Fatalf("empty/mixed page hash changed: got=%s want=%s", got, want)
		}
	}
	cycle := map[string]any{}
	cycle["self"] = cycle
	page := EntityPageData{Entities: []graph.Entity{{Fields: graph.Fields{"cycle": cycle}}}}
	if entityPageHashJSONStable(page.Entities) || entityPageContentHash(page) != "" {
		t.Fatal("cyclic fields must retain JSON validation failure")
	}
}

func TestDecodedEntityPageFastHashStillValidatesContent(t *testing.T) {
	page := EntityPageData{TenantID: "a", Version: 1, Shard: "01", Entities: []graph.Entity{{
		ID: "host:a", Kind: "host", Fields: graph.Fields{"n": 42, "nested": map[string]any{"value": true}},
	}}}
	if err := graph.SetEntityLabels(&page.Entities[0], []string{"host", "catalog"}); err != nil {
		t.Fatal(err)
	}
	data, err := marshalParquetEntityPage(context.Background(), page)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeParquetEntityPage(context.Background(), data, "a", "01", 1)
	if err != nil {
		t.Fatal(err)
	}
	if !entityPageHashJSONStable(decoded.Entities) {
		t.Fatal("ordinary persisted page missed the fast path")
	}
	spec := EntityPageSpec{Shard: "01", ContentHash: legacyEntityPageHashForTest(page)}
	if !entityPageReadable(decoded, "a", 1, spec) {
		t.Fatal("persisted page no longer matches its historical hash")
	}
	before := codec.DecodedEntityCopy(decoded.Entities[0])
	_ = entityPageContentHash(decoded)
	if !reflect.DeepEqual(before, decoded.Entities[0]) {
		t.Fatal("fast hash changed shared decoded data")
	}
	decoded.Entities[0].Fields["n"] = float64(43)
	if entityPageReadable(decoded, "a", 1, spec) {
		t.Fatal("fast path accepted changed page content")
	}
}

func FuzzEntityPageHashCompatibility(f *testing.F) {
	f.Add("host:a", "name", "value", float64(1), "catalog")
	f.Add("\xff", "\xff", "\xfe", float64(-0.5), " b ")
	f.Fuzz(func(t *testing.T, id, key, value string, number float64, label string) {
		page := EntityPageData{Shard: "01", Entities: []graph.Entity{{ID: id, Kind: "host",
			Fields:   graph.Fields{key: []any{value, number}, graph.ReservedLabelsField: []any{label, "a"}},
			Identity: map[string]any{key: value},
		}}}
		if got, want := entityPageContentHash(page), legacyEntityPageHashForTest(page); got != want {
			t.Fatalf("hash changed: got=%s want=%s", got, want)
		}
	})
}

func BenchmarkEntityPageHashNormalization(b *testing.B) {
	page := EntityPageData{Shard: "01"}
	for i := range 256 {
		page.Entities = append(page.Entities, graph.Entity{ID: fmt.Sprintf("host:%04d", i), Kind: "host",
			Fields: graph.Fields{"name": fmt.Sprintf("machine-%d", i), "state": "online", "count": float64(i),
				"nested": map[string]any{"tags": []any{"cn1", "production"}, "seen": true}},
		})
	}
	for _, tc := range []struct {
		name string
		hash func(EntityPageData) string
	}{{"legacy", legacyEntityPageHashForTest}, {"optimized", entityPageContentHash}} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if tc.hash(page) == "" {
					b.Fatal("empty hash")
				}
			}
		})
	}
}
