package query

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestEnhancedFiltersSortProjectionAggregationAndStableCursor(t *testing.T) {
	g := seedCMDBGraph(t)
	response, err := Execute(g, Request{
		Op:   "match",
		Kind: "host",
		Where: []Filter{
			{Field: "cpu", Op: "gte", Value: 8},
			{Field: "region", Op: "in", Value: []any{"us-east-1", "eu-west-1"}},
			{Field: "owner", Op: "exists", Value: true},
			{Field: "hostname", Op: "prefix", Value: "app-"},
		},
		Sort:      []SortSpec{{Field: "cpu", Desc: true}},
		Project:   []string{"id", "hostname", "cpu"},
		Aggregate: []Aggregation{{Op: "count"}, {Op: "avg", Field: "cpu", Name: "avg_cpu"}},
		Limit:     1,
	})
	if err != nil {
		t.Fatalf("enhanced match: %v", err)
	}
	if len(response.Results) != 1 || response.Results[0].Entity.ID != "host:app-02" {
		t.Fatalf("first page = %#v", response.Results)
	}
	if response.Results[0].Fields["cpu"] != float64(16) {
		t.Fatalf("projection cpu = %#v", response.Results[0].Fields)
	}
	if response.Aggregates["count"] != 2 {
		t.Fatalf("count aggregate = %#v", response.Aggregates["count"])
	}
	if response.NextCursor == "" {
		t.Fatal("expected stable cursor")
	}
	next, err := Execute(g, Request{
		Op:   "match",
		Kind: "host",
		Where: []Filter{
			{Field: "cpu", Op: "gte", Value: 8},
			{Field: "region", Op: "in", Value: []any{"us-east-1", "eu-west-1"}},
			{Field: "owner", Op: "exists", Value: true},
			{Field: "hostname", Op: "prefix", Value: "app-"},
		},
		Sort:      []SortSpec{{Field: "cpu", Desc: true}},
		Project:   []string{"id", "hostname", "cpu"},
		Aggregate: []Aggregation{{Op: "count"}, {Op: "avg", Field: "cpu", Name: "avg_cpu"}},
		Limit:     1,
		Cursor:    response.NextCursor,
	})
	if err != nil {
		t.Fatalf("cursor page 2: %v", err)
	}
	if len(next.Results) != 1 || next.Results[0].Entity.ID != "host:app-01" {
		t.Fatalf("second page = %#v", next.Results)
	}
}

func TestRangeFiltersTreatJSONNumbersAsNumbers(t *testing.T) {
	g := graph.New()
	err := g.ApplyCommit(graph.Commit{
		ID:      "json-number-range",
		Version: 1,
		Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{
				{ID: "host:small", Kind: "host", Fields: graph.Fields{"cpu": json.Number("2")}},
				{ID: "host:large", Kind: "host", Fields: graph.Fields{"cpu": json.Number("10")}},
			},
		},
	})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	response, err := Execute(g, Request{
		Op:    "match",
		Kind:  "host",
		Where: []Filter{{Field: "cpu", Op: "gt", Value: json.Number("2")}},
		Sort:  []SortSpec{{Field: "cpu"}},
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("range match: %v", err)
	}
	if len(response.Results) != 1 || response.Results[0].Entity.ID != "host:large" {
		t.Fatalf("results = %#v, want host:large only", response.Results)
	}
}

func TestMaterializedRangeScanMatchesFullScanForMixedScalars(t *testing.T) {
	indexed := rangeScanFixture(t)
	tests := []struct {
		name  string
		where []Filter
	}{
		{
			name:  "numeric negative decimal",
			where: []Filter{{Field: "value", Op: "gte", Value: -2.5}},
		},
		{
			name: "numeric lower and upper bounds",
			where: []Filter{
				{Field: "value", Op: "gte", Value: -2.5},
				{Field: "value", Op: "lt", Value: 2.0},
			},
		},
		{
			name: "numeric bounds reversed",
			where: []Filter{
				{Field: "value", Op: "lt", Value: 2.0},
				{Field: "value", Op: "gte", Value: -2.5},
			},
		},
		{
			name: "mixed scalar text bounds",
			where: []Filter{
				{Field: "value", Op: "gte", Value: "1"},
				{Field: "value", Op: "lt", Value: "2"},
			},
		},
		{
			name:  "mixed scalar prefix",
			where: []Filter{{Field: "value", Op: "prefix", Value: "app-"}},
		},
		{
			name:  "empty prefix result",
			where: []Filter{{Field: "value", Op: "prefix", Value: "zzz"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assertMaterializedRangeMatchesFullScan(t, indexed, Request{
				Op:        "match",
				Kind:      "item",
				Where:     test.where,
				Limit:     100,
				CostLimit: 1000,
				Profile:   true,
			})
		})
	}
}

func TestMaterializedRangeScanCOWInvalidatesFieldValueOrder(t *testing.T) {
	source := rangeScanFixture(t)
	rangeRequest := Request{
		Op:        "match",
		Kind:      "item",
		Where:     []Filter{{Field: "value", Op: "gte", Value: -2.5}},
		Limit:     100,
		CostLimit: 1000,
		Profile:   true,
	}
	prefixRequest := Request{
		Op:        "match",
		Kind:      "item",
		Where:     []Filter{{Field: "value", Op: "prefix", Value: "app-"}},
		Limit:     100,
		CostLimit: 1000,
		Profile:   true,
	}
	assertMaterializedRangeMatchesFullScan(t, source, rangeRequest)
	assertMaterializedRangeMatchesFullScan(t, source, prefixRequest)

	updated, _, err := source.ApplyCommitStorageCopyWithOptions(graph.Commit{
		ID: "range-update", Version: 2,
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{
			ID: "item:num-decimal", Kind: "item",
			Fields: graph.Fields{"value": -99.5, "name": "app-one"},
		}}},
	}, graph.ApplyOptions{})
	if err != nil {
		t.Fatalf("storage copy update: %v", err)
	}
	assertMaterializedRangeMatchesFullScan(t, source, rangeRequest)
	assertMaterializedRangeMatchesFullScan(t, updated, rangeRequest)
	assertMaterializedRangeMatchesFullScan(t, source, prefixRequest)
	assertMaterializedRangeMatchesFullScan(t, updated, prefixRequest)

	deleted, _, err := updated.ApplyCommitStorageCopyWithOptions(graph.Commit{
		ID: "range-delete", Version: 3,
		Mutations: graph.Mutations{DeleteEntities: []string{"item:str-app-delete"}},
	}, graph.ApplyOptions{})
	if err != nil {
		t.Fatalf("storage copy delete: %v", err)
	}
	assertMaterializedRangeMatchesFullScan(t, updated, prefixRequest)
	assertMaterializedRangeMatchesFullScan(t, deleted, prefixRequest)
}

func TestEqualityFiltersTreatNumericRepresentationsAsNumbers(t *testing.T) {
	g := seedCMDBGraph(t)
	eq, err := Execute(g, Request{
		Op:    "match",
		Kind:  "host",
		Where: []Filter{{Field: "cpu", Op: "eq", Value: 8}},
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("eq match: %v", err)
	}
	if len(eq.Results) != 1 || eq.Results[0].Entity.ID != "host:app-01" {
		t.Fatalf("eq results = %#v, want host:app-01 only", eq.Results)
	}

	in, err := Execute(g, Request{
		Op:    "match",
		Kind:  "host",
		Where: []Filter{{Field: "cpu", Op: "in", Value: []any{json.Number("16.0")}}},
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("in match: %v", err)
	}
	if len(in.Results) != 1 || in.Results[0].Entity.ID != "host:app-02" {
		t.Fatalf("in results = %#v, want host:app-02 only", in.Results)
	}
}

func TestFuzzyFilterSupportsUnicodeText(t *testing.T) {
	g := graph.New()
	if err := g.ApplyCommit(graph.Commit{
		ID:      "unicode-fuzzy",
		Version: 1,
		Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{
				{ID: "service:db", Kind: "service", Fields: graph.Fields{"name": "数据库服务"}},
				{ID: "service:cache", Kind: "service", Fields: graph.Fields{"name": "缓存服务"}},
				{ID: "service:api", Kind: "service", Fields: graph.Fields{"name": "APIService"}},
			},
		},
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	response, err := Execute(g, Request{
		Op:    "match",
		Kind:  "service",
		Where: []Filter{{Field: "name", Op: "fuzzy", Value: "据服"}},
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("fuzzy match: %v", err)
	}
	if len(response.Results) != 1 || response.Results[0].Entity.ID != "service:db" {
		t.Fatalf("results = %#v, want service:db only", response.Results)
	}
	response, err = Execute(g, Request{
		Op:    "match",
		Kind:  "service",
		Where: []Filter{{Field: "name", Op: "fuzzy", Value: "apisvc"}},
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("case-insensitive fuzzy match: %v", err)
	}
	if len(response.Results) != 1 || response.Results[0].Entity.ID != "service:api" {
		t.Fatalf("case-insensitive results = %#v, want service:api only", response.Results)
	}
}

func TestEmptyFieldsPrefixIsNotAQueryableSchemalessField(t *testing.T) {
	g := graph.New()
	if err := g.ApplyCommit(graph.Commit{
		ID:      "empty-fields-prefix",
		Version: 1,
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{
			ID: "host:app-01", Kind: "host", Fields: graph.Fields{"hostname": "app-01"},
		}}},
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if field, ok := indexedField("fields."); ok || field != "" {
		t.Fatalf("fields. indexed as field=%q ok=%v", field, ok)
	}
	plan := PlanQuery(g, Request{
		Op:    "match",
		Kind:  "host",
		Where: []Filter{{Field: "fields.", Op: "eq", Value: "bad"}},
	})
	if plan.Strategy == "field-index" {
		t.Fatalf("fields. should not use field index: %#v", plan)
	}
	response, err := Execute(g, Request{
		Op:    "match",
		Kind:  "host",
		Where: []Filter{{Field: "fields.", Op: "exists", Value: true}},
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("match: %v", err)
	}
	if len(response.Results) != 0 {
		t.Fatalf("fields. matched entities: %#v", response.Results)
	}
}

func TestProjectionDoesNotChangeSortOrAggregateInputs(t *testing.T) {
	g := seedCMDBGraph(t)
	response, err := Execute(g, Request{
		Op:        "match",
		Kind:      "host",
		Where:     []Filter{{Field: "owner", Op: "exists", Value: true}},
		Sort:      []SortSpec{{Field: "cpu", Desc: true}},
		Project:   []string{"hostname"},
		Aggregate: []Aggregation{{Op: "avg", Field: "cpu", Name: "avg_cpu"}},
		Limit:     1,
	})
	if err != nil {
		t.Fatalf("match: %v", err)
	}
	if len(response.Results) != 1 || response.Results[0].Entity.ID != "host:app-02" {
		t.Fatalf("results = %#v, want highest cpu first", response.Results)
	}
	if _, ok := response.Results[0].Fields["cpu"]; ok {
		t.Fatalf("projection leaked cpu: %#v", response.Results[0].Fields)
	}
	if response.Aggregates["avg_cpu"] != float64(12) {
		t.Fatalf("avg_cpu = %#v, want 12", response.Aggregates["avg_cpu"])
	}
}

func TestBoundedIndexedMatchReturnsOwnedEntities(t *testing.T) {
	g := seedCMDBGraph(t)
	response, err := Execute(g, Request{
		Op:   "match",
		Kind: "host",
		Where: []Filter{
			{Field: "region", Op: "eq", Value: "us-east-1"},
			{Field: "cpu", Op: "gte", Value: 8},
		},
		Sort:      []SortSpec{{Field: "cpu", Desc: true}},
		Aggregate: []Aggregation{{Op: "count"}},
		Limit:     1,
		Profile:   true,
	})
	if err != nil {
		t.Fatalf("match: %v", err)
	}
	if response.Plan == nil || response.Plan.Strategy != "field-index" {
		t.Fatalf("plan = %#v, want field-index", response.Plan)
	}
	if len(response.Results) != 1 || response.Results[0].Entity == nil {
		t.Fatalf("results = %#v", response.Results)
	}
	response.Results[0].Entity.Fields["hostname"] = "mutated"
	original, ok := g.GetEntity(response.Results[0].Entity.ID)
	if !ok {
		t.Fatalf("entity %q missing from graph", response.Results[0].Entity.ID)
	}
	if original.Fields["hostname"] == "mutated" {
		t.Fatal("mutating the response changed the graph entity")
	}

	for _, strategy := range []string{"field-index", "field-index-scan"} {
		for _, projected := range []bool{false, true} {
			g := seedCMDBGraph(t)
			for id, entity := range g.Entities.All() {
				entity.Fields["nested"] = map[string]any{"values": []any{"original"}}
				entity.Fields[graph.ReservedLabelsField] = []string{"original"}
				entity.Identity["nested"] = map[string]any{"value": "original"}
				g.Entities.Set(id, entity)
			}
			request := Request{
				Op: "match", Kind: "host", Limit: 1, Profile: true,
				Sort: []SortSpec{{Field: "cpu", Desc: true}}, Aggregate: []Aggregation{{Op: "count"}},
				Where: []Filter{{Field: "cpu", Op: "gte", Value: 0}},
			}
			if strategy == "field-index" {
				request.Where = []Filter{{Field: "region", Op: "eq", Value: "us-east-1"}}
			}
			if projected {
				request.Project = []string{"id", "nested", "fields.nested", "labels", "identity.nested", "missing"}
			}
			seen := map[string]bool{}
			for {
				response, err := Execute(g, request)
				if err != nil {
					t.Fatal(err)
				}
				if response.Plan.Strategy != strategy || len(response.Results) != 1 {
					t.Fatalf("strategy=%s projected=%v: unexpected response: %#v", strategy, projected, response)
				}
				result := &response.Results[0]
				before, _ := g.GetEntity(result.Entity.ID)
				wantEntity := graph.CopyEntity(before)
				want := Result{Entity: &wantEntity}
				applyProjection(&want, request.Project)
				if !reflect.DeepEqual(*result, want) {
					t.Fatalf("strategy=%s projected=%v: result differs from full-copy projection", strategy, projected)
				}
				if seen[result.Entity.ID] {
					t.Fatalf("entity repeated across pages: %s", result.Entity.ID)
				}
				seen[result.Entity.ID] = true
				if projected {
					result.Fields["nested"].(map[string]any)["values"].([]any)[0] = "changed"
					result.Fields["identity.nested"].(map[string]any)["value"] = "changed"
					result.Fields["labels"].([]string)[0] = "changed"
				}
				result.Entity.Fields["nested"].(map[string]any)["values"].([]any)[0] = "changed again"
				result.Entity.Identity["nested"].(map[string]any)["value"] = "changed again"
				after, _ := g.GetEntity(result.Entity.ID)
				if !reflect.DeepEqual(before, after) {
					t.Fatalf("strategy=%s projected=%v: response changed the shared graph", strategy, projected)
				}
				if response.NextCursor == "" {
					if response.Aggregates["count"] != len(seen) {
						t.Fatalf("pagination lost entities: count=%v seen=%d", response.Aggregates["count"], len(seen))
					}
					break
				}
				request.Cursor = response.NextCursor
			}
		}
	}
}

func TestBoundedIndexedAggregateKeepsIdentityOrder(t *testing.T) {
	g := seedCMDBGraph(t)
	response, err := Execute(g, Request{
		Op:   "match",
		Kind: "host",
		Where: []Filter{{
			Field: "region", Op: "in",
			Value: []any{"us-east-1", "eu-west-1"},
		}},
		Aggregate: []Aggregation{{Op: "count"}},
		Limit:     1,
		Profile:   true,
	})
	if err != nil {
		t.Fatalf("match: %v", err)
	}
	if response.Plan == nil || response.Plan.Strategy != "field-index" {
		t.Fatalf("plan = %#v, want field-index", response.Plan)
	}
	if len(response.Results) != 1 || response.Results[0].Entity.ID != "host:app-01" {
		t.Fatalf("results = %#v, want first identity-ordered host", response.Results)
	}
	if response.Aggregates["count"] != 3 {
		t.Fatalf("count = %#v, want 3", response.Aggregates["count"])
	}
	if response.NextCursor == "" {
		t.Fatal("expected next cursor")
	}
}

func TestProjectionTrimsFieldSources(t *testing.T) {
	g := seedCMDBGraph(t)
	response, err := Execute(g, Request{
		Op:      "match",
		Kind:    "host",
		Where:   []Filter{{Field: "hostname", Op: "eq", Value: "app-01"}},
		Project: []string{"hostname"},
		Limit:   1,
	})
	if err != nil {
		t.Fatalf("match: %v", err)
	}
	if len(response.Results) != 1 || response.Results[0].Entity == nil {
		t.Fatalf("results = %#v", response.Results)
	}
	sources := response.Results[0].Entity.FieldSources
	if len(sources) != 1 {
		t.Fatalf("field_sources = %#v, want only hostname", sources)
	}
	if _, ok := sources["hostname"]; !ok {
		t.Fatalf("field_sources = %#v, missing hostname", sources)
	}
}

func TestMatchProjectionKeepsPerRowProvenance(t *testing.T) {
	rows := []graph.Entity{}
	for i, id := range []string{"a", "b", "c", "d", "e"} {
		src := graph.FieldSource{Source: "agent", Version: 1}
		if i == 2 {
			src.Version = 2
		}
		e := graph.Entity{ID: id, Kind: "host", Fields: graph.Fields{"name": id, "cpu": i, "other": true},
			FieldSources:    map[string]graph.FieldSource{"name": src, "cpu": src, "other": src},
			FieldWriteModes: map[string]string{"name": "same", "cpu": "first", "other": "other"}}
		switch id {
		case "c":
			e.FieldWriteModes["cpu"] = "last"
		case "d":
			delete(e.FieldSources, "cpu")
		case "e":
			delete(e.Fields, "name")
		}
		rows = append(rows, e)
	}
	req := Request{Op: "match", Project: []string{"name", "cpu"}, Limit: 5}
	project := func(readOnly bool) []Result {
		b := &budget{ctx: t.Context(), limit: 100, borrowReadOnlyResults: readOnly}
		r, err := buildBorrowedEntityResponse(2, rows, req, cursorState{}, b, nil, nil)
		if err != nil || len(r.Results) != len(rows) {
			t.Fatalf("projected page: %+v %v", r, err)
		}
		return r.Results
	}
	owned, borrowed := project(false), project(true)
	if !reflect.DeepEqual(owned, borrowed) {
		t.Fatalf("read-only projection changed metadata: %+v vs %+v", owned, borrowed)
	}
	for i, r := range borrowed {
		if r.Entity.FieldSources["cpu"] != rows[i].FieldSources["cpu"] ||
			r.Entity.FieldWriteModes["cpu"] != rows[i].FieldWriteModes["cpu"] || len(rows[i].FieldWriteModes) != 3 {
			t.Fatalf("row %s projected metadata: %+v", r.Entity.ID, r.Entity)
		}
	}
	if _, ok := borrowed[4].Entity.FieldSources["name"]; ok {
		t.Fatal("row without a name inherited its predecessor's metadata")
	}
	delete(owned[0].Entity.FieldSources, "name")
	owned[0].Entity.FieldWriteModes["cpu"] = "edited"
	if owned[1].Entity.FieldSources["name"].Version != 1 || owned[1].Entity.FieldWriteModes["cpu"] != "first" || len(rows[0].FieldSources) != 3 {
		t.Fatal("owned rows shared mutable provenance")
	}
}

func TestProjectionTrimsFieldWriteModes(t *testing.T) {
	entity := graph.Entity{
		ID:              "host:modes",
		Kind:            "host",
		Fields:          graph.Fields{"keep": "value", "drop": "unused"},
		FieldWriteModes: map[string]string{"keep": graph.FieldMergeReplace, "drop": graph.FieldMergeReplace},
	}
	result := Result{Entity: &entity}
	applyProjection(&result, []string{"keep"})
	modes := result.Entity.FieldWriteModes
	if len(modes) != 1 || modes["keep"] != graph.FieldMergeReplace {
		t.Fatalf("field_write_modes = %#v, want only keep", modes)
	}
}

func TestProjectionKeepsMetaFieldsSeparateFromSchemalessFields(t *testing.T) {
	g := graph.New()
	if err := g.ApplyCommit(graph.Commit{
		ID:      "projection-meta-fields",
		Version: 1,
		Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{{
				ID:     "host:meta",
				Kind:   "host",
				Fields: graph.Fields{"id": "field-id", "kind": "field-kind", "hostname": "app-01"},
			}},
		},
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	response, err := Execute(g, Request{
		Op:      "match",
		Kind:    "host",
		Project: []string{"id", "kind", "fields.id", "hostname"},
		Limit:   1,
	})
	if err != nil {
		t.Fatalf("match: %v", err)
	}
	if len(response.Results) != 1 {
		t.Fatalf("results = %#v", response.Results)
	}
	result := response.Results[0]
	if result.Fields["id"] != "host:meta" || result.Fields["kind"] != "host" || result.Fields["fields.id"] != "field-id" {
		t.Fatalf("projected fields = %#v", result.Fields)
	}
	if result.Entity.Fields["id"] != "field-id" || result.Entity.Fields["hostname"] != "app-01" {
		t.Fatalf("entity fields = %#v", result.Entity.Fields)
	}
	if _, ok := result.Entity.Fields["kind"]; ok {
		t.Fatalf("entity fields kept meta kind projection: %#v", result.Entity.Fields)
	}
}

func TestExistsFilterUsesFieldPresenceForNullValues(t *testing.T) {
	g := graph.New()
	if err := g.ApplyCommit(graph.Commit{
		ID:      "exists-null-field",
		Version: 1,
		Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{
				{ID: "host:null-owner", Kind: "host", Fields: graph.Fields{"owner": nil}},
				{ID: "host:missing-owner", Kind: "host", Fields: graph.Fields{"hostname": "missing-owner"}},
			},
		},
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	present, err := Execute(g, Request{
		Op:    "match",
		Kind:  "host",
		Where: []Filter{{Field: "fields.owner", Op: "exists", Value: true}},
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("exists true: %v", err)
	}
	if len(present.Results) != 1 || present.Results[0].Entity.ID != "host:null-owner" {
		t.Fatalf("exists true results = %#v, want null-owner only", present.Results)
	}

	missing, err := Execute(g, Request{
		Op:    "match",
		Kind:  "host",
		Where: []Filter{{Field: "owner", Op: "exists", Value: false}},
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("exists false: %v", err)
	}
	if len(missing.Results) != 1 || missing.Results[0].Entity.ID != "host:missing-owner" {
		t.Fatalf("exists false results = %#v, want missing-owner only", missing.Results)
	}
}

func TestMissingFieldsDoNotMatchValueFilters(t *testing.T) {
	g := graph.New()
	if err := g.ApplyCommit(graph.Commit{
		ID:      "missing-field-filters",
		Version: 1,
		Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{
				{ID: "host:null-owner", Kind: "host", Fields: graph.Fields{"owner": nil}},
				{ID: "host:platform", Kind: "host", Fields: graph.Fields{"owner": "platform"}},
				{ID: "host:missing-owner", Kind: "host", Fields: graph.Fields{"hostname": "missing-owner"}},
			},
		},
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	eqNull, err := Execute(g, Request{
		Op:    "match",
		Kind:  "host",
		Where: []Filter{{Field: "owner", Op: "eq", Value: nil}},
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("eq null: %v", err)
	}
	if len(eqNull.Results) != 1 || eqNull.Results[0].Entity.ID != "host:null-owner" {
		t.Fatalf("eq null results = %#v, want explicit null only", eqNull.Results)
	}

	for _, filter := range []Filter{
		{Field: "owner", Op: "contains", Value: "nil"},
		{Field: "owner", Op: "fuzzy", Value: "nil"},
		{Field: "owner", Op: "lt", Value: "zzz"},
		{Field: "owner", Op: "neq", Value: "platform"},
	} {
		response, err := Execute(g, Request{Op: "match", Kind: "host", Where: []Filter{filter}, Limit: 10})
		if err != nil {
			t.Fatalf("%s filter: %v", filter.Op, err)
		}
		for _, result := range response.Results {
			if result.Entity.ID == "host:missing-owner" {
				t.Fatalf("%s matched missing field: %#v", filter.Op, response.Results)
			}
		}
	}
}

func TestNeighborProjectionDoesNotChangeSortInput(t *testing.T) {
	g := graph.New()
	if err := g.ApplyCommit(graph.Commit{
		ID:      "neighbor-projection-sort",
		Version: 1,
		Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{
				{ID: "service:api", Kind: "service"},
				{ID: "host:app-01", Kind: "host", Fields: graph.Fields{"hostname": "app-01", "cpu": 1}},
				{ID: "host:app-02", Kind: "host", Fields: graph.Fields{"hostname": "app-02", "cpu": 2}},
			},
			UpsertEdges: []graph.Edge{
				{ID: "edge:api-host-1", Type: "runs_on", From: "service:api", To: "host:app-01"},
				{ID: "edge:api-host-2", Type: "runs_on", From: "service:api", To: "host:app-02"},
			},
		},
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	response, err := Execute(g, Request{
		Op:           "neighbors",
		ID:           "service:api",
		Direction:    "out",
		RelationType: "runs_on",
		Sort:         []SortSpec{{Field: "cpu", Desc: true}},
		Project:      []string{"hostname"},
		Limit:        10,
	})
	if err != nil {
		t.Fatalf("neighbors: %v", err)
	}
	if len(response.Results) != 2 || response.Results[0].Entity.ID != "host:app-02" {
		t.Fatalf("results = %#v, want highest cpu first", response.Results)
	}
	if _, ok := response.Results[0].Fields["cpu"]; ok {
		t.Fatalf("projection leaked cpu: %#v", response.Results[0].Fields)
	}
}

func TestMetadataFilterDoesNotUseFieldIndex(t *testing.T) {
	g := seedCMDBGraph(t)
	response, err := Execute(g, Request{
		Op:    "match",
		Where: []Filter{{Field: "id", Op: "eq", Value: "service:api"}},
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("metadata filter: %v", err)
	}
	if len(response.Results) != 1 || response.Results[0].Entity.ID != "service:api" {
		t.Fatalf("metadata filter results = %#v", response.Results)
	}
}

func TestNonScalarEqualityFilterDoesNotUseFieldIndex(t *testing.T) {
	g := graph.New()
	err := g.ApplyCommit(graph.Commit{
		ID:      "non-scalar-filter",
		Version: 1,
		Mutations: graph.Mutations{
			UpsertCITypes: []graph.CIType{{Name: "host", Fields: map[string]graph.FieldSpec{"meta": {Type: "object", Indexed: true}}}},
			UpsertEntities: []graph.Entity{{ID: "host:app-01", Kind: "host", Fields: graph.Fields{
				"meta": map[string]any{"env": "prod"},
			}}},
		},
	})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	request := Request{
		Op:    "match",
		Kind:  "host",
		Where: []Filter{{Field: "meta", Op: "eq", Value: map[string]any{"env": "prod"}}},
	}
	plan := PlanQuery(g, request)
	if plan.Strategy == "field-index" {
		t.Fatalf("non-scalar filter used field index: %#v", plan)
	}
	response, err := Execute(g, request)
	if err != nil {
		t.Fatalf("match: %v", err)
	}
	if len(response.Results) != 1 || response.Results[0].Entity.ID != "host:app-01" {
		t.Fatalf("results = %#v", response.Results)
	}
}

func TestLazyReadRequiresEntityPagesForMaterialization(t *testing.T) {
	request := Request{
		Op:    "match",
		Kind:  "host",
		Where: []Filter{{Field: "hostname", Op: "eq", Value: "app-01"}},
	}
	stats := PlannerStats{
		Version: 1,
		Indexes: []PlannerIndexStat{{
			Kind: "host", Field: "hostname", Status: "ready", EntryCount: 1, DistinctValues: 1,
		}},
	}
	if SupportsLazyRead(request, stats) {
		t.Fatal("lazy read should be disabled when catalog has no entity pages")
	}
	stats.EntityPages = []PlannerEntityPageStat{{Shard: "68", EntityCount: 1}}
	if !SupportsLazyRead(request, stats) {
		t.Fatal("lazy read should be enabled when index and entity pages are available")
	}
}

func TestImpactShortestPathAndPathFilter(t *testing.T) {
	g := seedCMDBGraph(t)
	impact, err := Execute(g, Request{
		Op:    "impact",
		ID:    "service:frontend",
		Depth: 2,
		Path:  PathFilter{EndKind: "database"},
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("impact: %v", err)
	}
	if len(impact.Results) != 1 {
		t.Fatalf("impact results = %#v", impact.Results)
	}
	if pathEnd(*impact.Results[0].Path).ID != "db:postgres" {
		t.Fatalf("impact path end = %#v", pathEnd(*impact.Results[0].Path))
	}

	shortest, err := Execute(g, Request{
		Op:           "shortest_path",
		ID:           "service:frontend",
		TargetID:     "db:postgres",
		RelationType: "depends_on",
		Direction:    "out",
		Depth:        4,
		Project:      []string{"name"},
	})
	if err != nil {
		t.Fatalf("shortest_path: %v", err)
	}
	if len(shortest.Results) != 1 || len(shortest.Results[0].Path.Edges) != 2 {
		t.Fatalf("shortest path = %#v", shortest.Results)
	}
	if shortest.Results[0].Fields["name"] != "postgres" {
		t.Fatalf("shortest path projection = %#v", shortest.Results[0].Fields)
	}
}

func TestQueryCostLimit(t *testing.T) {
	g := seedCMDBGraph(t)
	_, err := Execute(g, Request{
		Op:        "traverse",
		ID:        "service:frontend",
		Direction: "out",
		Depth:     4,
		CostLimit: 1,
	})
	if !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("err = %v, want ErrLimitExceeded", err)
	}
}

func TestInvalidFilterAndAggregateOpsReturnErrInvalid(t *testing.T) {
	g := seedCMDBGraph(t)
	_, err := Execute(g, Request{
		Op:    "match",
		Kind:  "host",
		Where: []Filter{{Field: "hostname", Op: "regex", Value: "app-.*"}},
	})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("filter err = %v, want ErrInvalid", err)
	}
	_, err = Execute(g, Request{
		Op:        "match",
		Kind:      "host",
		Aggregate: []Aggregation{{Op: "median", Field: "cpu"}},
	})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("aggregate err = %v, want ErrInvalid", err)
	}
	_, err = Execute(g, Request{
		Op:        "match",
		Kind:      "host",
		Aggregate: []Aggregation{{Op: "avg"}},
	})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("aggregate missing field err = %v, want ErrInvalid", err)
	}
	_, err = Execute(g, Request{
		Op:    "match",
		Kind:  "host",
		Where: []Filter{{Field: "owner", Op: "exists", Value: "yes"}},
	})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("exists value err = %v, want ErrInvalid", err)
	}
	_, err = Execute(g, Request{
		Op:    "match",
		Kind:  "host",
		Where: []Filter{{Field: "region", Op: "in", Value: "us-east-1"}},
	})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("in scalar value err = %v, want ErrInvalid", err)
	}
}

func TestInvalidQueryControlsReturnErrInvalid(t *testing.T) {
	g := seedCMDBGraph(t)
	cases := []Request{
		{Op: "match", Kind: "host", Limit: -1},
		{Op: "match", Kind: "host", TimeoutMS: -1},
		{Op: "match", Kind: "host", CostLimit: -1},
		{Op: "traverse", ID: "service:frontend", Depth: -1},
		{Op: "traverse", ID: "service:frontend", Path: PathFilter{MaxPaths: -1}},
		{Op: "traverse", ID: "service:frontend", DirectionStrategy: "reverse"},
		{Op: "shortest_path", ID: "service:frontend", TargetID: "db:primary", Direction: "sideways"},
	}
	for _, request := range cases {
		if _, err := Execute(g, request); !errors.Is(err, ErrInvalid) {
			t.Fatalf("request %#v err = %v, want ErrInvalid", request, err)
		}
	}
}

func TestQueryShapeLimitsRejectAmplification(t *testing.T) {
	expression := &FilterExpr{Field: "region", Op: "eq", Value: "us-east-1"}
	for range maxFilterExpressionDepth {
		expression = &FilterExpr{Op: "not", Children: []FilterExpr{*expression}}
	}
	cases := []Request{
		{
			Op: "match", Kind: "host",
			Where: []Filter{{Field: "region", Op: "in", Value: make([]string, maxInFilterValues+1)}},
		},
		{Op: "match", Kind: "host", Sort: make([]SortSpec, maxQuerySortSpecs+1)},
		{Op: "match", Kind: "host", WhereExpr: expression},
		{
			Op: "match", Kind: "host",
			WhereExpr: &FilterExpr{Field: "region", Op: "eq", Value: "us-east-1", Children: []FilterExpr{{Field: "owner", Op: "eq", Value: "team-a"}}},
		},
		{Op: "match", Kind: "host", CostLimit: maxQueryCostLimit + 1},
	}
	for _, request := range cases {
		if err := ValidateRequest(request); !errors.Is(err, ErrInvalid) {
			t.Fatalf("request %#v err = %v, want ErrInvalid", request, err)
		}
	}
}

func TestExecuteContextPreservesCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := ExecuteContext(ctx, seedCMDBGraph(t), Request{Op: "match", Kind: "host"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

func TestExplainValidatesTargetRequest(t *testing.T) {
	g := seedCMDBGraph(t)
	_, err := Execute(g, Request{
		Op:       "explain",
		TargetOp: "match",
		Kind:     "host",
		Where:    []Filter{{Field: "hostname", Op: "regex", Value: "app-.*"}},
	})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("explain err = %v, want ErrInvalid", err)
	}
	_, err = Execute(g, Request{
		Op:        "explain",
		TargetOp:  "traverse",
		ID:        "service:frontend",
		CostLimit: -1,
	})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("explain control err = %v, want ErrInvalid", err)
	}
}

func TestExplainAndProfileExposeQueryPlan(t *testing.T) {
	g := seedCMDBGraph(t)
	explain, err := Execute(g, Request{
		Op:       "explain",
		TargetOp: "match",
		Kind:     "host",
		Where:    []Filter{{Field: "hostname", Op: "eq", Value: "app-01"}},
	})
	if err != nil {
		t.Fatalf("explain: %v", err)
	}
	if explain.Plan == nil || explain.Plan.Strategy != "field-index" || explain.Plan.Index != "field:host.hostname" {
		t.Fatalf("explain plan = %#v", explain.Plan)
	}
	if len(explain.Results) != 0 {
		t.Fatalf("explain should not execute query: %#v", explain.Results)
	}

	profile, err := Execute(g, Request{
		Op:       "profile",
		TargetOp: "match",
		Kind:     "host",
		Where:    []Filter{{Field: "hostname", Op: "eq", Value: "app-01"}},
	})
	if err != nil {
		t.Fatalf("profile: %v", err)
	}
	if profile.Plan == nil || profile.Plan.EstimatedRows != 1 || profile.Stats.Scanned != 1 || profile.Stats.Returned != 1 || len(profile.Results) != 1 {
		t.Fatalf("profile response = %#v", profile)
	}
}

func rangeScanFixture(t *testing.T) *graph.Graph {
	t.Helper()
	g := graph.New()
	if err := g.ApplyCommit(graph.Commit{
		ID: "range-fixture", Version: 1,
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{
			{ID: "item:num-neg10", Kind: "item", Fields: graph.Fields{"value": -10, "name": "neg-ten"}},
			{ID: "item:num-neg2-5", Kind: "item", Fields: graph.Fields{"value": -2.5, "name": "neg-two-five"}},
			{ID: "item:num-json-neg1-25", Kind: "item", Fields: graph.Fields{"value": json.Number("-1.25"), "name": "neg-one"}},
			{ID: "item:num-zero", Kind: "item", Fields: graph.Fields{"value": 0, "name": "zero"}},
			{ID: "item:num-decimal", Kind: "item", Fields: graph.Fields{"value": 1.25, "name": "one"}},
			{ID: "item:num-json-two", Kind: "item", Fields: graph.Fields{"value": json.Number("2"), "name": "two"}},
			{ID: "item:num-ten", Kind: "item", Fields: graph.Fields{"value": int64(10), "name": "ten"}},
			{ID: "item:str-one", Kind: "item", Fields: graph.Fields{"value": "1", "name": "string-one"}},
			{ID: "item:str-ten", Kind: "item", Fields: graph.Fields{"value": "10", "name": "string-ten"}},
			{ID: "item:str-two", Kind: "item", Fields: graph.Fields{"value": "2", "name": "string-two"}},
			{ID: "item:str-alpha", Kind: "item", Fields: graph.Fields{"value": "alpha", "name": "alpha"}},
			{ID: "item:str-app-delete", Kind: "item", Fields: graph.Fields{"value": "app-delete", "name": "delete"}},
			{ID: "item:str-app-42", Kind: "item", Fields: graph.Fields{"value": "app-42", "name": "app-number"}},
		}},
	}); err != nil {
		t.Fatalf("seed range fixture: %v", err)
	}
	return g
}

func assertMaterializedRangeMatchesFullScan(t *testing.T, indexed *graph.Graph, request Request) {
	t.Helper()
	indexedResponse, err := Execute(indexed, request)
	if err != nil {
		t.Fatalf("indexed range execute: %v", err)
	}
	if indexedResponse.Plan == nil || indexedResponse.Plan.Strategy != "field-index-scan" {
		t.Fatalf("indexed range plan = %#v, want field-index-scan", indexedResponse.Plan)
	}
	fullScanResponse, err := Execute(unindexedGraphFrom(indexed), request)
	if err != nil {
		t.Fatalf("full scan execute: %v", err)
	}
	indexedIDs := resultEntityIDs(indexedResponse.Results)
	fullScanIDs := resultEntityIDs(fullScanResponse.Results)
	if !slices.Equal(indexedIDs, fullScanIDs) {
		t.Fatalf("indexed ids = %#v, full scan ids = %#v", indexedIDs, fullScanIDs)
	}
}

func unindexedGraphFrom(source *graph.Graph) *graph.Graph {
	snapshot := source.Snapshot()
	g := graph.New()
	g.Version = snapshot.Version
	for _, entity := range snapshot.Entities {
		g.Entities.Set(entity.ID, entity)
	}
	return g
}

func seedCMDBGraph(t *testing.T) *graph.Graph {
	t.Helper()
	g := graph.New()
	err := g.ApplyCommit(graph.Commit{
		ID:      "cmdb-query",
		Version: 1,
		Mutations: graph.Mutations{
			UpsertCITypes: []graph.CIType{
				{
					Name: "host",
					Fields: map[string]graph.FieldSpec{
						"hostname": {Type: "string", Indexed: true},
						"region":   {Type: "string", Indexed: true},
						"cpu":      {Type: "number", Indexed: true},
						"owner":    {Type: "string"},
					},
				},
				{Name: "service"},
				{Name: "database"},
			},
			UpsertEntities: []graph.Entity{
				{ID: "host:app-01", Kind: "host", Fields: graph.Fields{"hostname": "app-01", "region": "us-east-1", "cpu": 8, "owner": "platform"}},
				{ID: "host:app-02", Kind: "host", Fields: graph.Fields{"hostname": "app-02", "region": "eu-west-1", "cpu": 16, "owner": "platform"}},
				{ID: "host:db-01", Kind: "host", Fields: graph.Fields{"hostname": "db-01", "region": "us-east-1", "cpu": 4}},
				{ID: "service:frontend", Kind: "service", Fields: graph.Fields{"name": "frontend"}},
				{ID: "service:api", Kind: "service", Fields: graph.Fields{"name": "api"}},
				{ID: "db:postgres", Kind: "database", Fields: graph.Fields{"name": "postgres"}},
			},
			UpsertEdges: []graph.Edge{
				{ID: "edge:frontend-api", Type: "depends_on", From: "service:frontend", To: "service:api"},
				{ID: "edge:api-db", Type: "depends_on", From: "service:api", To: "db:postgres"},
				{ID: "edge:frontend-host", Type: "runs_on", From: "service:frontend", To: "host:app-01"},
				{ID: "edge:api-host", Type: "runs_on", From: "service:api", To: "host:app-02"},
			},
		},
	})
	if err != nil {
		t.Fatalf("seed cmdb graph: %v", err)
	}
	return g
}
