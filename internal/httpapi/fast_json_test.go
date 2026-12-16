package httpapi

import (
	"bytes"
	"encoding/json"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/query"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

func TestFastJSONMatchesStdlibEncoding(t *testing.T) {
	now := time.Date(2026, 12, 7, 15, 4, 5, 123456789, time.UTC)
	zeroTime := time.Time{}

	entityWithLabels := graph.Entity{
		ID:   "host:alpha\"<>&\n\t\x01\u2028\u2029",
		Kind: "host",
		Fields: graph.Fields{
			"hostname":                "web-01",
			"cpu":                     float64(8),
			"load":                    0.125,
			"small_sci":               1e-8,
			"active":                  true,
			"nil_val":                 nil,
			"nested":                  map[string]any{"b": 2, "a": []any{"x", 1.5, false}},
			graph.ReservedLabelsField: []any{"prod", "tier-1"},
		},
		FieldWriteModes: map[string]string{"hostname": "replace", "cpu": "merge"},
		FieldSources: map[string]graph.FieldSource{
			"hostname": {Source: "agent", Priority: 10, Confidence: 0.9, Version: 3, UpdatedAt: now},
			"cpu":      {Priority: 0, UpdatedAt: zeroTime},
		},
		ExistenceSource: &graph.FieldSource{Source: "cmdb", Priority: 20, UpdatedAt: now},
		Source:          "agent",
		ExternalID:      "ext-1",
		Identity:        map[string]any{"serial": "SN-01", "rack": 4},
		Confidence:      0.95,
		SourceRank:      15,
		Sources: []graph.EntitySource{
			{Source: "agent", ExternalID: "ext-1", Confidence: 0.95, Priority: 15, ObservedAt: now, Stale: false, StaleAt: zeroTime},
			{Source: "legacy", ExternalID: "ext-2", Stale: true, StaleAt: now},
		},
		MergedFrom: []string{"host:old-1", "host:old-2"},
		SplitFrom:  "host:parent",
		Version:    42,
		CreatedAt:  now,
		UpdatedAt:  now,
	}

	minimalEntity := graph.Entity{
		ID:        "host:min",
		Kind:      "host",
		Version:   1,
		CreatedAt: now,
		UpdatedAt: now,
	}

	edgeFull := graph.Edge{
		ID:     "edge:1",
		Type:   "runs_on",
		From:   "svc:api",
		To:     "host:min",
		Fields: graph.Fields{"weight": 3, "note": "<ok>&\"yes\""},
		FieldSources: map[string]graph.FieldSource{
			"weight": {Source: "agent", Priority: 5, UpdatedAt: now},
		},
		Source:          "agent",
		ExternalID:      "e-ext-1",
		Confidence:      0.8,
		SourceRank:      5,
		Sources:         []graph.EdgeSource{{Source: "agent", ExternalID: "e-ext-1", EdgeID: "edge:1", Confidence: 0.8, Priority: 5, ObservedAt: now}},
		ExistenceSource: &graph.FieldSource{Source: "agent", Priority: 5, UpdatedAt: now},
		Version:         42,
		CreatedAt:       now,
		UpdatedAt:       now,
	}

	cases := []struct {
		name  string
		value any
	}{
		{
			name: "entity_scan_full",
			value: storage.EntityScanResult{
				TenantID:    "tenant-a",
				Version:     42,
				Entities:    []graph.Entity{entityWithLabels, minimalEntity},
				NextCursor:  "cur-123",
				IndexedRead: true,
			},
		},
		{
			name: "entity_scan_nil_entities",
			value: storage.EntityScanResult{
				TenantID: "tenant-a",
				Version:  0,
				Entities: nil,
			},
		},
		{
			name: "entity_scan_empty_entities",
			value: storage.EntityScanResult{
				TenantID: "tenant-a",
				Version:  1,
				Entities: []graph.Entity{},
			},
		},
		{
			name: "edge_scan_full",
			value: storage.EdgeScanResult{
				TenantID:    "tenant-a",
				Version:     42,
				Edges:       []graph.Edge{edgeFull},
				NextCursor:  "ecur-1",
				IndexedRead: false,
			},
		},
		{
			name: "query_response_match_and_path",
			value: query.Response{
				Version: 42,
				Results: []query.Result{
					{Entity: &entityWithLabels, Fields: map[string]any{"hostname": "web-01"}, Score: 7},
					{Edge: &edgeFull, Direction: "out"},
					{Path: &graph.Path{Entities: []graph.Entity{entityWithLabels, minimalEntity}, Edges: []graph.Edge{edgeFull}}},
					{Path: &graph.Path{Entities: nil, Edges: nil}},
				},
				NextCursor: "qcur-1",
				Stats:      query.Stats{Scanned: 1250, Visited: 20, Returned: 4, Cost: 1250, TimedOut: false, Truncated: true},
				Aggregates: map[string]any{"count": 4, "avg_cpu": 8.5},
				Groups: []query.AggregateGroup{
					{Key: map[string]any{"region": "us-east"}, Aggregates: map[string]any{"count": 2}},
				},
			},
		},
		{
			name: "query_response_nil_results",
			value: query.Response{
				Version: 1,
				Results: nil,
				Stats:   query.Stats{TimedOut: true},
			},
		},
		{
			name: "ingest_result_ok",
			value: storage.IngestResult{
				BatchID: "b-1",
				Version: 99,
				Applied: 20,
				Failed:  0,
				Skipped: false,
				Cursor:  "c-99",
			},
		},
		{
			name: "ingest_result_failures_and_conflicts",
			value: storage.IngestResult{
				DetailsTruncated: true,
				BatchID:          "b-2",
				Version:          100,
				Applied:          1,
				Failed:           1,
				ErrorCode:        "partial",
				Suppressed:       1,
				Skipped:          true,
				SkipReason:       storage.IngestSkipReasonLogicalNoop,
				Failures:         []storage.IngestFailure{{Index: 1, ExternalID: "e1", Error: "bad <val>"}},
				Conflicts:        []storage.IngestConflict{{Index: 0, Field: "cpu", Message: "suppressed"}},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdBuf bytes.Buffer
			if err := json.NewEncoder(&stdBuf).Encode(responseJSONValue(tc.value)); err != nil {
				t.Fatalf("stdlib encode failed: %v", err)
			}
			enc := getFastJSONEncoder()
			defer putFastJSONEncoder(enc)
			handled, err := enc.tryEncode(tc.value)
			if err != nil {
				t.Fatalf("fast encode failed: %v", err)
			}
			if !handled {
				t.Fatalf("expected fast encoder to handle %T", tc.value)
			}
			if len(enc.buf) == 0 || enc.buf[len(enc.buf)-1] != '\n' {
				t.Fatalf("fast encode missing trailing newline: %q", string(enc.buf))
			}

			var stdVal, fastVal any
			if err := json.Unmarshal(stdBuf.Bytes(), &stdVal); err != nil {
				t.Fatalf("unmarshal stdlib output: %v", err)
			}
			if err := json.Unmarshal(enc.buf, &fastVal); err != nil {
				t.Fatalf("unmarshal fast output: %v\nraw: %s", err, string(enc.buf))
			}
			if !reflect.DeepEqual(stdVal, fastVal) {
				t.Fatalf("semantic mismatch:\nstd:  %s\nfast: %s", stdBuf.String(), string(enc.buf))
			}
		})
	}
}

func TestFastJSONRepeatedAndChangingFieldSets(t *testing.T) {
	now := time.Date(2026, 11, 12, 13, 14, 15, 16, time.UTC)
	local := now.In(time.FixedZone("offset", 8*3600))
	fields := []graph.Fields{
		{"a": 0.0, "b": now, "c": map[string]any{"b": "nested", "d": []any{1, 2}}},
		{"a": math.Copysign(0, -1), "b": local, "c": map[string]any{"a": nil, "b": false}},
		{"a": .85, "b": time.Time{}, "d": local},
		{"a": .85, "b": now, "c": []any{now, local, 0.0, math.Copysign(0, -1), .85}},
	}
	enc := getFastJSONEncoder()
	defer putFastJSONEncoder(enc)
	for _, m := range fields {
		// Streaming snapshots reset the output without returning the encoder.
		enc.buf = enc.buf[:0]
		if err := enc.appendAnyMap(m); err != nil {
			t.Fatal(err)
		}
		want, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(enc.buf, want) {
			t.Fatalf("got %s, want %s", enc.buf, want)
		}
	}
}
