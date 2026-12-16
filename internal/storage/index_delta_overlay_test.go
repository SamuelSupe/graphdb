package storage

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/query"
)

// Start with a real compacted graph and keep its catalog fixed while the
// normal writer advances the manifest. The oracle is a separate cold load.
func overlayAgainstColdGraph(t *testing.T, merge bool, changes ...graph.Mutations) (*DeltaOverlayLookup, *graph.Graph) {
	t.Helper()
	ctx := t.Context()
	mem := NewMemoryStore()
	s := NewTenantStore(mem, "test")
	t.Cleanup(s.StopBackground)
	commit := func(m graph.Mutations) {
		t.Helper()
		if _, err := s.Commit(ctx, "tenant", m, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	commit(graph.Mutations{
		UpsertCITypes:       []graph.CIType{{Name: "host", Fields: map[string]graph.FieldSpec{"env": {Type: "string", Indexed: true}}}},
		UpsertRelationTypes: []graph.RelationType{{Name: "link", FromKind: "host", ToKind: "host", Directed: true}},
		UpsertEntities: []graph.Entity{
			{ID: "a", Kind: "host", Fields: graph.Fields{"env": "old"}},
			{ID: "b", Kind: "host", Fields: graph.Fields{"env": "blue"}},
			{ID: "c", Kind: "host", Fields: graph.Fields{"env": "red"}},
		},
		UpsertEdges: []graph.Edge{
			{ID: "original", Type: "link", From: "a", To: "b", Fields: graph.Fields{"preserved": "yes"}},
			{ID: "incoming", Type: "link", From: "c", To: "a"},
		},
	})
	if merge {
		commit(graph.Mutations{MergeEntities: []graph.MergeRequest{{TargetID: "a", SourceIDs: []string{"b"}}}})
	}
	if _, err := s.Compact(ctx, "tenant"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RebuildIndexes(ctx, "tenant"); err != nil {
		t.Fatal(err)
	}
	opts, _, ok, err := s.OpenIndexLookupWithOverlay(ctx, "tenant", true)
	base, valid := opts.IndexLookup.(*PersistedIndexLookup)
	if err != nil || !ok || !valid {
		t.Fatalf("base lookup: %T, %v %v", opts.IndexLookup, ok, err)
	}
	for _, m := range changes {
		commit(m)
	}
	reader := NewTenantStore(mem, "test")
	t.Cleanup(reader.StopBackground)
	truth, manifest, err := reader.Load(ctx, "tenant")
	if err != nil {
		t.Fatal(err)
	}
	tail, ok, err := reader.BuildCommitTailDelta(ctx, "tenant", base, manifest)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		return nil, truth
	}
	return &DeltaOverlayLookup{Base: base, Delta: tail}, truth
}

func TestOverlayUsesCanonicalEdgesAndOwnsReturnedValues(t *testing.T) {
	ctx := t.Context()
	d, truth := overlayAgainstColdGraph(t, false, graph.Mutations{
		UpsertEdges: []graph.Edge{{ID: "second", Type: "link", From: "a", To: "b", Fields: graph.Fields{"changed": "yes"}}},
	})
	if d == nil {
		t.Fatal("simple edge overlay unavailable")
	}
	id := graph.CanonicalEdgeIDParts("link", "a", "b")
	want, found := truth.GetEdge(id)
	if !found || want.Fields["preserved"] != "yes" || want.Fields["changed"] != "yes" {
		t.Fatalf("cold truth: %+v", want)
	}
	out, ok, err := d.OutEdges(ctx, "a", nil)
	if err != nil || !ok || len(out) != 1 {
		t.Fatalf("forward lookup: %+v ok=%t err=%v", out, ok, err)
	}
	if !reflect.DeepEqual(out[0], want) {
		t.Errorf("alias upsert changed the prior edge: fields=%v sources=%v want=%v %v", out[0].Fields, out[0].Sources, want.Fields, want.Sources)
	}
	out[0].Fields["changed"] = "caller"
	out[0].Sources[0].EdgeID = "caller"
	in, ok, err := d.InEdges(ctx, "b", nil)
	if err != nil || !ok || len(in) != 1 || in[0].Fields["changed"] != "yes" || in[0].Sources[0].EdgeID == "caller" {
		t.Errorf("caller changed later reverse read: %+v ok=%t err=%v", in, ok, err)
	}
}

func TestOverlayDeletesByTripleEvenWhenAliasIsPresent(t *testing.T) {
	d, truth := overlayAgainstColdGraph(t, false, graph.Mutations{DeleteEdgeRequests: []graph.EdgeDeleteRequest{{ID: "original", Type: "link", From: "a", To: "b"}}})
	if d == nil {
		t.Fatal("triple delete unavailable")
	}
	if _, ok := truth.GetEdge(graph.CanonicalEdgeIDParts("link", "a", "b")); ok {
		t.Fatal("cold graph kept deleted edge")
	}
	edges, ok, err := d.OutEdges(t.Context(), "a", nil)
	if err != nil || !ok || len(edges) != 0 {
		t.Fatalf("overlay resurrected deleted edge: %+v ok=%t err=%v", edges, ok, err)
	}
}

func TestOverlayCannotTreatMergedAliasAsMissing(t *testing.T) {
	for _, m := range []graph.Mutations{
		{DeleteEntities: []string{"b"}},
		{DeleteEntityRequests: []graph.EntityDeleteRequest{{ID: "b"}}},
	} {
		d, truth := overlayAgainstColdGraph(t, true, m)
		if _, ok := truth.GetEntity("a"); ok {
			t.Fatal("cold graph still has merged target")
		}
		if d != nil {
			if _, ok, err := d.GetEntity(t.Context(), "a", nil); err != nil || ok {
				t.Errorf("deleting merged alias left its target visible: %v, err=%v", m, err)
			}
		}
	}
}

func TestOverlayPostingsAndDirectedCursor(t *testing.T) {
	ctx := t.Context()
	d, truth := overlayAgainstColdGraph(t, false, graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "a", Kind: "host", Fields: graph.Fields{"env": "blue"}}, {ID: "d", Kind: "host", Fields: graph.Fields{"env": "red"}}},
		DeleteEntities: []string{"c"},
		UpsertEdges:    []graph.Edge{{ID: "self", Type: "link", From: "a", To: "a"}, {ID: "reverse", Type: "link", From: "d", To: "a"}},
	})
	if d == nil {
		t.Fatal("mixed overlay unavailable")
	}
	blue, _ := graph.ScalarIndexKey("blue")
	red, _ := graph.ScalarIndexKey("red")
	want := map[string][]string{blue: {"a", "b"}, red: {"d"}}
	got, ok, err := d.ScanFieldIndex(ctx, "host", "env")
	if err != nil || !ok || !reflect.DeepEqual(got, want) {
		t.Errorf("postings=%v want=%v ok=%t err=%v", got, want, ok, err)
	}
	got, ok, err = d.ScanFieldIndexWithFilters(ctx, "host", "env", []query.Filter{{Field: "env", Op: "prefix", Value: "bl"}})
	if err != nil || !ok || !reflect.DeepEqual(got, map[string][]string{blue: {"a", "b"}}) {
		t.Errorf("filtered=%v ok=%t err=%v", got, ok, err)
	}
	var order []string
	for _, e := range truth.Edges.All() {
		if e.From == "a" {
			order = append(order, e.ID+"/out")
		}
		if e.To == "a" {
			order = append(order, e.ID+"/in")
		}
	}
	slices.Sort(order)
	for _, start := range []string{"", graph.CanonicalEdgeIDParts("link", "a", "a"), "z"} {
		var got []string
		ok, err := d.VisitBothEdges(ctx, "a", map[string]struct{}{"link": {}}, start, func(e graph.Edge, dir string) (bool, error) {
			got = append(got, e.ID+"/"+dir)
			return true, nil
		})
		i, _ := slices.BinarySearch(order, start)
		if err != nil || !ok || !slices.Equal(got, order[i:]) {
			t.Errorf("start=%s got=%v want=%v ok=%t err=%v", start, got, order[i:], ok, err)
		}
	}
	for stopAt := 1; stopAt <= len(order); stopAt++ {
		for _, failure := range []error{nil, errors.New("visit failed")} {
			n := 0
			ok, err := d.VisitBothEdges(ctx, "a", nil, "", func(e graph.Edge, dir string) (bool, error) {
				n++
				if n == stopAt {
					return false, failure
				}
				return true, nil
			})
			if n != stopAt || err != failure || !ok {
				t.Errorf("stop=%d delivered=%d ok=%t err=%v", stopAt, n, ok, err)
			}
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	calls := 0
	_, err = d.VisitBothEdges(canceled, "a", nil, "", func(graph.Edge, string) (bool, error) { calls++; cancel(); return true, nil })
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Errorf("delivered %d edges after cancel, err=%v", calls, err)
	}
}

func TestOverlayValidatesCursorOnChangedEntity(t *testing.T) {
	d, truth := overlayAgainstColdGraph(t, false, graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "a", Kind: "host", Fields: graph.Fields{"env": "changed"}}, {ID: "d", Kind: "host"}, {ID: "e", Kind: "host"}},
	})
	if d == nil {
		t.Fatal("entity overlay unavailable")
	}
	shell := graph.New()
	shell.Version = truth.Version
	opts := query.ExecuteOptions{IndexLookup: d, EntityLookup: d, AuthoritativeEntityLookup: true, PlannerStats: query.PlannerStats{Version: truth.Version, EntityScanAvailable: true}}
	req := query.Request{Op: "match", Kind: "host", Limit: 1}
	var got []string
	want := []string{"a", "b", "c", "d", "e"}
	slices.SortFunc(want, func(a, b string) int {
		if a == b {
			return 0
		}
		if entityShardOrderLess(a, b) {
			return -1
		}
		return 1
	})
	for len(got) <= len(want) {
		page, err := query.ExecuteContextWithOptions(t.Context(), shell, req, opts)
		if err != nil || len(page.Results) != 1 || page.Results[0].Entity == nil {
			t.Fatalf("page after %v: %v, %v", got, page.Results, err)
		}
		got = append(got, page.Results[0].Entity.ID)
		if page.NextCursor == "" {
			break
		}
		req.Cursor = page.NextCursor
	}
	if !slices.Equal(got, want) {
		t.Fatalf("overlay pagination=%v want %v", got, want)
	}
}

func TestOverlayFirstInsertAfterEmptyBase(t *testing.T) {
	ctx := t.Context()
	mem := NewMemoryStore()
	s := NewTenantStore(mem, "test")
	defer s.StopBackground()
	if _, err := s.Commit(ctx, "first", graph.Mutations{UpsertCITypes: []graph.CIType{{Name: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Compact(ctx, "first"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RebuildIndexes(ctx, "first"); err != nil {
		t.Fatal(err)
	}
	catalog, err := s.GetIndexCatalog(ctx, "first")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(ctx, "first", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "a", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	reader := NewTenantStore(mem, "test")
	defer reader.StopBackground()
	opts, ok := reader.tryQueryOptionsWithDeltaOverlayForCatalog(ctx, "first", catalog, 2, false)
	if !ok || !query.SupportsLazyRead(query.Request{Op: "match", Kind: "host"}, opts.PlannerStats) {
		t.Fatal("simple first insert unavailable")
	}
	shell := graph.New()
	shell.Version = 2
	page, err := query.ExecuteContextWithOptions(ctx, shell, query.Request{Op: "match", Kind: "host"}, opts)
	if err != nil || len(page.Results) != 1 || page.Results[0].Entity.ID != "a" {
		t.Fatalf("first insert is absent from overlay: %+v err=%v", page.Results, err)
	}
}
