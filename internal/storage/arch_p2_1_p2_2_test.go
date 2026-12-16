package storage

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/query"
)

func TestArch_P2_1_CommitTailDeltaOverlayStrongConsistencyINV47(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	store := NewTenantStore(mem, "graphdb")

	// v1: seed schema, entities, edges, compact and build full indexes + reverse index.
	if _, err := store.Commit(ctx, "t-delta", graph.Mutations{
		UpsertCITypes: []graph.CIType{
			{
				Name: "host",
				Fields: map[string]graph.FieldSpec{
					"env": {Type: "string", Indexed: true},
				},
			},
		},
		UpsertRelationTypes: []graph.RelationType{
			{Name: "links", FromKind: "host", ToKind: "host", Directed: true},
		},
		UpsertEntities: []graph.Entity{
			{ID: "host:1", Kind: "host", Fields: graph.Fields{"env": "prod", "tier": "web"}},
			{ID: "host:2", Kind: "host", Fields: graph.Fields{"env": "prod", "tier": "db"}},
			{ID: "host:3", Kind: "host", Fields: graph.Fields{"env": "staging"}},
		},
		UpsertEdges: []graph.Edge{
			{ID: "e:1-2", Type: "links", From: "host:1", To: "host:2"},
			{ID: "e:2-3", Type: "links", From: "host:2", To: "host:3"},
		},
	}, CommitOptions{}); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}
	if _, err := store.Compact(ctx, "t-delta"); err != nil {
		t.Fatalf("Compact v1: %v", err)
	}
	if _, err := store.RebuildIndexes(ctx, "t-delta"); err != nil {
		t.Fatalf("RebuildIndexes v1: %v", err)
	}

	// Snapshot the index catalog & reverse catalog at v1 before committing v2..v4,
	// then restore those v1 catalog pointers so the index catalog lags manifest v4!
	catKey := store.indexCatalogKey("t-delta")
	revCatKey := store.reverseIndexCatalogKey("t-delta")
	savedCat, err := mem.Get(ctx, catKey)
	if err != nil {
		t.Fatalf("save v1 catalog: %v", err)
	}
	savedRevCat, err := mem.Get(ctx, revCatKey)
	if err != nil {
		t.Fatalf("save v1 reverse catalog: %v", err)
	}

	// v2: update host:1 env prod->canary, add host:4 in prod + edge e:1-4.
	if _, err := store.Commit(ctx, "t-delta", graph.Mutations{
		UpsertEntities: []graph.Entity{
			{ID: "host:1", Kind: "host", Fields: graph.Fields{"env": "canary"}},
			{ID: "host:4", Kind: "host", Fields: graph.Fields{"env": "prod"}},
		},
		UpsertEdges: []graph.Edge{
			{ID: "e:1-4", Type: "links", From: "host:1", To: "host:4"},
		},
	}, CommitOptions{}); err != nil {
		t.Fatalf("Commit v2: %v", err)
	}
	// v3: delete host:3 (cascading deletion of e:2-3!).
	if _, err := store.Commit(ctx, "t-delta", graph.Mutations{
		DeleteEntities: []string{"host:3"},
	}, CommitOptions{}); err != nil {
		t.Fatalf("Commit v3: %v", err)
	}

	// Simulate index catalog lagging at v1 while manifest is at v3!
	if err := mem.Put(ctx, catKey, savedCat); err != nil {
		t.Fatalf("restore v1 catalog: %v", err)
	}
	if err := mem.Put(ctx, revCatKey, savedRevCat); err != nil {
		t.Fatalf("restore v1 reverse catalog: %v", err)
	}
	// A forward-only query must still remove the outgoing edge from host:2.
	forward := NewTenantStoreWithOptions(mem, "graphdb", TenantStoreOptions{ReadOnly: true})
	defer forward.StopBackground()
	forward.s3IndexOptimizations = true
	fopts, fv, valid, loadErr := forward.OpenIndexLookupWithOverlay(ctx, "t-delta", false)
	fl, deltaOK := fopts.IndexLookup.(*DeltaOverlayLookup)
	if loadErr != nil || !valid || fv != 3 || !deltaOK {
		t.Fatalf("forward delta unavailable at %d: %v", fv, loadErr)
	}
	if edges, ok, err := fl.OutEdges(ctx, "host:2", nil); err != nil || !ok || len(edges) != 0 {
		t.Fatalf("forward cascade: %+v %v %v", edges, ok, err)
	}
	// Open a fresh reader store so no in-memory catalog caches interfere.
	reader := NewTenantStore(mem, "graphdb")
	opts, ver, ok, err := reader.OpenIndexLookupWithOverlay(ctx, "t-delta", true)
	if err != nil || !ok || ver != 3 {
		t.Fatalf("OpenIndexLookupWithOverlay = (ver=%d, ok=%v, err=%v), want (3, true, nil)", ver, ok, err)
	}
	overlay, isOverlay := opts.IndexLookup.(*DeltaOverlayLookup)
	if !isOverlay || overlay.Delta == nil || overlay.Base.Version != 1 || overlay.Delta.TargetVersion != 3 {
		t.Fatalf("expected *DeltaOverlayLookup(v1->v3), got %T", opts.IndexLookup)
	}

	// Compare EVERY lookup operation against full ground-truth graph at v3!
	truth, _, err := reader.Load(ctx, "t-delta")
	if err != nil {
		t.Fatalf("Load truth: %v", err)
	}

	// 1. GetEntity: updated (merged fields!), inserted, deleted, untouched.
	e1, found, err := overlay.GetEntity(ctx, "host:1", nil)
	if err != nil || !found || e1.Fields["env"] != "canary" || e1.Fields["tier"] != "web" {
		t.Fatalf("overlay GetEntity(host:1) = %+v found=%v err=%v (must preserve merged field tier=web)", e1, found, err)
	}
	if _, found, err := overlay.GetEntity(ctx, "host:3", nil); err != nil || found {
		t.Fatalf("deleted host:3 should not be found, got found=%v err=%v", found, err)
	}
	if e4, found, err := overlay.GetEntity(ctx, "host:4", nil); err != nil || !found || e4.Fields["env"] != "prod" {
		t.Fatalf("overlay GetEntity(host:4) = %+v found=%v err=%v", e4, found, err)
	}

	// 2. OutEdges & InEdges (must reflect e:1-4 added AND e:2-3 cascade-deleted!).
	out1, ok, err := overlay.OutEdges(ctx, "host:1", nil)
	if err != nil || !ok || len(out1) != 2 {
		t.Fatalf("overlay OutEdges(host:1) = %+v ok=%v err=%v, want 2 edges (e:1-2, e:1-4)", out1, ok, err)
	}
	out2, ok, err := overlay.OutEdges(ctx, "host:2", nil)
	if err != nil || !ok || len(out2) != 0 {
		t.Fatalf("overlay OutEdges(host:2) = %+v ok=%v err=%v, want 0 (e:2-3 cascade deleted)", out2, ok, err)
	}
	in4, ok, err := overlay.InEdges(ctx, "host:4", nil)
	if err != nil || !ok || len(in4) != 1 || in4[0].From != "host:1" || in4[0].To != "host:4" {
		t.Fatalf("overlay InEdges(host:4) = %+v ok=%v err=%v, want 1 edge host:1->host:4", in4, ok, err)
	}
	if truthEdge, exists := truth.GetEdge(in4[0].ID); !exists || truthEdge.From != "host:1" || truthEdge.To != "host:4" {
		t.Fatalf("overlay InEdges canonical ID %q not matched in truth graph (%+v, exists=%v)", in4[0].ID, truthEdge, exists)
	}

	// 3. MatchFieldIndex: env=prod must return [host:2, host:4] (NOT host:1!), env=canary must return [host:1].
	prodIDs, ok, err := overlay.MatchFieldIndex(ctx, "host", "env", []any{"prod"})
	if err != nil || !ok || len(prodIDs) != 2 || prodIDs[0] != "host:2" || prodIDs[1] != "host:4" {
		t.Fatalf("overlay MatchFieldIndex(env=prod) = %v ok=%v err=%v, want [host:2 host:4]", prodIDs, ok, err)
	}
	canaryIDs, ok, err := overlay.MatchFieldIndex(ctx, "host", "env", []any{"canary"})
	if err != nil || !ok || len(canaryIDs) != 1 || canaryIDs[0] != "host:1" {
		t.Fatalf("overlay MatchFieldIndex(env=canary) = %v ok=%v err=%v, want [host:1]", canaryIDs, ok, err)
	}

	// A cursor is inclusive for cursor validation. Match through the update
	// from prod to canary exactly once, and omit the deleted staging row.
	for _, filtered := range []bool{false, true} {
		visit := func(c context.Context, start string, fn func(string) (bool, error)) (bool, error) {
			if filtered {
				return overlay.VisitFilteredFieldIndex(c, "host", "env", []query.Filter{{Field: "env", Op: "exists", Value: true}}, start, fn)
			}
			return overlay.VisitFieldIndex(c, "host", "env", []any{"canary", "prod", "prod", "staging"}, start, fn)
		}
		for _, tc := range []struct {
			start string
			limit int
			want  []string
		}{
			{"", 4, []string{"host:1", "host:2", "host:4"}},
			{"host:2", 1, []string{"host:2"}},
			{"host:3", 2, []string{"host:4"}},
			{"host:4", 2, []string{"host:4"}},
			{"host:9", 2, nil},
		} {
			var got []string
			ok, err := visit(ctx, tc.start, func(id string) (bool, error) { got = append(got, id); return len(got) < tc.limit, nil })
			if err != nil || !ok || !slices.Equal(got, tc.want) {
				t.Errorf("filtered=%t start=%q got=%v want=%v ok=%t err=%v", filtered, tc.start, got, tc.want, ok, err)
			}
		}
		stop, cancel := context.WithCancel(ctx)
		var n int
		_, err := visit(stop, "", func(id string) (bool, error) { n++; cancel(); return true, nil })
		cancel()
		if !errors.Is(err, context.Canceled) || n != 1 {
			t.Errorf("filtered=%t cancellation delivered %d rows, err=%v", filtered, n, err)
		}
	}

	// 4. Full query.ExecuteContextWithOptions using DeltaOverlayLookup vs full truth graph must match 100%!
	req := query.Request{
		Op:    "match",
		Kind:  "host",
		Where: []query.Filter{{Field: "env", Op: "eq", Value: "prod"}},
	}
	// Pass an empty lazy graph shell at v3 so query execution MUST serve 100% from DeltaOverlayLookup!
	lazyShell := graph.New()
	lazyShell.Version = ver
	overlayRes, err := query.ExecuteContextWithOptions(ctx, lazyShell, req, opts)
	if err != nil {
		t.Fatalf("query.ExecuteContextWithOptions overlay: %v", err)
	}
	truthRes, err := query.ExecuteContext(ctx, truth, req)
	if err != nil {
		t.Fatalf("query.ExecuteContext truth: %v", err)
	}
	if len(overlayRes.Results) != len(truthRes.Results) || len(overlayRes.Results) != 2 {
		t.Fatalf("overlay query count=%d truth count=%d", len(overlayRes.Results), len(truthRes.Results))
	}

	t.Run("mixed candidate order across the overlay", func(t *testing.T) {
		ids := []string{"host:1", "host:2", "host:4", "host:2", "host:1"}
		rows := make([]graph.Entity, len(ids))
		if ok, err := overlay.BorrowEntities(ctx, ids, rows); err != nil || !ok {
			t.Fatalf("mixed lookup: %t, %v", ok, err)
		}
		for i, id := range ids {
			want, found := truth.GetEntity(id)
			if !found || !reflect.DeepEqual(rows[i], want) {
				t.Fatalf("candidate %d: got %+v, want %+v", i, rows[i], want)
			}
		}
		ids[2] = "host:3"
		if ok, err := overlay.BorrowEntities(ctx, ids, rows); err != nil || ok {
			t.Fatalf("deleted candidate must trigger fallback: %t, %v", ok, err)
		}
	})

	// Sorting reads both persisted and delta candidates. A read-only projection
	// must not remove fields from either cache, or expose unselected metadata.
	t.Run("sorted projection across base and delta", func(t *testing.T) {
		sorted := req
		sorted.Sort = []query.SortSpec{{Field: "id"}}
		sorted.Project = []string{"id", "env"}
		readOnly := opts
		readOnly.BorrowReadOnlyResults = true
		want, err := query.ExecuteContextWithOptions(ctx, lazyShell, sorted, opts)
		if err != nil || len(want.Results) != 2 {
			t.Fatalf("owned query: %+v, %v", want, err)
		}
		got, err := query.ExecuteContextWithOptions(ctx, lazyShell, sorted, readOnly)
		if err != nil || !reflect.DeepEqual(got.Results, want.Results) {
			t.Fatalf("read-only projection: %+v, want %+v, %v", got.Results, want.Results, err)
		}
		for _, result := range want.Results {
			result.Entity.Fields["env"] = "changed"
			delete(result.Entity.FieldSources, "env")
		}
		again, err := query.ExecuteContextWithOptions(ctx, lazyShell, req, readOnly)
		if err != nil || !reflect.DeepEqual(again.Results, overlayRes.Results) {
			t.Fatalf("full results after projection: %+v, want %+v, %v", again.Results, overlayRes.Results, err)
		}
		sorted.Limit = 1
		for _, result := range got.Results {
			page, err := query.ExecuteContextWithOptions(ctx, lazyShell, sorted, readOnly)
			if err != nil || len(page.Results) != 1 || !reflect.DeepEqual(page.Results[0], result) {
				t.Fatalf("read-only page: %+v, want %+v, %v", page.Results, result, err)
			}
			sorted.Cursor = page.NextCursor
		}
	})

	// 5. Schema-changing commit v4 must FAIL CLOSED (ok=false -> fallback to full load).
	if _, err := store.Commit(ctx, "t-delta", graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "service"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("Commit v4 schema: %v", err)
	}
	if err := mem.Put(ctx, catKey, savedCat); err != nil {
		t.Fatalf("restore v1 catalog after v4: %v", err)
	}
	reader2 := NewTenantStore(mem, "graphdb")
	if _, ver2, ok2, _ := reader2.OpenIndexLookupWithOverlay(ctx, "t-delta", true); ok2 && ver2 == 4 {
		t.Fatalf("schema-altering commit v4 must fail closed from delta overlay, got ok=%v ver=%d", ok2, ver2)
	}
}

func TestArch_P2_2_NativePITRTimeTravelRetentionAnchorAndBranchCloneINV46(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	store := NewTenantStore(mem, "graphdb")

	t0 := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	commitAt := func(ts time.Time, m graph.Mutations) Manifest {
		cctx := WithMutationTime(ctx, ts)
		man, err := store.Commit(cctx, "t-pitr", m, CommitOptions{})
		if err != nil {
			t.Fatalf("Commit at %s: %v", ts, err)
		}
		return man
	}

	// v1 @ 10:00
	commitAt(t0, graph.Mutations{
		UpsertCITypes:       []graph.CIType{{Name: "host"}},
		UpsertRelationTypes: []graph.RelationType{{Name: "links", FromKind: "host", ToKind: "host"}},
		UpsertEntities:      []graph.Entity{{ID: "host:1", Kind: "host", Fields: graph.Fields{"ver": "v1"}}},
	})
	// v2 @ 10:10 + compact v2 (anchor snapshot before 10:15 cutoff!)
	commitAt(t0.Add(10*time.Minute), graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:2", Kind: "host", Fields: graph.Fields{"ver": "v2"}}},
		UpsertEdges:    []graph.Edge{{ID: "e1", Type: "links", From: "host:1", To: "host:2"}},
	})
	if _, err := store.Compact(WithMutationTime(ctx, t0.Add(10*time.Minute)), "t-pitr"); err != nil {
		t.Fatalf("Compact v2: %v", err)
	}
	// v3 @ 10:20 (inside 1h window!)
	commitAt(t0.Add(20*time.Minute), graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:3", Kind: "host", Fields: graph.Fields{"ver": "v3"}}},
	})
	// v4 @ 10:30 + compact v4
	commitAt(t0.Add(30*time.Minute), graph.Mutations{
		DeleteEntities: []string{"host:1"},
	})
	if _, err := store.Compact(WithMutationTime(ctx, t0.Add(35*time.Minute)), "t-pitr"); err != nil {
		t.Fatalf("Compact v4: %v", err)
	}
	// Compaction preserves the timestamp of the last graph change.
	_, head, err := store.LoadAtTime(ctx, "t-pitr", t0.Add(32*time.Minute))
	if err != nil || head.Version != 4 || !head.UpdatedAt.Equal(t0.Add(30*time.Minute)) {
		t.Fatalf("compacted head at 10:32 = v%d at %v, err=%v", head.Version, head.UpdatedAt, err)
	}

	// v5 @ 10:40
	commitAt(t0.Add(40*time.Minute), graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:5", Kind: "host", Fields: graph.Fields{"ver": "v5"}}},
	})

	// Configure RetainHistoryWindowSeconds = 3600 (1h) via TenantConfig and persist to Parquet!
	winSec := int64(3600)
	if _, err := store.PutTenantConfig(WithMutationTime(ctx, t0.Add(45*time.Minute)), "t-pitr", TenantConfig{
		Maintenance: TenantMaintenanceConfig{RetainHistoryWindowSeconds: &winSec},
	}); err != nil {
		t.Fatalf("PutTenantConfig: %v", err)
	}
	cfgLoaded, ok, err := store.GetTenantConfig(ctx, "t-pitr")
	if err != nil || !ok || cfgLoaded.Maintenance.RetainHistoryWindowSeconds == nil || *cfgLoaded.Maintenance.RetainHistoryWindowSeconds != 3600 {
		t.Fatalf("round-trip TenantConfig RetainHistoryWindowSeconds = %+v", cfgLoaded.Maintenance.RetainHistoryWindowSeconds)
	}

	// Run GC with KeepSnapshots=1, MinObjectAge=0 at 10:45 -> PITR 1h window MUST protect v2..v5!
	if _, err := store.RunGC(WithMutationTime(ctx, t0.Add(45*time.Minute)), "t-pitr", GCOptions{
		KeepSnapshots: 1,
		MinObjectAge:  0,
	}); err != nil {
		t.Fatalf("RunGC with PITR retention: %v", err)
	}

	// Verify ListVersionHistory returns newest-first versions.
	hist, err := store.ListVersionHistory(ctx, "t-pitr", 0)
	if err != nil || len(hist) < 5 || hist[0].Version != 5 {
		t.Fatalf("ListVersionHistory = %+v err=%v", hist, err)
	}

	// Time-travel to v2 (host:1 + host:2 + e1, NO host:3, NO host:5!).
	g2, m2, err := store.LoadAtVersion(ctx, "t-pitr", 2)
	if err != nil || m2.Version != 2 {
		t.Fatalf("LoadAtVersion(2): m=%+v err=%v", m2, err)
	}
	if g2.Entities.Len() != 2 || g2.Edges.Len() != 1 {
		t.Fatalf("v2 entities=%d edges=%d, want 2/1", g2.Entities.Len(), g2.Edges.Len())
	}

	// Time-travel to v3 (between v2 and v4 snapshots -> replays commit v3 onto snapshot v2!).
	g3, m3, err := store.LoadAtVersion(ctx, "t-pitr", 3)
	if err != nil || m3.Version != 3 || g3.Entities.Len() != 3 {
		t.Fatalf("LoadAtVersion(3): entities=%d m=%+v err=%v, want 3", g3.Entities.Len(), m3, err)
	}

	// Time-travel by timestamp (10:25 -> resolves to v3!).
	gAt, mAt, err := store.LoadAtTime(ctx, "t-pitr", t0.Add(25*time.Minute))
	if err != nil || mAt.Version != 3 || gAt.Entities.Len() != 3 {
		t.Fatalf("LoadAtTime(10:25): ver=%d entities=%d err=%v, want v3/3", mAt.Version, gAt.Entities.Len(), err)
	}

	// Out-of-range version returns ErrHistoryUnavailable.
	if _, _, err := store.LoadAtVersion(ctx, "t-pitr", 99); !errors.Is(err, ErrHistoryUnavailable) {
		t.Fatalf("LoadAtVersion(99) err=%v, want ErrHistoryUnavailable", err)
	}

	// CloneTenantAtVersion(v2) into a brand-new tenant branch!
	branchMan, err := store.CloneTenantAtVersion(ctx, "t-pitr", 2, "t-pitr-branch-v2")
	if err != nil {
		t.Fatalf("CloneTenantAtVersion: %v", err)
	}
	if branchMan.Version < 1 {
		t.Fatalf("branch manifest version = %d, want >= 1", branchMan.Version)
	}
	branchGraph, _, err := store.Load(ctx, "t-pitr-branch-v2")
	if err != nil {
		t.Fatalf("Load branch: %v", err)
	}
	if branchGraph.Entities.Len() != 2 || branchGraph.Edges.Len() != 1 {
		t.Fatalf("branch entities=%d edges=%d, want 2/1", branchGraph.Entities.Len(), branchGraph.Edges.Len())
	}
	// Cloning into an already-existing tenant must fail with ErrConflict.
	if _, err := store.CloneTenantAtVersion(ctx, "t-pitr", 2, "t-pitr-branch-v2"); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate CloneTenantAtVersion err=%v, want ErrConflict", err)
	}
}

func TestArch_P2_2_OutOfCoreLargeTenantWriteEvictionAndDeferredIndex(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	store := NewTenantStore(mem, "graphdb")
	store.OutOfCoreWriteThresholdEntities = 5

	// Seed 10 entities (> threshold 5) + build index catalog.
	entities := make([]graph.Entity, 10)
	for i := range entities {
		entities[i] = graph.Entity{ID: fmt.Sprintf("node:%02d", i), Kind: "node", Fields: graph.Fields{"k": fmt.Sprintf("v-%d", i)}}
	}
	res1, err := store.CommitWithReport(ctx, "t-large", graph.Mutations{
		UpsertCITypes:  []graph.CIType{{Name: "node", Fields: map[string]graph.FieldSpec{"k": {Type: "string", Indexed: true}}}},
		UpsertEntities: entities,
	}, CommitOptions{})
	if err != nil {
		t.Fatalf("Commit 1: %v", err)
	}
	if _, err := store.RebuildIndexes(ctx, "t-large"); err != nil {
		t.Fatalf("RebuildIndexes: %v", err)
	}
	// Second commit runs through out-of-core deferred index update path!
	res2, err := store.CommitWithReport(ctx, "t-large", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "node:00", Kind: "node", Fields: graph.Fields{"k": "updated"}}},
	}, CommitOptions{})
	if err != nil {
		t.Fatalf("Commit 2: %v", err)
	}
	if len(res2.IndexWarnings) > 0 {
		t.Fatalf("unexpected index warnings on out-of-core deferred commit: %v", res2.IndexWarnings)
	}

	stats := store.WriteCacheStats()
	if stats.OutOfCoreCommits < 2 || stats.OutOfCoreDeferredIndexUpdates < 2 {
		t.Fatalf("expected OutOfCoreCommits>=2 and OutOfCoreDeferredIndexUpdates>=2, got %+v", stats)
	}
	if stats.Tenants != 0 || stats.Bytes != 0 {
		t.Fatalf("oversized tenant should not stay pinned in writeCache, got %+v", stats)
	}
	if stats.OversizedRejections < 2 {
		t.Fatalf("expected OversizedRejections >= 2, got %+v", stats)
	}

	// Verify persisted index catalog at v2 is completely up-to-date and matches cold Load!
	cat, err := store.GetIndexCatalog(ctx, "t-large")
	if err != nil || cat.Version != res2.Version {
		t.Fatalf("index catalog version = %d err=%v, want %d", cat.Version, err, res2.Version)
	}
	g, man, err := store.Load(ctx, "t-large")
	if err != nil || man.DataHash != res2.DataHash || res1.DataHash == res2.DataHash {
		t.Fatalf("Load after out-of-core commit mismatch: hash=%s want=%s err=%v", man.DataHash, res2.DataHash, err)
	}
	if e0, ok := g.GetEntity("node:00"); !ok || e0.Fields["k"] != "updated" {
		t.Fatalf("node:00 = %+v ok=%v, want updated", e0, ok)
	}
}

func TestReaderUsesResidentGraphWhileIndexLags(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	objects := newFakeS3Server(t, "graphdb", false).newStore(t)
	w := NewTenantStore(objects, "test")
	defer w.StopBackground()
	initial := indexMutations()
	initial.UpsertCITypes[0].Fields["hostname"] = graph.FieldSpec{Type: "string", Indexed: true, Unique: true}
	if _, err := w.Commit(ctx, tenant, initial, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	write := func(n int) {
		t.Helper()
		req := ingestEntityRequest(fmt.Sprintf("batch-%d", n), fmt.Sprintf("host:%d", n))
		req.Items[0].Entity.Fields = graph.Fields{"hostname": fmt.Sprintf("app-%d", n)}
		rows, err := w.IngestDurableBatch(ctx, tenant, []IngestBatchEntry{{Request: req}})
		if err != nil || len(rows) != 1 || rows[0].Version != int64(n+1) {
			t.Fatalf("write %d: %+v, %v", n, rows, err)
		}
	}
	write(1)
	if _, err := w.RebuildIndexes(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	key := w.indexCatalogKey(tenant)
	previous, err := objects.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	reads := newCountingReadStore(objects)
	r := NewTenantStoreWithOptions(objects, "test", TenantStoreOptions{ReadOnly: true})
	r.Objects = reads
	defer r.StopBackground()
	cache := NewReaderCache(r, time.Minute)
	defer cache.Close()
	if _, _, err := cache.LoadAtLeast(ctx, tenant, 2); err != nil {
		t.Fatal(err)
	}
	write(2)
	if err := w.ShutdownTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if err := objects.Put(ctx, key, previous); err != nil {
		t.Fatal(err)
	}

	for _, want := range []int{1, 0} {
		reads.Reset()
		q := WithQueryReadMemo(ctx)
		head, err := r.QueryManifest(q, tenant)
		if err != nil || head.Version != 3 {
			t.Fatalf("probe %v, %v", head.Version, err)
		}
		req := query.Request{Op: "match", Kind: "host"}
		if _, _, lazy := r.SelectQueryRead(q, tenant, req, 3, 3, false); lazy {
			t.Fatal("lagging catalog cannot prove unique constraint")
		}
		g, m, err := cache.LoadAtLeast(q, tenant, head.Version)
		if err != nil || m.Version != 3 || g.Entities.At("host:2").Fields["hostname"] != "app-2" {
			t.Fatalf("unexpected graph at v%d: %v", m.Version, err)
		}
		if n := reads.CountContains("/commits/segments/"); n != want || reads.CountContains("/manifest.parquet") != 1 {
			t.Fatalf("graph advance got %d segments and %d manifest reads, want %d and 1", n, reads.CountContains("/manifest.parquet"), want)
		}
	}
}

func TestResolvedIngestOverlayMatchesColdGraph(t *testing.T) {
	for _, tc := range []struct{ wal, update bool }{{}, {wal: true}, {update: true}, {wal: true, update: true}} {
		wal := tc.wal
		t.Run(fmt.Sprintf("wal=%v/update=%v", wal, tc.update), func(t *testing.T) {
			ctx := context.Background()
			mem := NewMemoryStore()
			store := NewTenantStore(mem, "graphdb")
			defer store.StopBackground()
			const tenant = "delta"
			initial := indexMutations()
			if tc.update {
				initial.UpsertEntities = append(initial.UpsertEntities, graph.Entity{
					ID: "host:new", Kind: "host", Source: "agent", ExternalID: "host:new", Fields: graph.Fields{"name": "before"},
				})
			}
			if _, err := store.Commit(ctx, tenant, initial, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := store.Compact(ctx, tenant); err != nil {
				t.Fatal(err)
			}
			if _, err := store.RebuildIndexes(ctx, tenant); err != nil {
				t.Fatal(err)
			}
			key := store.indexCatalogKey(tenant)
			saved, err := mem.Get(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			req := ingestEntityRequest("one", "host:new")
			if !tc.update {
				req.Items[0].ExternalID = ""
			}
			if wal {
				cfg := testIngestServiceConfig(t)
				cfg.WAL.Objects = mem
				cfg.WAL.Prefix = "graphdb"
				cfg.OwnerID = "delta-writer"
				svc, err := OpenIngestService(store, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer closeIngestService(t, svc)
				if _, err := svc.Accept(ctx, tenant, req); err != nil {
					t.Fatal(err)
				}
				if err := svc.FlushTenant(ctx, tenant); err != nil {
					t.Fatal(err)
				}
			} else if _, err := store.Ingest(ctx, tenant, req); err != nil {
				t.Fatal(err)
			}
			// A catalog PUT already in flight can finish after cancellation.
			// Drain the publisher before restoring the lagging catalog.
			if err := store.ShutdownTasks(ctx); err != nil {
				t.Fatal(err)
			}
			if err := mem.Put(ctx, key, saved); err != nil {
				t.Fatal(err)
			}
			reader := NewTenantStore(mem, "graphdb")
			defer reader.StopBackground()
			g, m, err := reader.Load(ctx, tenant)
			if err != nil {
				t.Fatal(err)
			}
			opts, v, ok, err := reader.OpenIndexLookupWithOverlay(ctx, tenant, false)
			if err != nil || !ok || v != 2 {
				commits, _, _ := reader.loadContiguousCommitTailRange(ctx, tenant, m, 2, 2)
				t.Fatalf("lookup version=%d usable=%v err=%v commits=%+v", v, ok, err, commits)
			}
			overlay, ok := opts.IndexLookup.(*DeltaOverlayLookup)
			if !ok {
				t.Fatalf("lookup %T", opts.IndexLookup)
			}
			got, ok, err := overlay.GetEntity(ctx, "host:new", nil)
			want, found := g.GetEntity("host:new")
			if !ok || err != nil || !found || !reflect.DeepEqual(got, want) || got.Fields["name"] != "host:new" {
				t.Fatalf("overlay %+v, graph %+v, err %v", got, want, err)
			}

			// The same logical commit must remain readable without a hint, but
			// an old or inconsistent hint cannot authorize an incremental read.
			commits, ok, err := reader.loadContiguousCommitTailRange(ctx, tenant, m, 2, 2)
			if err != nil || !ok || len(commits) != 1 {
				t.Fatalf("load ingest commit: %v, %v", ok, err)
			}
			c := commits[0]
			loose := reader.commitKey(tenant, c.Version, c.ID)
			m.CommitKeys, m.CommitSegments = []string{loose}, nil
			for _, hint := range []string{"", strings.Repeat("0", 64)} {
				c.DeltaFingerprint = hint
				data, err := marshalCommitObject(c)
				if err != nil {
					t.Fatal(err)
				}
				if err := mem.Put(ctx, loose, data); err != nil {
					t.Fatal(err)
				}
				cold := NewTenantStore(mem, "graphdb")
				_, usable, err := cold.BuildCommitTailDelta(ctx, tenant, overlay.Base, m)
				cold.StopBackground()
				if err != nil || usable {
					t.Fatalf("unverified ingest hint %q allowed overlay=%v, err=%v", hint, usable, err)
				}
			}
		})
	}
}

func TestBranchPreservesDeletedStandardRelations(t *testing.T) {
	ctx := t.Context()
	objects := NewMemoryStore()
	store := NewTenantStore(objects, "graphdb")
	if _, err := store.Commit(ctx, "source", graph.Mutations{
		DeleteRelationTypes: []string{"connects_to"},
		UpsertEntities:      []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CloneTenantAtVersion(ctx, "source", 1, "copy"); err != nil {
		t.Fatal(err)
	}
	cold := NewTenantStore(objects, "graphdb")
	branch, _, err := cold.Load(ctx, "copy")
	if err != nil {
		t.Fatal(err)
	}
	if _, found := branch.RelationTypes["connects_to"]; found {
		t.Fatal("branch restored a standard relation deleted by the source")
	}
	if _, found := branch.RelationTypes["contains"]; !found {
		t.Fatal("branch lost a retained standard relation")
	}
}

func TestBranchRetryOnlyResumesMatchingSourceVersion(t *testing.T) {
	ctx := t.Context()
	objects := &failPutOnceStore{ObjectStore: NewMemoryStore(), contains: "/copy/snapshots/"}
	store := NewTenantStore(objects, "graphdb")
	for _, id := range []string{"one", "two"} {
		if _, err := store.Commit(ctx, "source", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: id, Kind: "host"}},
		}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.CloneTenantAtVersion(ctx, "source", 1, "copy"); err == nil || !objects.failed {
		t.Fatalf("expected interrupted branch publication, got %v", err)
	}
	if err := store.EnsureTenantWritable(ctx, "copy"); !errors.Is(err, ErrTenantInitializing) {
		t.Fatalf("incomplete branch allowed other writes: %v", err)
	}
	if _, err := store.CloneTenantAtVersion(ctx, "copy", 0, "partial"); !errors.Is(err, ErrTenantInitializing) {
		t.Fatalf("cloned an unfinished branch: %v", err)
	}
	if _, err := store.CloneTenantAtVersion(ctx, "source", 2, "copy"); !errors.Is(err, ErrConflict) {
		t.Fatalf("different version took over pending creation: %v", err)
	}
	if _, err := store.CloneTenantAtVersion(ctx, "source", 1, "copy"); err != nil {
		t.Fatalf("retry failed: %v", err)
	}
	cold := NewTenantStore(objects, "graphdb")
	g, m, err := cold.Load(ctx, "copy")
	if err != nil || m.Version != 1 || g.Entities.Len() != 1 {
		t.Fatalf("recovered branch: %+v, err=%v", m, err)
	}
	if _, ok := g.Entities.Get("one"); !ok {
		t.Fatal("original branch entity missing")
	}
	if err := cold.EnsureTenantWritable(ctx, "copy"); err != nil {
		t.Fatalf("branch still blocked: %v", err)
	}
	if _, err := store.CloneTenantAtVersion(ctx, "source", 1, "copy"); !errors.Is(err, ErrConflict) {
		t.Fatalf("completed branch could be replaced: %v", err)
	}
	if _, err := store.SetTenantStatus(ctx, "source", TenantStatusDeleted); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CloneTenantAtVersion(ctx, "source", 1, "deleted"); !errors.Is(err, ErrTenantDeleted) {
		t.Fatalf("cloned a deleted tenant: %v", err)
	}
}

func TestBranchRespectsAcceptedDestinationWrites(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	objects := NewMemoryStore()
	store := NewTenantStore(objects, "graphdb")
	defer store.StopBackground()
	if _, err := store.Commit(ctx, "source", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "original", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	cfg := testIngestServiceConfig(t)
	cfg.FlushInterval = time.Hour
	cfg.WAL.Objects, cfg.WAL.Prefix = objects, "graphdb"
	svc, err := OpenIngestService(store, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer crashIngestService(t, svc)
	for _, version := range []int64{0, 1} {
		target := fmt.Sprintf("pending-%d", version)
		accepted, err := svc.Accept(ctx, target, ingestEntityRequest("accepted", "host:wal"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.CloneTenantAtVersion(ctx, "source", version, target); !errors.Is(err, ErrConflict) {
			t.Fatalf("version %d ignored an accepted write: %v", version, err)
		}
		if result, err := svc.WaitCommitted(ctx, accepted); err != nil || result.Applied != 1 {
			t.Fatalf("version %d blocked an accepted write: %+v, err=%v", version, result, err)
		}
	}
}

func TestBranchRetryAfterManifestPublication(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		stage   string
		version int64
	}{
		{"registry", 0},
		{"activation", 1},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			base := NewMemoryStore()
			source := NewTenantStore(base, "graphdb")
			if _, err := source.Commit(ctx, "source", graph.Mutations{
				UpsertEntities: []graph.Entity{{ID: "original", Kind: "host"}},
			}, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			var fault ObjectStore = &failActiveMetadataStore{ObjectStore: base, key: source.tenantMetadataKey("copy")}
			if tc.stage == "registry" {
				fault = &failPutOnceStore{ObjectStore: base, contains: source.tenantRegistryKey()}
			} else {
				// Older heads have no content hash. A retry will read this same
				// version from history after the source advances.
				head, meta, err := source.getManifest(ctx, "source")
				if err != nil {
					t.Fatal(err)
				}
				head.DataHash = ""
				if _, err := source.putManifestMeta(ctx, "source", head, meta); err != nil {
					t.Fatal(err)
				}
			}
			writer := NewTenantStore(fault, "graphdb")
			if _, err := writer.CloneTenantAtVersion(ctx, "source", tc.version, "copy"); err == nil {
				t.Fatal("expected interrupted branch")
			}
			cold := NewTenantStore(base, "graphdb")
			cold.InstanceID = writer.InstanceID
			info, err := cold.GetTenantInfo(ctx, "copy")
			if err != nil || info.Status != TenantStatusInitializing || info.ManifestVersion != tc.version {
				t.Fatalf("interrupted branch: %+v, err=%v", info, err)
			}
			if _, err := source.Commit(ctx, "source", graph.Mutations{
				UpsertEntities: []graph.Entity{{ID: "later", Kind: "host"}},
			}, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			m, err := cold.CloneTenantAtVersion(ctx, "source", tc.version, "copy")
			if err != nil || m.Version != tc.version {
				t.Fatalf("retry changed version: %+v, err=%v", m, err)
			}
			ids, err := cold.ListManagedTenants(ctx)
			if err != nil || !slices.Contains(ids, "copy") {
				t.Fatalf("recovered branch missing from registry: %v, err=%v", ids, err)
			}
			if err := cold.EnsureTenantWritable(ctx, "copy"); err != nil {
				t.Fatal(err)
			}
		})
	}
}
