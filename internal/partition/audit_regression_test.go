package partition

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

func TestImportChunkRejectsConflictingRepeatedEntityIdentity(t *testing.T) {
	view := View{Graph: Graph{State: "initializing", Version: 1}}
	_, err := BuildImportPlan(t.Context(), view, ImportChunk{Entities: []graph.Entity{
		{ID: "host:a", Kind: "host", Fields: graph.Fields{"name": "first"}},
		{ID: "host:a", Kind: "host", Fields: graph.Fields{"name": "second"}},
	}})
	if !errors.Is(err, storage.ErrInvalidArgument) {
		t.Fatalf("conflicting import chunk: %v", err)
	}
}

func TestSyncGroupsUpdatesStoredMoveAndKeepsNewerCatalogRevision(t *testing.T) {
	ctx := t.Context()
	store := Store{Objects: storage.NewMemoryStore(), Prefix: "test"}
	old := Group{ID: "shard-a", ClusterID: "raft-a", Peers: map[uint64]string{1: "a", 2: "b", 3: "c"}}
	current := Group{ID: old.ID, ClusterID: old.ClusterID, Peers: map[uint64]string{4: "d", 5: "e", 6: "f"}}
	g := Graph{Format: FormatVersion, Tenant: "tenant-a", Generation: 1, LayoutRevision: 4,
		Groups: map[string]Group{old.ID: old}, Move: &Move{Source: old}}
	if err := store.save(ctx, store.graphKey(g.Tenant), g); err != nil {
		t.Fatal(err)
	}
	action := Action{Operation: "sync_groups", Tenant: g.Tenant, Generation: g.Generation,
		CatalogVersion: 9, Groups: map[string]Group{old.ID: current}}
	if _, err := store.Apply(ctx, action); err != nil {
		t.Fatal(err)
	}
	action.CatalogVersion, action.Groups[old.ID] = 8, old
	if _, err := store.Apply(ctx, action); err != nil {
		t.Fatal(err)
	}
	updated, err := store.GetGraph(ctx, g.Tenant)
	if err != nil || updated.CatalogVersion != 9 || updated.LayoutRevision != 4 ||
		updated.Groups[old.ID].Peers[4] != "d" || updated.Move.Source.Peers[4] != "d" {
		t.Fatalf("updated graph topology: %+v, %v", updated.Groups, err)
	}
}

func TestMoveRootsRespectsHistoryCutoff(t *testing.T) {
	ctx := context.Background()
	store := Store{Objects: storage.NewMemoryStore(), Prefix: "graphdb"}
	now := time.Unix(1700000000, 0).UTC()
	cutoff := now.Add(5 * time.Minute)
	g := Graph{
		Format:        FormatVersion,
		Tenant:        "tenant-a",
		Generation:    1,
		Version:       10,
		State:         "active",
		HistoryCutoff: cutoff,
	}
	g.Roots[0] = Root{Hash: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", First: "a", Last: "z", Count: 1}
	// Pin has KeepUntil > now, but KeepUntil <= HistoryCutoff, and its view was pruned.
	prunedPin := Pin{
		ID:         "11111111111111111111111111111111",
		Generation: 1,
		Version:    2,
		ExpiresAt:  now.Add(2 * time.Minute),
		KeepUntil:  cutoff,
	}
	if err := store.save(ctx, store.pinKey(g.Tenant, g.Generation, prunedPin.ID), prunedPin); err != nil {
		t.Fatal(err)
	}
	roots, err := store.MoveRoots(ctx, g, 0, now)
	if err != nil {
		t.Fatalf("MoveRoots should skip pin invalidated by HistoryCutoff, got: %v", err)
	}
	if len(roots) != 1 || roots[0] != g.Roots[0] {
		t.Fatalf("unexpected MoveRoots result: %+v", roots)
	}
}

func TestConversionCancellationAndActivationChooseOneGeneration(t *testing.T) {
	ctx := t.Context()
	store := Store{Objects: storage.NewMemoryStore(), Prefix: "test"}
	g := Graph{Format: FormatVersion, Tenant: "tenant-a", Generation: 2, ConversionAttempt: 15}
	for i := range g.Partitions {
		g.Partitions[i] = Placement{Group: "home", Epoch: 1}
	}
	initialize := Action{Operation: "initialize", Tenant: g.Tenant, Generation: g.Generation, Graph: &g}
	cancel := Action{Operation: "cancel_conversion", Tenant: g.Tenant, Generation: g.Generation, ConversionAttempt: g.ConversionAttempt}
	if _, err := store.Apply(ctx, cancel); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Apply(ctx, initialize); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("late initialize after cancellation: %v", err)
	}
	g.Generation, g.ConversionAttempt = 3, 20
	initialize.Generation = g.Generation
	if _, err := store.Apply(ctx, initialize); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Apply(ctx, Action{Operation: "activate", Tenant: g.Tenant, Generation: g.Generation}); err != nil {
		t.Fatal(err)
	}
	cancel.Generation, cancel.ConversionAttempt = g.Generation, g.ConversionAttempt
	decision, err := store.Apply(ctx, cancel)
	if err != nil || decision != (ConversionCancellation{Attempt: g.ConversionAttempt, Generation: g.Generation, Activated: true}) {
		t.Fatalf("cancellation after activation: %+v %v", decision, err)
	}
	if _, err := store.Apply(ctx, Action{Operation: "reclaim_conversion", Tenant: g.Tenant, Generation: g.Generation}); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("reclamation accepted for active generation: %v", err)
	}
	if current, err := store.GetGraph(ctx, g.Tenant); err != nil || current.Generation != g.Generation || current.State != "active" {
		t.Fatalf("active generation disappeared after cancellation: %+v %v", current, err)
	}
}

func TestSnapshotAcceptsInterruptedReclamationOfCancelledLegacyConversion(t *testing.T) {
	ctx := t.Context()
	store := Store{Objects: storage.NewMemoryStore(), Prefix: "test"}
	const tenant = "tenant-a"
	const generation = 2
	g := Graph{Format: FormatVersion, Tenant: tenant, Generation: generation, State: "initializing"}
	if err := store.save(ctx, store.graphKey(tenant), g); err != nil {
		t.Fatal(err)
	}
	input := Input{Stage: "00000000000000000000000000000001", Digest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Bytes: 1}
	txn := Transaction{Tenant: tenant, Generation: generation, Identity: "import", Inputs: []Input{input}}
	if err := store.save(ctx, store.txnKey(tenant, generation, txn.Identity), txn); err != nil {
		t.Fatal(err)
	}
	if err := store.ValidateSnapshot(ctx, "home"); err == nil {
		t.Fatal("a live transaction with a missing input passed snapshot validation")
	}
	cancel := Action{Operation: "cancel_conversion", Tenant: tenant, Generation: generation}
	if _, err := store.Apply(ctx, cancel); err != nil {
		t.Fatal(err)
	}
	if err := store.ValidateSnapshot(ctx, "home"); err != nil {
		t.Fatalf("snapshot cannot resume an interrupted reclamation: %v", err)
	}
	if _, err := store.Apply(ctx, cancel); err != nil {
		t.Fatalf("legacy cancellation replay failed: %v", err)
	}
}

type localBatchRemote struct {
	*localRemote
}

func (r localBatchRemote) ReadBatch(ctx context.Context, g Group, reqs []ReadRequest) ([]ReadResult, error) {
	return r.stores[g.ID].ReadBatch(ctx, reqs)
}

func TestBuildPlanBatchesEdgeUpsertsAndGuardsPostConversionReclaim(t *testing.T) {
	ctx := t.Context()
	engine, rawRemote := newLocalGraph(t)
	remote := localBatchRemote{localRemote: rawRemote}
	engine.Remote = remote

	var seedEntities []graph.Entity
	for i := range 64 {
		seedEntities = append(seedEntities, graph.Entity{
			ID:   "host:" + string(rune('a'+i/26)) + string(rune('a'+i%26)),
			Kind: "host",
		})
	}
	if _, err := engine.Submit(ctx, CommitRequest{
		Mutations: graph.Mutations{
			UpsertCITypes:       []graph.CIType{{Name: "host"}},
			UpsertRelationTypes: []graph.RelationType{{Name: "links", FromKinds: []string{"host"}, ToKinds: []string{"host"}}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Submit(ctx, CommitRequest{
		Mutations: graph.Mutations{
			UpsertEntities: seedEntities,
		},
	}); err != nil {
		t.Fatal(err)
	}
	desc, err := remote.Describe(ctx, engine.Home, engine.Tenant)
	if err != nil {
		t.Fatal(err)
	}

	// BuildPlan with 2,200 edges connecting existing entities previously exceeded 8,192 single-key RPCs.
	var edges []graph.Edge
	for i := range 2200 {
		from := seedEntities[i%len(seedEntities)].ID
		to := seedEntities[(i*7+3)%len(seedEntities)].ID
		if from == to {
			to = seedEntities[(i+1)%len(seedEntities)].ID
		}
		edges = append(edges, graph.Edge{
			ID:   graph.CanonicalEdgeIDParts("links", from, to) + ":" + string(rune('0'+i%10)) + string(rune('a'+(i/10)%26)) + string(rune('a'+(i/260)%26)),
			Type: "links",
			From: from,
			To:   to,
		})
	}
	budget := &ReadBudget{Requests: 256, Bytes: 64 << 20}
	view := View{Graph: desc, Remote: remote, Budget: budget}
	if _, err := BuildPlan(ctx, view, CommitRequest{Mutations: graph.Mutations{UpsertEdges: edges}}, time.Unix(1700000000, 0).UTC()); err != nil {
		t.Fatalf("batched BuildPlan for 2200 edges exceeded tight RPC budget (remaining=%d): %v", budget.Requests, err)
	}

	// Non-home data shard (no graph.json) must refuse reclaim_conversion when DataState has post-conversion lifecycle state.
	dataShard := Store{Objects: storage.NewMemoryStore(), Prefix: "test"}
	if err := dataShard.save(ctx, dataShard.dataKey("tenant-a", 5, 0), DataState{
		Tenant:     "tenant-a",
		Generation: 5,
		Partition:  0,
		Epoch:      2,
		State:      "active",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := dataShard.Apply(ctx, Action{Operation: "reclaim_conversion", Tenant: "tenant-a", Generation: 5}); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("expected ErrConflict on post-conversion non-home data shard reclaim, got %v", err)
	}
}

func TestNULByteEntityIDRoundTripsAndPreservesOrdering(t *testing.T) {
	ctx := t.Context()

	// 1. Key() must produce valid UTF-8 and preserve strict byte-lexicographic order.
	kA := Key("entity", "a")
	kANul := Key("entity", "a\x00")
	kANulB := Key("entity", "a\x00b")
	kAOne := Key("entity", "a\x01")
	for _, k := range []string{kA, kANul, kANulB, kAOne} {
		if !utf8.ValidString(k) {
			t.Fatalf("Key emitted invalid UTF-8: %q", k)
		}
	}
	if !(kA < kANul && kANul < kANulB && kANulB < kAOne) {
		t.Fatalf("Key ordering broken: %q < %q < %q < %q", kA, kANul, kANulB, kAOne)
	}

	// 2. Direct Tree round-trip (uncached + JSON-marshaled Root + second update).
	mem := storage.NewMemoryStore()
	tree := Tree{Objects: mem, Prefix: "pages"}
	root, err := tree.Update(ctx, Root{}, []Row{
		{Key: kA, Value: json.RawMessage(`1`)},
		{Key: kANul, Value: json.RawMessage(`2`)},
		{Key: kANulB, Value: json.RawMessage(`3`)},
		{Key: kAOne, Value: json.RawMessage(`4`)},
	})
	if err != nil {
		t.Fatalf("initial Tree.Update: %v", err)
	}
	rawRoot, err := json.Marshal(root)
	if err != nil {
		t.Fatal(err)
	}
	var decodedRoot Root
	if err := json.Unmarshal(rawRoot, &decodedRoot); err != nil {
		t.Fatal(err)
	}
	if decodedRoot != root {
		t.Fatalf("Root changed across JSON round-trip: got %+v want %+v", decodedRoot, root)
	}
	val, found, err := tree.Get(ctx, decodedRoot, kANulB)
	if err != nil || !found || string(val) != "3" {
		t.Fatalf("uncached Tree.Get(%q): val=%s found=%t err=%v", kANulB, val, found, err)
	}
	root2, err := tree.Update(ctx, decodedRoot, []Row{{Key: kANulB, Value: json.RawMessage(`33`)}})
	if err != nil {
		t.Fatalf("second Tree.Update on NUL key: %v", err)
	}
	val, found, err = tree.Get(ctx, root2, kANulB)
	if err != nil || !found || string(val) != "33" {
		t.Fatalf("updated Tree.Get(%q): val=%s found=%t err=%v", kANulB, val, found, err)
	}
	if _, err := tree.Update(ctx, root2, []Row{{Key: "bad\xffkey", Value: json.RawMessage(`1`)}}); !errors.Is(err, storage.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for invalid UTF-8 row key, got %v", err)
	}

	// 3. End-to-end Engine commit, point get, full scan, update, and delete of NUL-byte entity ID.
	engine, remote := newLocalGraph(t)
	if _, err := engine.Submit(ctx, CommitRequest{
		Mutations: graph.Mutations{
			UpsertCITypes:  []graph.CIType{{Name: "host"}},
			UpsertEntities: []graph.Entity{{ID: "host\x001", Kind: "host", Fields: graph.Fields{"name": "nul-host"}}},
		},
	}); err != nil {
		t.Fatalf("commit NUL entity: %v", err)
	}
	g, err := remote.Describe(ctx, engine.Home, engine.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	lookup := &Lookup{View: View{Graph: g, Remote: remote}}
	got, ok, err := lookup.GetEntity(ctx, "host\x001", nil)
	if err != nil || !ok || got.ID != "host\x001" {
		t.Fatalf("GetEntity(host\\x001): %+v ok=%t err=%v", got, ok, err)
	}
	var scanned []string
	if _, err := lookup.VisitEntities(ctx, "", nil, "", func(e graph.Entity) (bool, error) {
		scanned = append(scanned, e.ID)
		return true, nil
	}); err != nil {
		t.Fatalf("VisitEntities with NUL entity: %v", err)
	}
	if len(scanned) != 1 || scanned[0] != "host\x001" {
		t.Fatalf("scanned=%q want=[host\\x001]", scanned)
	}
	if _, err := engine.Submit(ctx, CommitRequest{
		Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host\x001", Kind: "host", Fields: graph.Fields{"name": "updated"}}},
		},
	}); err != nil {
		t.Fatalf("update NUL entity: %v", err)
	}
	if _, err := engine.Submit(ctx, CommitRequest{
		Mutations: graph.Mutations{
			DeleteEntities: []string{"host\x001"},
		},
	}); err != nil {
		t.Fatalf("delete NUL entity: %v", err)
	}
}

func TestEdgeAliasDirectorySurvivesMultiplicityDrop(t *testing.T) {
	ctx := t.Context()
	engine, remote := newLocalGraph(t)
	if _, err := engine.Submit(ctx, CommitRequest{
		Mutations: graph.Mutations{
			UpsertCITypes:       []graph.CIType{{Name: "host"}},
			UpsertRelationTypes: []graph.RelationType{{Name: "calls", FromKinds: []string{"host"}, ToKinds: []string{"host"}}},
			UpsertEntities:      []graph.Entity{{ID: "a", Kind: "host"}, {ID: "b", Kind: "host"}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	// Commit 1: two sources sharing ExternalID "ext-1" produce multiplicity 3 in PartitionEdgeAliases.
	if _, err := engine.Submit(ctx, CommitRequest{
		Mutations: graph.Mutations{
			UpsertEdges: []graph.Edge{
				{ID: "e1", Type: "calls", From: "a", To: "b", Source: "s1", ExternalID: "ext-1"},
				{ID: "e1", Type: "calls", From: "a", To: "b", Source: "s2", ExternalID: "ext-1"},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	// Commit 2: deleting source "s2" reduces "ext-1" multiplicity while "e1" still owns "ext-1".
	if _, err := engine.Submit(ctx, CommitRequest{
		Mutations: graph.Mutations{
			DeleteEdgeRequests: []graph.EdgeDeleteRequest{{ID: "e1", Source: "s2"}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	// Commit 3: deleting the edge by alias "ext-1" must still resolve and delete "e1".
	if _, err := engine.Submit(ctx, CommitRequest{
		Mutations: graph.Mutations{
			DeleteEdges: []string{"ext-1"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	g, err := remote.Describe(ctx, engine.Home, engine.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	if g.EdgeCount != 0 {
		t.Fatalf("edge alias directory lost live alias after source removal: EdgeCount=%d want=0", g.EdgeCount)
	}

	// Also verify same-commit replace dropping alias multiplicity from 3 to 2 preserves the alias.
	if _, err := engine.Submit(ctx, CommitRequest{
		Mutations: graph.Mutations{
			UpsertEdges: []graph.Edge{
				{ID: "ext-2", Type: "calls", From: "a", To: "b", Source: "s1", ExternalID: "ext-2"},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Submit(ctx, CommitRequest{
		Mutations: graph.Mutations{
			DeleteEdges: []string{"ext-2"},
			UpsertEdges: []graph.Edge{
				{Type: "calls", From: "a", To: "b", Source: "s1", ExternalID: "ext-2"},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Submit(ctx, CommitRequest{
		Mutations: graph.Mutations{
			DeleteEdges: []string{"ext-2"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	g, err = remote.Describe(ctx, engine.Home, engine.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	if g.EdgeCount != 0 {
		t.Fatalf("edge alias directory lost live alias after replace multiplicity drop: EdgeCount=%d want=0", g.EdgeCount)
	}
}

func TestBranchPagesHonorByteBudgetForMoveExport(t *testing.T) {
	ctx := t.Context()
	for _, balanced := range []bool{false, true} {
		t.Run(fmt.Sprintf("balanced=%t", balanced), func(t *testing.T) {
			mem := storage.NewMemoryStore()
			store := Store{Objects: mem, Prefix: "graphdb"}
			tree := store.Tree("t", 1, 0)
			tree.balanceLeaves = balanced
			tree.balanceBranches = balanced

			// 4,000-byte keys full of '<' expand 6x (~24 KiB) in JSON.
			// Packing 64 leaf children into one branch would exceed 3 MiB (> 2*MaxValueBytes).
			prefix := "h" + strings.Repeat("<", 3980)
			var rows []Row
			for i := range 220 {
				key := fmt.Sprintf("%s-%04d", prefix, i)
				rows = append(rows, Row{Key: key, Value: json.RawMessage(`{"i":1}`)})
			}
			root, err := tree.Update(ctx, Root{}, rows)
			if err != nil {
				t.Fatalf("Tree.Update: %v", err)
			}

			// Verify exported pages all fit data_move_pages' 2*MaxValueBytes budget.
			exportAll := func(r Root) []PageObject {
				t.Helper()
				state := DataState{
					Tenant: "t", Generation: 1, Partition: 0, Epoch: 1, State: "active",
					Root: r, Capture: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", CaptureViews: []Root{r},
				}
				if err := store.save(ctx, store.dataKey("t", 1, 0), state); err != nil {
					t.Fatal(err)
				}
				var all []PageObject
				cursor := ""
				for {
					exp, err := store.exportReachablePages(ctx, state, cursor)
					if err != nil {
						t.Fatalf("exportReachablePages: %v", err)
					}
					all = append(all, exp.Objects...)
					if exp.Next == "" {
						break
					}
					cursor = exp.Next
				}
				return all
			}
			pages := exportAll(root)
			if len(pages) == 0 {
				t.Fatal("expected exported pages")
			}
			for _, page := range pages {
				if len(page.Data) > 2*MaxValueBytes {
					t.Fatalf("exported page %s size=%d exceeds move budget %d", page.Hash, len(page.Data), 2*MaxValueBytes)
				}
			}

			// Replay exported pages through data_move_pages on a fresh destination store.
			dst := Store{Objects: storage.NewMemoryStore(), Prefix: "graphdb"}
			const moveTxn = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
			if _, err := dst.Apply(ctx, Action{
				Operation: "data_move_reserve", Tenant: "t", Generation: 1, Partition: 0, Epoch: 2, Txn: moveTxn,
			}); err != nil {
				t.Fatal(err)
			}
			for _, page := range pages {
				if _, err := dst.Apply(ctx, Action{
					Operation: "data_move_pages", Tenant: "t", Generation: 1, Partition: 0, Epoch: 2, Txn: moveTxn,
					Pages: []PageObject{page},
				}); err != nil {
					t.Fatalf("data_move_pages rejected page %s (%d bytes): %v", page.Hash, len(page.Data), err)
				}
			}

			// Also verify deleting keys (triggering coalesceUnderfullChildren) keeps branch pages bounded.
			var deletes []Row
			for i := 0; i < 120; i += 2 {
				deletes = append(deletes, Row{Key: rows[i].Key})
			}
			rootAfterDelete, err := tree.Update(ctx, root, deletes)
			if err != nil {
				t.Fatalf("Tree.Update delete: %v", err)
			}
			pagesAfterDelete := exportAll(rootAfterDelete)
			for _, page := range pagesAfterDelete {
				if len(page.Data) > 2*MaxValueBytes {
					t.Fatalf("post-coalesce page %s size=%d exceeds move budget %d", page.Hash, len(page.Data), 2*MaxValueBytes)
				}
			}
		})
	}
}

func TestStaleGCSequenceCannotResurrectZombieDataGC(t *testing.T) {
	ctx := t.Context()
	store := Store{Objects: storage.NewMemoryStore(), Prefix: "graphdb"}
	now := time.Unix(1700000000, 0).UTC()

	// Seed partition 0 with an old root that G2 will sweep, plus a current root.
	tree := store.Tree("t", 1, 0)
	oldRoot, err := tree.Update(ctx, Root{}, []Row{{Key: "old-k", Value: json.RawMessage(`1`)}})
	if err != nil {
		t.Fatal(err)
	}
	liveRoot, err := tree.Update(ctx, Root{}, []Row{{Key: "live-k", Value: json.RawMessage(`2`)}})
	if err != nil {
		t.Fatal(err)
	}
	g := Graph{Format: FormatVersion, Tenant: "t", Generation: 1, Version: 2, State: "active"}
	g.Roots[0] = liveRoot
	g.Partitions[0] = Placement{Group: "home", Epoch: 1}
	for i := 1; i < len(g.Partitions); i++ {
		g.Partitions[i] = Placement{Group: "other", Epoch: 1}
	}
	if err := store.save(ctx, store.graphKey("t"), g); err != nil {
		t.Fatal(err)
	}
	if err := store.save(ctx, store.dataKey("t", 1, 0), DataState{
		Tenant: "t", Generation: 1, Partition: 0, Epoch: 1, State: "active", Root: liveRoot,
	}); err != nil {
		t.Fatal(err)
	}

	const gc1 = "11111111111111111111111111111111"
	const gc2 = "22222222222222222222222222222222"
	const gc3 = "33333333333333333333333333333333"

	// G1: graph_gc_begin assigns GCSequence=1; drive partition 0 to completion keeping oldRoot.
	val, err := store.Apply(ctx, Action{Operation: "graph_gc_begin", Tenant: "t", Generation: 1, Txn: gc1, At: now, Revision: InputGCRevision})
	if err != nil {
		t.Fatal(err)
	}
	g = val.(Graph)
	if g.GC == nil || g.GC.Sequence != 1 || g.GCSequence != 1 {
		t.Fatalf("expected GCSequence=1, got graph=%d gc=%+v", g.GCSequence, g.GC)
	}
	runPartitionGC := func(txn string, seq uint64, roots []Root) {
		t.Helper()
		if _, err := store.Apply(ctx, Action{
			Operation: "data_gc_begin", Tenant: "t", Generation: 1, Partition: 0, Epoch: 1,
			Txn: txn, GCSequence: seq, Roots: roots, Revision: BufferedGCRevision,
		}); err != nil {
			t.Fatalf("data_gc_begin(%s): %v", txn, err)
		}
		for range 16 {
			v, err := store.Apply(ctx, Action{
				Operation: "data_gc_step", Tenant: "t", Generation: 1, Partition: 0, Epoch: 1,
				Txn: txn, GCSequence: seq, Revision: BufferedGCRevision,
			})
			if err != nil {
				t.Fatalf("data_gc_step(%s): %v", txn, err)
			}
			if v.(DataState).GC == nil {
				return
			}
		}
		t.Fatalf("partition GC %s did not complete", txn)
	}
	runPartitionGC(gc1, 1, []Root{oldRoot, liveRoot})

	// Clear g.GC to start G2 -> GCSequence=2, sweeping oldRoot.
	g.GC = nil
	if err := store.save(ctx, store.graphKey("t"), g); err != nil {
		t.Fatal(err)
	}
	val, err = store.Apply(ctx, Action{Operation: "graph_gc_begin", Tenant: "t", Generation: 1, Txn: gc2, At: now.Add(time.Minute), Revision: InputGCRevision})
	if err != nil {
		t.Fatal(err)
	}
	g = val.(Graph)
	if g.GC == nil || g.GC.Sequence != 2 || g.GCSequence != 2 {
		t.Fatalf("expected GCSequence=2, got graph=%d gc=%+v", g.GCSequence, g.GC)
	}
	runPartitionGC(gc2, 2, []Root{liveRoot})
	g.GC = nil
	if err := store.save(ctx, store.graphKey("t"), g); err != nil {
		t.Fatal(err)
	}

	// Delayed/replayed data_gc_begin from G1 (GCSequence=1) MUST be rejected and MUST NOT resurrect zombie DataGC.
	if _, err := store.Apply(ctx, Action{
		Operation: "data_gc_begin", Tenant: "t", Generation: 1, Partition: 0, Epoch: 1,
		Txn: gc1, GCSequence: 1, Roots: []Root{oldRoot}, Revision: BufferedGCRevision,
	}); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("expected ErrConflict for stale data_gc_begin(G1), got %v", err)
	}
	// Delayed/replayed cancel from G1 MUST be rejected and MUST NOT overwrite LastGC/LastGCSequence.
	if _, err := store.Apply(ctx, Action{
		Operation: "data_gc_step", Purpose: "cancel", Tenant: "t", Generation: 1, Partition: 0, Epoch: 1,
		Txn: gc1, GCSequence: 1,
	}); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("expected ErrConflict for stale data_gc_step(cancel, G1), got %v", err)
	}
	state, err := store.Data(ctx, "t", 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if state.GC != nil || state.LastGC != gc2 || state.LastGCSequence != 2 {
		t.Fatalf("stale GC mutated DataState: %+v", state)
	}
	if err := store.ValidateSnapshot(ctx, "home"); err != nil {
		t.Fatalf("ValidateSnapshot failed after rejected stale GC: %v", err)
	}

	// G3 (GCSequence=3) starts cleanly; while G3 is active, data_move_capture MUST reject.
	if _, err := store.Apply(ctx, Action{
		Operation: "data_gc_begin", Tenant: "t", Generation: 1, Partition: 0, Epoch: 1,
		Txn: gc3, GCSequence: 3, Roots: []Root{liveRoot}, Revision: BufferedGCRevision,
	}); err != nil {
		t.Fatalf("data_gc_begin(G3) failed: %v", err)
	}
	if _, err := store.Apply(ctx, Action{
		Operation: "data_move_capture", Tenant: "t", Generation: 1, Partition: 0, Epoch: 1,
		Txn: "44444444444444444444444444444444",
	}); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("expected data_move_capture to reject while DataGC active, got %v", err)
	}
}

type failingPrepareRemote struct {
	*localRemote
	prepareErr error
}

func (r *failingPrepareRemote) Action(ctx context.Context, g Group, a Action, result any) error {
	if a.Operation == "prepare" && r.prepareErr != nil {
		return r.prepareErr
	}
	return r.localRemote.Action(ctx, g, a, result)
}

func TestPrepareBudgetFailurePreservesIngestResultErrorCode(t *testing.T) {
	ctx := t.Context()
	engine, rawRemote := newLocalGraph(t)
	engine.Generation = 1
	if _, err := engine.Submit(ctx, CommitRequest{
		Mutations: graph.Mutations{UpsertCITypes: []graph.CIType{{Name: "host"}}},
	}); err != nil {
		t.Fatal(err)
	}
	engine.Remote = &failingPrepareRemote{
		localRemote: rawRemote,
		prepareErr:  fmt.Errorf("%w: fragment change count exceeded", storage.ErrInvalidArgument),
	}
	input := IngestInput{
		AcceptedAt: time.Now().UTC(),
		Request: storage.IngestRequest{
			Source: "agent", CollectorID: "col", BatchID: "budget-1",
			Items: []storage.IngestItem{{Entity: &graph.Entity{ID: "h1", Kind: "host"}}},
		},
	}
	res, err := engine.SubmitIngest(ctx, "ingest:budget-1", input)
	if err != nil {
		t.Fatalf("SubmitIngest: %v", err)
	}
	if res.ErrorCode != storage.IngestErrorMutationBudget {
		t.Fatalf("IngestResult.ErrorCode=%q want=%q (result=%+v)", res.ErrorCode, storage.IngestErrorMutationBudget, res)
	}
	txn, err := rawRemote.Transaction(ctx, engine.Home, engine.Tenant, 1, "ingest:budget-1")
	if err != nil {
		t.Fatal(err)
	}
	if txn.ErrorCode != storage.IngestErrorMutationBudget || txn.IngestResult == nil || txn.IngestResult.ErrorCode != storage.IngestErrorMutationBudget {
		t.Fatalf("txn error codes mismatch: txn.ErrorCode=%q ingest=%+v", txn.ErrorCode, txn.IngestResult)
	}
}

func TestCreatePinDoesNotPersistStateWhenExpiredByCutoff(t *testing.T) {
	ctx := t.Context()
	now := time.Unix(1700000000, 0).UTC()
	for _, tc := range []struct {
		name          string
		historyCutoff time.Time
		moveCaptureAt time.Time
	}{
		{name: "history_cutoff", historyCutoff: now.Add(10 * time.Minute)},
		{name: "move_capture_at", historyCutoff: now.Add(-time.Minute), moveCaptureAt: now.Add(10 * time.Minute)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := Store{Objects: storage.NewMemoryStore(), Prefix: "graphdb"}
			g := Graph{
				Format:        FormatVersion,
				Tenant:        "tenant-a",
				Generation:    1,
				Version:       3,
				State:         "active",
				HistoryCutoff: tc.historyCutoff,
			}
			if !tc.moveCaptureAt.IsZero() {
				g.Move = &Move{ID: "11111111111111111111111111111111", CaptureAt: tc.moveCaptureAt}
			}
			if err := store.save(ctx, store.graphKey(g.Tenant), g); err != nil {
				t.Fatal(err)
			}
			_, err := store.Apply(ctx, Action{
				Operation:  "pin",
				Purpose:    "shared",
				Tenant:     g.Tenant,
				Generation: g.Generation,
				At:         now,
			})
			if !errors.Is(err, storage.ErrInvalidArgument) {
				t.Fatalf("expected ErrInvalidArgument when KeepUntil <= cutoff, got %v", err)
			}
			// Neither pin, view, nor graph.ReadLease may have been persisted.
			if _, err := store.Objects.Get(ctx, store.pinKey(g.Tenant, g.Generation, leaseID(g))); !errors.Is(err, storage.ErrNotFound) {
				t.Fatalf("pin persisted despite error: %v", err)
			}
			if _, err := store.Objects.Get(ctx, store.viewKey(g.Tenant, g.Generation, g.Version)); !errors.Is(err, storage.ErrNotFound) {
				t.Fatalf("view persisted despite error: %v", err)
			}
			stored, err := store.GetGraph(ctx, g.Tenant)
			if err != nil {
				t.Fatal(err)
			}
			if stored.ReadLease != nil {
				t.Fatalf("graph.ReadLease mutated despite error: %+v", stored.ReadLease)
			}
		})
	}
}
