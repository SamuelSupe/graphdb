package partition

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestDataMoveThawRejectsStaleSequenceAndReclaimsDeltaTree(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemoryStore()
	store := Store{Objects: mem, Prefix: "graphdb"}
	partID := uint8(2)
	moveID := "33333333333333333333333333333333"

	if _, err := store.Apply(ctx, Action{Operation: "reserve", Tenant: "t", Generation: 1, Partition: partID, Epoch: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Apply(ctx, Action{Operation: "data_move_capture", Tenant: "t", Generation: 1, Partition: partID, Epoch: 1, Txn: moveID}); err != nil {
		t.Fatal(err)
	}
	// Prepare a write during capture so delta_tree objects are written.
	row := Row{Key: EntityKey("host:a"), Value: json.RawMessage(`{"id":"host:a","kind":"host"}`)}
	changes := []Row{row}
	payload, _ := json.Marshal(changes)
	prep, err := store.Apply(ctx, Action{
		Operation: "prepare", Tenant: "t", Generation: 1, Partition: partID, Epoch: 1,
		Txn: "44444444444444444444444444444444", Sequence: 5, Changes: changes, Digest: sha256Hex(payload),
	})
	if err != nil {
		t.Fatal(err)
	}
	p := prep.(Prepared)
	if _, err := store.Apply(ctx, Action{
		Operation: "finalize", Tenant: "t", Generation: 1, Partition: partID, Epoch: 1,
		Txn: "44444444444444444444444444444444", Sequence: 5, Prepared: &p,
	}); err != nil {
		t.Fatal(err)
	}
	deltaPrefix := store.deltaTree("t", 1, partID, moveID).Prefix + "/"
	beforeObjs, err := mem.List(ctx, deltaPrefix)
	if err != nil || len(beforeObjs) == 0 {
		t.Fatalf("expected delta_tree objects during capture, got %d (%v)", len(beforeObjs), err)
	}
	// Stale sequence must be rejected.
	if _, err := store.Apply(ctx, Action{Operation: "data_move_thaw", Tenant: "t", Generation: 1, Partition: partID, Epoch: 1, Txn: moveID, Sequence: 5}); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("expected conflict on stale thaw sequence, got %v", err)
	}
	// Advancing sequence succeeds and cleans up delta_tree objects.
	thawed, err := store.Apply(ctx, Action{Operation: "data_move_thaw", Tenant: "t", Generation: 1, Partition: partID, Epoch: 1, Txn: moveID, Sequence: 6})
	if err != nil {
		t.Fatal(err)
	}
	state := thawed.(DataState)
	if state.Epoch != 3 || state.Sequence != 6 || state.Capture != "" {
		t.Fatalf("unexpected thawed state: %+v", state)
	}
	afterObjs, err := mem.List(ctx, deltaPrefix)
	if err != nil || len(afterObjs) != 0 {
		t.Fatalf("expected delta_tree reclaimed on thaw, got %d remaining (%v)", len(afterObjs), err)
	}
}

type countingRemote struct {
	*localRemote
	readCalls atomic.Int64
}

func (c *countingRemote) Read(ctx context.Context, g Group, req ReadRequest) (ReadResult, error) {
	c.readCalls.Add(1)
	return c.localRemote.Read(ctx, g, req)
}

func TestVisitBothEdgesRetainsFullFetchedBatch(t *testing.T) {
	ctx := context.Background()
	engine, remote := newLocalGraph(t)

	entities := []graph.Entity{{ID: "hub", Kind: "host"}}
	edges := make([]graph.Edge, 0, 40)
	for i := 0; i < 40; i++ {
		peer := fmt.Sprintf("peer:%03d", i)
		entities = append(entities, graph.Entity{ID: peer, Kind: "host"})
		typ := "connects_to"
		if i%2 == 1 {
			typ = "depends_on"
		}
		edges = append(edges, graph.Edge{ID: fmt.Sprintf("e:%03d", i), Type: typ, From: "hub", To: peer})
	}
	if _, err := engine.Submit(ctx, CommitRequest{Mutations: graph.Mutations{UpsertEntities: entities, UpsertEdges: edges}}); err != nil {
		t.Fatal(err)
	}
	latest, err := remote.Describe(ctx, engine.Home, "t")
	if err != nil {
		t.Fatal(err)
	}
	counted := &countingRemote{localRemote: remote}
	lookup := &Lookup{View: View{Graph: latest, Remote: counted}}
	allowed := map[string]struct{}{"connects_to": {}, "depends_on": {}}
	var visited []string
	if _, err := lookup.VisitBothEdges(ctx, "hub", allowed, "", func(edge graph.Edge, _ string) (bool, error) {
		visited = append(visited, edge.ID)
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(visited) != 40 {
		t.Fatalf("visited %d edges, want 40", len(visited))
	}
	for i := 1; i < len(visited); i++ {
		if visited[i-1] >= visited[i] {
			t.Fatalf("edges not strictly ordered at %d: %q >= %q", i, visited[i-1], visited[i])
		}
	}
	// With batchSize=64 and 40 out-edges (0 in-edges), out adjacency needs 1 Read,
	// in adjacency needs 1 Read, and edge primary fetches go via Read (since localRemote
	// does not implement batchReader -> 1 Read per partition bucket = 1 Read for Bucket("hub")!).
	if reads := counted.readCalls.Load(); reads > 4 {
		t.Fatalf("expected retained batch without re-fetching discarded edges, got %d Read calls", reads)
	}
}

func TestLookupGetEntityDetectsCorruptIdentity(t *testing.T) {
	ctx := context.Background()
	engine, remote := newLocalGraph(t)
	g, err := remote.Describe(ctx, engine.Home, "t")
	if err != nil {
		t.Fatal(err)
	}
	bucket := Bucket("host:a")
	groupID := g.Partitions[bucket].Group
	store := remote.stores[groupID]

	// Directly insert a corrupt entity whose JSON ID does not match the key.
	tree := store.Tree("t", 1, bucket)
	corruptRoot, err := tree.Update(ctx, g.Roots[bucket], []Row{{
		Key:   EntityKey("host:a"),
		Value: json.RawMessage(`{"id":"host:other","kind":"host"}`),
	}})
	if err != nil {
		t.Fatal(err)
	}
	g.Roots[bucket] = corruptRoot
	lookup := &Lookup{View: View{Graph: g, Remote: remote}}
	_, _, err = lookup.GetEntity(ctx, "host:a", nil)
	if !errors.Is(err, ErrPartitionCorrupt) {
		t.Fatalf("expected ErrPartitionCorrupt on mismatched entity ID, got %v", err)
	}
}

type mockBatchRemote struct {
	Remote
	actionCalls atomic.Int32
	batches     [][]Action
}

func (m *mockBatchRemote) Action(ctx context.Context, g Group, a Action, result any) error {
	m.actionCalls.Add(1)
	return nil
}

func (m *mockBatchRemote) FragmentBatch(ctx context.Context, g Group, actions []Action) ([]json.RawMessage, error) {
	m.batches = append(m.batches, actions)
	out := make([]json.RawMessage, len(actions))
	for i := range out {
		out[i] = json.RawMessage(`{}`)
	}
	return out, nil
}

func TestExecuteFragmentActionsPrevalidatesAndSplitsLargeBatches(t *testing.T) {
	g := Graph{
		Groups: map[string]Group{"a": {ID: "a", ClusterID: "a", Peers: map[uint64]string{1: "http://one", 2: "http://two", 3: "http://three"}}},
	}
	g.Partitions[0] = Placement{Group: "a", Epoch: 1}
	g.Partitions[1] = Placement{Group: "missing", Epoch: 1}

	mock := &mockBatchRemote{}
	_, err := ExecuteFragmentActions[struct{}](context.Background(), mock, g, []Action{
		{Operation: "prepare", Partition: 0},
		{Operation: "prepare", Partition: 1},
	}, false)
	if err == nil {
		t.Fatal("expected error for missing partition group")
	}
	if mock.actionCalls.Load() != 0 {
		t.Fatalf("expected prevalidation before spawning workers, got %d Action calls", mock.actionCalls.Load())
	}

	// Large prepare actions totaling > softBatchBytes must split into multiple batches.
	for i := 0; i < 6; i++ {
		g.Partitions[i] = Placement{Group: "a", Epoch: 1}
	}
	bigVal := json.RawMessage(`"` + strings.Repeat("x", 900<<10) + `"`)
	actions := make([]Action, 6)
	for i := range actions {
		actions[i] = Action{
			Operation: "prepare",
			Partition: uint8(i),
			Changes:   []Row{{Key: fmt.Sprintf("k%d", i), Value: bigVal}},
		}
	}
	if _, err := ExecuteFragmentActions[struct{}](context.Background(), mock, g, actions, true); err != nil {
		t.Fatal(err)
	}
	if len(mock.batches) < 2 {
		t.Fatalf("expected large prepare actions to split into multiple batches, got %d", len(mock.batches))
	}
}

func TestPartitionHelpersAndPrecomputation(t *testing.T) {
	if !validDigest(sha256Hex([]byte("hello"))) {
		t.Fatal("validDigest rejected valid sha256Hex output")
	}
	if validDigest(strings.ToUpper(sha256Hex([]byte("hello")))) {
		t.Fatal("validDigest accepted uppercase hex")
	}
	if !validTokenID("0123456789abcdef0123456789abcdef") || validTokenID("0123456789ABCDEF0123456789abcdef") {
		t.Fatal("validTokenID check failed")
	}
	if Key("entity", "a\x00b", "c") != "entity\x00a\x00\xffb\x00\x00c\x00\x00" {
		t.Fatalf("Key NUL escaping mismatch: %q", Key("entity", "a\x00b", "c"))
	}
	for cat := 0; cat < 4; cat++ {
		for b := 0; b < 256; b++ {
			want := fmt.Sprintf("logical/%d/%02x/", cat, b)
			if got := LogicalPrefix(cat, b); got != want {
				t.Fatalf("LogicalPrefix(%d,%d)=%q want %q", cat, b, got, want)
			}
			if got := LogicalBucket(cat, b); got != Bucket(want) {
				t.Fatalf("LogicalBucket(%d,%d)=%d want %d", cat, b, got, Bucket(want))
			}
		}
	}
	a := Prepared{Txn: "t1", Sequence: 2, Digest: "d", EdgeTypeDelta: map[string]int64{}, HashBuckets: map[int]string{1: "h"}}
	b := Prepared{Txn: "t1", Sequence: 2, Digest: "d", EdgeTypeDelta: nil, HashBuckets: map[int]string{1: "h"}}
	if !samePrepared(a, b) {
		t.Fatal("samePrepared should treat nil and empty EdgeTypeDelta maps as equal")
	}
	b.EdgeDelta = 1
	if samePrepared(a, b) {
		t.Fatal("samePrepared failed to detect EdgeDelta difference")
	}
}

func TestExportReachablePagesDeduplicatesSharedSubtreesAcrossViews(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemoryStore()
	store := Store{Objects: mem, Prefix: "graphdb"}
	tree := store.Tree("t", 1, 0)

	// Build a multi-level tree (>pageEntries rows).
	initial := make([]Row, 150)
	for i := range initial {
		initial[i] = Row{
			Key:   fmt.Sprintf("k/%04d", i),
			Value: json.RawMessage(fmt.Sprintf(`{"n":%d}`, i)),
		}
	}
	root1, err := tree.Update(ctx, Root{}, initial)
	if err != nil {
		t.Fatal(err)
	}
	// Modify a single key to produce root2 sharing almost all subtrees with root1.
	root2, err := tree.Update(ctx, root1, []Row{{Key: "k/0000", Value: json.RawMessage(`{"n":999}`)}})
	if err != nil {
		t.Fatal(err)
	}

	state := DataState{
		Tenant:       "t",
		Generation:   1,
		Partition:    0,
		Epoch:        1,
		State:        "active",
		Capture:      "11111111111111111111111111111111",
		CaptureViews: []Root{root2, root1},
	}
	exported := map[string]int{}
	cursor := ""
	for {
		batch, err := store.exportReachablePages(ctx, state, cursor)
		if err != nil {
			t.Fatal(err)
		}
		for _, obj := range batch.Objects {
			exported[obj.Hash]++
			if exported[obj.Hash] > 1 {
				t.Fatalf("page %s was exported %d times across shared CaptureViews", obj.Hash, exported[obj.Hash])
			}
		}
		if batch.Next == "" {
			break
		}
		cursor = batch.Next
	}
	// Verify every page reachable from both root1 and root2 was exported.
	for _, root := range []Root{root1, root2} {
		var check func(Root)
		check = func(ref Root) {
			if exported[ref.Hash] != 1 {
				t.Fatalf("reachable page %s missing from export", ref.Hash)
			}
			p, err := tree.load(ctx, ref)
			if err != nil {
				t.Fatal(err)
			}
			for _, c := range p.Children {
				check(c)
			}
		}
		check(root)
	}
}

func TestBuildChangesSkipsUnchangedAdjacencyAndMatchesEqualJSON(t *testing.T) {
	ctx := context.Background()
	engine, remote := newLocalGraph(t)

	// Pick entity IDs in distinct buckets so From, To, and EdgeLocator sit in different partitions.
	fromID, toID := "host:from-0", ""
	for i := 0; i < 1000; i++ {
		cand := fmt.Sprintf("host:to-%d", i)
		if Bucket(cand) != Bucket(fromID) {
			toID = cand
			break
		}
	}
	edgeID := graph.CanonicalEdgeID(graph.Edge{Type: "connects_to", From: fromID, To: toID})
	if _, err := engine.Submit(ctx, CommitRequest{Mutations: graph.Mutations{
		UpsertEntities: []graph.Entity{
			{ID: fromID, Kind: "host", Fields: graph.Fields{"env": "prod"}},
			{ID: toID, Kind: "host", Fields: graph.Fields{"env": "prod"}},
		},
		UpsertEdges: []graph.Edge{
			{ID: edgeID, Type: "connects_to", From: fromID, To: toID, Fields: graph.Fields{"weight": float64(1)}},
		},
	}}); err != nil {
		t.Fatal(err)
	}

	g, err := remote.Describe(ctx, engine.Home, "t")
	if err != nil {
		t.Fatal(err)
	}
	// Update only an edge field (From, To, ID unchanged).
	plan, err := BuildPlan(ctx, View{Graph: g, Remote: remote}, CommitRequest{
		Mutations: graph.Mutations{
			UpsertEdges: []graph.Edge{
				{ID: edgeID, Type: "connects_to", From: fromID, To: toID, Fields: graph.Fields{"weight": float64(2)}},
			},
		},
	}, g.LastGCAt)
	if err != nil {
		t.Fatal(err)
	}
	for _, bucket := range plan.Changes.Participants() {
		for _, row := range plan.Changes.Rows(bucket) {
			if strings.HasPrefix(row.Key, Key("out")) || strings.HasPrefix(row.Key, Key("in")) || strings.HasPrefix(row.Key, Key("edge_locator")) {
				t.Fatalf("unexpected rewrite of unchanged adjacency/locator key %q on field-only edge update", row.Key)
			}
		}
	}
	// Verify equalEntity and equalEdge match equalJSON on int vs float64 field parity.
	e1 := graph.Entity{ID: "a", Kind: "host", Fields: graph.Fields{"n": 1}}
	e2 := graph.Entity{ID: "a", Kind: "host", Fields: graph.Fields{"n": float64(1)}}
	if !equalEntity(e1, e2) {
		t.Fatal("equalEntity should match equalJSON for int(1) vs float64(1)")
	}
	ed1 := graph.Edge{ID: "e", Type: "r", From: "a", To: "b", Fields: graph.Fields{"n": 1}}
	ed2 := graph.Edge{ID: "e", Type: "r", From: "a", To: "b", Fields: graph.Fields{"n": float64(1)}}
	if !equalEdge(ed1, ed2) {
		t.Fatal("equalEdge should match equalJSON for int(1) vs float64(1)")
	}
}

type legacyHomeRemote struct {
	*localRemote
	legacyPreparedCalls atomic.Int32
}

func (r *legacyHomeRemote) Action(ctx context.Context, g Group, a Action, result any) error {
	if a.Operation == "commit" && len(a.PreparedBatch) > 0 {
		return conflict("batched prepare receipts require protocol 8 graph publication")
	}
	if a.Operation == "prepared" {
		r.legacyPreparedCalls.Add(1)
	}
	return r.localRemote.Action(ctx, g, a, result)
}

func TestEngineBatchFragmentsFallsBackOnLegacyHomeCommit(t *testing.T) {
	ctx := context.Background()
	engine, remote := newLocalGraph(t)
	wrapped := &legacyHomeRemote{localRemote: remote}
	engine.Remote = wrapped
	engine.BatchFragments = true

	res, err := engine.Submit(ctx, CommitRequest{
		Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:legacy-fallback", Kind: "host"}},
		},
	})
	if err != nil {
		t.Fatalf("Submit with protocol 5-7 home fallback failed: %v", err)
	}
	if res.Version == 0 {
		t.Fatalf("expected committed version > 0, got %+v", res)
	}
	if wrapped.legacyPreparedCalls.Load() == 0 {
		t.Fatal("expected fallback to register prepared receipts via legacy 'prepared' actions")
	}
}

func TestEstimateFragmentActionBytesAccountsForNulAndBase64(t *testing.T) {
	nulKey := Key("entity", "a", "b")
	rawData := make([]byte, 3000)
	act := Action{
		Operation: "prepare",
		Data:      rawData,
		Changes:   []Row{{Key: nulKey, Value: json.RawMessage(`{"id":"a"}`)}},
	}
	est := estimateFragmentActionBytes(act)
	encoded, err := json.Marshal(act)
	if err != nil {
		t.Fatal(err)
	}
	if est < len(encoded) {
		t.Fatalf("estimateFragmentActionBytes = %d < actual marshaled len %d", est, len(encoded))
	}
}
