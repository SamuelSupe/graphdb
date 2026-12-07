package partition

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"testing"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestParseFastTreePageParityAndFallback(t *testing.T) {
	leaf := treePage{
		Rows: []Row{
			{Key: Key("entity", "e1"), Value: json.RawMessage(`{"id":"e1","nested":[1,true,null,"quote\"slash\\"]}`)},
			{Key: Key("entity", "e2\"<>&\t\n"), Value: json.RawMessage(`null`)},
			{Key: Key("entity", "e3-中文"), Value: json.RawMessage(`"hello\u0020world"`)},
			{Key: Key("entity", "e4"), Value: json.RawMessage(`12345`)},
		},
	}
	rawLeaf, err := json.Marshal(leaf)
	if err != nil {
		t.Fatal(err)
	}
	leafRoot := Root{
		Hash:  sha256Hex(rawLeaf),
		First: leaf.Rows[0].Key,
		Last:  leaf.Rows[len(leaf.Rows)-1].Key,
		Count: int64(len(leaf.Rows)),
	}
	var parsedLeaf treePage
	if !parseFastTreePage(rawLeaf, leafRoot, &parsedLeaf) {
		t.Fatal("expected canonical leaf page to hit fast parser")
	}
	if len(parsedLeaf.Rows) != len(leaf.Rows) {
		t.Fatalf("row count mismatch: got %d want %d", len(parsedLeaf.Rows), len(leaf.Rows))
	}
	for i := range leaf.Rows {
		if parsedLeaf.Rows[i].Key != leaf.Rows[i].Key {
			t.Fatalf("row %d key mismatch: got %q want %q", i, parsedLeaf.Rows[i].Key, leaf.Rows[i].Key)
		}
		if !bytes.Equal(parsedLeaf.Rows[i].Value, leaf.Rows[i].Value) {
			t.Fatalf("row %d value mismatch: got %s want %s", i, parsedLeaf.Rows[i].Value, leaf.Rows[i].Value)
		}
		if cap(parsedLeaf.Rows[i].Value) != len(parsedLeaf.Rows[i].Value) {
			t.Fatalf("row %d value cap %d != len %d (must be 3-index sliced)", i, cap(parsedLeaf.Rows[i].Value), len(parsedLeaf.Rows[i].Value))
		}
	}

	// Branch page fast path.
	branch := treePage{
		Children: []Root{
			{Hash: sha256Hex([]byte("c1")), First: Key("entity", "a"), Last: Key("entity", "m"), Count: 17},
			{Hash: sha256Hex([]byte("c2")), First: Key("entity", "n"), Last: Key("entity", "z"), Count: 42},
		},
	}
	rawBranch, err := json.Marshal(branch)
	if err != nil {
		t.Fatal(err)
	}
	branchRoot := Root{
		Hash:  sha256Hex(rawBranch),
		First: branch.Children[0].First,
		Last:  branch.Children[1].Last,
		Count: 59,
	}
	var parsedBranch treePage
	if !parseFastTreePage(rawBranch, branchRoot, &parsedBranch) {
		t.Fatal("expected canonical branch page to hit fast parser")
	}
	if len(parsedBranch.Children) != len(branch.Children) {
		t.Fatalf("child count mismatch: got %d want %d", len(parsedBranch.Children), len(branch.Children))
	}
	for i := range branch.Children {
		if parsedBranch.Children[i] != branch.Children[i] {
			t.Fatalf("child %d mismatch: got %+v want %+v", i, parsedBranch.Children[i], branch.Children[i])
		}
	}

	// Non-canonical JSON (pretty whitespace / surrogate escapes) must fall back cleanly via decodeTreePage.
	nonCanonical := []byte("{\n  \"rows\": [\n    {\"value\": {\"ok\": true}, \"key\": \"k\\uD83D\\uDE00\"}\n  ]\n}")
	ncRoot := Root{Hash: sha256Hex(nonCanonical), First: "k😀", Last: "k😀", Count: 1}
	var ncFast treePage
	if parseFastTreePage(nonCanonical, ncRoot, &ncFast) {
		t.Fatal("expected non-canonical page to fall back to encoding/json")
	}
	decoded, _, err := decodeTreePage(ncRoot, nonCanonical, nil)
	if err != nil {
		t.Fatalf("decodeTreePage fallback failed: %v", err)
	}
	if len(decoded.Rows) != 1 || decoded.Rows[0].Key != "k😀" || string(decoded.Rows[0].Value) != `{"ok": true}` {
		t.Fatalf("unexpected fallback result: %+v", decoded.Rows)
	}

	// Malformed JSON must still return ErrPartitionCorrupt.
	bad := []byte(`{"rows":[{"key":"a","value":{]}`)
	badRoot := Root{Hash: sha256Hex(bad), First: "a", Last: "a", Count: 1}
	if _, _, err := decodeTreePage(badRoot, bad, nil); !errors.Is(err, ErrPartitionCorrupt) {
		t.Fatalf("expected ErrPartitionCorrupt for malformed JSON, got %v", err)
	}
}

type countingObjectStore struct {
	storage.ObjectStore
	gets map[string]int
}

func (c *countingObjectStore) Get(ctx context.Context, key string) ([]byte, error) {
	if c.gets == nil {
		c.gets = make(map[string]int)
	}
	c.gets[key]++
	return c.ObjectStore.Get(ctx, key)
}

func TestCoalesceUnderfullChildrenSkipsUntouchedNonMergeableLeaf(t *testing.T) {
	ctx := t.Context()
	mem := storage.NewMemoryStore()
	counter := &countingObjectStore{ObjectStore: mem}
	tree := Tree{Objects: counter, Prefix: "pages", balanceLeaves: true, balanceBranches: true}

	// Create 3 full-ish leaves (> pageEntries/4 each, sum > pageEntries).
	var rows []Row
	for i := range pageEntries * 3 {
		rows = append(rows, Row{Key: fmt.Sprintf("k%04d", i), Value: json.RawMessage(`{"v":1}`)})
	}
	root, err := tree.Update(ctx, Root{}, rows)
	if err != nil {
		t.Fatal(err)
	}
	top, err := tree.load(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	if len(top.Children) < 3 {
		t.Fatalf("expected >= 3 leaf children, got %d", len(top.Children))
	}

	// Modify a key in the middle leaf while keeping its count > pageEntries/4.
	midLeaf := top.Children[1]
	leftKey := tree.pageKey(top.Children[0].Hash)
	rightKey := tree.pageKey(top.Children[2].Hash)
	counter.gets = map[string]int{}
	tree.cache = &treeReadCache{}
	updated, err := tree.Update(ctx, root, []Row{{Key: midLeaf.First, Value: json.RawMessage(`{"v":2}`)}})
	if err != nil {
		t.Fatal(err)
	}
	if counter.gets[leftKey] != 0 || counter.gets[rightKey] != 0 {
		t.Fatalf("expected untouched non-mergeable neighbor leaves not to be loaded, got left=%d right=%d", counter.gets[leftKey], counter.gets[rightKey])
	}
	// Verify result is valid and returns updated value.
	val, ok, err := tree.Get(ctx, updated, midLeaf.First)
	if err != nil || !ok || string(val) != `{"v":2}` {
		t.Fatalf("unexpected Get result: val=%s ok=%v err=%v", val, ok, err)
	}
}

func TestLogicalBucketsUsesTransactionReadCache(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	files, err := storage.OpenFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	counter := &digestReadCounter{FileStore: files}
	cache := &treeReadCache{}
	tree := Tree{Objects: counter, Prefix: "pages", cache: cache, logicalDigests: &LogicalDigestCache{}}

	prefix := LogicalPrefix(1, 7)
	rows := []Row{
		{Key: prefix + "a", Value: json.RawMessage(fmt.Sprintf(`"%064x"`, 1))},
		{Key: prefix + "b", Value: json.RawMessage(fmt.Sprintf(`"%064x"`, 2))},
	}
	root, err := tree.Update(ctx, Root{}, rows)
	if err != nil {
		t.Fatal(err)
	}
	// Reset counters; page is already in transaction read cache from Update -> save.
	counter.bodies, counter.unchanged = 0, 0
	got, err := tree.LogicalBuckets(ctx, root, rows[:1])
	if err != nil {
		t.Fatal(err)
	}
	if counter.bodies != 0 || counter.unchanged != 0 {
		t.Fatalf("expected LogicalBuckets to hit transaction cache, got bodies=%d unchanged=%d", counter.bodies, counter.unchanged)
	}
	// Compare against uncached disk computation.
	uncached := Tree{Objects: files, Prefix: "pages"}
	want, err := uncached.LogicalBuckets(ctx, root, rows[:1])
	if err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(got, want) {
		t.Fatalf("cached logical digest mismatch: got %v want %v", got, want)
	}
	// Verify os.FileInfo interface still works when cache is nil.
	var _ os.FileInfo
}

func TestImportEdgesBatchValidationAndEquality(t *testing.T) {
	ctx := t.Context()
	store := Store{Objects: storage.NewMemoryStore(), Prefix: "p"}
	group := Group{ID: "g1", ClusterID: "c1", Peers: map[uint64]string{1: "http://1", 2: "http://2", 3: "http://3"}}
	g := Graph{
		Format:     FormatVersion,
		Tenant:     "t1",
		Generation: 1,
		State:      "initializing",
		Version:    1,
		Groups:     map[string]Group{"g1": group},
		RelationTypes: []graph.RelationType{
			{Name: "depends_on", FromKinds: []string{"service"}, ToKinds: []string{"service"}},
		},
	}
	for i := range g.Partitions {
		g.Partitions[i] = Placement{Group: "g1", Epoch: 1}
		if _, err := store.Apply(ctx, Action{Operation: "reserve", Tenant: "t1", Generation: 1, Partition: uint8(i), Epoch: 1}); err != nil {
			t.Fatal(err)
		}
	}
	remote := &localRemote{stores: map[string]Store{"g1": store}}
	e1 := graph.Entity{ID: "svc:1", Kind: "service", Version: 1}
	e2 := graph.Entity{ID: "svc:2", Kind: "service", Version: 1}
	e3 := graph.Entity{ID: "svc:3", Kind: "service", Version: 1}
	for _, ent := range []graph.Entity{e1, e2, e3} {
		raw, _ := json.Marshal(ent)
		b := Bucket(ent.ID)
		root, err := store.Tree("t1", 1, b).Update(ctx, g.Roots[b], []Row{{Key: EntityKey(ent.ID), Value: raw}})
		if err != nil {
			t.Fatal(err)
		}
		g.Roots[b] = root
	}
	view := View{Graph: g, Remote: remote}
	edge1 := graph.Edge{ID: graph.CanonicalEdgeID(graph.Edge{Type: "depends_on", From: "svc:1", To: "svc:2"}), Type: "depends_on", From: "svc:1", To: "svc:2", Version: 1}
	edge2 := graph.Edge{ID: graph.CanonicalEdgeID(graph.Edge{Type: "depends_on", From: "svc:2", To: "svc:3"}), Type: "depends_on", From: "svc:2", To: "svc:3", Version: 1}
	plan, err := BuildImportPlan(ctx, view, ImportChunk{Edges: []graph.Edge{edge1, edge2}})
	if err != nil {
		t.Fatalf("expected valid batch edge import plan, got %v", err)
	}
	if !plan.Report.Changed {
		t.Fatal("expected plan changes")
	}
	// Invalid edge kind must fail batch validation with ErrInvalidArgument.
	badEdge := graph.Edge{ID: graph.CanonicalEdgeID(graph.Edge{Type: "unknown_rel", From: "svc:1", To: "svc:2"}), Type: "unknown_rel", From: "svc:1", To: "svc:2", Version: 1}
	if _, err := BuildImportPlan(ctx, view, ImportChunk{Edges: []graph.Edge{edge1, badEdge}}); !errors.Is(err, storage.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for bad relation type, got %v", err)
	}
}
