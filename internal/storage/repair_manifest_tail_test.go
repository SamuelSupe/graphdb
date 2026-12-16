package storage

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestRepairManifestReopensLooseCommitBeforeSegment(t *testing.T) {
	ctx := t.Context()
	objects := NewMemoryStore()
	store := NewTenantStore(objects, "test")
	const tenant = "tenant-a"
	if _, err := store.InitTenant(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	sharded, err := store.putShardedSnapshot(ctx, tenant, graph.Snapshot{Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	first := graph.Commit{ID: "loose", TenantID: tenant, Version: 2}
	if err := store.putCommitObjectIfAbsent(ctx, store.commitKey(tenant, first.Version, first.ID), first); err != nil {
		t.Fatal(err)
	}
	second := graph.Commit{ID: "segment", TenantID: tenant, Version: 3}
	if _, err := store.putCommitSegment(ctx, tenant, []commitSegmentItem{
		{Key: store.commitKey(tenant, second.Version, second.ID), Commit: second},
	}); err != nil {
		t.Fatal(err)
	}
	manifest, err := store.repairManifest(ctx, tenant)
	if err != nil || manifest.Version != 3 || manifest.SnapshotCatalogKey != sharded.Key {
		t.Fatalf("repaired manifest = %+v, %v", manifest, err)
	}
	reader := NewTenantStore(objects, "test")
	loaded, _, err := reader.Load(ctx, tenant)
	if err != nil || loaded == nil || loaded.Version != 3 {
		t.Fatalf("cold load repaired manifest = %v, %v", loaded, err)
	}
}

type keyGetCountingStore struct {
	ObjectStore
	calls map[string]int
}

func (s *keyGetCountingStore) Get(
	ctx context.Context,
	key string,
) ([]byte, error) {
	s.calls[key]++
	return s.ObjectStore.Get(ctx, key)
}

func TestReconstructManifestSkipsCommitObjectsCoveredBySnapshot(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	writer := NewTenantStore(base, "test")
	if err := writer.putSnapshotRecordIfAbsentOrEquivalent(
		ctx,
		writer.snapshotKey("tenant-a", 2),
		snapshotRecord{
			TenantID: "tenant-a",
			Snapshot: graph.Snapshot{Version: 2},
		},
	); err != nil {
		t.Fatalf("put snapshot: %v", err)
	}

	oldCommit := graph.Commit{
		ID:       "old-loose",
		TenantID: "tenant-a",
		Version:  1,
	}
	oldKey := writer.commitKey("tenant-a", oldCommit.Version, oldCommit.ID)
	if err := writer.putCommitObjectIfAbsent(ctx, oldKey, oldCommit); err != nil {
		t.Fatalf("put old loose commit: %v", err)
	}
	newCommit := graph.Commit{
		ID:       "new-loose",
		TenantID: "tenant-a",
		Version:  3,
	}
	newKey := writer.commitKey("tenant-a", newCommit.Version, newCommit.ID)
	if err := writer.putCommitObjectIfAbsent(ctx, newKey, newCommit); err != nil {
		t.Fatalf("put new loose commit: %v", err)
	}

	segmentItems := make([]commitSegmentItem, 0, 2)
	for version := int64(1); version <= 2; version++ {
		commit := graph.Commit{
			ID:       "segment-" + string(rune('0'+version)),
			TenantID: "tenant-a",
			Version:  version,
		}
		segmentItems = append(segmentItems, commitSegmentItem{
			Key:    writer.commitKey("tenant-a", version, commit.ID),
			Commit: commit,
		})
	}
	segment, err := writer.putCommitSegment(ctx, "tenant-a", segmentItems)
	if err != nil {
		t.Fatalf("put old commit segment: %v", err)
	}

	counting := &keyGetCountingStore{
		ObjectStore: base,
		calls:       map[string]int{},
	}
	store := NewTenantStore(counting, "test")
	loaded, err := store.reconstructManifestFromObjects(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("reconstruct manifest: %v", err)
	}
	if loaded.Manifest.Version != 3 {
		t.Fatalf("manifest version = %d, want 3", loaded.Manifest.Version)
	}
	if counting.calls[newKey] != 1 {
		t.Fatalf("new commit reads = %d, want 1", counting.calls[newKey])
	}
	if counting.calls[oldKey] != 0 {
		t.Fatalf("snapshot-covered loose commit reads = %d, want 0", counting.calls[oldKey])
	}
	if counting.calls[segment.Key] != 0 {
		t.Fatalf("snapshot-covered segment reads = %d, want 0", counting.calls[segment.Key])
	}
}

func TestRepairOverlappingSegmentsPublishOneCopyOfEachVersion(t *testing.T) {
	ctx := t.Context()
	mem := NewMemoryStore()
	store := NewTenantStore(mem, "test")
	defer store.StopBackground()
	if _, err := store.InitTenant(ctx, "t"); err != nil {
		t.Fatal(err)
	}
	items := make([]commitSegmentItem, 0, 4)
	for i, id := range []string{"first", "second", "third", "fourth"} {
		c := graph.Commit{ID: id, TenantID: "t", Version: int64(i + 1), Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: id, Kind: "host"}}}}
		items = append(items, commitSegmentItem{Key: store.commitKey("t", c.Version, id), Commit: c})
	}
	for _, part := range [][]commitSegmentItem{items[:2], items[1:]} {
		if _, err := store.putCommitSegment(ctx, "t", part); err != nil {
			t.Fatal(err)
		}
	}
	manifest, err := store.repairManifest(ctx, "t")
	if err != nil || manifest.Version != 4 {
		t.Fatalf("repair %+v err=%v", manifest, err)
	}
	r := NewTenantStore(mem, "test")
	defer r.StopBackground()
	g, _, err := r.Load(ctx, "t")
	if err != nil || g.Version != 4 || g.Entities.Len() != 4 {
		t.Fatalf("repaired head was not reloadable: %v", err)
	}
}

func TestRecoverOnlyUnambiguousOrphanPrefix(t *testing.T) {
	ctx := t.Context()
	s := NewTenantStore(NewMemoryStore(), "test")
	defer s.StopBackground()
	if _, err := s.InitTenant(ctx, "t"); err != nil {
		t.Fatal(err)
	}
	for _, x := range []struct {
		version int64
		id      string
	}{{1, "first"}, {2, "b"}, {2, "a"}, {3, "later"}} {
		c := graph.Commit{ID: x.id, TenantID: "t", Version: x.version, Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: x.id, Kind: "host"}}}}
		if err := s.putCommitObjectIfAbsent(ctx, s.commitKey("t", c.Version, c.ID), c); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 2 {
		report, err := s.RecoverTenant(ctx, "t")
		if err != nil || report.EndVersion != 1 || report.Blocked != 3 || report.Recovered != 1-i || len(report.UnappliedKeys) != 3 {
			t.Errorf("recovery %d chose an ambiguous branch: %+v err=%v", i, report, err)
		}
	}
	g, head, err := s.Load(ctx, "t")
	if err != nil || head.Version != 1 || g.Entities.Len() != 1 || !g.Entities.Has("first") {
		t.Errorf("wrong recovery head: %+v err=%v", head, err)
	}
}

type interruptedSnapshotStore struct {
	ObjectStore
	key   string
	cause error
}

func (o interruptedSnapshotStore) Get(ctx context.Context, key string) ([]byte, error) {
	if key == o.key {
		return nil, o.cause
	}
	return o.ObjectStore.Get(ctx, key)
}

func TestRepairStopsOnUncertainSnapshotReads(t *testing.T) {
	ctx := t.Context()
	for _, kind := range []string{"flat", "catalog", "schema", "entity page", "edge shard"} {
		t.Run(kind, func(t *testing.T) {
			mem := NewMemoryStore()
			w := NewTenantStore(mem, "test")
			defer w.StopBackground()
			if _, err := w.InitTenant(ctx, "t"); err != nil {
				t.Fatal(err)
			}
			putEmptySnapshots(t, w, "t", 1)
			m := Manifest{LayoutVersion: CurrentObjectLayoutVersion, TenantID: "t", Version: 2, SnapshotVersion: 2}
			target := w.snapshotKey("t", 2)
			if kind == "flat" {
				putEmptySnapshots(t, w, "t", 2)
				m.SnapshotKey = target
			} else {
				snap := graph.Snapshot{Version: 2, Entities: []graph.Entity{{ID: "a", Kind: "host"}, {ID: "b", Kind: "host"}}, RelationTypes: []graph.RelationType{{Name: "links", Directed: true, AllowCrossKind: true}}, Edges: []graph.Edge{{ID: "edge", Type: "links", From: "a", To: "b"}}}
				cat, err := w.putShardedSnapshot(ctx, "t", snap)
				if err != nil {
					t.Fatal(err)
				}
				m.SnapshotCatalogKey = cat.Key
				switch kind {
				case "catalog":
					target = cat.Key
				case "schema":
					target = cat.Schema.Key
				case "entity page":
					target = cat.EntityPages[0].Key
				case "edge shard":
					target = cat.EdgeShards[0].Key
				}
			}
			if err := putManifestFixture(ctx, w, "t", m); err != nil {
				t.Fatal(err)
			}
			cause := errors.New("temporary read interruption")
			// Use the writer's existing lease but fail the object read during discovery.
			w.Objects = interruptedSnapshotStore{ObjectStore: mem, key: target, cause: cause}
			if _, err := w.repairManifest(ctx, "t"); !errors.Is(err, cause) {
				t.Errorf("repair ignored interrupted %s: %v", kind, err)
			}
			r := NewTenantStore(mem, "test")
			defer r.StopBackground()
			g, head, err := r.Load(ctx, "t")
			if err != nil || head.Version != 2 || g.Version != 2 {
				t.Errorf("head changed after uncertain %s read: version %d err=%v", kind, head.Version, err)
			}
		})
	}
}

func TestRepairNeverPublishesWrappedVersion(t *testing.T) {
	ctx := t.Context()
	mem := NewMemoryStore()
	w := NewTenantStore(mem, "test")
	defer w.StopBackground()
	if _, err := w.InitTenant(ctx, "t"); err != nil {
		t.Fatal(err)
	}
	key := w.snapshotKey("t", math.MaxInt64)
	snap := graph.Snapshot{Version: math.MaxInt64, Entities: []graph.Entity{{ID: "a", Kind: "host"}, {ID: "b", Kind: "host"}}, Edges: []graph.Edge{{ID: "broken", Type: "removed", From: "a", To: "b"}}}
	if err := w.putSnapshotRecordIfAbsentOrEquivalent(ctx, key, snapshotRecord{TenantID: "t", Snapshot: snap}); err != nil {
		t.Fatal(err)
	}
	m := Manifest{LayoutVersion: CurrentObjectLayoutVersion, TenantID: "t", Version: snap.Version, SnapshotVersion: snap.Version, SnapshotKey: key}
	if err := putManifestFixture(ctx, w, "t", m); err != nil {
		t.Fatal(err)
	}
	if plan := w.inspectTenantCommitReferences(ctx, "t"); plan.Status != "error" || plan.PlannedVersion < 0 {
		t.Errorf("invalid repair plan: %+v", plan)
	}
	if got, _, err := w.repairMissingRelationTypeEdges(ctx, "t"); err == nil {
		t.Errorf("repair published version %d", got.Version)
	}
	if cur, err := w.CurrentManifest(ctx, "t"); err != nil || cur.Version != m.Version {
		t.Errorf("snapshot head changed: %+v err=%v", cur, err)
	}
}
