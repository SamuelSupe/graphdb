package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestPreparedGCRechecksReplicaAdjacencyBeforePublish(t *testing.T) {
	const tenant = "tenant-a"
	ctx := context.Background()
	leader := newPreparedGCReplica(t, tenant, true, false)
	follower := newPreparedGCReplica(t, tenant, true, true)
	catalog, err := follower.GetIndexCatalog(ctx, tenant)
	if err != nil || len(catalog.EdgeShards) != 1 || catalog.EdgeShards[0].AdjacencyRoot == nil {
		t.Fatalf("missing follower's current adjacency root: %v", err)
	}
	key := follower.adjacencyObjectKey(*catalog.EdgeShards[0].AdjacencyRoot)
	payload, err := follower.Objects.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	// The old layouts can have different current roots for the same graph.
	for _, replica := range []*TenantStore{leader, follower} {
		if err := applyPreparedGCEntry(replica, 3, func(ac context.Context) error {
			return replica.Objects.Put(ac, key, payload)
		}); err != nil {
			t.Fatal(err)
		}
	}
	verifyPreparedGCProtectsReplicaFile(t, tenant, leader, follower, key, 0)
}

func TestBoundedPreparedGCProtectsReplicaReverseEdgePage(t *testing.T) {
	const tenant = "tenant-a"
	ctx := context.Background()
	leader := newPreparedGCReplica(t, tenant, false, false)
	follower := newPreparedGCReplica(t, tenant, false, false)
	// Rebuild the same graph version on both replicas. Only the leader switches
	// from single reverse shards to range pages. Its old page is now an orphan.
	leader.WriteIndexRangePages = true
	for _, replica := range []*TenantStore{leader, follower} {
		if err := applyPreparedGCEntry(replica, 3, func(ac context.Context) error {
			_, err := replica.RebuildIndexes(ac, tenant)
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	page := func(replica *TenantStore) string {
		t.Helper()
		catalog, err := replica.GetReverseIndexCatalog(ctx, tenant, 1)
		if err != nil || len(catalog.EdgeShards) != 1 || len(catalog.EdgeShards[0].Objects) != 1 {
			t.Fatalf("expected one reverse page: catalog=%+v, err=%v", catalog, err)
		}
		return catalog.EdgeShards[0].Objects[0].Key
	}
	key := page(follower)
	if page(leader) == key {
		t.Fatal("expected different physical reverse pages")
	}
	verifyPreparedGCProtectsReplicaFile(t, tenant, leader, follower, key, 1)
	catalog, err := follower.GetIndexCatalog(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	reverse, err := follower.GetReverseIndexCatalog(ctx, tenant, catalog.Version)
	if err != nil {
		t.Fatal(err)
	}
	lookup := PersistedIndexLookup{Store: follower, TenantID: tenant, Version: catalog.Version, Catalog: catalog, ReverseCatalog: &reverse}
	edges, ok, err := lookup.InEdges(ctx, "host:b", map[string]struct{}{"links": {}})
	if err != nil || !ok || len(edges) != 1 || edges[0].From != "host:a" {
		t.Fatalf("reverse lookup after rejected GC: %+v, ok=%t, err=%v", edges, ok, err)
	}
}

func applyPreparedGCEntry(store *TenantStore, index uint64, op func(context.Context) error) error {
	_, err := store.localFileStore().ApplyReplicated(context.Background(), index, fmt.Sprint(index), time.Unix(int64(index), 0), func(ctx context.Context) ([]byte, error) {
		return nil, op(ctx)
	})
	return err
}

func newPreparedGCReplica(t *testing.T, tenant string, rangePages, adjacency bool) *TenantStore {
	t.Helper()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { files.Close() })
	if err := files.RequireReplicatedWrites(); err != nil {
		t.Fatal(err)
	}
	store := NewTenantStoreWithOptions(files, "test", TenantStoreOptions{InstanceID: "replicated"})
	t.Cleanup(func() { store.ShutdownTasks(context.Background()) })
	store.ReplicationMode = true
	store.WriteIndexRangePages = rangePages
	store.WriteIndexAdjacencyPages = adjacency
	if err := applyPreparedGCEntry(store, 1, func(ac context.Context) error {
		_, err := store.Commit(ac, tenant, graph.Mutations{
			UpsertEntities:      []graph.Entity{{ID: "host:a", Kind: "host"}, {ID: "host:b", Kind: "host"}},
			UpsertEdges:         []graph.Edge{{Type: "links", From: "host:a", To: "host:b"}},
			UpsertRelationTypes: []graph.RelationType{{Name: "links", FromKind: "host", ToKind: "host", Cardinality: graph.ManyToMany}},
		}, CommitOptions{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := applyPreparedGCEntry(store, 2, func(ac context.Context) error { _, err := store.RebuildIndexes(ac, tenant); return err }); err != nil {
		t.Fatal(err)
	}
	return store
}

func verifyPreparedGCProtectsReplicaFile(t *testing.T, tenant string, leader, follower *TenantStore, key string, maxDeletes int) {
	t.Helper()
	const limit = 8 << 20
	ctx := context.Background()
	start := func(s *TenantStore) Task {
		t.Helper()
		if err := applyPreparedGCEntry(s, 4, func(ac context.Context) error {
			_, err := s.Commit(ac, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:c", Kind: "host"}}}, CommitOptions{})
			return err
		}); err != nil {
			t.Fatal(err)
		}
		var task Task
		if err := applyPreparedGCEntry(s, 5, func(ac context.Context) error {
			var err error
			task, err = s.StartTask(ac, tenant, TaskTypeGC, map[string]any{"cleanup_index_orphans": true, "max_deletes": maxDeletes})
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return task
	}
	task := start(leader)
	if followerTask := start(follower); task.ID != followerTask.ID {
		t.Fatal("expected matching replicated tasks")
	}
	payload, err := follower.Objects.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := leader.Objects.Get(ctx, key); err != nil {
		t.Fatalf("missing leader orphan before publication: %v", err)
	}
	capture, err := leader.CaptureReplicatedMaintenance(ctx, task)
	if err != nil {
		t.Fatal(err)
	}
	defer capture.Close()
	archive, err := capture.Build(ctx, limit)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	// Transferring the prepared archive advances the applied position without
	// altering tenant state on either replica.
	for _, replica := range []*TenantStore{leader, follower} {
		if err := applyPreparedGCEntry(replica, 6, func(context.Context) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	publish := func(s *TenantStore) error {
		if _, err := archive.Seek(0, io.SeekStart); err != nil {
			return err
		}
		return applyPreparedGCEntry(s, 7, func(ac context.Context) error {
			result, err := s.PublishReplicatedMaintenance(ac, tenant, task.ID, archive, limit)
			if err == nil && result.Status != TaskStatusSucceeded {
				return fmt.Errorf("GC status %q", result.Status)
			}
			return err
		})
	}
	if err := publish(leader); err != nil {
		t.Fatal(err)
	}
	if _, err := leader.Objects.Get(ctx, key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected prepared GC to delete the leader's orphan: %v", err)
	}
	for attempt := 0; attempt < 2; attempt++ {
		if err := publish(follower); err == nil || errors.Is(err, ErrConflict) || !strings.Contains(err.Error(), key) {
			t.Fatalf("expected hard failure naming the retained file on attempt %d, got %v", attempt, err)
		}
		got, err := follower.Objects.Get(ctx, key)
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("follower's referenced file changed: %v", err)
		}
		checkpoint, err := follower.localFileStore().ReplicationCheckpoint()
		if err != nil || checkpoint.Index != 6 {
			t.Fatalf("checkpoint after unsafe publication: %d, %v", checkpoint.Index, err)
		}
		pending, err := follower.GetTask(ctx, tenant, task.ID)
		if err != nil || pending.Status != TaskStatusQueued {
			t.Fatalf("task after unsafe publication: %s, %v", pending.Status, err)
		}
	}
}

func TestPreparedGCUsesPublishedReverseCatalogForPageDeletes(t *testing.T) {
	const tenant = "tenant-a"
	ctx := context.Background()
	s := newPreparedGCReplica(t, tenant, false, false)
	catalogKey := s.reverseIndexCatalogKey(tenant)
	oldData, err := s.Objects.Get(ctx, catalogKey)
	if err != nil {
		t.Fatal(err)
	}
	page := func() string {
		t.Helper()
		catalog, _, err := s.getReverseIndexCatalogWithMeta(ctx, tenant)
		if err != nil || len(catalog.EdgeShards) != 1 || len(catalog.EdgeShards[0].Objects) != 1 {
			t.Fatalf("expected one reverse page: catalog=%+v, err=%v", catalog, err)
		}
		return catalog.EdgeShards[0].Objects[0].Key
	}
	oldKey := page()
	s.WriteIndexRangePages = true
	if err := applyPreparedGCEntry(s, 3, func(ac context.Context) error {
		_, err := s.RebuildIndexes(ac, tenant)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	newKey := page()
	if oldKey == newKey {
		t.Fatal("expected rebuild to replace the reverse page")
	}
	// The publication switches back to the original single-shard catalog.
	// Local caches and the current on-disk catalog still reference the range page.
	stagedPath := filepath.Join(t.TempDir(), "reverse-catalog")
	if err := os.WriteFile(stagedPath, oldData, 0600); err != nil {
		t.Fatal(err)
	}
	staged := map[string]string{catalogKey: stagedPath}
	check := func(deleted string) error {
		_, err := s.checkPreparedIndexFiles(ctx, tenant, Task{Type: TaskTypeGC}, "", staged, []string{deleted}, 8<<20)
		return err
	}
	if err := check(oldKey); err == nil || !strings.Contains(err.Error(), oldKey) {
		t.Fatalf("staged catalog must protect its page: %v", err)
	}
	if err := check(newKey); err != nil {
		t.Fatalf("replacement makes the former range page collectible: %v", err)
	}
	var legacy ReverseIndexCatalog
	if err := json.Unmarshal(oldData, &legacy); err != nil {
		t.Fatal(err)
	}
	shard := &legacy.EdgeShards[0]
	shard.Objects[0].Key = ""
	data, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(stagedPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	implicit := firstIndexObjectKey(shard.Objects, "shard", s.parquetEdgeShardVersionKey(tenant, legacy.Version, shard.RelationType, shard.Shard))
	if err := check(implicit); err == nil || !strings.Contains(err.Error(), implicit) {
		t.Fatalf("legacy catalog must protect its implicit page: %v", err)
	}
	if err := os.WriteFile(stagedPath, []byte("invalid"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := check(newKey); err == nil {
		t.Fatal("cannot authorize deletion from an unreadable replacement catalog")
	}
}

func TestPreparedGCChecksRetainedAdjacencyChildren(t *testing.T) {
	ctx := context.Background()
	const tenant = "tenant-a"
	s := NewTenantStore(NewMemoryStore(), "test")
	defer s.ShutdownTasks(ctx)
	prefix := s.adjacencyPrefix(tenant, 1, "links")
	leaf, err := s.saveAdjacencyNodes(ctx, prefix, adjacencyNode{Entries: []adjacencyKey{{Endpoint: "host:a", ID: "edge-a"}}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	root, err := s.saveAdjacencyNodes(ctx, prefix, adjacencyNode{Children: leaf}, 1)
	if err != nil {
		t.Fatal(err)
	}
	shards := []EdgeShard{{
		RelationType: "links", Shard: "00", EdgeCount: 1, ContentHash: "sample",
		Objects: []IndexObject{{Key: s.parquetVersionPrefix(tenant, 1) + "/edges.parquet"}}, AdjacencyRoot: &root[0],
	}}
	cat := IndexCatalog{TenantID: tenant, Version: 1, EdgeShards: shards}
	historical, err := marshalParquetIndexCatalog(ctx, cat)
	if err != nil {
		t.Fatal(err)
	}
	reverse, err := json.Marshal(ReverseIndexCatalog{LayoutVersion: reverseIndexLayoutVersion, TenantID: tenant, Version: 1, EdgeShards: shards})
	if err != nil {
		t.Fatal(err)
	}
	childKey := s.adjacencyObjectKey(leaf[0])
	// Populate the normal read cache; publication must still detect the tombstone.
	if err := s.walkAdjacency(ctx, tenant, root[0], map[string]struct{}{}, nil); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		key  string
		data []byte
	}{
		{"reverse", s.reverseIndexCatalogKey(tenant), reverse},
		{"historical", s.indexCatalogVersionKey(tenant, 1), historical},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := func(staged map[string]string, deleted ...string) error {
				_, err := s.checkPreparedIndexFiles(ctx, tenant, Task{Type: TaskTypeGC}, "", staged, deleted, 1<<20)
				return err
			}
			if err := s.Objects.Put(ctx, tc.key, tc.data); err != nil {
				t.Fatal(err)
			}
			if err := check(nil, childKey); err == nil || !strings.Contains(err.Error(), childKey) {
				t.Fatalf("retained catalog must protect child: %v", err)
			}
			if tc.name == "historical" {
				if err := check(nil, childKey, tc.key); err != nil {
					t.Fatalf("GC removing the last snapshot may remove its tree: %v", err)
				}
			} else if err := check(nil, childKey, tc.key); err == nil {
				t.Fatal("GC accepted deletion of the current reverse catalog")
			}
			if err := s.Objects.Delete(ctx, tc.key); err != nil {
				t.Fatal(err)
			}
			staged := filepath.Join(t.TempDir(), "catalog")
			if err := os.WriteFile(staged, tc.data, 0600); err != nil {
				t.Fatal(err)
			}
			if err := check(map[string]string{tc.key: staged}, childKey); err == nil || !strings.Contains(err.Error(), childKey) {
				t.Fatalf("newly staged catalog must protect child: %v", err)
			}
		})
	}
}
