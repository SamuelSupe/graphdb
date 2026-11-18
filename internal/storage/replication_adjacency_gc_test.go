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
	const limit = 8 << 20
	ctx := context.Background()
	apply := func(s *TenantStore, index uint64, op func(context.Context) error) error {
		_, err := s.localFileStore().ApplyReplicated(ctx, index, fmt.Sprint(index), time.Unix(int64(index), 0), func(ac context.Context) ([]byte, error) {
			return nil, op(ac)
		})
		return err
	}
	replica := func(adjacency bool) (*TenantStore, Task) {
		t.Helper()
		files, err := OpenFileStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { files.Close() })
		if err := files.RequireReplicatedWrites(); err != nil {
			t.Fatal(err)
		}
		s := NewTenantStoreWithOptions(files, "test", TenantStoreOptions{InstanceID: "replicated"})
		t.Cleanup(func() { s.ShutdownTasks(ctx) })
		s.ReplicationMode = true
		s.WriteIndexRangePages = true
		s.WriteIndexAdjacencyPages = adjacency
		if err := apply(s, 1, func(ac context.Context) error {
			_, err := s.Commit(ac, tenant, graph.Mutations{
				UpsertEntities:      []graph.Entity{{ID: "host:a", Kind: "host"}, {ID: "host:b", Kind: "host"}},
				UpsertEdges:         []graph.Edge{{Type: "links", From: "host:a", To: "host:b"}},
				UpsertRelationTypes: []graph.RelationType{{Name: "links", FromKind: "host", ToKind: "host", Cardinality: graph.ManyToMany}},
			}, CommitOptions{})
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if err := apply(s, 2, func(ac context.Context) error { _, err := s.RebuildIndexes(ac, tenant); return err }); err != nil {
			t.Fatal(err)
		}
		if err := apply(s, 3, func(ac context.Context) error {
			_, err := s.Commit(ac, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:c", Kind: "host"}}}, CommitOptions{})
			return err
		}); err != nil {
			t.Fatal(err)
		}
		var task Task
		if err := apply(s, 4, func(ac context.Context) error {
			var err error
			task, err = s.StartTask(ac, tenant, TaskTypeGC, map[string]any{"cleanup_index_orphans": true})
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return s, task
	}
	leader, task := replica(false)
	follower, followerTask := replica(true)
	if task.ID != followerTask.ID {
		t.Fatal("expected matching replicated tasks")
	}
	catalog, err := follower.GetIndexCatalog(ctx, tenant)
	if err != nil || len(catalog.EdgeShards) != 1 || catalog.EdgeShards[0].AdjacencyRoot == nil {
		t.Fatalf("missing follower's current adjacency root: %v", err)
	}
	key := follower.adjacencyObjectKey(*catalog.EdgeShards[0].AdjacencyRoot)
	payload, err := follower.Objects.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	// Logical graph and base token match, but old replicas could choose a
	// different physical layout. This file is an orphan only on the leader.
	for _, s := range []*TenantStore{leader, follower} {
		if err := apply(s, 5, func(ac context.Context) error { return s.Objects.Put(ac, key, payload) }); err != nil {
			t.Fatal(err)
		}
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
	publish := func(s *TenantStore) error {
		if _, err := archive.Seek(0, io.SeekStart); err != nil {
			return err
		}
		return apply(s, 6, func(ac context.Context) error {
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
			t.Fatalf("expected hard failure naming the retained node on attempt %d, got %v", attempt, err)
		}
		got, err := follower.Objects.Get(ctx, key)
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("follower's adjacency node changed: %v", err)
		}
		checkpoint, err := follower.localFileStore().ReplicationCheckpoint()
		if err != nil || checkpoint.Index != 5 {
			t.Fatalf("checkpoint after unsafe publication: %d, %v", checkpoint.Index, err)
		}
		pending, err := follower.GetTask(ctx, tenant, task.ID)
		if err != nil || pending.Status != TaskStatusQueued {
			t.Fatalf("task after unsafe publication: %s, %v", pending.Status, err)
		}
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
