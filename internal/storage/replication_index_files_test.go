package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestPreparedIndexRebuildRepairsVerifiedHistoricalLayout(t *testing.T) {
	const tenant = "tenant-a"
	const budget = 32 << 20
	ctx := context.Background()
	apply := func(s *TenantStore, index uint64, op func(context.Context) error) error {
		_, err := s.localFileStore().ApplyReplicated(ctx, index, fmt.Sprint(index), time.Unix(int64(index), 0), func(ac context.Context) ([]byte, error) {
			return nil, op(ac)
		})
		return err
	}
	// Replay historical commands from before the layout was recorded. The
	// graph and maintenance base token match but the two entity pack paths differ.
	replica := func(flat bool) (*TenantStore, Task) {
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
		commit := func(ac context.Context, value string) error {
			report, err := s.CommitWithReport(ac, tenant, graph.Mutations{UpsertEntities: []graph.Entity{
				{ID: "host:a", Kind: "host", Fields: graph.Fields{"revision": value}},
				{ID: "host:b", Kind: "host", Fields: graph.Fields{"revision": value}},
			}}, CommitOptions{})
			if err == nil && len(report.IndexWarnings) != 0 {
				return fmt.Errorf("index warnings: %v", report.IndexWarnings)
			}
			return err
		}
		if err := apply(s, 1, func(ac context.Context) error { return commit(ac, "a") }); err != nil {
			t.Fatal(err)
		}
		if err := apply(s, 2, func(ac context.Context) error { _, err := s.RebuildIndexes(ac, tenant); return err }); err != nil {
			t.Fatal(err)
		}
		s.WriteIndexFlatLayout = flat
		if err := apply(s, 3, func(ac context.Context) error { return commit(ac, "b") }); err != nil {
			t.Fatal(err)
		}
		s.WriteIndexFlatLayout = true
		var task Task
		if err := apply(s, 4, func(ac context.Context) error {
			var err error
			task, err = s.StartTask(ac, tenant, TaskTypeIndexRebuild, nil)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return s, task
	}
	leader, task := replica(true)
	follower, followerTask := replica(false)
	if followerTask.ID != task.ID {
		t.Fatal("replicas did not start the same task")
	}
	leaderCatalog, err := leader.GetIndexCatalog(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	oldCatalog, err := follower.GetIndexCatalog(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	if len(oldCatalog.EntityPages) != 2 || len(leaderCatalog.EntityPages) != 2 {
		t.Fatal("expected two logical entity pages")
	}
	oldKey := oldCatalog.EntityPages[0].Objects[0].Key
	key := leaderCatalog.EntityPages[0].Objects[0].Key
	if oldKey == key || leaderCatalog.EntityPages[1].Objects[0].Key != key || oldCatalog.EntityPages[1].Objects[0].Key != oldKey {
		t.Fatalf("expected different physical paths for the same two-page pack: %q %q", oldKey, key)
	}
	capture, err := leader.CaptureReplicatedMaintenance(ctx, task)
	if err != nil {
		t.Fatal(err)
	}
	defer capture.Close()
	archive, err := capture.Build(ctx, budget)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	for _, replica := range []*TenantStore{leader, follower} {
		if err := apply(replica, 5, func(context.Context) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	publish := func(s *TenantStore) error {
		if _, err := archive.Seek(0, io.SeekStart); err != nil {
			return err
		}
		return apply(s, 6, func(ac context.Context) error {
			result, err := s.PublishReplicatedMaintenance(ac, tenant, task.ID, archive, budget)
			if err == nil && result.Status != TaskStatusSucceeded {
				return fmt.Errorf("task status %q", result.Status)
			}
			return err
		})
	}
	// A same-version rebuild after capture changes the catalog generation.
	// Its physical layout may also differ, but that cannot waive the fence.
	rebuilt, _ := replica(false)
	if err := apply(rebuilt, 5, func(ac context.Context) error {
		_, err := rebuilt.RebuildIndexes(ac, tenant)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := publish(rebuilt); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale same-version catalog accepted: %v", err)
	}
	if err := publish(leader); err != nil {
		t.Fatalf("publish on origin: %v", err)
	}
	path, err := follower.localFileStore().path(oldKey)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	initial, err := follower.GetIndexCatalogSnapshot(ctx, tenant, 1, "")
	if err != nil || initial.Version != 1 || len(initial.EntityPages) == 0 {
		t.Fatalf("initial catalog: %v", err)
	}
	stale, err := follower.Objects.Get(ctx, initial.EntityPages[0].Objects[0].Key)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	for _, failure := range []struct {
		name string
		data []byte
	}{{"missing", nil}, {"damaged", []byte("invalid parquet")}, {"wrong contents", stale}} {
		if failure.data != nil {
			if err := os.WriteFile(path, failure.data, 0600); err != nil {
				t.Fatal(err)
			}
		}
		if err := publish(follower); err == nil {
			t.Fatalf("publication accepted %s dependency", failure.name)
		}
		checkpoint, err := follower.localFileStore().ReplicationCheckpoint()
		if err != nil || checkpoint.Index != 5 {
			t.Fatalf("checkpoint %d err=%v", checkpoint.Index, err)
		}
		pending, err := follower.GetTask(ctx, tenant, task.ID)
		if err != nil || pending.Status != TaskStatusQueued {
			t.Fatalf("task %s err=%v", pending.Status, err)
		}
		catalog, err := follower.GetIndexCatalog(ctx, tenant)
		if err != nil || scanCatalogContentHash(catalog) != scanCatalogContentHash(oldCatalog) {
			t.Fatalf("catalog changed on failure: %v", err)
		}
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := publish(follower); err != nil {
		t.Fatalf("retry after restoring alternate pack: %v", err)
	}
	health, err := follower.IndexHealthWithOptions(ctx, tenant, IndexHealthOptions{Deep: true})
	if err != nil || health.Status != "ready" {
		t.Fatalf("index health=%s issues=%v err=%v", health.Status, health.Issues, err)
	}
	page, err := leader.ListEntities(ctx, tenant, EntityScanOptions{Kind: "host", Limit: 1})
	if err != nil || !page.IndexedRead || page.NextCursor == "" {
		t.Fatalf("first page=%+v err=%v", page, err)
	}
	next, err := follower.ListEntities(ctx, tenant, EntityScanOptions{Kind: "host", Limit: 1, Cursor: page.NextCursor})
	if err != nil || !next.IndexedRead || len(next.Entities) != 1 || next.Entities[0].ID == page.Entities[0].ID {
		t.Fatalf("cross-replica continuation=%+v err=%v", next, err)
	}
}

func TestPreparedIndexRebuildAtVersionZero(t *testing.T) {
	ctx := ReplicatedContext(context.Background(), "empty-rebuild", time.Unix(1, 0))
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	defer store.ShutdownTasks(ctx)
	if _, err := store.CreateTenant(ctx, "empty", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	task, err := store.StartTask(ctx, "empty", TaskTypeIndexRebuild, nil)
	if err != nil {
		t.Fatal(err)
	}
	source, err := store.CaptureReplicatedMaintenance(ctx, task)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	const budget = 4 << 20
	archive, err := source.Build(ctx, budget)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	published, err := store.PublishReplicatedMaintenance(ctx, "empty", task.ID, archive, budget)
	if err != nil || published.Status != TaskStatusSucceeded {
		t.Fatalf("task=%+v err=%v", published, err)
	}
	catalog, err := store.GetIndexCatalog(ctx, "empty")
	if err != nil || catalog.Version != 0 {
		t.Fatalf("catalog=%+v err=%v", catalog, err)
	}
}
