package storage

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestHistorySnapshotTimestampSurvivesCommitCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		files := NewMemoryStore()
		s := NewTenantStore(files, "prod")
		defer s.StopBackground()
		const tenant = "t"
		if _, err := s.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: "a", Kind: "host"}}}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
		m, err := s.Compact(ctx, tenant)
		if err != nil {
			t.Fatal(err)
		}
		// The two representations are written independently. Make their object times distinct.
		time.Sleep(time.Second)
		data, err := files.Get(ctx, m.SnapshotCatalogKey)
		if err != nil {
			t.Fatal(err)
		}
		if err := files.Put(ctx, m.SnapshotCatalogKey, data); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if _, err := s.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: "b", Kind: "host"}}}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Compact(ctx, tenant); err != nil {
			t.Fatal(err)
		}
		if rep, err := s.CleanupCommits(ctx, tenant); err != nil || rep.Deleted != 2 {
			t.Fatalf("commit cleanup: %+v %v", rep, err)
		}
		cold := NewTenantStore(files, "prod")
		defer cold.StopBackground()
		history, err := cold.ListVersionHistory(ctx, tenant, 0)
		if err != nil || len(history) != 2 || history[1].Timestamp.IsZero() || history[1].CommitKey != "" {
			t.Fatalf("history: %+v %v", history, err)
		}
		target := history[1]
		g, got, err := cold.LoadAtTime(ctx, tenant, target.Timestamp)
		if err != nil || got.Version != target.Version || !target.Timestamp.Equal(got.UpdatedAt) || g.Entities.Len() != 1 {
			t.Fatalf("entry=%+v loaded v%d at %s err=%v", target, got.Version, got.UpdatedAt, err)
		}
	})
}

func TestHistoryRetentionChecksEveryCommitTimeInSegment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		files := NewMemoryStore()
		s := NewTenantStore(files, "prod")
		defer s.StopBackground()
		const tenant = "t"
		var items []commitSegmentItem
		for i, id := range []string{"first", "second", "last"} {
			at := time.Now()
			if i == 0 {
				at = at.Add(90 * time.Minute)
			}
			m, err := s.Commit(WithMutationTime(ctx, at), tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: id, Kind: "host"}}}, CommitOptions{})
			if err != nil {
				t.Fatal(err)
			}
			key := m.CommitKeys[len(m.CommitKeys)-1]
			c, err := s.getCommitObject(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			if i < 2 {
				items = append(items, commitSegmentItem{Key: key, Commit: c})
			}
		}
		if !items[0].Commit.CreatedAt.After(items[1].Commit.CreatedAt) {
			t.Fatal("missing clock reversal")
		}
		ref, err := s.putCommitSegment(ctx, tenant, items)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Compact(ctx, tenant); err != nil {
			t.Fatal(err)
		}
		for _, it := range items {
			if err := files.Delete(ctx, it.Key); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(2 * time.Hour)
		if _, err := s.RunGC(ctx, tenant, GCOptions{RetainHistoryWindow: time.Hour}); err != nil {
			t.Fatal(err)
		}
		if _, err := files.Get(ctx, ref.Key); err != nil {
			t.Fatalf("segment contained a commit inside the retention window: %v", err)
		}
		time.Sleep(2 * time.Hour)
		if _, err := s.RunGC(ctx, tenant, GCOptions{RetainHistoryWindow: time.Hour}); err != nil {
			t.Fatal(err)
		}
		if _, err := files.Get(ctx, ref.Key); err == nil {
			t.Fatal("expired segment retained indefinitely")
		}
	})
}

func TestHistorySegmentHeadUsesCommitTimeAfterManifestRefresh(t *testing.T) {
	ctx := t.Context()
	objects := NewMemoryStore()
	s := NewTenantStore(objects, "prod")
	defer s.StopBackground()
	if _, err := s.InitTenant(ctx, "t"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.IngestDurableBatch(ctx, "t", []IngestBatchEntry{{Request: ingestEntityRequest("b1", "a")}, {Request: ingestEntityRequest("b2", "b")}}); err != nil {
		t.Fatal(err)
	}
	m, meta, err := s.getManifest(ctx, "t")
	if err != nil || len(m.CommitSegments) != 1 || len(m.CommitKeys) != 0 || m.SnapshotVersion != 0 {
		t.Fatalf("expected segment-only head: %+v %v", m, err)
	}
	m.UpdatedAt = m.UpdatedAt.Add(time.Minute)
	if err := s.putManifest(ctx, "t", m, meta); err != nil {
		t.Fatal(err)
	}
	cold := NewTenantStore(objects, "prod")
	defer cold.StopBackground()
	h, err := cold.ListVersionHistory(ctx, "t", 0)
	if err != nil || len(h) != 2 {
		t.Fatalf("history: %+v %v", h, err)
	}
	g, head, err := cold.LoadAtTime(ctx, "t", h[0].Timestamp)
	if err != nil || head.Version != 2 || g.Version != 2 || !head.UpdatedAt.Equal(h[0].Timestamp) {
		t.Errorf("selected v2 at %s, loaded %+v err=%v", h[0].Timestamp, head, err)
	}
}
