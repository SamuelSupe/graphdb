package storage

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestReturnedManifestsDoNotChangePublishedReadSets(t *testing.T) {
	ctx := t.Context()
	for _, method := range []string{"commit", "load", "reader", "refresh", "cached", "status"} {
		t.Run(method, func(t *testing.T) {
			s := NewTenantStore(NewMemoryStore(), "test")
			defer s.StopBackground()
			cache := NewReaderCache(s, time.Minute)
			defer cache.Close()
			m, err := s.Commit(ctx, "tenant", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "a", Kind: "host"}}}, CommitOptions{})
			if err != nil {
				t.Fatal(err)
			}
			want := slices.Clone(m.CommitKeys)
			if len(want) != 1 {
				t.Fatalf("expected one loose commit, got %v", want)
			}
			switch method {
			case "load":
				_, m, err = s.Load(ctx, "tenant")
			case "reader":
				_, m, err = cache.Load(ctx, "tenant")
			case "refresh":
				_, m, err = cache.Refresh(ctx, "tenant")
			case "status":
				m = cache.Status("tenant").Manifest
			case "cached":
				var ok bool
				_, m, ok, err = cache.CachedAtLeast("tenant", 1)
				if !ok {
					t.Fatal("published graph missing")
				}
			}
			if err != nil || !slices.Equal(m.CommitKeys, want) {
				t.Fatalf("first read: %+v %v", m, err)
			}
			m.CommitKeys[0] = "caller's private change"
			_, again, err := cache.Load(ctx, "tenant")
			if err != nil || !slices.Equal(again.CommitKeys, want) {
				t.Fatalf("caller changed a cached read set: %v want %v err=%v", again.CommitKeys, want, err)
			}
		})
	}
}

func TestCommittedTenantConfigOwnsItsValues(t *testing.T) {
	ctx := t.Context()
	s := NewTenantStore(NewMemoryStore(), "test")
	defer s.StopBackground()
	if _, err := s.InitTenant(ctx, "tenant"); err != nil {
		t.Fatal(err)
	}
	s.Backpressure = NewWritePressure(BackpressureConfig{})
	maxCount := 1
	retention := 8
	result, err := s.PutTenantConfig(ctx, "tenant", TenantConfig{Quota: TenantQuotaConfig{MaxEntitiesPerTenant: &maxCount}, Backup: TenantBackupConfig{KeepCount: &retention}})
	if err != nil {
		t.Fatal(err)
	}
	maxCount = 5
	*result.Backup.KeepCount = 14
	stored, ok, err := s.GetTenantConfig(ctx, "tenant")
	if err != nil || !ok || *stored.Quota.MaxEntitiesPerTenant != 1 || *stored.Backup.KeepCount != 8 {
		t.Fatal("unexpected persisted configuration", err)
	}
	warm, _, _, err := s.getTenantConfigForWrite(ctx, "tenant")
	if err != nil || *warm.Quota.MaxEntitiesPerTenant != 1 || *warm.Backup.KeepCount != 8 {
		t.Errorf("caller changed the writer's quota to %d and retention to %d, err=%v", *warm.Quota.MaxEntitiesPerTenant, *warm.Backup.KeepCount, err)
	}
	_, err = s.Commit(ctx, "tenant", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "first", Kind: "host"}, {ID: "second", Kind: "host"}}}, CommitOptions{})
	assertBackpressureReason(t, err, "tenant_entity_quota_exceeded")
}

func TestQueuedTaskOwnsItsParameters(t *testing.T) {
	ctx := t.Context()
	s := NewTenantStore(NewMemoryStore(), "test")
	s.taskExecutionSlots = make(chan struct{})
	defer s.ShutdownTasks(ctx)
	if _, err := s.InitTenant(ctx, "tenant"); err != nil {
		t.Fatal(err)
	}
	params := func() map[string]any {
		return map[string]any{"keep_snapshots": 2, "dry_run": true, "context": []any{map[string]any{"plan": "original"}}}
	}
	input := params()
	task, err := s.StartTask(ctx, "tenant", TaskTypeGC, input)
	if err != nil {
		t.Fatal(err)
	}
	input["context"].([]any)[0].(map[string]any)["plan"] = "caller"
	task.Params["keep_snapshots"] = 4
	again, err := s.StartTask(ctx, "tenant", TaskTypeGC, params())
	if err != nil || again.ID != task.ID {
		t.Fatalf("identical request could no longer join the durable task: %+v, %v", again, err)
	}
	again.Params["keep_snapshots"] = 7
	durable, err := s.GetTask(ctx, "tenant", task.ID)
	if err != nil {
		t.Fatal(err)
	}
	durable.Params["keep_snapshots"] = 9
	if joined, err := s.StartTask(ctx, "tenant", TaskTypeGC, params()); err != nil || joined.ID != task.ID {
		t.Fatalf("a returned task changed later admission: %+v, %v", joined, err)
	}
	if _, err := s.StartTask(ctx, "tenant", TaskTypeGC, map[string]any{"keep_snapshots": 9}); !errors.Is(err, ErrConflict) {
		t.Fatalf("mismatched task admitted: %v", err)
	}
}

func TestQueuedTaskRejectsChangedNumericLimits(t *testing.T) {
	ctx := t.Context()
	s := NewTenantStore(NewMemoryStore(), "test")
	s.taskExecutionSlots = make(chan struct{})
	defer s.ShutdownTasks(ctx)
	if _, err := s.InitTenant(ctx, "tenant"); err != nil {
		t.Fatal(err)
	}
	for i, tc := range []struct {
		kind   string
		params map[string]any
	}{
		{TaskTypeGC, map[string]any{"max_deletes": int64(1<<63 - 1)}},
		{TaskTypeGC, map[string]any{"keep_snapshots": int64(1<<53 + 1)}},
		{TaskTypeTenantBackup, map[string]any{"automatic": true, "keep_count": 2.5}},
		{TaskTypeTenantBackup, map[string]any{"automatic": true, "max_age_seconds": "not a duration"}},
		{TaskTypeBulkImport, map[string]any{"import_id": "a", "source_key": "b", "format": "jsonl", "batch_size": 0.5}},
	} {
		tenantID := string(rune('a' + i))
		if _, err := s.InitTenant(ctx, tenantID); err != nil {
			t.Fatal(err)
		}
		task, err := s.StartTask(ctx, tenantID, tc.kind, tc.params)
		if !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("case %d: parameters would silently change on replay, task=%s err=%v", i, task.ID, err)
		}
	}
	if _, err := s.StartTask(ctx, "tenant", TaskTypeGC, map[string]any{"max_deletes": int64(1 << 53)}); err != nil {
		t.Errorf("exactly representable limit: %v", err)
	}
}

func TestCachedReadSetRequiresSameLogicalHead(t *testing.T) {
	m := Manifest{LayoutVersion: 1, TenantID: "a", Version: 5, SnapshotVersion: 5, SnapshotKey: "snap", HeadCommitID: "c", DataHash: "state"}
	meta := ObjectMeta{Exists: true}
	loaded := loadedGraph{Manifest: m, Meta: meta}
	for _, field := range []string{"layout", "tenant", "head", "digest", "fence"} {
		target := m
		switch field {
		case "layout":
			target.LayoutVersion++
		case "tenant":
			target.TenantID = "b"
		case "head":
			target.HeadCommitID = "d"
		case "digest":
			target.DataHash = "other"
		case "fence":
			target.WriterFence, target.WriterFenceEpoch = "new", 8
		}
		if cachedManifestMatches(loaded, target, meta) {
			t.Errorf("change in %s reused stale writer metadata", field)
		}
		if got := sameManifestReadSet(m, target); got != (field == "fence") {
			t.Errorf("change in %s: reuse=%v", field, got)
		}
	}
}
