package maintenance

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
	"go.opentelemetry.io/otel/trace"
)

func TestGCAuditIncludesInodeDiagnosticsAndTraceCorrelation(t *testing.T) {
	store, _ := gcBacklogFixture(t, storage.NewMemoryStore(), 4)
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1, 2, 3}, SpanID: trace.SpanID{4, 5, 6}, TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), sc)
	release, err := store.PinReadView(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	var records []map[string]any
	runner := &Runner{Store: store, Audit: func(event, tenant string, err error, fields map[string]any) {
		if event == "maintenance_gc_completed" {
			records = append(records, fields)
		}
	}}
	report, tenantReport := MaintenanceReport{}, TenantMaintenanceReport{TenantID: "tenant-a"}
	runner.maybeRunGC(ctx, "tenant-a", time.Now(), storage.DefaultTenantConfig().Maintenance, false, &report, &tenantReport)
	if len(report.Errors) != 0 || len(records) != 1 {
		t.Fatalf("GC audit missing: %+v records=%d", report, len(records))
	}
	fields := records[0]
	if fields["gc_trace_id"] != sc.TraceID().String() || fields["oldest_read_view_trace_id"] != sc.TraceID().String() || fields["active_read_views"] != 1 {
		t.Fatalf("missing view/trace correlation: %+v", fields)
	}
	if fields["deleted_files"] != uint64(0) || fields["deleted_directories"] != uint64(0) {
		t.Fatalf("pinned files reported as physically deleted: %+v", fields)
	}
	counts, ok := fields["objects_by_kind"].(storage.GCObjectCounts)
	if !ok || counts["index_edge"]["deferred_read_view"] == 0 {
		t.Fatalf("missing per-kind deferrals: %+v", fields)
	}
}

func gcBacklogFixture(t *testing.T, objects storage.ObjectStore, count int) (*storage.TenantStore, string) {
	t.Helper()
	ctx := context.Background()
	store := storage.NewTenantStore(objects, "test")
	t.Cleanup(func() { _ = store.ShutdownTasks(context.Background()) })
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}, storage.CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	prefix := "test/tenants/tenant-a/indexes/parquet/versions/v0/adjacency/orphan/"
	for i := range count {
		if err := objects.Put(ctx, fmt.Sprintf("%s%04d.adj.json", prefix, i), []byte("{}")); err != nil {
			t.Fatal(err)
		}
	}
	return store, prefix
}

func TestGCContinuationRunsWhileUsageScanIsBlocked(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	store, prefix := gcBacklogFixture(t, storage.NewMemoryStore(), 4500)
	indexPrefix := "test/tenants/tenant-a/indexes/"
	beforeIndexes, err := store.Objects.List(ctx, indexPrefix)
	if err != nil {
		t.Fatal(err)
	}
	entered, unblock := make(chan struct{}), make(chan struct{})
	var once sync.Once
	release := sync.OnceFunc(func() { close(unblock) })
	defer release()
	finished := make(chan struct{}, 1)
	var mu sync.Mutex
	var deleted, runs, partial int
	runner := &Runner{Store: store,
		Usage: func(ctx context.Context, tenant string) (storage.TenantUsageReport, error) {
			once.Do(func() { close(entered) })
			select {
			case <-unblock:
			case <-ctx.Done():
				return storage.TenantUsageReport{}, ctx.Err()
			}
			return storage.TenantUsageReport{}, nil
		},
		Audit: func(event, tenant string, err error, fields map[string]any) {
			if event != "maintenance_gc_completed" {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			deleted += fields["deleted_index_objects"].(int)
			runs++
			if fields["paused"].(bool) {
				partial++
			}
			if fields["completed"].(bool) {
				select {
				case finished <- struct{}{}:
				default:
				}
			}
		},
	}
	// Discover a partial pass first. Further batches must run independently of
	// a later full inspection; initial compaction keeps its existing priority.
	report, tenantReport := MaintenanceReport{}, TenantMaintenanceReport{TenantID: "tenant-a"}
	runner.maybeRunGC(ctx, "tenant-a", time.Now(), storage.DefaultTenantConfig().Maintenance, false, &report, &tenantReport)
	if len(report.Errors) != 0 || len(runner.maintenance.gcQueue) != 1 {
		t.Fatalf("GC did not queue continuation: %+v", report)
	}
	runner.Start(ctx, time.Hour) // No second full inspection can run in this test.
	done := make(chan MaintenanceReport, 1)
	go func() { done <- runner.Run(ctx, time.Now().UTC()) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("usage scan did not start")
	}
	select {
	case <-finished:
	case <-ctx.Done():
		t.Fatal("GC continuation waited for the full maintenance sweep")
	}
	objects, err := store.Objects.List(ctx, prefix)
	if err != nil || len(objects) != 0 {
		t.Fatalf("backlog remains: %d %v", len(objects), err)
	}
	mu.Lock()
	afterIndexes, listErr := store.Objects.List(ctx, indexPrefix)
	if listErr != nil {
		t.Error(listErr)
	}
	if deleted != len(beforeIndexes)-len(afterIndexes) || deleted < 1600 || runs < 2 || partial == 0 {
		t.Errorf("deleted=%d runs=%d partial=%d", deleted, runs, partial)
	}
	mu.Unlock()
	g, _, err := store.Load(ctx, "tenant-a")
	if err != nil || g.Entities.Len() != 1 {
		t.Fatalf("current graph damaged: %v", err)
	}
	release()
	select {
	case report := <-done:
		if len(report.Errors) != 0 {
			t.Fatalf("maintenance: %+v", report.Errors)
		}
	case <-ctx.Done():
		t.Fatal("maintenance did not stop")
	}
	cancel()
	shutdown, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	if err := store.ShutdownTasks(shutdown); err != nil {
		t.Fatalf("worker did not stop: %v", err)
	}
}

func TestGCContinuationQueueIsFairAndDeduplicated(t *testing.T) {
	runner := &Runner{}
	now := time.Now()
	for _, tenant := range []string{"a", "a", "b", "c"} {
		runner.markGC(tenant, now, storage.GCCheckpoint{Paused: true, NextCursor: "cursor-1"})
	}
	if len(runner.maintenance.gcQueue) != 3 {
		t.Fatal("duplicate queued tenant")
	}
	for _, want := range []string{"a", "b", "c", "a", "b", "c"} {
		tenant, _, _ := runner.nextGC(time.Now())
		if tenant != want {
			t.Fatalf("next=%q want=%q", tenant, want)
		}
		cursor, claimed := runner.claimGC(tenant, now, time.Hour, gcRetentionPolicy{})
		if !claimed || cursor != "cursor-1" {
			t.Fatalf("claim %s: %q %t", tenant, cursor, claimed)
		}
		if _, claimed := runner.claimGC(tenant, now, time.Hour, gcRetentionPolicy{}); claimed {
			t.Fatal("duplicate execution")
		}
		runner.markGC(tenant, now, storage.GCCheckpoint{Paused: true, NextCursor: cursor})
		runner.finishGCDispatch(tenant)
	}
}

func TestGCContinuationDefersPinsAcrossBatchesAndHonorsInterval(t *testing.T) {
	runner := &Runner{}
	now := time.Now()
	runner.markGC("a", now, storage.GCCheckpoint{Paused: true, NextCursor: "next", DeferredFiles: 1})
	runner.markGC("a", now, storage.GCCheckpoint{Completed: true})
	if _, completed := runner.maintenance.lastGC["a"]; completed {
		t.Fatal("forgot pins from an earlier batch")
	}
	if runner.maintenance.gcCursor["a"] != "" {
		t.Fatal("pinned retry must restart from the beginning")
	}
	if tenant, wait, _ := runner.nextGC(time.Now()); tenant != "" || wait < 29*time.Second {
		t.Fatalf("pinned retry is spinning: %q %v", tenant, wait)
	}
	runner.maintenance.gcWork["a"].retryAt = time.Time{}
	if _, ok := runner.claimGC("a", now, time.Hour, gcRetentionPolicy{}); !ok {
		t.Fatal("pinned retry suppressed")
	}
	runner.markGC("a", now, storage.GCCheckpoint{Completed: true})
	if _, ok := runner.claimGC("a", now.Add(time.Minute), time.Hour, gcRetentionPolicy{}); ok {
		t.Fatal("completed cycle ignored configured interval")
	}
	if _, ok := runner.claimGC("a", now.Add(time.Hour), time.Hour, gcRetentionPolicy{}); !ok {
		t.Fatal("next cycle suppressed")
	}
}

type gcFailDeleteStore struct {
	storage.ObjectStore
	failKey string
	deletes int
}

func (s *gcFailDeleteStore) Delete(ctx context.Context, key string) error {
	s.deletes++
	if key == s.failKey {
		return errors.New("injected delete failure")
	}
	return s.ObjectStore.Delete(ctx, key)
}

func TestGCContinuationRetriesErrorsWithoutAcknowledgingCursor(t *testing.T) {
	ctx := context.Background()
	objects := &gcFailDeleteStore{ObjectStore: storage.NewMemoryStore()}
	store, prefix := gcBacklogFixture(t, objects, 4)
	objects.failKey = prefix + "0002.adj.json"
	runner := &Runner{Store: store}
	previous := prefix + "0000.adj.jso" // Exclusive cursor still includes 0000.
	runner.markGC("tenant-a", time.Now(), storage.GCCheckpoint{Paused: true, NextCursor: previous})
	runner.resumeGC(ctx, "tenant-a")
	if runner.maintenance.gcCursor["tenant-a"] != previous {
		t.Fatal("failed batch acknowledged its cursor")
	}
	work := runner.maintenance.gcWork["tenant-a"]
	if work.retryDelay != maintenanceGCErrorRetry || !work.retryAt.After(time.Now()) {
		t.Fatalf("missing error backoff: %+v", work)
	}
	before := objects.deletes
	runner.resumeGC(ctx, "tenant-a")
	if objects.deletes != before {
		t.Fatal("retried before backoff")
	}
	objects.failKey = ""
	work.retryAt = time.Time{}
	runner.resumeGC(ctx, "tenant-a")
	remaining, err := objects.List(ctx, prefix)
	if err != nil || len(remaining) != 0 {
		t.Fatalf("retry left backlog: %d %v", len(remaining), err)
	}
	if runner.maintenance.gcCursor["tenant-a"] != "" || work.retryDelay != 0 {
		t.Fatal("successful retry did not reset state")
	}
	for range 10 {
		runner.retryGC("tenant-a", true)
	}
	if work.retryDelay != maintenanceGCMaxErrorRetry {
		t.Fatal("unbounded error backoff")
	}
}

func TestGCContinuationHonorsBusyAndDisabledTenant(t *testing.T) {
	ctx := context.Background()
	store, prefix := gcBacklogFixture(t, storage.NewMemoryStore(), 1)
	runner := &Runner{Store: store}
	release, err := store.TryAcquireMaintenance("tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	runner.resumeGC(ctx, "tenant-a")
	release()
	if work := runner.maintenance.gcWork["tenant-a"]; work.running || !work.queued || !work.retryAt.After(time.Now()) {
		t.Fatalf("busy retry: %+v", work)
	}
	disabled := int64(0)
	if _, err := store.PutTenantConfig(ctx, "tenant-a", storage.TenantConfig{Maintenance: storage.TenantMaintenanceConfig{GCIntervalSeconds: &disabled}}); err != nil {
		t.Fatal(err)
	}
	runner.resumeGC(ctx, "tenant-a")
	if len(runner.maintenance.gcQueue) != 0 || runner.maintenance.gcWork["tenant-a"] != nil {
		t.Fatal("disabled GC still queued")
	}
	remaining, err := store.Objects.List(ctx, prefix)
	if err != nil || len(remaining) != 1 || !strings.HasPrefix(remaining[0].Key, prefix) {
		t.Fatalf("disabled GC deleted data: %v %v", remaining, err)
	}
}

func TestGCContinuationRechecksChangedSnapshotRetention(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	defer store.ShutdownTasks(ctx)
	var snapshots []storage.Manifest
	for i := range 3 {
		if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: fmt.Sprintf("host:%d", i), Kind: "host"}}}, storage.CommitOptions{}); err != nil {
			t.Fatal(err)
		}
		manifest, err := store.Compact(ctx, "tenant-a")
		if err != nil {
			t.Fatal(err)
		}
		snapshots = append(snapshots, manifest)
	}
	runner := &Runner{Store: store}
	config := storage.DefaultTenantConfig()
	if _, ok := runner.claimGC("tenant-a", time.Now(), time.Hour, gcPolicy(config.Maintenance)); !ok {
		t.Fatal("initial GC not admitted")
	}
	// Under keep=2, v1 was selected for deletion but has not been removed yet.
	runner.markGC("tenant-a", time.Now(), storage.GCCheckpoint{Paused: true, NextCursor: "test/tenants/tenant-a/snapshots/sharded/v1/a"})
	keep := 3
	config.Maintenance.KeepSnapshots = &keep
	if _, err := store.PutTenantConfig(ctx, "tenant-a", config); err != nil {
		t.Fatal(err)
	}
	runner.resumeGC(ctx, "tenant-a")
	for _, snapshot := range snapshots {
		for _, key := range []string{snapshot.SnapshotKey, snapshot.SnapshotCatalogKey} {
			if _, err := store.Objects.Get(ctx, key); err != nil {
				t.Fatalf("new retention lost snapshot %s: %v", key, err)
			}
		}
	}
	if runner.maintenance.gcCursor["tenant-a"] != "" {
		t.Fatal("new retention did not finish a fresh pass")
	}
}

func TestGCGraceRetryUsesFirstDeadlineUnlessAnotherBlockerExists(t *testing.T) {
	for _, other := range []bool{false, true} {
		runner := &Runner{}
		now := time.Now()
		if _, ok := runner.claimGC("a", now, time.Hour, gcRetentionPolicy{}); !ok {
			t.Fatal("not claimed")
		}
		runner.markGC("a", now, storage.GCCheckpoint{Paused: true, NextCursor: "next", DeferredFiles: 1, DeferredGrace: 1, GraceRetryAt: now.Add(3 * time.Minute)})
		remaining := storage.GCCheckpoint{Completed: true, DeferredFiles: 1, DeferredGrace: 1, GraceRetryAt: now.Add(4 * time.Minute)}
		want := 3 * time.Minute
		if other {
			remaining.DeferredFiles++
			want = maintenanceGCDeferredRetry
		}
		runner.markGC("a", now, remaining)
		if tenant, _, _ := runner.nextGC(now.Add(want - time.Second)); tenant != "" {
			t.Fatalf("other blocker %t: early retry of %q", other, tenant)
		}
		if tenant, _, _ := runner.nextGC(now.Add(want + time.Second)); tenant != "a" {
			t.Fatalf("other blocker %t: missing retry after %v", other, want)
		}
	}
}
