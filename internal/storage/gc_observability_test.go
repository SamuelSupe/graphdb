package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"go.opentelemetry.io/otel/codes"
)

func gcObservationFixture(t *testing.T, count int) (*TenantStore, *FileStore, []string) {
	t.Helper()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = files.Close() })
	store := NewTenantStore(files, "test")
	t.Cleanup(func() { _ = store.ShutdownTasks(context.Background()) })
	ctx := context.Background()
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	var keys []string
	for i := range count {
		key := fmt.Sprintf("test/tenants/tenant-a/indexes/parquet/versions/v0/adjacency/orphan/%04d.adj.json", i)
		if err := files.Put(ctx, key, []byte("{}")); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
	}
	return store, files, keys
}

func TestGCObservationPinnedViewsResumeAndPhysicalDeletes(t *testing.T) {
	store, files, orphans := gcObservationFixture(t, 20)
	recorder := installStorageSpanRecorder(t)
	ctx, readerSpan := startStorageSpan(context.Background(), "test.long_reader")
	defer readerSpan.End()
	viewCtx, release, err := store.ReadViewContext(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	_, retainedRelease, err := store.ReadViewContext(viewCtx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	defer retainedRelease()
	// A shared cache/background holder keeps one pin after the caller releases
	// it. Age/trace correlation must describe the retained pin, not two readers.
	files.runtime.mu.Lock()
	gate := files.runtime.views[store.tenantObjectPrefix("tenant-a")]
	for epoch, view := range gate.active {
		view.started = time.Now().Add(-90 * time.Second)
		gate.active[epoch] = view
	}
	files.runtime.mu.Unlock()
	release()
	options := GCOptions{KeepSnapshots: 1, CleanupIndexOrphans: true, MaxDeletes: 3}
	blocked, err := store.RunGC(context.Background(), "tenant-a", options)
	if err != nil {
		t.Fatal(err)
	}
	if blocked.ReadViews.Active != 1 || blocked.ReadViews.OldestAgeSeconds < 90 ||
		blocked.ReadViews.OldestTraceID != readerSpan.SpanContext().TraceID().String() ||
		blocked.ReadViews.OldestSpanID != readerSpan.SpanContext().SpanID().String() {
		t.Fatalf("missing retained-view identity/age: %+v", blocked.ReadViews)
	}
	if blocked.FileChanges.DeletedFiles != 0 || blocked.FileChanges.DeletedDirectories != 0 || blocked.Checkpoint.ObjectsByKind["index_edge"]["deferred_read_view"] < len(orphans) {
		t.Fatalf("pinned files reached deletion or deferral attribution was lost: %+v", blocked)
	}
	span := requireStorageSpan(t, recorder.Ended(), "graphdb.storage.gc")
	assertStorageSpanAttribute(t, span, "graphdb.gc.oldest_read_view_trace_id", readerSpan.SpanContext().TraceID().String())
	assertStorageSpanAttribute(t, span, "graphdb.gc.active_read_views", int64(1))
	if span.Status().Code == codes.Error || blocked.TraceID != span.SpanContext().TraceID().String() {
		t.Fatal("expected read-view deferral became an error or lost GC trace correlation")
	}
	encoded, err := json.Marshal(blocked)
	if err != nil {
		t.Fatal(err)
	}
	for _, private := range []string{"oldest_age_seconds", "oldest_trace_id", "file_changes", "objects_by_kind", blocked.TraceID} {
		if strings.Contains(string(encoded), private) {
			t.Fatalf("local observation entered persisted/replicated GC result: %s", private)
		}
	}
	retainedRelease()
	requireInodeMetric(t, inodeMetricsText(store), `graphdb_local_read_views_active 0`)
	requireInodeMetric(t, inodeMetricsText(store), `graphdb_local_read_view_oldest_seconds 0`)
	var actualFiles, actualDirectories uint64
	var deletedEdge int
	completed := false
	for range 60 {
		report, err := store.RunGC(context.Background(), "tenant-a", options)
		if err != nil {
			t.Fatal(err)
		}
		actualFiles += report.FileChanges.DeletedFiles
		actualDirectories += report.FileChanges.DeletedDirectories
		deletedEdge += report.Checkpoint.ObjectsByKind["index_edge"]["deleted"]
		if report.Checkpoint.Completed {
			completed = true
			break
		}
		options.CheckpointCursor = report.Checkpoint.NextCursor
	}
	if !completed || actualFiles < uint64(len(orphans)) || actualDirectories == 0 || deletedEdge < len(orphans) {
		t.Fatalf("continuation lost deletion observations: done=%v files=%d directories=%d edge=%d", completed, actualFiles, actualDirectories, deletedEdge)
	}
	for _, key := range orphans {
		if _, err := files.Get(context.Background(), key); !errors.Is(err, ErrNotFound) {
			t.Fatalf("orphan remains %s: %v", key, err)
		}
	}
	g, _, err := store.Load(context.Background(), "tenant-a")
	if err != nil || g.Entities.Len() != 1 {
		t.Fatalf("observability changed live graph: %v", err)
	}
}

func TestGCObservationRetentionDryRunAndErrors(t *testing.T) {
	store, files, orphans := gcObservationFixture(t, 3)
	ctx := context.Background()
	keys := map[string]string{
		// Ordered candidate enumeration skips current/future directories without
		// visiting their objects; skipped_versions is a listing span attribute.
		"test/tenants/tenant-a/indexes/parquet/versions/v999/fields/host/future.parquet": "",
		"test/tenants/tenant-a/indexes/parquet/versions/v0/fields/host/invalid.parquet":  "kept_validation",
		"test/tenants/tenant-a/indexes/parquet/versions/v0/fields/host/unknown.txt":      "kept_unrecognized",
	}
	for key := range keys {
		if err := files.Put(ctx, key, []byte("not parquet")); err != nil {
			t.Fatal(err)
		}
	}
	options := GCOptions{KeepSnapshots: 1, CleanupIndexOrphans: true, DryRun: true}
	report, err := store.RunGC(ctx, "tenant-a", options)
	if err != nil {
		t.Fatal(err)
	}
	if report.FileChanges != (GCFileChanges{}) || report.Checkpoint.ObjectsByKind["index_edge"]["planned"] < len(orphans) || report.Checkpoint.Deleted != 0 {
		t.Fatalf("dry-run counted real deletion: %+v", report)
	}
	for key, outcome := range keys {
		if outcome != "" && report.Checkpoint.ObjectsByKind["index_field"][outcome] == 0 {
			t.Errorf("missing retention cause %s: %+v", outcome, report.Checkpoint.ObjectsByKind)
		}
		if _, err := files.Get(ctx, key); err != nil {
			t.Errorf("retained object deleted: %s: %v", key, err)
		}
	}
	for _, key := range orphans {
		if _, err := files.Get(ctx, key); err != nil {
			t.Fatalf("dry-run removed orphan: %v", err)
		}
	}
	requireInodeMetric(t, inodeMetricsText(store), `graphdb_gc_runs_total{outcome="dry_run"} 1`)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := store.RunGC(canceled, "tenant-a", options); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled run: %v", err)
	}
	requireInodeMetric(t, inodeMetricsText(store), `graphdb_gc_runs_total{outcome="error"} 1`)
}

func TestGCObservationDeletedCounterDoesNotIncludeAbsentFiles(t *testing.T) {
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	delta := &gcFileChanges{}
	ctx := context.WithValue(context.Background(), gcFileChangesKey{}, delta)
	runner := newGCCheckpointRunner(GCOptions{})
	key := "test/tenants/a/commits/missing.parquet"
	if _, err := runner.deleteKey(ctx, files, key); err != nil {
		t.Fatal(err)
	}
	if runner.checkpoint.Deleted != 1 || delta.files.Load() != 0 {
		t.Fatalf("acknowledged delete confused with successful unlink: %+v physical=%d", runner.checkpoint, delta.files.Load())
	}
}
