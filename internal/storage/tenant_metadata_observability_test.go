package storage

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"go.opentelemetry.io/otel/trace"
)

type tenantMetadataTestLogger struct {
	mu             sync.Mutex
	records        []map[string]any
	cleanupEntered chan struct{}
	cleanupRelease chan struct{}
}

func (l *tenantMetadataTestLogger) InfoContext(ctx context.Context, event string, fields map[string]any) {
	l.record(ctx, event, fields)
}

func (l *tenantMetadataTestLogger) ErrorContext(ctx context.Context, event string, fields map[string]any) {
	l.record(ctx, event, fields)
}

func (l *tenantMetadataTestLogger) record(ctx context.Context, event string, fields map[string]any) {
	record := map[string]any{"event": event, "trace_id": trace.SpanContextFromContext(ctx).TraceID().String()}
	for key, value := range fields {
		record[key] = value
	}
	l.mu.Lock()
	l.records = append(l.records, record)
	l.mu.Unlock()
	if event == "tenant_lifecycle_phase_started" && fields["phase"] == "create.cleanup" && l.cleanupEntered != nil {
		close(l.cleanupEntered)
		<-l.cleanupRelease
	}
}

func TestLocalTenantCreateCleanupReleasesTenantGates(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	logger := &tenantMetadataTestLogger{cleanupEntered: make(chan struct{}), cleanupRelease: make(chan struct{})}
	releaseCleanup := sync.OnceFunc(func() { close(logger.cleanupRelease) })
	defer releaseCleanup()
	store.TaskLogger = logger
	created := make(chan error, 1)
	go func() { _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); created <- err }()
	select {
	case <-logger.cleanupEntered:
	case <-ctx.Done():
		t.Fatal("create did not reach cleanup")
	}
	probeCtx, probeCancel := context.WithTimeout(ctx, time.Second)
	defer probeCancel()
	_, releaseView, err := store.ReadViewContext(probeCtx, "tenant-a")
	if err != nil {
		t.Fatalf("cleanup blocked reads: %v", err)
	}
	releaseView()
	releaseIngest, err := store.beginIngestAcceptance(probeCtx, "tenant-a")
	if err != nil {
		t.Fatalf("cleanup blocked WAL acceptance: %v", err)
	}
	releaseIngest()
	if _, err := store.Commit(probeCtx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatalf("cleanup blocked commit: %v", err)
	}
	closed := make(chan error, 1)
	go func() { closed <- files.Close() }()
	select {
	case err := <-closed:
		t.Fatalf("Close overtook directory cleanup: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	releaseCleanup()
	if err := <-created; err != nil {
		t.Fatal(err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
}

func TestTenantCreateMetadataDiagnostics(t *testing.T) {
	ctx := context.Background()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	if _, err := store.Commit(ctx, "legacy", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	recorder := installStorageSpanRecorder(t)
	ctx, rootSpan := startStorageSpan(ctx, "test.tenant.create")
	defer rootSpan.End()
	logger := &tenantMetadataTestLogger{}
	store.TaskLogger = logger
	removeTenantMetadataFixture(t, store, "legacy")
	// Start under the lifecycle lock so online recovery cannot win the race;
	// adding config exercises directory publication, not the metadata-only path.
	if _, err := store.publishLocalTenantLifecycle(ctx, "legacy", false, func(stage *TenantStore) (TenantInfo, error) {
		return stage.CreateTenant(ctx, "legacy", TenantCreateOptions{Config: &TenantConfig{}, Metadata: map[string]any{"secret": "must-not-be-logged"}})
	}); err != nil {
		t.Fatal(err)
	}
	store.ShutdownTasks(ctx)
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	spans := recorder.Ended()
	read := requireStorageSpan(t, spans, "graphdb.storage.tenant.metadata.read")
	assertStorageSpanAttribute(t, read, "graphdb.tenant.metadata.result", "missing")
	link := requireStorageSpan(t, spans, "graphdb.storage.tenant.create.link_tree")
	assertStorageSpanAttribute(t, link, "graphdb.tenant", "legacy")
	for _, phase := range []string{"pause_ingest", "lock_read_views", "lock_maintenance", "build", "lock_directory", "publish", "cleanup"} {
		requireStorageSpan(t, spans, "graphdb.storage.tenant.create."+phase)
	}
	foundState, foundPublish, foundStageWrite, foundCounts := false, false, false, false
	for _, entry := range logger.records {
		if entry["trace_id"] == "00000000000000000000000000000000" {
			t.Fatalf("missing trace correlation: %+v", entry)
		}
		if entry["tenant"] != "legacy" || entry["metadata_key"] != store.tenantMetadataKey("legacy") {
			t.Fatalf("missing identity: %+v", entry)
		}
		if entry["event"] == "tenant_create_state" && entry["staging"] == false {
			foundState = entry["reason"] == "unmanaged_existing" && entry["metadata_exists"] == false && entry["manifest_version"] == int64(1)
		}
		if entry["event"] == "tenant_lifecycle_phase" {
			switch entry["phase"] {
			case "metadata.write":
				foundStageWrite = entry["staging"] == true && entry["success"] == true
			case "create.publish":
				foundPublish = entry["staging"] == false && entry["success"] == true
			case "create.link_tree":
				foundCounts = entry["files"].(int64) > 0 && entry["linked_files"].(int64) > 0
			}
		}
	}
	if !foundState || !foundPublish || !foundStageWrite || !foundCounts {
		t.Fatalf("incomplete diagnostics: state=%v publish=%v stage_write=%v counts=%v", foundState, foundPublish, foundStageWrite, foundCounts)
	}
	data, _ := json.Marshal(logger.records)
	if strings.Contains(string(data), "must-not-be-logged") {
		t.Fatal("metadata contents leaked to diagnostics")
	}
}

func TestTenantMetadataReadErrorIsNotMissing(t *testing.T) {
	recorder := installStorageSpanRecorder(t)
	store := NewTenantStore(NewMemoryStore(), "test")
	logger := &tenantMetadataTestLogger{}
	store.TaskLogger = logger
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, configured, _, err := store.getTenantMetadataWithMeta(ctx, "tenant-a")
	if !errors.Is(err, context.Canceled) || configured {
		t.Fatalf("canceled read became missing: configured=%v err=%v", configured, err)
	}
	span := requireStorageSpan(t, recorder.Ended(), "graphdb.storage.tenant.metadata.read")
	assertStorageSpanAttribute(t, span, "graphdb.tenant.metadata.result", "read_error")
	if len(logger.records) != 1 || logger.records[0]["event"] != "tenant_metadata_read_failed" {
		t.Fatalf("missing read failure log: %+v", logger.records)
	}
}

func TestTenantMetadataMissingTransitionAndPurgeAudit(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	store := NewTenantStore(objects, "test")
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	logger := &tenantMetadataTestLogger{}
	store.TaskLogger = logger
	// Simulate an externally missing object after a known, cached metadata read.
	if _, err := store.TenantStatus(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	// Bypass mutation notifications, as an external deletion would.
	objects.mu.Lock()
	delete(objects.objects, store.tenantMetadataKey("tenant-a"))
	delete(objects.etags, store.tenantMetadataKey("tenant-a"))
	objects.mu.Unlock()
	store.lockMu.Lock()
	store.tenantMetadataCache["tenant-a"].checkedAt = time.Now().Add(-2 * store.lifecycleCacheTTL())
	store.lockMu.Unlock()
	if _, err := store.TenantStatus(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	missing := 0
	for _, entry := range logger.records {
		if entry["event"] == "tenant_metadata_missing_after_present" {
			missing++
		}
	}
	if missing != 1 {
		t.Fatalf("missing transition logs = %d", missing)
	}
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PurgeTenant(ctx, "tenant-a", true); err != nil {
		t.Fatal(err)
	}
	for _, entry := range logger.records {
		if entry["event"] == "tenant_metadata_deleted" && entry["operation"] == "purge" && entry["operation_id"] != "" {
			return
		}
	}
	t.Fatal("purge omitted metadata deletion audit")
}
