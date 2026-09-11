package httpapi

import (
	"context"
	"strings"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestCompactRetryBackoffIsBoundedAndResets(t *testing.T) {
	server := &Server{}
	now := time.Date(2026, 9, 11, 2, 0, 0, 0, time.UTC)
	if !server.compactRetryDue("tenant-a", 582, now) {
		t.Fatal("first attempt suppressed")
	}
	for _, delay := range []time.Duration{
		30 * time.Second, time.Minute, 2 * time.Minute, 4 * time.Minute, 5 * time.Minute, 5 * time.Minute,
	} {
		retry := server.markCompactFailure("tenant-a", 582, now)
		if retry.delay != delay || !retry.retryAt.Equal(now.Add(delay)) {
			t.Fatalf("retry = %#v, want delay %v", retry, delay)
		}
		if server.compactRetryDue("tenant-a", 582, retry.retryAt.Add(-time.Nanosecond)) {
			t.Fatal("retry allowed before deadline")
		}
		if !server.compactRetryDue("tenant-a", 582, retry.retryAt) {
			t.Fatal("retry suppressed at deadline")
		}
		if !server.compactRetryDue("tenant-b", 582, now) {
			t.Fatal("another tenant suppressed")
		}
		now = retry.retryAt
	}
	if !server.compactRetryDue("tenant-a", 583, now) {
		t.Fatal("new version suppressed")
	}
	retry := server.markCompactFailure("tenant-a", 583, now)
	if retry.delay != autoCompactRetryInitialDelay {
		t.Fatal("new version retained old delay")
	}
	server.clearCompactRetry("tenant-a")
	if !server.compactRetryDue("tenant-a", 583, now) {
		t.Fatal("success did not clear retry")
	}
	if retry := server.markCompactFailure("tenant-a", 583, now); retry.delay != autoCompactRetryInitialDelay {
		t.Fatal("delay did not reset after success")
	}
}

func TestMaintenanceCompactBackoffSkipsWritesAndResumes(t *testing.T) {
	for _, tt := range []struct {
		name string
		mode autoCompactMode
	}{
		{"normal", autoCompactMode{}},
		{"published", autoCompactMode{publishedOnly: true}},
		{"recovery", autoCompactMode{publishedOnly: true, recovery: true}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			objects := &maintenanceFailCatalogStore{ObjectStore: storage.NewMemoryStore(), fail: true}
			store := storage.NewTenantStore(objects, "test")
			manifest, err := store.Commit(ctx, "tenant-a", graph.Mutations{
				UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
			}, storage.CommitOptions{})
			if err != nil {
				t.Fatal(err)
			}
			server := &Server{Store: store, Mode: "all"}
			decision := autoCompactDecision{Compact: true, Reason: "commit_tail", Current: 1, Threshold: 1}
			apply := func() (MaintenanceReport, TenantMaintenanceReport) {
				report := MaintenanceReport{}
				tenantReport := TenantMaintenanceReport{TenantID: "tenant-a"}
				manifest = server.applyAutoCompactDecision(ctx, "tenant-a", manifest, decision, tt.mode, &report, &tenantReport)
				return report, tenantReport
			}
			report, _ := apply()
			if len(report.Errors) != 1 || report.Compacted != 0 || objects.attempts != 1 {
				t.Fatalf("first failure: report=%#v writes=%d", report, objects.attempts)
			}
			if storage.ManifestCommitTailLength(manifest) != 1 || manifest.SnapshotCatalogKey != "" {
				t.Fatalf("failed compaction changed manifest: %#v", manifest)
			}
			report, tenantReport := apply()
			if len(report.Errors) != 0 || report.Compacted != 0 || tenantReport.Skipped != "compact_backoff" || objects.attempts != 1 {
				t.Fatalf("backoff did not suppress writes/errors: report=%#v tenant=%#v writes=%d", report, tenantReport, objects.attempts)
			}
			// Expire the backoff without sleeping, then verify a real retry and
			// publication. The schema/page objects from the failed attempt remain.
			state := server.maintenanceRuntime()
			state.mu.Lock()
			retry := state.compactRetries["tenant-a"]
			retry.retryAt = time.Now().Add(-time.Second)
			state.compactRetries["tenant-a"] = retry
			state.mu.Unlock()
			objects.fail = false
			report, tenantReport = apply()
			if len(report.Errors) != 0 || report.Compacted != 1 || !tenantReport.Compacted || objects.attempts != 2 {
				t.Fatalf("retry did not succeed: report=%#v tenant=%#v writes=%d", report, tenantReport, objects.attempts)
			}
			if storage.ManifestCommitTailLength(manifest) != 0 || manifest.SnapshotCatalogKey == "" {
				t.Fatalf("retry did not publish compacted manifest: %#v", manifest)
			}
			state.mu.Lock()
			_, retained := state.compactRetries["tenant-a"]
			state.mu.Unlock()
			if retained {
				t.Fatal("successful retry retained failure state")
			}
		})
	}
}

func TestMaintenanceActiveIngestPreservesCompactBackoffReason(t *testing.T) {
	for _, recovery := range []bool{false, true} {
		name := "published"
		if recovery {
			name = "recovery"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			objects := &maintenanceFailCatalogStore{ObjectStore: storage.NewMemoryStore(), fail: true}
			store := storage.NewTenantStore(objects, "test")
			manifest, err := store.Commit(ctx, "tenant-a", graph.Mutations{
				UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
			}, storage.CommitOptions{})
			if err != nil {
				t.Fatal(err)
			}
			autoCompact, threshold := true, 1
			if _, err := store.PutTenantConfig(ctx, "tenant-a", storage.TenantConfig{
				Maintenance: storage.TenantMaintenanceConfig{AutoCompact: &autoCompact, CompactCommitTailThreshold: &threshold},
			}); err != nil {
				t.Fatal(err)
			}
			server := &Server{Store: store, Mode: "all", IngestService: &maintenanceRecentIngest{recovery: recovery}}
			server.markCompactFailure("tenant-a", manifest.Version, time.Now().UTC())
			report := MaintenanceReport{}
			tenantReport := server.maintainTenant(ctx, "tenant-a", time.Now().UTC(), &report)
			if tenantReport.Skipped != "compact_backoff" || objects.attempts != 0 || len(report.Errors) != 0 {
				t.Fatalf("active ingest lost backoff state: tenant=%#v errors=%v writes=%d", tenantReport, report.Errors, objects.attempts)
			}
		})
	}
}

// Maintenance only queries these two optional activity methods.
type maintenanceRecentIngest struct {
	IngestService
	recovery bool
}

func (*maintenanceRecentIngest) HasRecentTenantActivity(string, time.Time) bool {
	return true
}

func (s *maintenanceRecentIngest) CommitTailRecoveryReason(string) (storage.BackpressureReason, bool) {
	return storage.BackpressureReason{Current: 1, Threshold: 1}, s.recovery
}

// These tests call maintenance synchronously and start no background workers.
type maintenanceFailCatalogStore struct {
	storage.ObjectStore
	fail     bool
	attempts int
}

func (s *maintenanceFailCatalogStore) PutConditional(ctx context.Context, key string, data []byte, condition storage.PutCondition) (storage.ObjectMeta, error) {
	if strings.Contains(key, "/snapshots/sharded/") && strings.HasSuffix(key, "/catalog.parquet") {
		s.attempts++
		if s.fail {
			return storage.ObjectMeta{}, storage.ErrObjectStoreUnavailable
		}
	}
	return s.ObjectStore.PutConditional(ctx, key, data, condition)
}
