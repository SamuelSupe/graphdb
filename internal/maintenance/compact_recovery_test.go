package maintenance

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

func TestAutoCompactSmallFiles(t *testing.T) {
	ctx := context.Background()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	defer store.ShutdownTasks(ctx)
	manifest, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}, storage.CommitOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var applied bool
	runner := &Runner{Store: store, Audit: func(event, _ string, err error, fields map[string]any) {
		if event == "maintenance_compact_applied" && err == nil && fields["reason"] == "small_files" {
			applied = true
		}
	}}
	enabled, smallFiles, tailThreshold, smallBytes := true, 1, 1000, int64(1<<30)
	config := storage.TenantMaintenanceConfig{
		AutoCompact: &enabled, CompactCommitTailThreshold: &tailThreshold,
		SmallFileObjectThreshold: &smallFiles, SmallFileBytesThreshold: &smallBytes,
	}
	report, tenantReport := MaintenanceReport{}, TenantMaintenanceReport{}
	next := runner.maybeAutoCompact(ctx, "tenant-a", manifest, config, &report, &tenantReport)
	if report.Compacted != 1 || len(report.Errors) != 0 || !applied || tenantReport.CompactReason != "small_files" || next.SnapshotVersion != manifest.Version || storage.ManifestCommitTailLength(next) != 0 {
		t.Fatalf("small-files compact failed: report=%+v tenant=%+v manifest=%+v", report, tenantReport, next)
	}
}

type compactionRecoveryProbe struct {
	store         *storage.TenantStore
	before, after bool
	wakes         int
	wakeErr       error
}

func (p *compactionRecoveryProbe) CommitTailRecoveryReason(tenant string) (storage.BackpressureReason, bool) {
	m, err := p.store.CurrentManifest(context.Background(), tenant)
	if err != nil {
		panic(err)
	}
	blocked := p.before
	if m.SnapshotKey != "" && storage.ManifestCommitTailLength(m) == 0 {
		blocked = p.after
	}
	return storage.BackpressureReason{Code: "commit_tail_too_long"}, blocked
}

func (p *compactionRecoveryProbe) WakeTenantAfterRecovery(context.Context, string) error {
	p.wakes++
	return p.wakeErr
}

func TestCommitTailMaintenanceHintRetriesBusyAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	defer store.ShutdownTasks(ctx)
	const tenant = "tenant-a"
	initial, err := store.Commit(ctx, tenant, graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, storage.CommitOptions{})
	if err != nil {
		t.Fatal(err)
	}
	probe := &compactionRecoveryProbe{store: store, before: true}
	runner := &Runner{Store: store, Ingest: probe}
	wake := store.MaintenanceWake()
	store.RequestMaintenance(tenant, storage.MaintenanceCommitTail)
	<-wake
	hint, ok := store.TakeMaintenanceHint()
	if !ok {
		t.Fatal("commit-tail hint missing")
	}

	release, err := store.TryAcquireMaintenance(tenant)
	if err != nil {
		t.Fatal(err)
	}
	runner.runMaintenanceHint(ctx, hint)
	release()

	// The first pass can also queue an index rebuild. It may hold the same
	// admission slot across multiple retries after we release it.
	for {
		select {
		case <-wake:
		case <-ctx.Done():
			t.Fatal("busy compaction dropped the WAL recovery hint")
		}
		hint, ok = store.TakeMaintenanceHint()
		if !ok || hint.TenantID != tenant || hint.Reason != storage.MaintenanceCommitTail {
			t.Fatalf("unexpected retried hint: %+v", hint)
		}
		runner.runMaintenanceHint(ctx, hint)
		if probe.wakes != 0 {
			break
		}
	}
	manifest, err := store.CurrentManifest(ctx, tenant)
	if err != nil || manifest.SnapshotVersion != initial.Version || probe.wakes != 1 {
		t.Fatalf("WAL recovery after busy admission: manifest=%+v wakes=%d err=%v", manifest, probe.wakes, err)
	}
}

func TestAutoCompactRechecksWALRecoveryAfterPublication(t *testing.T) {
	for _, tt := range []struct {
		name          string
		before, after bool
		wakeErr       error
		wantWakes     int
	}{
		{name: "blocked_during_normal_compact", after: true, wantWakes: 1},
		{name: "already_recovering", before: true, wantWakes: 1},
		{name: "healthy", wantWakes: 0},
		{name: "wake_failed", after: true, wakeErr: errors.New("scheduler stopped"), wantWakes: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
			defer store.ShutdownTasks(ctx)
			manifest, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}, storage.CommitOptions{})
			if err != nil {
				t.Fatal(err)
			}
			probe := &compactionRecoveryProbe{store: store, before: tt.before, after: tt.after, wakeErr: tt.wakeErr}
			var wakeEvent string
			runner := &Runner{Store: store, Ingest: probe, Audit: func(event, tenant string, err error, fields map[string]any) {
				if event == "maintenance_ingest_recovery_woken" || event == "maintenance_ingest_recovery_wake_failed" {
					wakeEvent = event
				}
			}}
			enabled, threshold := true, 1
			config := storage.TenantMaintenanceConfig{AutoCompact: &enabled, CompactCommitTailThreshold: &threshold}
			report, tenantReport := MaintenanceReport{}, TenantMaintenanceReport{}
			next := runner.maybeAutoCompact(ctx, "tenant-a", manifest, config, &report, &tenantReport)
			if report.Compacted != 1 || next.SnapshotVersion != manifest.Version {
				t.Fatalf("compaction failed: %+v, %+v", report, next)
			}
			if probe.wakes != tt.wantWakes {
				t.Fatalf("wake count=%d, want %d", probe.wakes, tt.wantWakes)
			}
			if !tt.before && tenantReport.CompactReason != "commit_tail" {
				t.Fatalf("expected ordinary compaction, got %q", tenantReport.CompactReason)
			}
			if tt.wakeErr != nil {
				if len(report.Errors) != 1 || report.Errors[0].Action != "ingest_recovery_wake" || wakeEvent != "maintenance_ingest_recovery_wake_failed" {
					t.Fatalf("wake failure missing: %+v, event=%s", report, wakeEvent)
				}
			} else if len(report.Errors) != 0 {
				t.Fatalf("unexpected errors: %+v", report.Errors)
			}
		})
	}
}

func TestS3SmallFileCompactionWaitsForNewTail(t *testing.T) {
	store := storage.NewTenantStore(&storage.S3Store{}, "test")
	defer store.StopBackground()
	calls := 0
	runner := &Runner{Store: store, Usage: func(context.Context, string) (storage.TenantUsageReport, error) {
		calls++
		// Historical objects remain above the small-file threshold after a snapshot.
		return storage.TenantUsageReport{ObjectCount: 50000, TotalBytes: 300 << 20}, nil
	}}
	policy := storage.DefaultTenantConfig()
	head := storage.Manifest{Version: 425, SnapshotKey: "snapshot", SnapshotVersion: 401, SnapshotCatalogKey: "catalog",
		CommitSegments: []storage.CommitSegmentRef{{Count: 24}}}
	check := func(want string, lookups int) {
		t.Helper()
		calls = 0
		decision := runner.CompactDecision(t.Context(), "tenant-a", head, store.AutoCompactConfig(head, policy), &MaintenanceReport{})
		if decision.Reason != want || decision.Compact != (want != "") || calls != lookups {
			t.Fatalf("decision=%+v usage calls=%d, want reason %q and %d calls", decision, calls, want, lookups)
		}
	}
	check("", 0)
	// A short tail can still reach the configured pressure or explicit override.
	store.Backpressure = storage.NewWritePressure(storage.BackpressureConfig{MaxCommitTail: 40})
	check("small_files", 1)
	limit := 200
	policy.Backpressure.MaxCommitTail = &limit
	check("", 0)
	count := 20000
	policy.Maintenance.CompactObjectCountThreshold = &count
	check("object_count", 1)
	policy.Maintenance.CompactObjectCountThreshold = nil
	threshold := 20
	policy.Maintenance.CompactCommitTailThreshold = &threshold
	check("commit_tail", 0)
	policy = storage.DefaultTenantConfig()
	head.CommitSegments[0].Count = 110
	head.Version = 511
	check("small_files", 1)
}
