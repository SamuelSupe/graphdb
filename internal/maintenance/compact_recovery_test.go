package maintenance

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

func TestAutoCompactSmallFilesUnderInodePressure(t *testing.T) {
	ctx := context.Background()
	files, err := storage.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	status, err := files.DiskSpace(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !status.InodesKnown {
		t.Skip("filesystem does not report finite inode capacity")
	}
	store := storage.NewTenantStore(files, "test")
	defer store.ShutdownTasks(ctx)
	manifest, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}, storage.CommitOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// Make the ordinary inode admission floor unreachable without filling
	// the test filesystem. Automatic small-file compaction must still run.
	if err := files.ConfigureDiskSpace(storage.DiskSpacePolicy{MinFreeInodes: math.MaxInt64}); err != nil {
		t.Fatal(err)
	}
	var pressure *storage.BackpressureError
	if err := store.CheckWriteBackpressure(ctx, "tenant-a"); !errors.As(err, &pressure) || len(pressure.Reasons) != 1 || pressure.Reasons[0].Code != "disk_inodes_low" {
		t.Fatalf("expected ordinary write inode backpressure: %v", err)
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
		t.Fatalf("recovery compact failed: report=%+v tenant=%+v manifest=%+v", report, tenantReport, next)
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
