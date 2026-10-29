package maintenance

import (
	"context"
	"errors"
	"testing"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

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
