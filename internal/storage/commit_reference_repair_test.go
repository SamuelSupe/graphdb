package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestIntegrityAuditReportsMissingManifestCommit(t *testing.T) {
	ctx := context.Background()
	memory := NewMemoryStore()
	store := NewTenantStore(memory, "test")
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("commit: %v", err)
	}
	manifest, err := store.CurrentManifest(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("manifest: %v", err)
	}
	if len(manifest.CommitKeys) != 1 {
		t.Fatalf("commit keys = %#v, want one", manifest.CommitKeys)
	}
	if err := memory.Delete(ctx, manifest.CommitKeys[0]); err != nil {
		t.Fatalf("delete referenced commit: %v", err)
	}

	report, err := store.AuditIntegrity(ctx, "tenant-a", IntegrityAuditOptions{Deep: false})
	if err != nil {
		t.Fatalf("audit: %v", err)
	}
	if report.Status != "error" || !hasIntegrityIssue(report.Issues, "commit_missing") {
		t.Fatalf("audit report = %#v, want commit_missing", report)
	}
	if !hasIntegrityIssue(report.Issues, "commit_tail_version_mismatch") {
		t.Fatalf("audit issues = %#v, want commit_tail_version_mismatch", report.Issues)
	}
}

func TestRepairAllCommitReferencesScansBlocksAndRepairs(t *testing.T) {
	ctx := context.Background()
	memory := NewMemoryStore()
	objects := NewWriterObjectCache(memory, WriterObjectCacheConfig{
		MaxBytes:    1024 * 1024,
		MaxKeys:     1000,
		NegativeTTL: time.Minute,
	})
	store := NewTenantStore(objects, "test")
	if _, err := store.Commit(ctx, "healthy", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:healthy", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("healthy commit: %v", err)
	}
	if _, err := store.Commit(ctx, "broken", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:kept", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("broken commit 1: %v", err)
	}
	if _, err := store.Commit(ctx, "broken", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:lost", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("broken commit 2: %v", err)
	}
	if _, err := store.Commit(ctx, "broken", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:after-gap", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("broken commit 3: %v", err)
	}
	before, err := store.CurrentManifest(ctx, "broken")
	if err != nil {
		t.Fatalf("manifest before delete: %v", err)
	}
	if len(before.CommitKeys) != 3 {
		t.Fatalf("commit keys before delete = %#v, want three", before.CommitKeys)
	}
	missingKey := before.CommitKeys[1]
	if _, _, err := objects.GetWithMeta(ctx, missingKey); err != nil {
		t.Fatalf("warm missing commit cache: %v", err)
	}
	if err := memory.Delete(ctx, missingKey); err != nil {
		t.Fatalf("delete underlying referenced commit: %v", err)
	}

	dryRun, err := store.RepairAllCommitReferences(ctx, CommitReferenceRepairOptions{})
	if err != nil {
		t.Fatalf("dry-run: %v", err)
	}
	if dryRun.TotalTenants != 2 || dryRun.HealthyTenants != 1 || dryRun.InconsistentTenants != 1 || dryRun.RemainingInconsistent != 1 {
		t.Fatalf("dry-run summary = %#v", dryRun)
	}
	broken := tenantCommitReferenceResult(t, dryRun, "broken")
	if broken.Status != "inconsistent" || broken.ManifestVersion != 3 || broken.PlannedVersion != 1 || !broken.VersionRollback {
		t.Fatalf("broken dry-run result = %#v", broken)
	}
	if len(broken.Missing) != 1 || broken.Missing[0].Key != missingKey || broken.Missing[0].Kind != "commit" {
		t.Fatalf("missing references = %#v", broken.Missing)
	}
	current, err := store.CurrentManifest(ctx, "broken")
	if err != nil || current.Version != 3 {
		t.Fatalf("dry-run changed manifest: version=%d err=%v", current.Version, err)
	}
	if _, err := store.RepairTenant(ctx, "broken", RepairOptions{Apply: true}); err == nil {
		t.Fatal("tenant repair applied missing commit reconstruction without allow_data_loss")
	}

	blocked, err := store.RepairAllCommitReferences(ctx, CommitReferenceRepairOptions{Apply: true})
	if err != nil {
		t.Fatalf("blocked apply: %v", err)
	}
	if blocked.BlockedTenants != 1 || blocked.RepairedTenants != 0 || blocked.RemainingInconsistent != 1 {
		t.Fatalf("blocked summary = %#v", blocked)
	}
	if got := tenantCommitReferenceResult(t, blocked, "broken"); got.Status != "blocked" {
		t.Fatalf("blocked tenant result = %#v", got)
	}

	applied, err := store.RepairAllCommitReferences(ctx, CommitReferenceRepairOptions{Apply: true, AllowDataLoss: true})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if applied.RepairedTenants != 1 || applied.FailedTenants != 0 || applied.RemainingInconsistent != 0 {
		t.Fatalf("applied summary = %#v", applied)
	}
	repaired := tenantCommitReferenceResult(t, applied, "broken")
	if repaired.Status != "repaired" || repaired.RepairedVersion != 1 || repaired.Repair == nil {
		t.Fatalf("repaired tenant result = %#v", repaired)
	}
	g, manifest, err := store.Load(ctx, "broken")
	if err != nil {
		t.Fatalf("load repaired tenant: %v", err)
	}
	if manifest.Version != 1 {
		t.Fatalf("repaired manifest version = %d, want 1", manifest.Version)
	}
	if _, ok := g.GetEntity("host:kept"); !ok {
		t.Fatal("repaired graph lost contiguous commit data")
	}
	if _, ok := g.GetEntity("host:lost"); ok {
		t.Fatal("repaired graph retained data from missing commit")
	}
	if _, ok := g.GetEntity("host:after-gap"); ok {
		t.Fatal("repaired graph retained data after the missing commit gap")
	}
	if _, err := memory.Get(ctx, missingKey); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing object unexpectedly restored: %v", err)
	}

	verified, err := store.RepairAllCommitReferences(ctx, CommitReferenceRepairOptions{})
	if err != nil {
		t.Fatalf("verify scan: %v", err)
	}
	if verified.HealthyTenants != 2 || verified.InconsistentTenants != 0 || verified.RemainingInconsistent != 0 {
		t.Fatalf("verified summary = %#v", verified)
	}
}

func tenantCommitReferenceResult(t *testing.T, report CommitReferenceRepairReport, tenantID string) TenantCommitReferenceRepairResult {
	t.Helper()
	for _, result := range report.Tenants {
		if result.TenantID == tenantID {
			return result
		}
	}
	t.Fatalf("tenant %q missing from report %#v", tenantID, report)
	return TenantCommitReferenceRepairResult{}
}
