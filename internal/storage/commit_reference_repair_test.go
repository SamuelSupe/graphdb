package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage/codec"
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

func TestRepairAllCommitReferencesRepairsMissingRelationTypeEdges(t *testing.T) {
	ctx := context.Background()
	memory := NewMemoryStore()
	store := NewTenantStore(memory, "test")
	manifest, err := store.Commit(ctx, "broken-relation", graph.Mutations{
		UpsertRelationTypes: []graph.RelationType{{
			Name:           "links",
			Directed:       true,
			AllowCrossKind: true,
		}},
		UpsertEntities: []graph.Entity{
			{ID: "host:a", Kind: "host"},
			{ID: "host:b", Kind: "host"},
		},
		UpsertEdges: []graph.Edge{{
			ID:   "legacy-edge",
			Type: "links",
			From: "host:a",
			To:   "host:b",
		}},
	}, CommitOptions{})
	if err != nil {
		t.Fatalf("seed tenant: %v", err)
	}
	if len(manifest.CommitKeys) != 1 {
		t.Fatalf("commit keys = %#v, want one", manifest.CommitKeys)
	}
	commitKey := manifest.CommitKeys[0]
	data, meta, err := memory.GetWithMeta(ctx, commitKey)
	if err != nil {
		t.Fatalf("read commit: %v", err)
	}
	commit, err := unmarshalCommitObjectWithContext(ctx, data)
	if err != nil {
		t.Fatalf("decode commit: %v", err)
	}
	commit.Mutations.UpsertRelationTypes = nil
	data, err = codec.MarshalCommit(ctx, commit)
	if err != nil {
		t.Fatalf("encode corrupt commit: %v", err)
	}
	if _, err := memory.PutConditional(ctx, commitKey, data, PutCondition{IfMatch: meta.ETag}); err != nil {
		t.Fatalf("replace commit: %v", err)
	}
	store.deleteWriteCache("broken-relation")

	if _, _, err := store.Load(ctx, "broken-relation"); err == nil {
		t.Fatal("corrupt tenant loaded successfully")
	} else {
		var missingRelationType *graph.MissingRelationTypeError
		if !errors.As(err, &missingRelationType) || missingRelationType.RelationType != "links" {
			t.Fatalf("load error = %v, want missing links relation type", err)
		}
	}

	dryRun, err := store.RepairAllCommitReferences(ctx, CommitReferenceRepairOptions{})
	if err != nil {
		t.Fatalf("dry-run: %v", err)
	}
	broken := tenantCommitReferenceResult(t, dryRun, "broken-relation")
	if broken.Status != "inconsistent" || broken.ManifestVersion != 1 || broken.PlannedVersion != 2 {
		t.Fatalf("dry-run result = %#v", broken)
	}
	if len(broken.GraphIssues) != 1 || broken.GraphIssues[0].Code != "missing_relation_type" ||
		broken.GraphIssues[0].Details["type"] != "links" || !broken.GraphIssues[0].Repairable {
		t.Fatalf("graph issues = %#v", broken.GraphIssues)
	}
	current, err := store.CurrentManifest(ctx, "broken-relation")
	if err != nil || current.Version != 1 {
		t.Fatalf("dry-run changed manifest: version=%d err=%v", current.Version, err)
	}

	blocked, err := store.RepairAllCommitReferences(ctx, CommitReferenceRepairOptions{Apply: true})
	if err != nil {
		t.Fatalf("blocked apply: %v", err)
	}
	if got := tenantCommitReferenceResult(t, blocked, "broken-relation"); got.Status != "blocked" {
		t.Fatalf("blocked result = %#v", got)
	}

	applied, err := store.RepairAllCommitReferences(ctx, CommitReferenceRepairOptions{
		Apply:         true,
		AllowDataLoss: true,
	})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if applied.RepairedTenants != 1 || applied.RemainingInconsistent != 0 || applied.FailedTenants != 0 {
		t.Fatalf("apply summary = %#v", applied)
	}
	repaired := tenantCommitReferenceResult(t, applied, "broken-relation")
	if repaired.Status != "repaired" || repaired.RepairedVersion != 2 || repaired.Repair == nil {
		t.Fatalf("repaired result = %#v", repaired)
	}
	if !hasRepairAction(repaired.Repair.Actions, "drop_missing_relation_type_edges") {
		t.Fatalf("repair actions = %#v", repaired.Repair.Actions)
	}

	g, repairedManifest, err := store.Load(ctx, "broken-relation")
	if err != nil {
		t.Fatalf("load repaired tenant: %v", err)
	}
	if repairedManifest.Version != 2 || repairedManifest.SnapshotVersion != 2 ||
		len(repairedManifest.CommitKeys) != 0 || len(repairedManifest.CommitSegments) != 0 {
		t.Fatalf("repaired manifest = %#v", repairedManifest)
	}
	if g.Edges.Len() != 0 {
		t.Fatalf("invalid edges remain: %#v", g.Edges)
	}
	for _, entityID := range []string{"host:a", "host:b"} {
		if _, ok := g.GetEntity(entityID); !ok {
			t.Fatalf("repair removed valid entity %q", entityID)
		}
	}
	next, err := store.Commit(ctx, "broken-relation", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:c", Kind: "host"}},
	}, CommitOptions{})
	if err != nil {
		t.Fatalf("commit after repair: %v", err)
	}
	if next.Version != 3 {
		t.Fatalf("version after repair = %d, want 3", next.Version)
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
