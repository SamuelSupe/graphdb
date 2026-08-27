package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestLoadRefreshesStaleManifestAfterReferencedCommitDisappears(t *testing.T) {
	ctx := context.Background()
	memory := NewMemoryStore()
	writer := NewTenantStore(memory, "test")
	reader := NewTenantStore(NewWriterObjectCache(memory, WriterObjectCacheConfig{
		MaxBytes:    16 * 1024 * 1024,
		MaxKeys:     1000,
		NegativeTTL: time.Hour,
	}), "test")

	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("commit: %v", err)
	}
	stale, err := reader.CurrentManifest(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("warm manifest cache: %v", err)
	}
	if len(stale.CommitKeys) != 1 {
		t.Fatalf("commit keys = %#v, want one", stale.CommitKeys)
	}

	compacted, err := writer.Compact(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("compact: %v", err)
	}
	if err := memory.Delete(ctx, stale.CommitKeys[0]); err != nil {
		t.Fatalf("delete compacted commit: %v", err)
	}

	loaded, manifest, err := reader.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("load with stale manifest cache: %v", err)
	}
	if manifest.SnapshotCatalogKey != compacted.SnapshotCatalogKey || len(manifest.CommitKeys) != 0 {
		t.Fatalf("loaded manifest = %#v, want compacted manifest %#v", manifest, compacted)
	}
	if _, ok := loaded.GetEntity("host:a"); !ok {
		t.Fatal("compacted entity is missing")
	}
}

func TestLoadRetriesSameManifestAfterMissingObjectBecomesVisible(t *testing.T) {
	ctx := context.Background()
	memory := NewMemoryStore()
	writer := NewTenantStore(memory, "test")
	reader := NewTenantStore(NewWriterObjectCache(memory, WriterObjectCacheConfig{
		MaxBytes:    16 * 1024 * 1024,
		MaxKeys:     1000,
		NegativeTTL: time.Hour,
	}), "test")

	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("commit: %v", err)
	}
	manifest, err := reader.CurrentManifest(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("warm manifest cache: %v", err)
	}
	commitKey := manifest.CommitKeys[0]
	commitData, err := memory.Get(ctx, commitKey)
	if err != nil {
		t.Fatalf("read commit: %v", err)
	}
	if err := memory.Delete(ctx, commitKey); err != nil {
		t.Fatalf("delete commit: %v", err)
	}
	if _, _, err := reader.Load(ctx, "tenant-a"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("load missing commit error = %v, want object not found", err)
	}
	if err := memory.Put(ctx, commitKey, commitData); err != nil {
		t.Fatalf("restore commit: %v", err)
	}

	loaded, current, err := reader.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("load restored commit with unchanged manifest: %v", err)
	}
	if current.Version != manifest.Version {
		t.Fatalf("manifest version = %d, want %d", current.Version, manifest.Version)
	}
	if _, ok := loaded.GetEntity("host:a"); !ok {
		t.Fatal("restored entity is missing")
	}
}

func TestExpectedVersionLoadRetriesSameManifestAfterMissingObjectBecomesVisible(t *testing.T) {
	ctx := context.Background()
	memory := NewMemoryStore()
	writer := NewTenantStore(memory, "test")
	reader := NewTenantStore(NewWriterObjectCache(memory, WriterObjectCacheConfig{
		MaxBytes:    16 * 1024 * 1024,
		MaxKeys:     1000,
		NegativeTTL: time.Hour,
	}), "test")

	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("commit: %v", err)
	}
	manifest, meta, err := reader.getManifest(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("warm manifest cache: %v", err)
	}
	commitKey := manifest.CommitKeys[0]
	commitData, err := memory.Get(ctx, commitKey)
	if err != nil {
		t.Fatalf("read commit: %v", err)
	}
	if err := memory.Delete(ctx, commitKey); err != nil {
		t.Fatalf("delete commit: %v", err)
	}
	if _, err := reader.loadForExpectedVersionLocked(ctx, "tenant-a", manifest.Version, manifest, meta); !errors.Is(err, ErrNotFound) {
		t.Fatalf("load missing commit error = %v, want object not found", err)
	}
	if err := memory.Put(ctx, commitKey, commitData); err != nil {
		t.Fatalf("restore commit: %v", err)
	}

	loaded, err := reader.loadForExpectedVersionLocked(ctx, "tenant-a", manifest.Version, manifest, meta)
	if err != nil {
		t.Fatalf("load restored commit with expected version: %v", err)
	}
	if _, ok := loaded.Graph.GetEntity("host:a"); !ok {
		t.Fatal("restored entity is missing")
	}
}

func TestIntegrityAuditRefreshesManifestCache(t *testing.T) {
	ctx := context.Background()
	memory := NewMemoryStore()
	writer := NewTenantStore(memory, "test")
	auditor := NewTenantStore(NewWriterObjectCache(memory, WriterObjectCacheConfig{
		MaxBytes:    16 * 1024 * 1024,
		MaxKeys:     1000,
		NegativeTTL: time.Hour,
	}), "test")

	if _, err := writer.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("commit: %v", err)
	}
	stale, err := auditor.CurrentManifest(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("warm manifest cache: %v", err)
	}
	compacted, err := writer.Compact(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("compact: %v", err)
	}
	if err := memory.Delete(ctx, stale.CommitKeys[0]); err != nil {
		t.Fatalf("delete compacted commit: %v", err)
	}

	report, err := auditor.AuditIntegrity(ctx, "tenant-a", IntegrityAuditOptions{})
	if err != nil {
		t.Fatalf("audit: %v", err)
	}
	if report.ManifestVersion != compacted.Version || report.SnapshotVersion != compacted.SnapshotVersion {
		t.Fatalf("audit versions = manifest %d snapshot %d, want %d/%d", report.ManifestVersion, report.SnapshotVersion, compacted.Version, compacted.SnapshotVersion)
	}
	if hasIntegrityIssue(report.Issues, "commit_missing") || hasIntegrityIssue(report.Issues, "commit_tail_version_mismatch") {
		t.Fatalf("audit used stale manifest: %#v", report.Issues)
	}
}
