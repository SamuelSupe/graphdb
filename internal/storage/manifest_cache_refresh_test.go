package storage

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
)

func TestCurrentVersionLateReadCannotLabelNewManifest(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	base := NewMemoryStore()
	paused := &pausedManifestReadStore{ObjectStore: base, started: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(paused.release) })
	defer release()
	cache := NewWriterObjectCache(paused, WriterObjectCacheConfig{MaxKeys: 8})
	store := NewTenantStore(cache, "test")
	key := store.manifestKey("a")
	old, err := marshalParquetManifest(ctx, Manifest{TenantID: "a", Version: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := base.Put(ctx, key, old); err != nil {
		t.Fatal(err)
	}
	paused.block.Store(true)
	done := make(chan error, 1)
	go func() {
		_, err := store.CurrentVersion(ctx, "a")
		done <- err
	}()
	select {
	case <-paused.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	next, err := marshalParquetManifest(ctx, Manifest{TenantID: "a", Version: 3})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cache.PutConditional(ctx, key, next, PutCondition{}); err != nil {
		t.Fatal(err)
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got, err := store.CurrentVersion(ctx, "a"); err != nil || got != 3 {
		t.Fatalf("after delayed old read: version = %d, err = %v", got, err)
	}
}

func TestCurrentVersionReusesOnlyValidatedManifestBytes(t *testing.T) {
	ConfigureParquetDecodeMaxConcurrent(2)
	defer ConfigureParquetDecodeMaxConcurrent(0)
	ctx := context.Background()
	cache := NewWriterObjectCache(NewMemoryStore(), WriterObjectCacheConfig{MaxKeys: 8, NegativeTTL: time.Hour})
	store := NewTenantStore(cache, "test")
	key := store.manifestKey("a")
	write := func(tenant string, version int64) {
		t.Helper()
		data, err := marshalParquetManifest(ctx, Manifest{TenantID: tenant, Version: version})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = cache.PutConditional(ctx, key, data, PutCondition{}); err != nil {
			t.Fatal(err)
		}
	}
	write("a", 7)
	stats := &parquetio.DecodeTraceStats{}
	probe := parquetio.WithDecodeTraceStats(ctx, stats)
	for range 3 {
		if got, err := store.CurrentVersion(probe, "a"); err != nil || got != 7 {
			t.Fatalf("version = %d, err = %v", got, err)
		}
	}
	if n, _ := stats.Snapshot(); n != 1 {
		t.Fatalf("unchanged head required %d Parquet decodes, want 1", n)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := store.CurrentVersion(canceled, "a"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled read: %v", err)
	}
	write("a", 8)
	if got, err := store.CurrentVersion(ctx, "a"); err != nil || got != 8 {
		t.Fatalf("after publication: version = %d, err = %v", got, err)
	}
	write("b", 8)
	if _, err := store.CurrentVersion(ctx, "a"); err == nil {
		t.Fatal("accepted a replacement manifest belonging to a different tenant")
	}
	write("a", 1)
	if got, err := store.CurrentVersion(ctx, "a"); err != nil || got != 1 {
		t.Fatalf("after replacement: version = %d, err = %v", got, err)
	}
	if err := cache.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	if got, err := store.CurrentVersion(ctx, "a"); err != nil || got != 0 {
		t.Fatalf("after deletion: version = %d, err = %v", got, err)
	}
}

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
