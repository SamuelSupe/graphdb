package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestDirectoryFoldASCIIParity(t *testing.T) {
	slowFold := func(name string) string {
		return strings.Map(func(r rune) rune {
			smallest := r
			for next := unicode.SimpleFold(r); next != r; next = unicode.SimpleFold(next) {
				if next < smallest {
					smallest = next
				}
			}
			return smallest
		}, name)
	}
	for b := 0; b < 128; b++ {
		s := string(byte(b))
		if got, want := directoryFold(s), slowFold(s); got != want {
			t.Fatalf("directoryFold(%q) = %q, want %q", s, got, want)
		}
	}
	for _, sample := range []string{"tenants", "TENANTS", "AbC_123-xyz.parquet", "sigma-Σ", "sigma-ς", "k\u212as\u017f"} {
		if got, want := directoryFold(sample), slowFold(sample); got != want {
			t.Fatalf("directoryFold(%q) = %q, want %q", sample, got, want)
		}
	}
}

func TestReaderCacheClosePreventsReinsertion(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "e1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("commit: %v", err)
	}
	cache := NewReaderCache(store, time.Minute)
	if _, _, err := cache.Load(ctx, "tenant-a"); err != nil {
		t.Fatalf("warm load: %v", err)
	}
	cache.Close()
	if _, _, err := cache.beginLoad(ctx, "tenant-a", 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("beginLoad after Close err = %v, want context.Canceled", err)
	}
	cache.mu.RLock()
	entries := len(cache.entries)
	bytes := cache.bytes
	cache.mu.RUnlock()
	if entries != 0 || bytes != 0 {
		t.Fatalf("closed cache has entries=%d bytes=%d, want 0/0", entries, bytes)
	}
}

func TestIndexObjectCachePrefetchGenerationFencesClear(t *testing.T) {
	cache := newIndexObjectCache(16)
	gen, started := cache.beginPrefetchGeneration("k1")
	if !started {
		t.Fatal("expected beginPrefetchGeneration to start")
	}
	cache.clear()
	cache.putIfGeneration(gen, "k1", cachedIndexObject{data: []byte("stale"), meta: ObjectMeta{Key: "obj", Exists: true}})
	cache.finishPrefetch("k1")
	if cache.has("k1") {
		t.Fatal("stale prefetch repopulated cache after clear")
	}
	gen2, started := cache.beginPrefetchGeneration("k1")
	if !started {
		t.Fatal("expected second beginPrefetchGeneration to start")
	}
	cache.putIfGeneration(gen2, "k1", cachedIndexObject{data: []byte("fresh"), meta: ObjectMeta{Key: "obj", Exists: true}})
	cache.finishPrefetch("k1")
	if !cache.has("k1") {
		t.Fatal("current-generation prefetch was dropped")
	}
}

func TestDryRunGCIncludesAllExpiredTaskAttachments(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	backupTask := Task{
		ID:        "task-backup-1",
		TenantID:  "tenant-a",
		Type:      TaskTypeTenantBackup,
		ResultKey: store.taskResultKey("tenant-a", "custom-result"),
		Checkpoint: map[string]any{
			"source_result_key": store.taskResultKey("tenant-a", "src-result"),
		},
	}
	gotBackup := store.expiredTaskResultKeys("tenant-a", backupTask)
	wantBackup := []string{
		store.taskResultKey("tenant-a", "custom-result"),
		store.taskResultKey("tenant-a", "src-result"),
		store.taskResultKey("tenant-a", objectBackupID(backupTask)),
		store.taskResultKey("tenant-a", "scheduled-task-backup-1"),
	}
	for _, want := range wantBackup {
		found := false
		for _, k := range gotBackup {
			if k == want {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expiredTaskResultKeys(backup) missing %q in %v", want, gotBackup)
		}
	}

	drillTask := Task{
		ID:       "task-drill-1",
		TenantID: "tenant-a",
		Type:     TaskTypeTenantRestoreDrill,
	}
	gotDrill := store.expiredTaskResultKeys("tenant-a", drillTask)
	wantDrill := []string{
		store.taskResultKey("tenant-a", "task-drill-1-backup"),
		store.backupManifestKey("tenant-a", "task-drill-1-backup"),
	}
	for _, want := range wantDrill {
		found := false
		for _, k := range gotDrill {
			if k == want {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expiredTaskResultKeys(drill) missing %q in %v", want, gotDrill)
		}
	}
}

func TestInvalidateTenantStateClearsQueryUnavailable(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	store.queryMu.Lock()
	if store.queryUnavailable == nil {
		store.queryUnavailable = map[string]queryIndexFailure{}
	}
	store.queryUnavailable["tenant-a"] = queryIndexFailure{version: 1, until: time.Now().Add(time.Minute)}
	store.queryMu.Unlock()

	store.InvalidateTenantCaches("tenant-a")

	store.queryMu.Lock()
	_, stillPresent := store.queryUnavailable["tenant-a"]
	store.queryMu.Unlock()
	if stillPresent {
		t.Fatal("InvalidateTenantCaches did not clear queryUnavailable")
	}
}

func TestDeletePackedReceiptRejectsSymlinkDB(t *testing.T) {
	root := t.TempDir()
	files := NewFileStore(root)
	files.receiptPrefix = "receipts/"
	dbKey := "receipts/tenant-a/receipts.v1.db"
	dbPath := filepath.Join(root, filepath.FromSlash(dbKey))
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		t.Fatal(err)
	}
	// Create a dangling symlink where receipts.v1.db would live.
	if err := os.Symlink(filepath.Join(root, "does-not-exist"), dbPath); err != nil {
		t.Fatal(err)
	}
	err := files.deletePackedReceipt(context.Background(), "receipts/tenant-a/idempotency/commits/item-1.parquet", PutCondition{})
	if !errors.Is(err, ErrReceiptStoreUnavailable) {
		t.Fatalf("deletePackedReceipt on dangling symlink err = %v, want ErrReceiptStoreUnavailable", err)
	}
}

func TestCleanupIngestWALTempsRemovesDurableTmp(t *testing.T) {
	dir := t.TempDir()
	tmpPath := filepath.Join(dir, ".tmp-12345")
	if err := os.WriteFile(tmpPath, []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := cleanupIngestWALTemps(dir); err != nil {
		t.Fatalf("cleanupIngestWALTemps: %v", err)
	}
	if _, err := os.Stat(tmpPath); !os.IsNotExist(err) {
		t.Fatalf("expected %s to be removed, stat err = %v", tmpPath, err)
	}
}

func TestLocalOverwriteMigrationAdvancesIngestGeneration(t *testing.T) {
	ctx := context.Background()
	srcFiles, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatalf("open src: %v", err)
	}
	defer srcFiles.Close()
	dstFiles, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatalf("open dst: %v", err)
	}
	defer dstFiles.Close()
	src := NewTenantStore(srcFiles, "test")
	dst := NewTenantStore(dstFiles, "test")

	if _, err := src.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "e-src", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("src commit: %v", err)
	}
	if _, err := dst.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "e-dst", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("dst commit: %v", err)
	}
	beforeGen, err := dst.localIngestGeneration(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("localIngestGeneration before: %v", err)
	}
	if _, err := CopyTenantObjects(ctx, src, "tenant-a", dst, "tenant-a", TenantMigrationOptions{Overwrite: true}); err != nil {
		t.Fatalf("CopyTenantObjects overwrite: %v", err)
	}
	afterGen, err := dst.localIngestGeneration(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("localIngestGeneration after: %v", err)
	}
	if afterGen <= beforeGen {
		t.Fatalf("local ingest generation did not advance: before=%d after=%d", beforeGen, afterGen)
	}
}
