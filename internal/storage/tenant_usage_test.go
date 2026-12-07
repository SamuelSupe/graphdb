package storage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestTenantUsageReportsObjectCategoriesAndRetention(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("commit: %v", err)
	}
	keepSnapshots := 3
	deadLetterAge := int64(3600)
	taskAge := int64(7200)
	if _, err := store.PutTenantConfig(ctx, "tenant-a", TenantConfig{Maintenance: TenantMaintenanceConfig{
		KeepSnapshots:           &keepSnapshots,
		DeadLetterMaxAgeSeconds: &deadLetterAge,
		TaskMaxAgeSeconds:       &taskAge,
	}}); err != nil {
		t.Fatalf("put tenant config: %v", err)
	}
	if _, err := store.PutReaderHeartbeat(ctx, "tenant-a", ReaderHeartbeat{ReaderID: "reader-a", Status: "fresh", VisibleVersion: 1, ManifestVersion: 1, Consistent: true}); err != nil {
		t.Fatalf("put reader heartbeat: %v", err)
	}
	heartbeatKey := store.readerHeartbeatKey("tenant-a", "reader-a")
	heartbeatData, err := store.Objects.Get(ctx, heartbeatKey)
	if err != nil {
		t.Fatalf("get reader heartbeat: %v", err)
	}
	if !isParquetBytes(heartbeatData) {
		t.Fatalf("reader heartbeat key=%q is not parquet", heartbeatKey)
	}
	heartbeat, err := decodeParquetReaderHeartbeat(ctx, heartbeatData)
	if err != nil {
		t.Fatalf("decode reader heartbeat: %v", err)
	}
	if heartbeat.ReaderID != "reader-a" || heartbeat.TenantID != "tenant-a" {
		t.Fatalf("reader heartbeat = %#v", heartbeat)
	}

	report, err := store.TenantUsage(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("usage: %v", err)
	}
	if report.ObjectCount == 0 || report.TotalBytes == 0 || report.ManifestVersion != 1 || report.CommitTailLength != 1 {
		t.Fatalf("usage report = %#v", report)
	}
	if report.Retention.KeepSnapshots != keepSnapshots || report.Retention.DeadLetterMaxAgeSeconds != deadLetterAge || report.Retention.TaskMaxAgeSeconds != taskAge {
		t.Fatalf("retention = %#v", report.Retention)
	}
	categories := usageCategoryMap(report.Categories)
	for _, name := range []string{"manifest", "commits", "config", "reader_heartbeats"} {
		if categories[name].ObjectCount == 0 {
			t.Fatalf("category %q missing from %#v", name, report.Categories)
		}
	}
}

func TestTenantUsageUsesBoundedObjectPages(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryStore()
	paged := &pagingOnlyStore{ObjectStore: base}
	store := NewTenantStore(paged, "test")
	if err := putManifestFixture(ctx, store, "tenant-a", Manifest{TenantID: "tenant-a"}); err != nil {
		t.Fatal(err)
	}
	prefix := store.tenantObjectPrefix("tenant-a")
	for i := 0; i < objectPrefixScanPageSize+1; i++ {
		key := fmt.Sprintf("%scommits/item-%04d.parquet", prefix, i)
		if err := base.Put(ctx, key, []byte("x")); err != nil {
			t.Fatalf("put usage object: %v", err)
		}
	}

	report, err := store.TenantUsage(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("tenant usage: %v", err)
	}
	if report.ObjectCount != objectPrefixScanPageSize+2 {
		t.Fatalf("object count=%d, want %d", report.ObjectCount, objectPrefixScanPageSize+2)
	}
	if paged.listCalls != 0 || paged.pageCalls != 2 {
		t.Fatalf("list calls=%d page calls=%d, want 0 and 2", paged.listCalls, paged.pageCalls)
	}
}

func usageCategoryMap(items []TenantUsageCategory) map[string]TenantUsageCategory {
	result := make(map[string]TenantUsageCategory, len(items))
	for _, item := range items {
		result[item.Name] = item
	}
	return result
}

type usageDirectoryProbe struct {
	*FileStore
	pageCacheSizes []int
}

func (s *usageDirectoryProbe) UnwrapObjectStore() ObjectStore { return s.FileStore }

func (s *usageDirectoryProbe) ListPage(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, string, error) {
	cache, ok := ctx.Value(fileListDirectoriesKey{}).(*fileListDirectories)
	if !ok {
		return nil, "", fmt.Errorf("usage scan did not provide a directory cache")
	}
	s.pageCacheSizes = append(s.pageCacheSizes, len(cache.entries))
	return s.FileStore.ListPage(ctx, prefix, after, limit)
}

func TestTenantUsageReusesDirectoriesOnlyWithinScan(t *testing.T) {
	ctx := context.Background()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	defer store.ShutdownTasks(ctx)
	if _, err := store.InitTenant(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	dir, err := files.path(store.tenantObjectPrefix("tenant-a") + "historical")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < objectPrefixScanPageSize+1; i++ {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("%06d", i)), []byte("data"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	probe := &usageDirectoryProbe{FileStore: files}
	store.Objects = probe
	first, err := store.TenantUsage(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if len(probe.pageCacheSizes) != 2 || probe.pageCacheSizes[0] != 0 || probe.pageCacheSizes[1] == 0 {
		t.Fatalf("directory cache not reused across pages: %v", probe.pageCacheSizes)
	}
	if err := os.WriteFile(filepath.Join(dir, "new-object"), []byte("new"), 0600); err != nil {
		t.Fatal(err)
	}
	probe.pageCacheSizes = nil
	second, err := store.TenantUsage(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if second.ObjectCount != first.ObjectCount+1 || second.TotalBytes != first.TotalBytes+3 {
		t.Fatalf("second scan reused stale data: first=%+v second=%+v", first, second)
	}
	if len(probe.pageCacheSizes) != 2 || probe.pageCacheSizes[0] != 0 || probe.pageCacheSizes[1] == 0 {
		t.Fatalf("scan cache lifetime: %v", probe.pageCacheSizes)
	}
}
