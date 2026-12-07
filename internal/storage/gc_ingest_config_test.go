package storage

import (
	"context"
	"errors"
	"testing"
)

func TestIngestReceiptRetentionConfigPersistsAcrossRestart(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	files, err := OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	store := NewTenantStore(files, "test")
	age := int64(86400)
	if _, err := store.PutTenantConfig(ctx, "tenant-a", TenantConfig{Maintenance: TenantMaintenanceConfig{IngestReceiptMaxAgeSeconds: &age}}); err != nil {
		t.Fatal(err)
	}
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	files, err = OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store = NewTenantStore(files, "test")
	config, configured, err := store.GetTenantConfig(ctx, "tenant-a")
	if err != nil || !configured || config.Maintenance.IngestReceiptMaxAgeSeconds == nil || *config.Maintenance.IngestReceiptMaxAgeSeconds != age {
		t.Fatalf("receipt retention lost on restart: %+v configured=%t %v", config, configured, err)
	}
	usage, err := store.TenantUsage(ctx, "tenant-a")
	if err != nil || usage.Retention.IngestReceiptMaxAgeSeconds != age {
		t.Fatalf("retention status: %+v %v", usage.Retention, err)
	}
	defaults := TenantConfigWithDefaults(TenantConfig{})
	if defaults.Maintenance.IngestReceiptMaxAgeSeconds != nil {
		t.Fatal("omitted tenant retention must inherit the global policy")
	}
	for _, seconds := range []int64{-1, MaxIngestReceiptMaxAgeSeconds + 1} {
		if _, err := store.PutTenantConfig(ctx, "tenant-a", TenantConfig{Maintenance: TenantMaintenanceConfig{IngestReceiptMaxAgeSeconds: &seconds}}); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("invalid retention %d accepted: %v", seconds, err)
		}
		if _, err := store.StartTask(ctx, "tenant-a", TaskTypeGC, map[string]any{"ingest_receipt_max_age_seconds": seconds}); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("invalid GC task retention %d accepted: %v", seconds, err)
		}
	}
	for _, seconds := range []int64{0, MaxIngestReceiptMaxAgeSeconds} {
		if _, err := store.PutTenantConfig(ctx, "tenant-a", TenantConfig{Maintenance: TenantMaintenanceConfig{IngestReceiptMaxAgeSeconds: &seconds}}); err != nil {
			t.Fatalf("valid retention %d rejected: %v", seconds, err)
		}
	}
}
