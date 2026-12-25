package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

func TestTenantMigrateRejectsEmptyAndMissingSourceDirsWithoutSideEffects(t *testing.T) {
	var out bytes.Buffer
	if err := runWithArgs([]string{"-tenant", "t1", "-source-data-dir", ""}, &out); err == nil || !strings.Contains(err.Error(), "must not be empty") {
		t.Fatalf("empty source-data-dir err = %v", err)
	}

	missingSource := filepath.Join(t.TempDir(), "does-not-exist")
	if err := runWithArgs([]string{"-tenant", "t1", "-source-data-dir", missingSource, "-target-data-dir", t.TempDir()}, &out); err == nil {
		t.Fatal("expected error for missing source-data-dir")
	}
	if _, err := os.Stat(missingSource); !os.IsNotExist(err) {
		t.Fatalf("missing source dir should not have been created, stat err = %v", err)
	}
}

func TestTenantMigrateDryRunDoesNotCreateMissingTargetDir(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	srcStore, err := storage.OpenFileStore(srcDir)
	if err != nil {
		t.Fatal(err)
	}
	ts := storage.NewTenantStore(srcStore, "graphdb")
	if _, err := ts.CreateTenant(ctx, "tenant-a", storage.TenantCreateOptions{Name: "Tenant A"}); err != nil {
		srcStore.Close()
		t.Fatal(err)
	}
	if _, err := ts.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		srcStore.Close()
		t.Fatal(err)
	}
	srcStore.Close()

	missingTarget := filepath.Join(t.TempDir(), "new-target")
	var dryOut bytes.Buffer
	if err := runWithArgs([]string{
		"-tenant", "tenant-a",
		"-source-data-dir", srcDir,
		"-target-data-dir", missingTarget,
		"-dry-run",
	}, &dryOut); err != nil {
		t.Fatalf("dry-run failed: %v", err)
	}
	if _, err := os.Stat(missingTarget); !os.IsNotExist(err) {
		t.Fatalf("dry-run created nonexistent target dir, stat err = %v", err)
	}
	var report storage.TenantMigrationReport
	if err := json.Unmarshal(dryOut.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal dry-run report: %v", err)
	}
	if !report.DryRun || report.Objects == 0 {
		t.Fatalf("unexpected dry-run report: %+v", report)
	}

	// Real migration should create target and copy objects cleanly.
	var realOut bytes.Buffer
	if err := runWithArgs([]string{
		"-tenant", "tenant-a",
		"-source-data-dir", srcDir,
		"-target-data-dir", missingTarget,
	}, &realOut); err != nil {
		t.Fatalf("real migration failed: %v", err)
	}
	var realReport storage.TenantMigrationReport
	if err := json.Unmarshal(realOut.Bytes(), &realReport); err != nil {
		t.Fatalf("unmarshal migration report: %v", err)
	}
	if realReport.DryRun || realReport.Copied == 0 {
		t.Fatalf("unexpected migration report: %+v", realReport)
	}
}
