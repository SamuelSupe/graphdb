package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

type storeFlags struct {
	kind    string
	prefix  string
	dataDir string
}

func main() {
	if err := runWithArgs(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func runWithArgs(args []string, stdout io.Writer) error {
	var source storeFlags
	var target storeFlags
	fs := flag.NewFlagSet("tenantmigrate", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	tenantID := fs.String("tenant", "", "source tenant id")
	targetTenantID := fs.String("target-tenant", "", "target tenant id; must match -tenant for byte-copy migration")
	dryRun := fs.Bool("dry-run", false, "report planned copy without writing target objects")
	overwrite := fs.Bool("overwrite", false, "replace existing target tenant after staging and validation")

	addStoreFlags(fs, "source", &source)
	addStoreFlags(fs, "target", &target)
	if err := fs.Parse(args); err != nil {
		return err
	}

	if strings.TrimSpace(*tenantID) == "" {
		return fmt.Errorf("-tenant is required")
	}
	sourceKind := strings.ToLower(strings.TrimSpace(source.kind))
	targetKind := strings.ToLower(strings.TrimSpace(target.kind))
	if err := validateStoreFlags("source", source, true); err != nil {
		return err
	}
	if err := validateStoreFlags("target", target, false); err != nil {
		return err
	}
	sourceStore, err := openStore(source, false)
	if err != nil {
		return fmt.Errorf("source store: %w", err)
	}
	defer sourceStore.Close()
	sourceRoot := canonicalLocalDir(source.dataDir)
	targetRoot := canonicalLocalDir(target.dataDir)
	targetStore := sourceStore
	if sourceRoot != targetRoot || sourceKind != "local" || targetKind != "local" {
		targetStore, err = openStore(target, *dryRun)
		if err != nil {
			return fmt.Errorf("target store: %w", err)
		}
		defer targetStore.Close()
	}
	sourceTenant := storage.NewTenantStore(sourceStore, source.prefix)
	targetTenant := storage.NewTenantStore(targetStore, target.prefix)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	for _, store := range []*storage.TenantStore{sourceTenant, targetTenant} {
		if err := store.EnsureLocalMigrationAllowed(ctx); err != nil {
			return err
		}
	}
	targetID := strings.TrimSpace(*targetTenantID)
	if targetID == "" {
		targetID = strings.TrimSpace(*tenantID)
	}
	report, err := storage.CopyTenantObjects(
		ctx,
		sourceTenant,
		strings.TrimSpace(*tenantID),
		targetTenant,
		targetID,
		storage.TenantMigrationOptions{DryRun: *dryRun, Overwrite: *overwrite},
	)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(report)
}

func addStoreFlags(fs *flag.FlagSet, prefix string, target *storeFlags) {
	fs.StringVar(&target.kind, prefix+"-storage", "local", "storage kind: local")
	fs.StringVar(&target.prefix, prefix+"-prefix", "graphdb", "GGraphDB object prefix")
	fs.StringVar(&target.dataDir, prefix+"-data-dir", ".graphdb", "local data directory")
}

func validateStoreFlags(role string, cfg storeFlags, mustExist bool) error {
	if strings.ToLower(strings.TrimSpace(cfg.kind)) != "local" {
		return fmt.Errorf("%s store: unsupported storage kind %q", role, cfg.kind)
	}
	dir := strings.TrimSpace(cfg.dataDir)
	if dir == "" {
		return fmt.Errorf("%s store: -%s-data-dir must not be empty", role, role)
	}
	if mustExist {
		info, err := os.Stat(dir)
		if err != nil {
			return fmt.Errorf("%s store: %w", role, err)
		}
		if !info.IsDir() {
			return fmt.Errorf("%s store: %q is not a directory", role, dir)
		}
	}
	return nil
}

func openStore(cfg storeFlags, readOnlyIfMissing bool) (*storage.FileStore, error) {
	switch strings.ToLower(strings.TrimSpace(cfg.kind)) {
	case "local":
		dir := strings.TrimSpace(cfg.dataDir)
		if readOnlyIfMissing {
			if _, err := os.Stat(dir); os.IsNotExist(err) {
				return storage.NewFileStore(dir), nil
			}
		}
		return storage.OpenFileStore(dir)
	default:
		return nil, fmt.Errorf("unsupported storage kind %q", cfg.kind)
	}
}

func canonicalLocalDir(dir string) string {
	dir = strings.TrimSpace(dir)
	abs, err := filepath.Abs(dir)
	if err != nil {
		return filepath.Clean(dir)
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return resolved
	}
	if parent, err := filepath.EvalSymlinks(filepath.Dir(abs)); err == nil {
		return filepath.Join(parent, filepath.Base(abs))
	}
	return abs
}
