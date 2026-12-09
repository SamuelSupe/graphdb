package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

type storeFlags struct {
	kind            string
	prefix          string
	bucket          string
	endpoint        string
	region          string
	accessKeyID     string
	secretAccessKey string
	pathStyle       bool
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	var source storeFlags
	var target storeFlags
	tenantID := flag.String("tenant", "", "source tenant id")
	targetTenantID := flag.String("target-tenant", "", "target tenant id; defaults to -tenant")
	dryRun := flag.Bool("dry-run", false, "report planned copy without writing target objects")
	overwrite := flag.Bool("overwrite", false, "replace existing target tenant after staging and validation")

	addStoreFlags("source", &source)
	addStoreFlags("target", &target)
	flag.Parse()

	if strings.TrimSpace(*tenantID) == "" {
		return fmt.Errorf("-tenant is required")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	sourceStore, err := openStore(ctx, source)
	if err != nil {
		return fmt.Errorf("source store: %w", err)
	}
	targetStore := sourceStore
	if !sameStoreTarget(source, target) {
		targetStore, err = openStore(ctx, target)
		if err != nil {
			return fmt.Errorf("target store: %w", err)
		}
	}
	sourceTenant := storage.NewTenantStore(sourceStore, source.prefix)
	targetTenant := storage.NewTenantStore(targetStore, target.prefix)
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
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(report)
}

func addStoreFlags(prefix string, target *storeFlags) {
	flag.StringVar(&target.kind, prefix+"-storage", "s3", "storage kind: s3 or memory")
	flag.StringVar(&target.prefix, prefix+"-prefix", "graphdb", "GGraphDB object prefix")
	flag.StringVar(&target.bucket, prefix+"-s3-bucket", "", "S3 bucket name")
	flag.StringVar(&target.endpoint, prefix+"-s3-endpoint", "", "S3 endpoint URL")
	flag.StringVar(&target.region, prefix+"-s3-region", "us-east-1", "S3 region")
	flag.StringVar(&target.accessKeyID, prefix+"-s3-access-key-id", "", "S3 access key ID")
	flag.StringVar(&target.secretAccessKey, prefix+"-s3-secret-access-key", "", "S3 secret access key")
	flag.BoolVar(&target.pathStyle, prefix+"-s3-path-style", true, "Use S3 path-style addressing")
}

func sameStoreTarget(a, b storeFlags) bool {
	return strings.EqualFold(strings.TrimSpace(a.kind), "s3") &&
		strings.EqualFold(strings.TrimSpace(b.kind), "s3") &&
		strings.TrimSpace(a.bucket) == strings.TrimSpace(b.bucket) &&
		strings.TrimRight(strings.TrimSpace(a.endpoint), "/") == strings.TrimRight(strings.TrimSpace(b.endpoint), "/") &&
		strings.TrimSpace(a.region) == strings.TrimSpace(b.region)
}

func openStore(ctx context.Context, cfg storeFlags) (storage.ObjectStore, error) {
	switch strings.ToLower(strings.TrimSpace(cfg.kind)) {
	case "s3":
		return storage.NewS3Store(ctx, storage.S3Config{
			Bucket:          cfg.bucket,
			Endpoint:        cfg.endpoint,
			Region:          cfg.region,
			AccessKeyID:     cfg.accessKeyID,
			SecretAccessKey: cfg.secretAccessKey,
			PathStyle:       cfg.pathStyle,
		})
	case "memory":
		return storage.NewMemoryStore(), nil
	default:
		return nil, fmt.Errorf("unsupported storage kind %q (expected s3 or memory)", cfg.kind)
	}
}
