package main

import (
	"context"
	"errors"
	"flag"
	"fmt"

	"github.com/SamuelSupe/graphdb/v3/internal/bootstrap"
	"github.com/SamuelSupe/graphdb/v3/internal/config"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
	"github.com/SamuelSupe/graphdb/v3/internal/upgrade282"
)

func runUpgrade282(ctx context.Context, cfg config.Config, args []string) (err error) {
	flags := flag.NewFlagSet("upgrade-2.8", flag.ContinueOnError)
	filename := flags.String("archive", "", "offline v2.8.2 runtime-backup archive")
	tenant := flags.String("tenant", "", "tenant ID to migrate")
	all := flags.Bool("all-tenants", false, "preflight every tenant, then migrate one at a time")
	maxBytes := flags.Int64("max-bytes", 1<<40, "maximum uncompressed archive size")
	apply := flags.Bool("apply", false, "install into an empty offline target or resume the same archive")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *filename == "" || *all == (*tenant != "") {
		return fmt.Errorf("usage: graphdb upgrade-2.8 --archive <file> (--tenant <id> | --all-tenants) [--max-bytes <bytes>] [--apply]")
	}
	if cfg.StoreKind != "s3" || cfg.CoordMode != "s3cas" {
		return fmt.Errorf("upgrade-2.8 requires GRAPHDB_STORAGE=s3 and GRAPHDB_COORD_MODE=s3cas")
	}
	var archive *upgrade282.Archive
	if *all {
		archive, err = upgrade282.OpenAll(ctx, *filename, *maxBytes)
	} else {
		archive, err = upgrade282.Open(ctx, *filename, *tenant, *maxBytes)
	}
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, archive.Close()) }()
	runtime, err := bootstrap.NewOfflineStorageRuntime(ctx, cfg, *apply)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, runtime.Close()) }()
	dst := runtime.Store
	owner, _, err := storage.ActiveCoordOwner(ctx, dst.Objects, dst.Prefix)
	if err != nil {
		return err
	}
	if owner.ClusterID != "" && owner.ClusterID != storage.S3CASCoordClusterID {
		return fmt.Errorf("target prefix belongs to %s coordinator", owner.Mode)
	}
	if *apply {
		dst.StartLeaseRenewal(ctx)
	}
	runTenant := func(id string, write bool) (storage.Upgrade282Report, error) {
		plan, err := storage.PrepareUpgrade282(ctx, archive.Store, archive.Prefix, id, archive.SHA256)
		if err != nil {
			return storage.Upgrade282Report{}, fmt.Errorf("source tenant %q: %w", id, err)
		}
		report, err := plan.Run(ctx, dst, write)
		if err != nil {
			return report, fmt.Errorf("upgrade tenant %q: %w", id, err)
		}
		return report, nil
	}
	if !*all {
		report, err := runTenant(*tenant, *apply)
		if err != nil {
			return err
		}
		return printJSON(report)
	}

	// Validate the entire batch before writing. Decode one graph at a time
	// from the immutable archive spool instead of holding all tenants in RAM.
	reports := make([]storage.Upgrade282Report, len(archive.Tenants))
	for i, id := range archive.Tenants {
		reports[i], err = runTenant(id, false)
		if err != nil {
			return err
		}
	}
	if *apply {
		for i, id := range archive.Tenants {
			reports[i], err = runTenant(id, true)
			if err != nil {
				return fmt.Errorf("%d of %d tenants completed, resume with the same archive: %w", i, len(reports), err)
			}
		}
	}
	return printJSON(reports)
}
