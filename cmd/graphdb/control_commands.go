package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

func indexCatalog(ctx context.Context, args []string, store *storage.TenantStore) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: graphdb index-catalog <tenant-id>")
	}
	catalog, err := store.GetIndexCatalog(ctx, args[0])
	if err != nil {
		return err
	}
	return printJSON(catalog)
}

func indexInspect(ctx context.Context, args []string, store *storage.TenantStore) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: graphdb index-inspect <tenant-id>")
	}
	inspection, err := store.InspectIndex(ctx, args[0])
	if err != nil {
		return err
	}
	return printJSON(inspection)
}

func indexDefinitions(ctx context.Context, args []string, store *storage.TenantStore) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: graphdb index-definitions <tenant-id>")
	}
	definitions, err := store.ListIndexDefinitions(ctx, args[0])
	if err != nil {
		return err
	}
	return printJSON(map[string]any{"indexes": definitions})
}

func createIndex(ctx context.Context, args []string, store *storage.TenantStore) error {
	if len(args) < 3 || len(args) > 4 {
		return fmt.Errorf("usage: graphdb create-index <tenant-id> <kind> <field> [name]")
	}
	definition := storage.IndexDefinition{Kind: args[1], Field: args[2]}
	if len(args) == 4 {
		definition.Name = args[3]
	}
	result, err := store.CreateIndex(ctx, args[0], definition)
	if err != nil {
		return err
	}
	result.Task, err = waitForIndexTask(ctx, store, result.Task)
	if err != nil {
		return err
	}
	return printFinishedIndexDefinitionResult(result)
}

func dropIndex(ctx context.Context, args []string, store *storage.TenantStore) error {
	if len(args) != 2 {
		return fmt.Errorf("usage: graphdb drop-index <tenant-id> <name>")
	}
	result, err := store.DropIndex(ctx, args[0], args[1])
	if err != nil {
		return err
	}
	result.Task, err = waitForIndexTask(ctx, store, result.Task)
	if err != nil {
		return err
	}
	return printFinishedIndexDefinitionResult(result)
}

func waitForIndexTask(
	ctx context.Context,
	store *storage.TenantStore,
	task storage.IndexTask,
) (storage.IndexTask, error) {
	return waitForTerminalTask(ctx, task,
		func(t storage.IndexTask) string { return t.Status },
		func(ctx context.Context) (storage.IndexTask, error) {
			return store.GetIndexTask(ctx, task.TenantID, task.ID)
		},
	)
}

func printFinishedIndexDefinitionResult(result storage.IndexDefinitionResult) error {
	if err := printJSON(result); err != nil {
		return err
	}
	if result.Task.Status == storage.TaskStatusFailed ||
		result.Task.Status == storage.TaskStatusCanceled {
		return fmt.Errorf(
			"index task %q %s: %s",
			result.Task.ID, result.Task.Status, result.Task.Error,
		)
	}
	return nil
}

func indexHealth(ctx context.Context, args []string, store *storage.TenantStore) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: graphdb index-health <tenant-id>")
	}
	health, err := store.IndexHealth(ctx, args[0])
	if err != nil {
		return err
	}
	return printJSON(health)
}

func integrityAudit(ctx context.Context, args []string, store *storage.TenantStore) error {
	if len(args) < 1 || len(args) > 2 {
		return fmt.Errorf("usage: graphdb integrity-audit <tenant-id> [--shallow]")
	}
	options := storage.IntegrityAuditOptions{Deep: true}
	if len(args) == 2 {
		if args[1] != "--shallow" {
			return fmt.Errorf("usage: graphdb integrity-audit <tenant-id> [--shallow]")
		}
		options.Deep = false
	}
	report, err := store.AuditIntegrity(ctx, args[0], options)
	if err != nil {
		return err
	}
	return printJSON(report)
}

func rebuildIndexes(ctx context.Context, args []string, store *storage.TenantStore) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: graphdb rebuild-indexes <tenant-id>")
	}
	catalog, err := store.RebuildIndexes(ctx, args[0])
	if err != nil {
		return err
	}
	return printJSON(catalog)
}

func writerLease(ctx context.Context, args []string, store *storage.TenantStore) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: graphdb writer-lease <tenant-id>")
	}
	lease, err := store.GetWriterLease(ctx, args[0])
	if err != nil {
		return err
	}
	return printJSON(lease)
}

func recoverTenant(ctx context.Context, args []string, store *storage.TenantStore) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: graphdb recover <tenant-id>")
	}
	report, err := store.RecoverTenant(ctx, args[0])
	if err != nil {
		return err
	}
	return printJSON(report)
}

func repairTenant(ctx context.Context, args []string, store *storage.TenantStore) error {
	if len(args) < 1 || len(args) > 3 {
		return fmt.Errorf("usage: graphdb repair <tenant-id> [--apply] [--allow-data-loss]")
	}
	options := storage.RepairOptions{}
	for _, arg := range args[1:] {
		switch arg {
		case "--apply":
			options.Apply = true
		case "--allow-data-loss":
			options.AllowDataLoss = true
		default:
			return fmt.Errorf("usage: graphdb repair <tenant-id> [--apply] [--allow-data-loss]")
		}
	}
	if options.AllowDataLoss && !options.Apply {
		return fmt.Errorf("--allow-data-loss requires --apply")
	}
	report, err := store.RepairTenant(ctx, args[0], options)
	if err != nil {
		return err
	}
	return printJSON(report)
}

func cleanupCommits(ctx context.Context, args []string, store *storage.TenantStore) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: graphdb cleanup-commits <tenant-id>")
	}
	report, err := store.CleanupCommits(ctx, args[0])
	if err != nil {
		return err
	}
	return printJSON(report)
}

func runGC(ctx context.Context, args []string, store *storage.TenantStore) error {
	options := storage.GCOptions{KeepSnapshots: 1, CleanupIndexOrphans: true}
	positional := make([]string, 0, len(args))
	for _, arg := range args {
		switch {
		case strings.HasPrefix(arg, "--keep-snapshots="):
			val, err := strconv.Atoi(strings.TrimPrefix(arg, "--keep-snapshots="))
			if err != nil || val < 1 {
				return fmt.Errorf("--keep-snapshots must be an integer >= 1")
			}
			options.KeepSnapshots = val
		case arg == "--no-cleanup-index-orphans":
			options.CleanupIndexOrphans = false
		default:
			positional = append(positional, arg)
		}
	}
	if len(positional) < 1 || len(positional) > 4 {
		return fmt.Errorf("usage: graphdb gc <tenant-id> [deadletter-max-age-seconds] [task-max-age-seconds] [ingest-receipt-max-age-seconds] [--keep-snapshots=N] [--no-cleanup-index-orphans]")
	}
	if len(positional) >= 2 {
		seconds, err := strconv.ParseInt(positional[1], 10, 64)
		if err != nil || seconds < 0 || seconds > storage.MaxDurationSeconds {
			return fmt.Errorf("deadletter-max-age-seconds must be an integer between 0 and %d", storage.MaxDurationSeconds)
		}
		options.DeadLetterMaxAge = time.Duration(seconds) * time.Second
	}
	if len(positional) >= 3 {
		seconds, err := strconv.ParseInt(positional[2], 10, 64)
		if err != nil || seconds < 0 || seconds > storage.MaxDurationSeconds {
			return fmt.Errorf("task-max-age-seconds must be an integer between 0 and %d", storage.MaxDurationSeconds)
		}
		options.TaskMaxAge = time.Duration(seconds) * time.Second
	}
	if len(positional) == 4 {
		seconds, err := strconv.ParseInt(positional[3], 10, 64)
		if err != nil || seconds < 0 || seconds > storage.MaxIngestReceiptMaxAgeSeconds {
			return fmt.Errorf("ingest-receipt-max-age-seconds is outside the supported duration range")
		}
		options.IngestReceiptMaxAge = time.Duration(seconds) * time.Second
	}
	report, err := store.RunGC(ctx, positional[0], options)
	if err != nil {
		return err
	}
	return printJSON(report)
}

func repairCommitReferences(args []string, store *storage.TenantStore) error {
	options := storage.CommitReferenceRepairOptions{}
	for _, arg := range args {
		switch arg {
		case "--apply":
			options.Apply = true
		case "--allow-data-loss":
			options.AllowDataLoss = true
		default:
			return fmt.Errorf("usage: graphdb repair-commit-references [--apply --allow-data-loss]")
		}
	}
	if options.AllowDataLoss && !options.Apply {
		return fmt.Errorf("--allow-data-loss requires --apply")
	}
	report, err := store.RepairAllCommitReferences(context.Background(), options)
	if err != nil {
		return err
	}
	if err := printJSON(report); err != nil {
		return err
	}
	if options.Apply && report.RemainingInconsistent > 0 {
		return fmt.Errorf("commit reference repair incomplete: %d tenants remain inconsistent", report.RemainingInconsistent)
	}
	return nil
}
