package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// DefaultIngestReceiptMaxAge is the global automatic-cleanup retention window.
const DefaultIngestReceiptMaxAge = 12 * time.Hour

// MaxIngestReceiptMaxAgeSeconds prevents seconds-to-duration overflow.
const MaxIngestReceiptMaxAgeSeconds = int64(1<<63-1) / int64(time.Second)

func validateIngestReceiptMaxAgeSeconds(seconds int64) error {
	if seconds < 0 || seconds > MaxIngestReceiptMaxAgeSeconds {
		return fmt.Errorf("ingest_receipt_max_age_seconds must be between 0 and %d", MaxIngestReceiptMaxAgeSeconds)
	}
	return nil
}

type ingestGCReport struct {
	deadLetters, receipts int
	keys                  []string
}

// Both policies share the existing bounded, resumable ingest-prefix traversal.
// A successful receipt is expired only after its persisted completion time;
// object mtime and replay time must never shorten or renew that window.
func (s *TenantStore) cleanupIngestRecordsLocked(ctx context.Context, tenantID string, options GCOptions, checkpoint *gcCheckpointRunner) (report ingestGCReport, err error) {
	prefix := s.tenantObjectPrefix(tenantID) + "ingest/"
	objects, next, skip, err := checkpoint.listPage(ctx, s.Objects, prefix)
	if err != nil || skip {
		return report, err
	}
	now := mutationTime(ctx)
	receiptCutoff := now.Add(-options.IngestReceiptMaxAge)
	deadLetterCutoff := now.Add(-options.DeadLetterMaxAge)
	var collectorHistory gcCollectorHistory
	files := s.localFileStore()
	canBatchPacked := files != nil && !s.ReplicationMode && !files.replicatedWrites.Load() && !IsReplicatedContext(ctx) && !options.DryRun
	var packedDatabase string
	var packedBatch []packedReceiptDeleteItem
	flushPackedBatch := func() error {
		if len(packedBatch) == 0 {
			return nil
		}
		items := packedBatch
		packedBatch = nil
		deleted, conflicts, batchErr := files.deletePackedReceiptsBatch(ctx, packedDatabase, items)
		if batchErr != nil {
			for _, item := range items {
				checkpoint.checkpoint.FailedKeys = append(checkpoint.checkpoint.FailedKeys, item.key)
			}
			return batchErr
		}
		for _, conflictKey := range conflicts {
			checkpoint.deferRecheck(conflictKey)
		}
		for _, deletedKey := range deleted {
			checkpoint.checkpoint.Deleted++
			checkpoint.recordObject(deletedKey, "deleted")
			checkpoint.checkpoint.DeletedKeys = append(checkpoint.checkpoint.DeletedKeys, deletedKey)
			report.receipts++
			report.keys = append(report.keys, deletedKey)
		}
		if checkpoint.limitReached() {
			checkpoint.pause()
		}
		return objectContextErr(ctx)
	}
	for _, object := range objects {
		if err := checkpoint.visit(object); err != nil {
			if flushErr := flushPackedBatch(); flushErr != nil {
				return report, flushErr
			}
			return report, err
		}
		if !strings.HasSuffix(object.Key, ".parquet") {
			continue
		}
		if options.IngestReceiptMaxAge > 0 && isIngestReceiptKey(prefix, object.Key) {
			read, err := s.readIngestReceiptForGC(ctx, tenantID, object.Key, receiptCutoff, options, checkpoint)
			if errors.Is(err, ErrNotFound) {
				continue
			}
			if err != nil {
				_ = flushPackedBatch()
				return report, err
			}
			if read.invalid {
				checkpoint.recordObject(object.Key, "kept_validation")
				continue
			}
			if read.retained {
				continue
			}
			record, meta := read.record, read.meta
			if !s.expiredSuccessfulIngestReceipt(tenantID, object.Key, record, receiptCutoff) {
				continue
			}
			keep, err := collectorHistory.required(ctx, s, tenantID, object.Key, record)
			if err != nil {
				_ = flushPackedBatch()
				return report, err
			}
			if keep {
				checkpoint.recordObject(object.Key, "kept_collector_history")
				continue
			}
			if s.ingestReceiptInUse(tenantID, record.Request) || options.pendingReceipts.inUse(tenantID, record.Request) {
				checkpoint.deferRecheck(object.Key)
				continue
			}
			if canBatchPacked && meta.ETag != "" {
				if dbKey, packedOnly := files.isPackedOnlyReceipt(object.Key); packedOnly {
					if checkpoint.checkpoint.Paused {
						if flushErr := flushPackedBatch(); flushErr != nil {
							return report, flushErr
						}
						return report, errGCPaused
					}
					if checkpoint.checkpoint.Cursor != "" && checkpoint.comparePositions(object.Key, checkpoint.checkpoint.Cursor) <= 0 {
						checkpoint.checkpoint.SkippedByCursor++
						continue
					}
					if checkpoint.options.MaxDeletes > 0 && checkpoint.checkpoint.Deleted+checkpoint.checkpoint.Planned+len(packedBatch) >= checkpoint.options.MaxDeletes {
						if flushErr := flushPackedBatch(); flushErr != nil {
							return report, flushErr
						}
						checkpoint.pause()
						return report, errGCPaused
					}
					checkpoint.checkpoint.ScannedKeys++
					checkpoint.checkpoint.LastKey = object.Key
					if checkpoint.deferPinnedKey(object.Key) {
						continue
					}
					if packedDatabase != "" && packedDatabase != dbKey {
						if flushErr := flushPackedBatch(); flushErr != nil {
							return report, flushErr
						}
					}
					packedDatabase = dbKey
					packedBatch = append(packedBatch, packedReceiptDeleteItem{key: object.Key, etag: meta.ETag})
					if checkpoint.options.MaxDeletes > 0 && checkpoint.checkpoint.Deleted+checkpoint.checkpoint.Planned+len(packedBatch) >= checkpoint.options.MaxDeletes {
						if flushErr := flushPackedBatch(); flushErr != nil {
							return report, flushErr
						}
					}
					continue
				}
			}
			if flushErr := flushPackedBatch(); flushErr != nil {
				return report, flushErr
			}
			removed, err := checkpoint.deleteKeyIfMatch(ctx, s.Objects, object.Key, meta.ETag)
			if err != nil {
				return report, err
			}
			if removed {
				report.receipts++
				report.keys = append(report.keys, object.Key)
			}
			continue
		}
		if options.DeadLetterMaxAge <= 0 || !strings.Contains(object.Key, "/deadletters/") {
			continue
		}
		if flushErr := flushPackedBatch(); flushErr != nil {
			return report, flushErr
		}
		data, err := s.Objects.Get(ctx, object.Key)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return report, err
		}
		if !isParquetBytes(data) {
			continue
		}
		letter, err := decodeParquetDeadLetter(ctx, data)
		if err != nil {
			continue
		}
		updated := letter.UpdatedAt
		if updated.IsZero() {
			updated = letter.CreatedAt
		}
		if updated.IsZero() || updated.After(deadLetterCutoff) {
			continue
		}
		removed, err := checkpoint.deleteKey(ctx, s.Objects, object.Key)
		if err != nil {
			return report, err
		}
		if removed {
			report.deadLetters++
			report.keys = append(report.keys, object.Key)
		}
	}
	if err := flushPackedBatch(); err != nil {
		return report, err
	}
	if err := checkpoint.pauseAfterPage(next); err != nil {
		return report, err
	}
	return report, nil
}

func isIngestReceiptKey(prefix, key string) bool {
	if !strings.HasPrefix(key, prefix) {
		return false
	}
	parts := strings.Split(strings.TrimPrefix(key, prefix), "/")
	return (len(parts) == 3 || len(parts) == 4) && (parts[1] == "batches" || parts[1] == "idempotency")
}

func (s *TenantStore) expiredSuccessfulIngestReceipt(tenantID, key string, record IngestBatchRecord, cutoff time.Time) bool {
	if record.TenantID != tenantID || record.FinishedAt.IsZero() || !record.FinishedAt.Before(cutoff) ||
		record.FinishedAt.Before(record.StartedAt) || record.Result.Failed != 0 || record.Result.ErrorCode != "" || len(record.Result.Failures) != 0 ||
		record.Request.BatchID == "" || record.Request.BatchID != record.Result.BatchID || record.Request.Source == "" || record.Request.CollectorID == "" {
		return false
	}
	if err := ValidateIngestStorageIdentifiers(record.Request); err != nil {
		return false
	}
	if key == s.ingestBatchKey(tenantID, record.Request.Source, record.Request.CollectorID, record.Result.BatchID) ||
		key == s.legacyIngestBatchKey(tenantID, record.Request.Source, record.Result.BatchID) {
		return true
	}
	return record.Request.IdempotencyKey != "" &&
		(key == s.ingestIdempotencyKey(tenantID, record.Request.Source, record.Request.CollectorID, record.Request.IdempotencyKey) ||
			key == s.legacyIngestIdempotencyKey(tenantID, record.Request.Source, record.Request.IdempotencyKey))
}

// Canonical batches supply the cursor and cumulative totals until the collector
// has a durable status. Adjacent batches of one collector share a single read.
type gcCollectorHistory struct {
	key    string
	status CollectorStatus
}

func (h *gcCollectorHistory) required(ctx context.Context, store *TenantStore, tenant, key string, record IngestBatchRecord) (bool, error) {
	req := record.Request
	if key != store.ingestBatchKey(tenant, req.Source, req.CollectorID, req.BatchID) {
		return false, nil
	}
	statusKey := store.collectorStatusKey(tenant, req.Source, req.CollectorID)
	if h.key != statusKey {
		status, _, err := store.loadCollectorStatusWithMeta(ctx, tenant, req.Source, req.CollectorID)
		if err != nil {
			return true, err
		}
		h.key, h.status = statusKey, status
	}
	if h.status.LastBatchID == "" || h.status.LastVersion < record.Result.Version || h.status.LastFinishedAt.Before(record.FinishedAt) {
		return true, nil
	}
	// Logical no-ops can share both a commit version and a replicated timestamp.
	// In that tie only the batch explicitly named by the checkpoint is proven.
	return h.status.LastVersion == record.Result.Version && h.status.LastFinishedAt.Equal(record.FinishedAt) &&
		h.status.LastBatchID != record.Result.BatchID, nil
}

func (s *TenantStore) validatePreparedIngestReceiptDeletion(ctx context.Context, tenantID, key string, task Task, history *gcCollectorHistory, pending *PendingIngestReceipts) error {
	maxAge := gcOptionsFromTask(task.Params).IngestReceiptMaxAge
	if maxAge <= 0 {
		return fmt.Errorf("%w: receipt deletion requires a positive retention", ErrConflict)
	}
	record, _, err := s.loadIngestRecordWithMeta(ctx, key)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if !s.expiredSuccessfulIngestReceipt(tenantID, key, record, task.StartedAt.Add(-maxAge)) || s.ingestReceiptInUse(tenantID, record.Request) || pending.inUse(tenantID, record.Request) {
		return fmt.Errorf("%w: ingest receipt changed during maintenance preparation", ErrConflict)
	}
	keep, err := history.required(ctx, s, tenantID, key, record)
	if err != nil {
		return err
	}
	if keep {
		return fmt.Errorf("prepared GC would delete collector history %q", key)
	}
	return nil
}

// The WAL service installs this guard after recovery, before background GC is
// started. Keep receipts needed by accepted/prepared/retrying WAL operations.
func (s *TenantStore) setIngestReceiptGCGuard(guard func(string, IngestRequest) bool) {
	s.ingestReceiptMu.Lock()
	s.ingestReceiptGuard = guard
	s.ingestReceiptMu.Unlock()
}

func (s *TenantStore) ingestReceiptInUse(tenantID string, request IngestRequest) bool {
	s.ingestReceiptMu.RLock()
	guard := s.ingestReceiptGuard
	s.ingestReceiptMu.RUnlock()
	return guard != nil && guard(tenantID, request)
}
