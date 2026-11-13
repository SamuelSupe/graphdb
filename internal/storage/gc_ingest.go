package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// DefaultIngestReceiptMaxAge is the global automatic-cleanup retention window.
const DefaultIngestReceiptMaxAge = 36 * time.Hour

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
	for _, object := range objects {
		if err := checkpoint.visit(object); err != nil {
			return report, err
		}
		if !strings.HasSuffix(object.Key, ".parquet") {
			continue
		}
		if options.IngestReceiptMaxAge > 0 && isIngestReceiptKey(prefix, object.Key) {
			data, meta, err := s.Objects.GetWithMeta(withExpectedObjectNotFound(ctx), object.Key)
			if errors.Is(err, ErrNotFound) {
				continue
			}
			if err != nil {
				return report, err
			}
			if !isParquetBytes(data) {
				checkpoint.recordObject(object.Key, "kept_validation")
				continue
			}
			record, retained, err := decodeParquetIngestRecordForGC(ctx, data, receiptCutoff)
			if err != nil {
				if ctx.Err() != nil {
					return report, ctx.Err()
				}
				// Unknown/corrupt payloads have not been proven safe to delete.
				checkpoint.recordObject(object.Key, "kept_validation")
				continue
			}
			if retained {
				continue
			}
			if !s.expiredSuccessfulIngestReceipt(tenantID, object.Key, record, receiptCutoff) {
				continue
			}
			if s.ingestReceiptInUse(tenantID, record.Request) {
				checkpoint.deferRecheck(object.Key)
				continue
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

func (s *TenantStore) validatePreparedIngestReceiptDeletion(ctx context.Context, tenantID, key string, task Task) error {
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
	if !s.expiredSuccessfulIngestReceipt(tenantID, key, record, task.StartedAt.Add(-maxAge)) || s.ingestReceiptInUse(tenantID, record.Request) {
		return fmt.Errorf("%w: ingest receipt changed during maintenance preparation", ErrConflict)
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
