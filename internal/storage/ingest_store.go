package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/SamuelSupe/graphdb/v3/internal/storage/codec"
)

const ingestRecordProbeConcurrency = 4

type ingestRecordLookupCandidate struct {
	key         string
	idempotency bool
}

type ingestRecordKeyProbe struct {
	mayExist bool
	err      error
}

// CaptureIngestWALGeneration returns the current tenant generation that a
// local WAL acceptance must remain bound to until terminalization.
func (s *TenantStore) CaptureIngestWALGeneration(ctx context.Context, tenantID string) (int64, error) {
	return s.writerLocalGeneration(ctx, tenantID)
}

func (s *TenantStore) GetIngestBatch(ctx context.Context, tenantID string, source string, collectorID string, batchID string) (IngestBatchRecord, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return IngestBatchRecord{}, err
	}
	source = strings.TrimSpace(source)
	collectorID = strings.TrimSpace(collectorID)
	batchID = strings.TrimSpace(batchID)
	if source == "" || collectorID == "" || batchID == "" {
		return IngestBatchRecord{}, fmt.Errorf("source, collector_id, and batch_id are required")
	}
	keys := []string{
		s.ingestBatchKey(tenantID, source, collectorID, batchID),
		s.legacyIngestBatchKey(tenantID, source, batchID),
	}
	for _, key := range keys {
		record, _, err := s.loadIngestRecordWithMeta(ctx, key)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return IngestBatchRecord{}, err
		}
		if (record.TenantID == "" || record.TenantID == tenantID) &&
			record.Request.Source == source &&
			record.Request.CollectorID == collectorID &&
			record.Result.BatchID == batchID {
			return record, nil
		}
	}
	return IngestBatchRecord{}, ErrNotFound
}

func (s *TenantStore) loadIngestRecord(ctx context.Context, tenantID string, request IngestRequest) (IngestBatchRecord, bool, error) {
	lookup := s.lookupIngestReceipt(ctx, tenantID, request)
	return lookup.record, lookup.found, lookup.err
}

func (s *TenantStore) lookupIngestReceipt(ctx context.Context, tenantID string, request IngestRequest) ingestRecordLookup {
	if s.s3ReceiptDirectories {
		s.prepareReceiptDirectory(ctx, tenantID, request)
	}
	return s.loadIngestRecordWithProbeLimit(ctx, tenantID, request, ingestRecordProbeConcurrency)
}

type ingestRecordLookup struct {
	key    string
	record IngestBatchRecord
	found  bool
	err    error
}

// Receipt reads are independent until publication. Keep at most one window of
// decoded records live and share its I/O budget with the legacy-key probes.
// Callers consume errors, repair replays and build commits in WAL order.
func (s *TenantStore) lookupIngestReceipts(ctx context.Context, tenantID string, entries []IngestBatchEntry) []ingestRecordLookup {
	count := min(len(entries), ingestRecordProbeConcurrency)
	lookups := make([]ingestRecordLookup, count)
	if count == 1 {
		lookups[0] = s.lookupIngestReceipt(ctx, tenantID, entries[0].Request)
		return lookups
	}
	if s.s3ReceiptDirectories {
		s.prepareReceiptDirectory(ctx, tenantID, entries[0].Request)
	}
	var group sync.WaitGroup
	for i := range count {
		group.Go(func() {
			lookups[i] = s.loadIngestRecordWithProbeLimit(
				ctx, tenantID, entries[i].Request, ingestRecordProbeConcurrency/count,
			)
		})
	}
	group.Wait()
	return lookups
}

func (s *TenantStore) ingestReceiptCandidates(tenantID string, request IngestRequest) []ingestRecordLookupCandidate {
	candidates := make([]ingestRecordLookupCandidate, 0, 6)
	if request.IdempotencyKey != "" {
		candidates = append(candidates,
			ingestRecordLookupCandidate{
				key:         s.ingestIdempotencyKey(tenantID, request.Source, request.CollectorID, request.IdempotencyKey),
				idempotency: true,
			},
			ingestRecordLookupCandidate{
				key:         s.legacyIngestIdempotencyKey(tenantID, request.Source, request.IdempotencyKey),
				idempotency: true,
			},
		)
		if request.BatchID != request.IdempotencyKey {
			candidates = append(candidates,
				ingestRecordLookupCandidate{
					key:         s.ingestBatchKey(tenantID, request.Source, request.CollectorID, request.IdempotencyKey),
					idempotency: true,
				},
				ingestRecordLookupCandidate{
					key:         s.legacyIngestBatchKey(tenantID, request.Source, request.IdempotencyKey),
					idempotency: true,
				},
			)
		}
	}
	if request.BatchID != "" {
		candidates = append(candidates,
			ingestRecordLookupCandidate{
				key: s.ingestBatchKey(tenantID, request.Source, request.CollectorID, request.BatchID),
			},
			ingestRecordLookupCandidate{
				key: s.legacyIngestBatchKey(tenantID, request.Source, request.BatchID),
			},
		)
	}
	return candidates
}

func (s *TenantStore) loadIngestRecordWithProbeLimit(ctx context.Context, tenantID string, request IngestRequest, limit int) ingestRecordLookup {
	candidates := s.ingestReceiptCandidates(tenantID, request)
	if s.s3ReceiptDirectories && len(candidates) > 0 {
		candidates = s.filterIngestReceiptCandidates(ctx, tenantID, request, candidates)
	}
	if len(candidates) == 0 {
		return ingestRecordLookup{}
	}

	// When both keys coincide, saveIngestBatchRecord stores only the batch
	// object. Probe the usually absent idempotency key alongside the other
	// keys, but still resolve any pre-existing alias first. A distinct primary
	// keeps its single-key replay fast path.
	if request.IdempotencyKey == "" || request.IdempotencyKey != request.BatchID || limit == 1 {
		record, ok, err := s.loadIngestRecordCandidate(ctx, tenantID, candidates[0], request, false)
		if err != nil || ok {
			return ingestRecordLookup{key: candidates[0].key, record: record, found: ok, err: err}
		}
		candidates = candidates[1:]
	}
	probes := s.probeIngestRecordKeys(ctx, candidates, limit)
	for i, candidate := range candidates {
		probe := probes[i]
		if probe.err != nil {
			return ingestRecordLookup{err: probe.err}
		}
		if !probe.mayExist {
			continue
		}
		record, ok, err := s.loadIngestRecordCandidate(
			ctx, tenantID, candidate, request, true,
		)
		if err != nil || ok {
			return ingestRecordLookup{key: candidate.key, record: record, found: ok, err: err}
		}
	}
	return ingestRecordLookup{}
}

func (s *TenantStore) probeIngestRecordKeys(ctx context.Context, candidates []ingestRecordLookupCandidate, limit int) []ingestRecordKeyProbe {
	probes := make([]ingestRecordKeyProbe, len(candidates))
	workers := min(limit, len(candidates))
	if workers <= 1 {
		for i, candidate := range candidates {
			probes[i].mayExist, probes[i].err = s.objectKeyMayExist(ctx, candidate.key)
		}
		return probes
	}
	jobs := make(chan int, len(candidates))
	for i := range candidates {
		jobs <- i
	}
	close(jobs)

	var wait sync.WaitGroup
	wait.Add(workers)
	for range workers {
		go func() {
			defer wait.Done()
			for i := range jobs {
				probes[i].mayExist, probes[i].err =
					s.objectKeyMayExist(ctx, candidates[i].key)
			}
		}()
	}
	wait.Wait()
	return probes
}

func (s *TenantStore) loadIngestRecordCandidate(
	ctx context.Context,
	tenantID string,
	candidate ingestRecordLookupCandidate,
	request IngestRequest,
	knownToExist bool,
) (IngestBatchRecord, bool, error) {
	if candidate.idempotency {
		return s.loadMatchingIngestIdempotencyRecord(
			ctx, tenantID, candidate.key, request, knownToExist,
		)
	}
	return s.loadMatchingIngestRecord(
		ctx, tenantID, candidate.key, request, knownToExist,
	)
}

func (s *TenantStore) loadMatchingIngestRecord(ctx context.Context, tenantID string, key string, request IngestRequest, knownToExist bool) (IngestBatchRecord, bool, error) {
	if !knownToExist {
		mayExist, err := s.objectKeyMayExist(ctx, key)
		if err != nil {
			return IngestBatchRecord{}, false, err
		}
		if !mayExist {
			return IngestBatchRecord{}, false, nil
		}
	}
	record, _, err := s.loadIngestRecordWithMeta(withExpectedObjectNotFound(ctx), key)
	if errors.Is(err, ErrNotFound) {
		return IngestBatchRecord{}, false, nil
	}
	if err != nil {
		return IngestBatchRecord{}, false, err
	}
	if !ingestRecordMatchesBatchIdentity(record, tenantID, request) {
		return IngestBatchRecord{}, false, nil
	}
	if !ingestRecordRequestEqual(record.Request, request) {
		return IngestBatchRecord{}, false, fmt.Errorf(
			"%w: ingest record conflict for source %q collector %q batch %q idempotency %q: stored request differs from incoming request",
			ErrIngestIdentityConflict,
			request.Source,
			request.CollectorID,
			request.BatchID,
			request.IdempotencyKey,
		)
	}
	return record, true, nil
}

func (s *TenantStore) loadMatchingIngestIdempotencyRecord(ctx context.Context, tenantID string, key string, request IngestRequest, knownToExist bool) (IngestBatchRecord, bool, error) {
	if !knownToExist {
		mayExist, err := s.objectKeyMayExist(ctx, key)
		if err != nil {
			return IngestBatchRecord{}, false, err
		}
		if !mayExist {
			return IngestBatchRecord{}, false, nil
		}
	}
	record, _, err := s.loadIngestRecordWithMeta(withExpectedObjectNotFound(ctx), key)
	if errors.Is(err, ErrNotFound) {
		return IngestBatchRecord{}, false, nil
	}
	if err != nil {
		return IngestBatchRecord{}, false, err
	}
	if !ingestRecordMatchesIdempotencyIdentity(record, tenantID, request) {
		return IngestBatchRecord{}, false, nil
	}
	if !ingestRecordRequestEqualIgnoringBatch(record.Request, request) {
		return IngestBatchRecord{}, false, fmt.Errorf(
			"%w: ingest record conflict for source %q collector %q batch %q idempotency %q: stored request differs from incoming request",
			ErrIngestIdentityConflict,
			request.Source,
			request.CollectorID,
			request.BatchID,
			request.IdempotencyKey,
		)
	}
	return record, true, nil
}

// Direct writes can leave just one receipt after a failed or ambiguous PUT.
// Copy only a scoped original to its own sibling. A replay with a different
// batch ID must not create a receipt for that new ID or extend retention.
func (s *TenantStore) repairReceiptPair(ctx context.Context, tenantID string, receipt ingestRecordLookup) error {
	record := receipt.record
	r := record.Request
	if !s.s3IngestOptimizations || record.ReplicatedReceipt != nil ||
		record.TenantID != tenantID || !hasReceiptAlias(r) || r.BatchID == "" || r.BatchID != record.Result.BatchID {
		return nil
	}
	batch := s.ingestBatchKey(tenantID, r.Source, r.CollectorID, r.BatchID)
	alias := s.ingestIdempotencyKey(tenantID, r.Source, r.CollectorID, r.IdempotencyKey)
	var other string
	switch receipt.key {
	case batch:
		other = alias
	case alias:
		other = batch
	default:
		return nil // Legacy unscoped receipts remain read-only.
	}
	exists, err := objectExists(withExpectedObjectNotFound(ctx), s.Objects, other)
	if err != nil || exists {
		return err
	}
	data, err := encodeIngestReceipt(ctx, record, true)
	if err != nil {
		return err
	}
	meta, err := s.putTenantConditionalIfBound(ctx, tenantID, other, data, PutCondition{IfNoneMatch: true})
	if err != nil {
		return err
	}
	s.markObjectKeyCached(other)
	s.rememberPublishedReceipt(tenantID, other, meta, record.FinishedAt)
	if cache := FindWriterObjectCache(s.Objects); cache != nil {
		cache.rememberReceiptStatus(other, data, record)
	}
	return nil
}

func (s *TenantStore) repairIngestMetadataAfterSkip(ctx context.Context, tenantID string, receipt ingestRecordLookup, saveFailures bool) error {
	if err := s.repairReceiptPair(ctx, tenantID, receipt); err != nil {
		return fmt.Errorf("repair ingest receipts: %w", err)
	}
	record := receipt.record
	var metadataErr error

	if err := s.repairCollectorStatusAfterSkip(ctx, tenantID, record); err != nil {
		metadataErr = errors.Join(metadataErr, fmt.Errorf("save collector status: %w", err))
	}

	if saveFailures && record.Result.Failed > 0 {
		if err := s.ensureDeadLetterAfterSkip(ctx, tenantID, record.Request, record.Result); err != nil {
			metadataErr = errors.Join(metadataErr, fmt.Errorf("save dead letter: %w", err))
		}
	}
	return metadataErr
}

func (s *TenantStore) saveIngestBatch(ctx context.Context, tenantID string, record IngestBatchRecord) error {
	_, err := s.saveIngestBatchRecord(ctx, tenantID, record)
	return err
}

func (s *TenantStore) saveIngestBatchRecord(ctx context.Context, tenantID string, record IngestBatchRecord) (bool, error) {
	record.TenantID = tenantID
	record.Result = canonicalStoredIngestResult(record.Result)
	data, err := encodeIngestReceipt(ctx, record, s.s3IngestOptimizations)
	if err != nil {
		if record.Request.IdempotencyKey != "" &&
			record.Request.IdempotencyKey != record.Result.BatchID {
			return false, fmt.Errorf("save idempotency record: %w", err)
		}
		return false, fmt.Errorf("save batch record: %w", err)
	}

	batchKey := s.ingestBatchKey(tenantID, record.Request.Source, record.Request.CollectorID, record.Result.BatchID)
	if record.Request.IdempotencyKey == "" || record.Request.IdempotencyKey == record.Result.BatchID {
		stored, err := s.saveEncodedIngestRecord(ctx, tenantID, batchKey, data, record)
		if err != nil {
			return false, fmt.Errorf("save batch record: %w", err)
		}
		return stored, nil
	}

	idempotencyKey := s.ingestIdempotencyKey(tenantID, record.Request.Source, record.Request.CollectorID, record.Request.IdempotencyKey)
	var (
		idempotencyErr error
		batchErr       error
		batchStored    bool
		wait           sync.WaitGroup
	)
	wait.Add(2)
	go func() {
		defer wait.Done()
		_, idempotencyErr = s.saveEncodedIngestRecord(ctx, tenantID, idempotencyKey, data, record)
	}()
	go func() {
		defer wait.Done()
		batchStored, batchErr = s.saveEncodedIngestRecord(ctx, tenantID, batchKey, data, record)
	}()
	wait.Wait()

	var result error
	if idempotencyErr != nil {
		result = errors.Join(result, fmt.Errorf("save idempotency record: %w", idempotencyErr))
	}
	if batchErr != nil {
		result = errors.Join(result, fmt.Errorf("save batch record: %w", batchErr))
	}
	return batchStored, result
}

// The bool proves that this write, or an equivalent prior write, stores the
// receipt of the same HA acceptance. A storage-only replay can still succeed.
func (s *TenantStore) saveEncodedIngestRecord(ctx context.Context, tenantID string, key string, data []byte, record IngestBatchRecord) (bool, error) {
	meta, err := s.putTenantConditionalIfBound(ctx, tenantID, key, data, PutCondition{IfNoneMatch: true})
	if err == nil {
		s.markObjectKeyCached(key)
		s.rememberPublishedReceipt(tenantID, key, meta, record.FinishedAt)
		return true, nil
	}
	if !errors.Is(err, ErrConflict) {
		return false, err
	}
	return s.resolveIngestRecordConflict(ctx, tenantID, key, data, record)
}

func (s *TenantStore) resolveIngestRecordConflict(ctx context.Context, tenantID, key string, data []byte, record IngestBatchRecord) (bool, error) {
	existing, meta, err := s.loadIngestRecordWithMeta(ctx, key)
	if errors.Is(err, ErrNotFound) {
		created, retryErr := s.putTenantConditionalIfBound(ctx, tenantID, key, data, PutCondition{IfNoneMatch: true})
		if retryErr == nil {
			s.markObjectKeyCached(key)
			s.rememberPublishedReceipt(tenantID, key, created, record.FinishedAt)
		}
		return retryErr == nil, retryErr
	}
	if err != nil {
		return false, fmt.Errorf("%w: existing ingest record is unreadable; repair blocked", err)
	}
	if ingestRecordSameResult(existing, record) {
		exact := record.ReplicatedReceipt != nil && existing.ReplicatedReceipt != nil &&
			*existing.ReplicatedReceipt == *record.ReplicatedReceipt &&
			existing.StartedAt.Equal(record.StartedAt) && existing.FinishedAt.Equal(record.FinishedAt)
		return exact, nil
	}

	if ingestRecordMatchesBatchIdentity(existing, tenantID, record.Request) {
		if !ingestRecordRequestEqual(existing.Request, record.Request) {
			return false, fmt.Errorf(
				"%w: ingest record for source %q collector %q batch %q changed payload",
				ErrIngestIdentityConflict,
				record.Request.Source,
				record.Request.CollectorID,
				record.Request.BatchID,
			)
		}
		return false, fmt.Errorf("%w: ingest record for source %q collector %q batch %q idempotency %q changed while publishing", ErrConflict, record.Request.Source, record.Request.CollectorID, record.Request.BatchID, record.Request.IdempotencyKey)
	}
	if ingestRecordMatchesIdempotencyIdentity(existing, tenantID, record.Request) {
		if !ingestRecordRequestEqualIgnoringBatch(existing.Request, record.Request) {
			return false, fmt.Errorf(
				"%w: ingest record for source %q collector %q idempotency %q changed payload",
				ErrIngestIdentityConflict,
				record.Request.Source,
				record.Request.CollectorID,
				record.Request.IdempotencyKey,
			)
		}
		return false, fmt.Errorf("%w: ingest record for source %q collector %q batch %q idempotency %q changed while publishing", ErrConflict, record.Request.Source, record.Request.CollectorID, record.Request.BatchID, record.Request.IdempotencyKey)
	}
	_, err = s.putTenantConditionalIfBound(ctx, tenantID, key, data, PutCondition{IfMatch: meta.ETag})
	if err == nil {
		s.markObjectKeyCached(key)
	}
	if errors.Is(err, ErrConflict) {
		return false, fmt.Errorf("%w: ingest record changed while repairing mismatched metadata", ErrConflict)
	}
	return err == nil, err
}

func (s *TenantStore) loadIngestRecordWithMeta(ctx context.Context, key string) (IngestBatchRecord, ObjectMeta, error) {
	record, meta, _, err := s.loadIngestRecordWithBeforeImage(ctx, key)
	return record, meta, err
}

func (s *TenantStore) loadIngestRecordWithBeforeImage(ctx context.Context, key string) (IngestBatchRecord, ObjectMeta, []byte, error) {
	data, meta, err := s.Objects.GetWithMeta(ctx, key)
	if err != nil {
		return IngestBatchRecord{}, meta, nil, err
	}
	if !isParquetBytes(data) {
		return IngestBatchRecord{}, meta, nil, fmt.Errorf("unsupported ingest record %q: only parquet ingest records are readable", key)
	}
	record, err := decodeParquetIngestRecord(ctx, data)
	if err != nil {
		return IngestBatchRecord{}, meta, nil, err
	}
	return record, meta, data, nil
}

func ingestRecordSameResult(stored IngestBatchRecord, incoming IngestBatchRecord) bool {
	return ingestRecordRequestEqual(stored.Request, incoming.Request) &&
		storedIngestResultsEqual(stored.Result, incoming.Result)
}

func canonicalStoredIngestResult(result IngestResult) IngestResult {
	if result.SkipReason == IngestSkipReasonIdempotentReplay {
		result.Skipped = false
		result.SkipReason = ""
	}
	return result
}

func ingestRecordMatchesRequest(record IngestBatchRecord, tenantID string, request IngestRequest) bool {
	return ingestRecordMatchesIdentity(record, tenantID, request) && ingestRecordRequestEqual(record.Request, request)
}

func ingestRecordMatchesIdentity(record IngestBatchRecord, tenantID string, request IngestRequest) bool {
	return ingestRecordMatchesBatchIdentity(record, tenantID, request) &&
		record.Request.IdempotencyKey == request.IdempotencyKey
}

func ingestRecordMatchesBatchIdentity(record IngestBatchRecord, tenantID string, request IngestRequest) bool {
	return (record.TenantID == "" || record.TenantID == tenantID) &&
		record.Request.Source == request.Source &&
		record.Request.CollectorID == request.CollectorID &&
		record.Request.BatchID == request.BatchID &&
		record.Result.BatchID == request.BatchID
}

func ingestRecordMatchesIdempotencyIdentity(record IngestBatchRecord, tenantID string, request IngestRequest) bool {
	return request.IdempotencyKey != "" &&
		(record.TenantID == "" || record.TenantID == tenantID) &&
		record.Request.Source == request.Source &&
		record.Request.CollectorID == request.CollectorID &&
		record.Request.IdempotencyKey == request.IdempotencyKey &&
		record.Result.BatchID == record.Request.BatchID
}

func ingestRecordRequestEqual(stored IngestRequest, incoming IngestRequest) bool {
	if stored.FailureMode == "" {
		stored.FailureMode = IngestFailureModeBestEffort
	}
	if incoming.FailureMode == "" {
		incoming.FailureMode = IngestFailureModeBestEffort
	}
	// Parquet stores typed entity and edge timestamps in UTC. Compare the
	// same representation when replaying the original accepted request.
	storedJSON, err := json.Marshal(codec.IngestRequestTimesUTC(stored))
	if err != nil {
		return false
	}
	incomingJSON, err := json.Marshal(codec.IngestRequestTimesUTC(incoming))
	if err != nil {
		return false
	}
	return bytes.Equal(storedJSON, incomingJSON)
}

func ingestRecordRequestEqualIgnoringBatch(stored IngestRequest, incoming IngestRequest) bool {
	stored.BatchID = ""
	incoming.BatchID = ""
	return ingestRecordRequestEqual(stored, incoming)
}

func storedIngestResultsEqual(stored, incoming IngestResult) bool {
	stored = canonicalStoredIngestResult(stored)
	incoming = canonicalStoredIngestResult(incoming)
	stored.SkipReason = ""
	incoming.SkipReason = ""
	storedResult, err := json.Marshal(stored)
	if err != nil {
		return false
	}
	incomingResult, err := json.Marshal(incoming)
	if err != nil {
		return false
	}
	return bytes.Equal(storedResult, incomingResult)
}
