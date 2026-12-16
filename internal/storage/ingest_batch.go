package storage

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/admission"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/ingest"
	"go.opentelemetry.io/otel/attribute"
)

type ingestBatchCandidate struct {
	index             int
	request           IngestRequest
	started           time.Time
	result            IngestResult
	appliedIndices    []int
	mutations         graph.Mutations
	policyReport      graph.ApplyReport
	relationSchema    RelationSchemaCatalog
	schemaMeta        ObjectMeta
	commit            graph.Commit
	report            graph.ApplyReport
	changed           bool
	metadataOnly      bool
	skipMetadata      bool
	replicatedReceipt *ReplicatedIngestReceipt
	receiptStored     bool
	recoveredReceipt  *time.Time
	resultManifest    Manifest
	prepared          bool
	preparedPlan      *IngestPreparedRequest
	reservation       *directCommitReservation
	batchReservation  *directCommitReservation
	casMerged         bool
}

func ingestBatchAcceptedGeneration(entries []IngestBatchEntry) (int64, error) {
	expected := normalizedIngestAcceptedGeneration(entries[0])
	for _, entry := range entries[1:] {
		generation := normalizedIngestAcceptedGeneration(entry)
		if generation != expected {
			return 0, fmt.Errorf("%w: mixed accepted tenant generations", ErrIngestRepairRequired)
		}
	}
	return expected, nil
}

func normalizedIngestAcceptedGeneration(entry IngestBatchEntry) int64 {
	if entry.AcceptedGeneration != 0 {
		return entry.AcceptedGeneration
	}
	if entry.Prepared != nil && entry.Prepared.BaseGeneration > 0 {
		return entry.Prepared.BaseGeneration
	}
	return 0
}

// IngestDurableBatch flushes one tenant queue under one tenant lock. Each
// request keeps its own logical commit and result while changed commits share a
// commit segment and one manifest publication. New requests must have unique
// batch IDs and unique nonempty idempotency keys per source and collector.
func (s *TenantStore) IngestDurableBatch(ctx context.Context, tenantID string, entries []IngestBatchEntry) ([]IngestResult, error) {
	return s.IngestDurableBatchWithHooks(ctx, tenantID, entries, IngestBatchHooks{})
}

func (s *TenantStore) IngestDurableBatchWithHooks(
	ctx context.Context,
	tenantID string,
	entries []IngestBatchEntry,
	hooks IngestBatchHooks,
) ([]IngestResult, error) {
	return s.ingestDurableBatchWithHooks(ctx, tenantID, entries, hooks, true)
}

func (s *TenantStore) ingestDurableBatchWithHooks(
	ctx context.Context,
	tenantID string,
	entries []IngestBatchEntry,
	hooks IngestBatchHooks,
	saveFailures bool,
) (results []IngestResult, err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.ingest.batch",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.ingest.batch.requests", len(entries)),
	)
	defer func() { endStorageSpan(span, err) }()
	if len(entries) == 0 {
		return nil, nil
	}
	if err := ValidateTenantID(tenantID); err != nil {
		return nil, err
	}

	preparedEntries := make([]IngestBatchEntry, len(entries))
	validatePlans := hooks.Prepared != nil
	for index, entry := range entries {
		validatePlans = validatePlans || entry.Prepared != nil
		request, err := ingest.PrepareRequestWithPathValidation(tenantID, entry.Request, entry.Prepared == nil && commitIdentityEncoding(ctx) != 0)
		if err != nil {
			return nil, err
		}
		entry.Request = request
		if entry.AcceptedAt.IsZero() {
			entry.AcceptedAt = mutationTime(ctx)
		}
		preparedEntries[index] = entry
	}
	acceptedGeneration, err := ingestBatchAcceptedGeneration(preparedEntries)
	if err != nil {
		return nil, err
	}

	if err := s.EnsureTenantWritable(ctx, tenantID); err != nil {
		return nil, err
	}
	if err := s.checkAcceptedWALBackpressure(ctx, tenantID, false); err != nil {
		return nil, err
	}
	var batchUnlock, foregroundUnlock func()
	var waitGeneration func() error
	{
		_, viewSpan := startStorageSpan(ctx, "graphdb.storage.ingest.batch.wait_read_view", tenantTraceAttr(tenantID))
		viewCtx, releaseView, err := s.ReadViewContext(ctx, tenantID)
		endStorageSpan(viewSpan, err)
		if err != nil {
			return nil, err
		}
		defer releaseView()
		ctx = viewCtx
		// Orphan recovery and the local flusher can publish to the same tenant.
		// A later batch must not check identities between manifest publication
		// and receipt persistence. Keep unrelated graph writes outside this gate.
		batchUnlock, err = s.lockTenantContext(ctx, "\x00ingest-batch:"+tenantID, true)
		if err != nil {
			return nil, err
		}
		defer batchUnlock()
		_, lockSpan := startStorageSpan(ctx, "graphdb.storage.ingest.batch.lock_tenant", tenantTraceAttr(tenantID))
		unlock, err := s.lockTenantForeground(ctx, tenantID)
		endStorageSpan(lockSpan, err)
		if err != nil {
			return nil, err
		}
		foregroundUnlock = unlock
		defer func() {
			if foregroundUnlock != nil {
				foregroundUnlock()
			}
		}()
		if check, ok := s.beginWALGenerationCheck(ctx, tenantID, acceptedGeneration, preparedEntries); ok {
			waitGeneration = check
			// Even an early planning error must join the read under the lock.
			// A fenced generation takes priority over any speculative result.
			defer func() {
				if generationErr := check(); generationErr != nil {
					results, err = nil, generationErr
				}
			}()
			ctx, err = s.rebindCurrentWriterFence(ctx, tenantID)
		} else {
			if err := s.validateLocalIngestGeneration(ctx, tenantID, acceptedGeneration); err != nil {
				return nil, err
			}
			ctx, err = s.acquireAndBindWriterFence(ctx, tenantID)
		}
		if err != nil {
			return nil, err
		}
		checkCtx := ctx
		if waitGeneration != nil {
			// The speculative phase must never initialize metadata.
			checkCtx = context.WithValue(ctx, tenantMetadataAdmissionKey{}, true)
		}
		if err := s.EnsureTenantWritable(checkCtx, tenantID); err != nil {
			return nil, err
		}
	}
	if err := s.checkAcceptedWALBackpressure(ctx, tenantID, true); err != nil {
		return nil, err
	}
	if waitGeneration == nil {
		if err := s.addTenantToRegistry(ctx, tenantID); err != nil {
			return nil, err
		}
	}

	results = make([]IngestResult, len(preparedEntries))
	candidates := make([]*ingestBatchCandidate, 0, len(preparedEntries))
	var receipts []ingestRecordLookup
	var recovered []*ingestBatchCandidate
	for index, entry := range preparedEntries {
		request := entry.Request
		result, mutations, appliedIndices := ingest.BuildIngestMutations(request)
		result.BatchID = request.BatchID
		result.Cursor = request.Cursor
		candidate := &ingestBatchCandidate{
			index:             index,
			request:           request,
			started:           entry.AcceptedAt,
			result:            result,
			appliedIndices:    appliedIndices,
			mutations:         mutations,
			metadataOnly:      result.Applied == 0,
			replicatedReceipt: entry.ReplicatedReceipt,
		}
		if ingest.IngestRequestAtomic(request) && candidate.result.Failed > 0 {
			ingest.MarkIngestResultFailure(
				&candidate.result,
				request,
				appliedIndices,
				fmt.Errorf("%w: one or more ingest items are invalid", ErrIngestAtomicValidation),
			)
			candidate.mutations = graph.Mutations{}
			candidate.metadataOnly = true
		}

		if len(receipts) == 0 {
			receipts = s.lookupIngestReceipts(ctx, tenantID, preparedEntries[index:])
		}
		receipt := receipts[0]
		receipts = receipts[1:]
		if err := receipt.err; err != nil {
			if errors.Is(err, ErrIngestIdentityConflict) {
				markIngestCandidateFailure(candidate, err)
				candidate.metadataOnly = true
				candidate.skipMetadata = true
				if entry.Prepared != nil {
					if entry.Prepared.Commit != nil || entry.Prepared.Result.BatchID != request.BatchID ||
						entry.Prepared.Result.Failed == 0 || entry.Prepared.Result.Applied != 0 {
						return nil, fmt.Errorf("%w: prepared ingest outcome conflicts with saved identity", ErrIngestRepairRequired)
					}
					// The conflict is already prepared; only its attempt-failure
					// marker or terminal WAL record may still need persistence.
					candidate.preparedPlan = entry.Prepared
					candidate.result = entry.Prepared.Result
				}
				candidates = append(candidates, candidate)
				continue
			}
			return nil, err
		} else if receipt.found {
			// Replaying an existing receipt may repair collector metadata.
			if waitGeneration != nil {
				if err := waitGeneration(); err != nil {
					return nil, err
				}
			}
			previous := receipt.record
			if entry.Prepared != nil {
				if !storedIngestResultsEqual(previous.Result, entry.Prepared.Result) {
					return nil, fmt.Errorf("%w: prepared ingest result conflicts with saved receipt for batch %q", ErrIngestRepairRequired, request.BatchID)
				}
				// The two conditional receipt writes run independently. A prepared
				// retry can find just one after a failed PUT or a writer crash.
				// Restore the pair before retiring the WAL or advancing the collector.
				if hasReceiptAlias(request) {
					if err := s.saveIngestBatch(ctx, tenantID, previous); err != nil {
						return nil, fmt.Errorf("repair prepared ingest receipts: %w", err)
					}
				}
			}
			result := previous.Result
			result.Skipped = true
			result.SkipReason = IngestSkipReasonIdempotentReplay
			results[index] = result
			if entry.Prepared != nil && entry.Prepared.Commit != nil && previous.Result.Failed == 0 {
				// Successful creates need not form a prefix of a prepared
				// cohort. Defer their collector updates until the missing
				// receipts are durable, preserving the original WAL order.
				finished := previous.FinishedAt
				candidate.request, candidate.result = previous.Request, previous.Result
				candidate.started, candidate.recoveredReceipt = previous.StartedAt, &finished
				candidate.preparedPlan = entry.Prepared
				recovered = append(recovered, candidate)
				continue
			}
			if err := s.repairIngestMetadataAfterSkip(ctx, tenantID, receipt, true); err != nil {
				return results, err
			}
			continue
		}

		if entry.Prepared != nil {
			if entry.Prepared.Result.BatchID != request.BatchID {
				return results, fmt.Errorf("%w: prepared ingest batch identity changed", ErrIngestRepairRequired)
			}
			published, staleUnpublished, err := s.preparedIngestPublished(ctx, tenantID, *entry.Prepared)
			if err != nil {
				return results, err
			}
			if published {
				candidate.result = entry.Prepared.Result
				candidate.metadataOnly = true
				candidate.preparedPlan = entry.Prepared
			} else if staleUnpublished {
				// Decisively proven unpublished because another writer committed a different
				// commit at or past BaseVersion: drop stale plan and re-plan against live head.
				candidate.prepared = false
				candidate.preparedPlan = nil
			} else if entry.Prepared.Commit != nil {
				candidate.commit = *entry.Prepared.Commit
				candidate.mutations = candidate.commit.Mutations
				candidate.prepared = true
				candidate.preparedPlan = entry.Prepared
			} else {
				// Prepared no-op or isolated failure within an unpublished cohort: it has no
				// graph commit to apply; mark metadataOnly so sibling prepared commits keep
				// exact contiguous versions in applyIngestBatchCandidates.
				candidate.result = entry.Prepared.Result
				candidate.metadataOnly = true
				candidate.preparedPlan = entry.Prepared
			}
		}
		candidates = append(candidates, candidate)
	}

	if err := validateFreshReceiptOwners(candidates); err != nil {
		return nil, err
	}
	mutationCandidates := make([]*ingestBatchCandidate, 0, len(candidates))
	for _, candidate := range candidates {
		if !candidate.metadataOnly {
			mutationCandidates = append(mutationCandidates, candidate)
		}
	}

	var (
		loaded          loadedGraph
		finalGraph      *graph.Graph
		finalManifest   Manifest
		commitItems     []commitSegmentItem
		preparedSegment preparedCommitSegment
		logicalBytes    int64
		fallback        bool
		indexWork       *commitIndexUpdate
	)
	if len(mutationCandidates) > 0 {
		loaded, err = s.loadForWriteLocked(ctx, tenantID)
		if err != nil {
			return results, err
		}
		batchEntityKinds := make(map[string]string)
		resolveKind := func(id string) string {
			if k := batchEntityKinds[id]; k != "" {
				return k
			}
			if loaded.Graph != nil {
				resolved := loaded.Graph.ResolveEntityReference(id)
				if resolved != "" {
					if entity, found := loaded.Graph.GetEntity(resolved); found {
						return entity.Kind
					}
				}
			}
			return ""
		}
		// Relation schema writes take the same tenant lock. All logical
		// versions in this publication use one catalog and validation ETag.
		var relationSchema RelationSchemaCatalog
		var schemaMeta ObjectMeta
		for i, candidate := range mutationCandidates {
			mutations := candidate.mutations
			policyReport := graph.ApplyReport{}
			if !candidate.prepared {
				mutations, policyReport, err = s.resolveSourcePolicyWithResolver(ctx, tenantID, mutations, resolveKind)
				if err != nil {
					return results, err
				}
			}
			if i == 0 {
				relationSchema, schemaMeta, err = s.getRelationSchemaCatalogWithMeta(ctx, tenantID)
				if err != nil {
					return results, err
				}
			}
			mutations = applyRelationSchemaDefaults(mutations, relationSchema)
			for _, entity := range mutations.UpsertEntities {
				if entity.ID != "" && entity.Kind != "" {
					batchEntityKinds[entity.ID] = entity.Kind
				}
			}
			for _, split := range mutations.SplitEntities {
				for _, entity := range split.Entities {
					if entity.ID != "" && entity.Kind != "" {
						batchEntityKinds[entity.ID] = entity.Kind
					}
				}
			}
			candidate.mutations = mutations
			candidate.policyReport = policyReport
			candidate.relationSchema = relationSchema
			candidate.schemaMeta = schemaMeta
		}
		applyCtx, applySpan := startStorageSpan(ctx, "graphdb.storage.ingest.batch_apply",
			tenantTraceAttr(tenantID),
			attribute.Int("graphdb.ingest.batch_apply.requests", len(mutationCandidates)),
		)
		finalGraph = loaded.Graph
		finalManifest = loaded.Manifest
		if len(mutationCandidates) > 0 {
			finalGraph, commitItems, fallback, err = s.applyIngestBatchCandidates(applyCtx, tenantID, loaded, mutationCandidates)
		}
		applySpan.SetAttributes(
			attribute.Int("graphdb.ingest.batch_apply.logical_commits", len(commitItems)),
			attribute.Bool("graphdb.ingest.batch_apply.fallback", fallback),
		)
		endStorageSpan(applySpan, err)
		if err != nil {
			return results, err
		}
		if err := s.checkIngestProjectedCommitTail(ctx, tenantID, loaded.Manifest, len(commitItems)); err != nil {
			return results, err
		}
		if len(commitItems) > 0 {
			finalManifest, logicalBytes, preparedSegment, err = s.prepareIngestBatchManifest(ctx, tenantID, loaded, finalGraph, commitItems)
			if err != nil {
				return results, err
			}
		}
	}
	// No PREPARED hook, cache publication or durable mutation may pass
	// this boundary until the original generation has been verified.
	if waitGeneration != nil {
		if err := waitGeneration(); err != nil {
			return nil, err
		}
	}
	if len(commitItems) == 0 && finalGraph != loaded.Graph {
		loaded.Graph = finalGraph
	}
	stats := ingestBatchStats(candidates, commitItems, fallback)
	span.SetAttributes(
		attribute.Int("graphdb.ingest.batch.logical_commits", stats.LogicalCommits),
		attribute.Int("graphdb.ingest.batch.segments", stats.Segments),
		attribute.Int("graphdb.ingest.batch.manifest_publishes", stats.ManifestPublishes),
		attribute.Int("graphdb.ingest.batch.exact_dedup", stats.ExactDedup),
		attribute.Int("graphdb.ingest.batch.cas_merged", stats.CASMerged),
		attribute.Bool("graphdb.ingest.batch.fallback", stats.Fallback),
	)
	if validatePlans {
		plans, err := s.preparedIngestBatchPlans(ctx, tenantID, preparedEntries, candidates, loaded.Manifest, finalManifest)
		if err != nil {
			return results, err
		}
		if hooks.Prepared != nil {
			if err := hooks.Prepared(ctx, plans); err != nil {
				return results, err
			}
		}
	}
	if len(commitItems) > 0 {
		indexWork, err = s.publishIngestBatch(ctx, tenantID, loaded, finalGraph, finalManifest, preparedSegment, commitItems, candidates, logicalBytes, hooks.IndexDrain)
		if err != nil {
			return results, err
		}
		if hooks.Published != nil {
			hooks.Published()
		}
	} else if loaded.Graph != nil {
		s.setWriteCacheContext(ctx, tenantID, loaded)
		span.SetAttributes(attribute.Bool("graphdb.ingest.batch.noop_cache_refresh_attempted", true))
	}
	unpinLease := s.pinWriterLease(tenantID)
	defer unpinLease()
	if foregroundUnlock != nil {
		foregroundUnlock()
		foregroundUnlock = nil
	}

	metadataCtx, metadataSpan := startStorageSpan(ctx, "graphdb.storage.ingest.finalize_metadata",
		tenantTraceAttr(tenantID),
		attribute.Int("graphdb.ingest.metadata.requests", len(candidates)),
	)
	for _, candidate := range candidates {
		results[candidate.index] = candidate.result
	}
	metadata := candidates
	if len(recovered) > 0 {
		metadata = append(recovered, candidates...)
		sort.Slice(metadata, func(i, j int) bool { return metadata[i].index < metadata[j].index })
	}
	metadataErr := s.saveIngestBatchResultMetadataWithFailures(metadataCtx, tenantID, metadata, saveFailures)
	batchUnlock()
	if indexWork != nil {
		s.finishCommitIndexUpdate(ctx, tenantID, indexWork, nil)
	}
	endStorageSpan(metadataSpan, metadataErr)
	if hooks.Stats != nil {
		hooks.Stats(stats)
	}
	if metadataErr != nil {
		return results, metadataErr
	}
	if hooks.ReceiptStored != nil {
		for _, candidate := range candidates {
			if candidate.receiptStored {
				hooks.ReceiptStored(candidate.index)
			}
		}
	}

	return results, nil
}

func (s *TenantStore) checkIngestProjectedCommitTail(
	ctx context.Context,
	tenantID string,
	manifest Manifest,
	changedCommits int,
) error {
	if s.Backpressure == nil || changedCommits == 0 {
		return nil
	}
	config, err := s.effectiveBackpressureConfig(ctx, tenantID)
	if err != nil {
		return err
	}
	projected := manifestCommitTailLength(manifest) + changedCommits
	if config.MaxCommitTail <= 0 || projected <= config.MaxCommitTail {
		return nil
	}
	return admission.NewError([]BackpressureReason{{
		Code:      backpressureReasonCommitTailTooLong,
		Current:   float64(projected),
		Threshold: float64(config.MaxCommitTail),
		Message:   "compact required before ingest flush",
	}}, config.RetryAfter)
}

func ingestBatchStats(
	candidates []*ingestBatchCandidate,
	items []commitSegmentItem,
	fallback bool,
) IngestBatchStats {
	stats := IngestBatchStats{
		LogicalCommits: len(items),
		Fallback:       fallback,
	}
	if len(items) > 0 {
		stats.Segments = 1
		stats.ManifestPublishes = 1
	}
	for _, candidate := range candidates {
		if candidate.casMerged && candidate.changed {
			stats.CASMerged++
		}
		if candidate.preparedPlan == nil &&
			candidate.result.Skipped &&
			candidate.result.SkipReason == IngestSkipReasonLogicalNoop {
			stats.ExactDedup++
		}
	}
	return stats
}
