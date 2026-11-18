package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

type IngestRequest struct {
	Source          string               `json:"source"`
	CollectorID     string               `json:"collector_id"`
	BatchID         string               `json:"batch_id,omitempty"`
	IdempotencyKey  string               `json:"idempotency_key,omitempty"`
	Cursor          string               `json:"cursor,omitempty"`
	FullSync        bool                 `json:"full_sync,omitempty"`
	StaleAction     string               `json:"stale_action,omitempty"`
	StaleKind       string               `json:"stale_kind,omitempty"`
	ExpectedVersion *int64               `json:"expected_version,omitempty"`
	FailureMode     string               `json:"failure_mode,omitempty"`
	Preconditions   []IngestPrecondition `json:"preconditions,omitempty"`
	Items           []IngestItem         `json:"items"`
}

type IngestItem struct {
	ExternalID   string                     `json:"external_id"`
	Entity       *graph.Entity              `json:"entity,omitempty"`
	Edge         *graph.Edge                `json:"edge,omitempty"`
	DeleteEntity *graph.EntityDeleteRequest `json:"delete_entity,omitempty"`
	DeleteEdge   *graph.EdgeDeleteRequest   `json:"delete_edge,omitempty"`
	Relation     *graph.RelationType        `json:"relation_type,omitempty"`
	CIType       *graph.CIType              `json:"ci_type,omitempty"`
}

type IngestResult struct {
	BatchID    string           `json:"batch_id"`
	Version    int64            `json:"version"`
	Applied    int              `json:"applied"`
	Failed     int              `json:"failed"`
	ErrorCode  string           `json:"error_code,omitempty"`
	Suppressed int              `json:"suppressed,omitempty"`
	Skipped    bool             `json:"skipped"`
	SkipReason string           `json:"skip_reason,omitempty"`
	Cursor     string           `json:"cursor,omitempty"`
	Failures   []IngestFailure  `json:"failures,omitempty"`
	Conflicts  []IngestConflict `json:"conflicts,omitempty"`
}

const (
	IngestSkipReasonIdempotentReplay = "idempotent_replay"
	IngestSkipReasonLogicalNoop      = "logical_noop"
	IngestSkipReasonNoop             = "noop"
)

type IngestFailure struct {
	Index      int    `json:"index"`
	ExternalID string `json:"external_id,omitempty"`
	Error      string `json:"error"`
}

type IngestConflict struct {
	ResourceType     string `json:"resource_type,omitempty"`
	Index            int    `json:"index"`
	ExternalID       string `json:"external_id,omitempty"`
	ExistingID       string `json:"existing_id,omitempty"`
	EntityID         string `json:"entity_id,omitempty"`
	EdgeID           string `json:"edge_id,omitempty"`
	CanonicalID      string `json:"canonical_id,omitempty"`
	IncomingID       string `json:"incoming_id,omitempty"`
	Field            string `json:"field,omitempty"`
	AliasField       string `json:"alias_field,omitempty"`
	ExistingSource   string `json:"existing_source,omitempty"`
	ExistingPriority int    `json:"existing_priority,omitempty"`
	IncomingSource   string `json:"incoming_source,omitempty"`
	IncomingPriority int    `json:"incoming_priority,omitempty"`
	ExistingValue    any    `json:"existing_value,omitempty"`
	IncomingValue    any    `json:"incoming_value,omitempty"`
	Message          string `json:"message"`
}

type CollectorStatus struct {
	TenantID       string    `json:"tenant_id"`
	Source         string    `json:"source"`
	CollectorID    string    `json:"collector_id"`
	LastBatchID    string    `json:"last_batch_id,omitempty"`
	LastCursor     string    `json:"last_cursor,omitempty"`
	LastVersion    int64     `json:"last_version"`
	LastStartedAt  time.Time `json:"last_started_at,omitempty"`
	LastFinishedAt time.Time `json:"last_finished_at,omitempty"`
	LastError      string    `json:"last_error,omitempty"`
	AppliedTotal   int       `json:"applied_total"`
	FailedTotal    int       `json:"failed_total"`
}

type IngestBatchRecord struct {
	TenantID   string        `json:"tenant_id,omitempty"`
	Request    IngestRequest `json:"request"`
	Result     IngestResult  `json:"result"`
	StartedAt  time.Time     `json:"started_at"`
	FinishedAt time.Time     `json:"finished_at"`
}

func (s *TenantStore) Ingest(ctx context.Context, tenantID string, request IngestRequest) (IngestResult, error) {
	return s.ingest(ctx, tenantID, request, true, false)
}

// IngestDurable gives a WAL-replayed request a storage-side idempotency fence.
// It closes the crash window between manifest publication and ingest metadata.
func (s *TenantStore) IngestDurable(ctx context.Context, tenantID string, request IngestRequest) (IngestResult, error) {
	return s.ingest(ctx, tenantID, request, true, true)
}

func (s *TenantStore) ingest(ctx context.Context, tenantID string, request IngestRequest, saveFailures bool, durableCommit bool) (IngestResult, error) {
	request, err := prepareIngestRequest(tenantID, request, commitIdentityEncoding(ctx) != 0)
	if err != nil {
		return IngestResult{}, err
	}
	if err := s.validateTaskIngestGeneration(ctx, tenantID); err != nil {
		return IngestResult{}, err
	}
	resumeIngest := func() {}
	if s.localFileStore() != nil && s.ingestBarrier != nil {
		resume, err := s.pauseLocalIngest(ctx, tenantID)
		if err != nil {
			return IngestResult{}, err
		}
		resumeIngest = sync.OnceFunc(resume)
		defer resumeIngest()
	}
	if err := s.EnsureTenantWritable(ctx, tenantID); err != nil {
		if pressure := s.objectStoreBackpressureError(err); pressure != nil {
			return IngestResult{}, pressure
		}
		return IngestResult{}, err
	}
	if err := s.checkWriteBackpressure(ctx, tenantID, false); err != nil {
		return IngestResult{}, err
	}

	ctx, releaseView, err := s.ReadViewContext(ctx, tenantID)
	if err != nil {
		return IngestResult{}, err
	}
	defer releaseView()
	unlock, err := s.lockTenantForeground(ctx, tenantID)
	if err != nil {
		return IngestResult{}, err
	}
	resumeIngest()
	var indexWork *commitIndexUpdate
	foregroundLockHeld := true
	defer func() {
		if foregroundLockHeld {
			unlock()
		}
		if indexWork != nil {
			s.finishCommitIndexUpdate(ctx, tenantID, indexWork, nil)
		}
	}()
	if err := s.validateTaskIngestGeneration(ctx, tenantID); err != nil {
		return IngestResult{}, err
	}
	if err := s.acquireWriterLease(ctx, tenantID); err != nil {
		if pressure := s.objectStoreBackpressureError(err); pressure != nil {
			return IngestResult{}, pressure
		}
		return IngestResult{}, err
	}
	boundCtx, err := s.bindCurrentWriterFence(ctx, tenantID)
	if err != nil {
		return IngestResult{}, err
	}
	ctx = boundCtx
	if err := s.EnsureTenantWritable(ctx, tenantID); err != nil {
		return IngestResult{}, err
	}
	if err := s.checkWriteBackpressure(ctx, tenantID, true); err != nil {
		return IngestResult{}, err
	}
	started := mutationTime(ctx)
	if previousRecord, ok, err := s.loadIngestRecord(ctx, tenantID, request); err != nil {
		if pressure := s.objectStoreBackpressureError(err); pressure != nil {
			return IngestResult{}, pressure
		}
		return IngestResult{}, err
	} else if ok {
		previous := previousRecord.Result
		previous.Skipped = true
		previous.SkipReason = IngestSkipReasonIdempotentReplay
		if err := s.repairIngestMetadataAfterSkip(ctx, tenantID, previousRecord, saveFailures); err != nil {
			return previous, err
		}
		return previous, nil
	}
	result, mutations, appliedIndices := buildIngestMutations(request)
	result.BatchID = request.BatchID
	result.Cursor = request.Cursor
	if ingestRequestAtomic(request) && result.Failed > 0 {
		markIngestResultFailure(
			&result,
			request,
			appliedIndices,
			fmt.Errorf("%w: one or more ingest items are invalid", ErrIngestAtomicValidation),
		)
	}
	pendingApplied := result.Applied
	if pendingApplied > 0 {
		commitResult, err := s.commitIngestMutationsLocked(ctx, tenantID, request, mutations, durableCommit, started)
		indexWork = commitResult.indexUpdate
		commitResult.indexUpdate = nil
		if err != nil {
			if errors.Is(err, ErrBackpressure) {
				return IngestResult{}, err
			}
			if pressure := s.objectStoreBackpressureError(err); pressure != nil {
				return IngestResult{}, pressure
			}
			markIngestResultFailure(&result, request, appliedIndices, err)
		} else {
			result.Version = commitResult.Version
			result.Skipped = commitResult.Skipped
			result.SkipReason = ingestSkipReasonForCommit(commitResult)
			result.Suppressed = len(commitResult.Suppressed)
			result.Conflicts = append(result.Conflicts, ingestConflicts(request, commitResult.Suppressed)...)
		}
	}
	if indexWork != nil && s.localFileStore() != nil && s.enqueueLocalIngestIndexUpdate(ctx, tenantID, indexWork, false) {
		indexWork = nil
	} else {
		s.enqueueCommitIndexUpdate(ctx, tenantID, indexWork)
	}
	if foregroundLockHeld {
		unlock()
		foregroundLockHeld = false
	}
	finished := mutationTime(ctx)
	metadataErr := s.saveIngestResultMetadata(ctx, tenantID, request, result, started, finished, saveFailures)
	if metadataErr != nil {
		return result, metadataErr
	}
	if result.Failed > 0 {
		return result, nil
	}
	return result, nil
}

func (s *TenantStore) saveIngestResultMetadata(
	ctx context.Context,
	tenantID string,
	request IngestRequest,
	result IngestResult,
	started time.Time,
	finished time.Time,
	saveFailures bool,
) error {
	{
		var metadataErr error
		if err := s.saveIngestBatch(ctx, tenantID, IngestBatchRecord{
			Request: request, Result: result, StartedAt: started, FinishedAt: finished,
		}); err != nil {
			metadataErr = errors.Join(metadataErr, fmt.Errorf("save ingest batch: %w", err))
		}
		if err := s.saveCollectorStatus(ctx, tenantID, request, result, started, finished); err != nil {
			metadataErr = errors.Join(metadataErr, fmt.Errorf("save collector status: %w", err))
		}
		if saveFailures && result.Failed > 0 {
			if err := s.saveDeadLetter(ctx, tenantID, request, result); err != nil {
				metadataErr = errors.Join(metadataErr, fmt.Errorf("save dead letter: %w", err))
			}
		}
		return metadataErr
	}
}

func (s *TenantStore) PersistIngestFailure(
	ctx context.Context,
	tenantID string,
	request IngestRequest,
	result IngestResult,
	started time.Time,
	finished time.Time,
) error {
	return s.saveIngestBatch(ctx, tenantID, IngestBatchRecord{
		TenantID:   tenantID,
		Request:    request,
		Result:     result,
		StartedAt:  started,
		FinishedAt: finished,
	})
}

func (s *TenantStore) ResolveIngestFailure(
	ctx context.Context,
	tenantID string,
	request IngestRequest,
	result IngestResult,
	started time.Time,
	finished time.Time,
) (IngestResult, error) {
	previous, ok, err := s.loadIngestRecord(ctx, tenantID, request)
	if err != nil {
		if errors.Is(err, ErrIngestIdentityConflict) || errors.Is(err, ErrIdempotencyConflict) {
			return result, nil
		}
		return result, err
	}
	if ok {
		return replayedIngestResult(previous.Result), nil
	}
	if err := s.PersistIngestFailure(ctx, tenantID, request, result, started, finished); err != nil {
		if !errors.Is(err, ErrConflict) &&
			!errors.Is(err, ErrIngestIdentityConflict) &&
			!errors.Is(err, ErrIdempotencyConflict) {
			return result, err
		}
		previous, ok, loadErr := s.loadIngestRecord(ctx, tenantID, request)
		if loadErr != nil {
			if errors.Is(loadErr, ErrIngestIdentityConflict) || errors.Is(loadErr, ErrIdempotencyConflict) {
				return result, nil
			}
			return result, loadErr
		}
		if ok {
			return replayedIngestResult(previous.Result), nil
		}
		return result, err
	}
	return result, nil
}

func replayedIngestResult(result IngestResult) IngestResult {
	result.Skipped = true
	result.SkipReason = IngestSkipReasonIdempotentReplay
	return result
}

func (s *TenantStore) commitIngestMutationsLocked(
	ctx context.Context,
	tenantID string,
	request IngestRequest,
	mutations graph.Mutations,
	durable bool,
	acceptedAt time.Time,
) (CommitResult, error) {
	opts := CommitOptions{
		ExpectedVersion:     request.ExpectedVersion,
		ingestPreconditions: request.Preconditions,
		ingestAcceptedAt:    acceptedAt,
		rejectSuppressed:    ingestRequestAtomic(request),
	}
	if !durable {
		return s.commitWithRetryLocked(ctx, tenantID, mutations, opts)
	}
	commitRequest := DirectCommitRequest{
		ExpectedVersion: request.ExpectedVersion,
		IdempotencyKey:  durableIngestCommitKey(tenantID, request),
		Mutations:       mutations,
	}
	reservation, replay, err := s.beginDirectCommit(ctx, tenantID, commitRequest, mutationTime(ctx))
	if err != nil {
		return CommitResult{}, err
	}
	if replay != nil {
		return *replay, nil
	}
	opts.directCommit = reservation
	result, err := s.commitWithRetryLocked(ctx, tenantID, mutations, opts)
	if err != nil {
		return CommitResult{}, err
	}
	if err := s.completeDirectCommit(ctx, reservation, result, mutationTime(ctx)); err != nil {
		return result, fmt.Errorf("complete durable ingest commit: %w", err)
	}
	return result, nil
}

func durableIngestCommitKey(tenantID string, request IngestRequest) string {
	identity := tenantID + "\x00" + request.Source + "\x00" + request.CollectorID + "\x00"
	if request.IdempotencyKey != "" {
		identity += "idempotency\x00" + request.IdempotencyKey
	} else {
		identity += "batch\x00" + request.BatchID
	}
	sum := sha256.Sum256([]byte(identity))
	return "ingest-wal-" + hex.EncodeToString(sum[:])
}

func PrepareIngestRequest(tenantID string, request IngestRequest) (IngestRequest, error) {
	return prepareIngestRequest(tenantID, request, true)
}

func prepareIngestRequest(tenantID string, request IngestRequest, validatePaths bool) (IngestRequest, error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return IngestRequest{}, err
	}
	request = normalizeIngestRequest(request)
	if request.Source == "" || request.CollectorID == "" {
		return IngestRequest{}, fmt.Errorf("%w: source and collector_id are required", ErrInvalidArgument)
	}
	if err := normalizeIngestTransactionalOptions(&request); err != nil {
		return IngestRequest{}, fmt.Errorf("%w: %v", ErrInvalidArgument, err)
	}
	if request.BatchID == "" {
		batchID, err := defaultIngestBatchID(request)
		if err != nil {
			return IngestRequest{}, fmt.Errorf("generate ingest batch_id: %w", err)
		}
		request.BatchID = batchID
	}
	for _, identifier := range []struct {
		name  string
		value string
	}{
		{name: "source", value: request.Source},
		{name: "collector_id", value: request.CollectorID},
		{name: "batch_id", value: request.BatchID},
	} {
		if !validatePaths {
			if identifier.value == "." || identifier.value == ".." {
				return IngestRequest{}, fmt.Errorf("%w: %s must not be a dot path segment", ErrInvalidArgument, identifier.name)
			}
			continue
		}
		if err := validateIngestStatusPathIdentifier(identifier.name, identifier.value); err != nil {
			return IngestRequest{}, err
		}
	}
	if validatePaths && request.IdempotencyKey != "" {
		if err := validateIngestStatusPathIdentifier("idempotency_key", request.IdempotencyKey); err != nil {
			return IngestRequest{}, err
		}
	}
	if _, err := json.Marshal(request); err != nil {
		return IngestRequest{}, fmt.Errorf("encode ingest request: %w", err)
	}
	return request, nil
}

func validateIngestStatusPathIdentifier(name string, value string) error {
	if name != "idempotency_key" && (value == "." || value == "..") {
		return fmt.Errorf("%w: %s must not be a dot path segment", ErrInvalidArgument, name)
	}
	limit := 255
	if name == "collector_id" || name == "batch_id" || name == "idempotency_key" {
		limit -= len(".parquet")
	}
	if strings.ContainsRune(value, 0) || len(objectSegment(value)) > limit {
		return fmt.Errorf("%w: %s must contain no NUL and fit in %d escaped path bytes", ErrInvalidArgument, name, limit)
	}
	return nil
}

// ValidateIngestStorageIdentifiers checks path component limits for normalized
// identifiers, including the suffixes used by batch and collector records.
func ValidateIngestStorageIdentifiers(request IngestRequest) error {
	for _, id := range []struct{ name, value string }{
		{"source", request.Source}, {"collector_id", request.CollectorID},
		{"batch_id", request.BatchID}, {"idempotency_key", request.IdempotencyKey},
	} {
		if err := validateIngestStatusPathIdentifier(id.name, id.value); err != nil {
			return err
		}
	}
	return nil
}

func normalizeIngestRequest(request IngestRequest) IngestRequest {
	request.Source = strings.TrimSpace(request.Source)
	request.CollectorID = strings.TrimSpace(request.CollectorID)
	request.BatchID = strings.TrimSpace(request.BatchID)
	request.IdempotencyKey = strings.TrimSpace(request.IdempotencyKey)
	request.StaleAction = strings.TrimSpace(request.StaleAction)
	request.StaleKind = strings.TrimSpace(request.StaleKind)
	return request
}

func ingestSkipReasonForCommit(result CommitResult) string {
	if result.IdempotentReplay {
		return IngestSkipReasonIdempotentReplay
	}
	if result.Skipped {
		return IngestSkipReasonLogicalNoop
	}
	return ""
}

func ingestConflicts(request IngestRequest, suppressed []graph.FieldConflict) []IngestConflict {
	out := make([]IngestConflict, 0, len(suppressed))
	var itemIndex *ingestConflictItemIndex
	if len(suppressed) > 1 {
		index := newIngestConflictItemIndex(request.Items)
		itemIndex = &index
	}
	for _, conflict := range suppressed {
		index, externalID, _ := findIngestConflictItem(request.Items, itemIndex, conflict)
		out = append(out, IngestConflict{
			ResourceType:     conflict.ResourceType,
			Index:            index,
			ExternalID:       externalID,
			EntityID:         conflict.EntityID,
			EdgeID:           conflict.EdgeID,
			CanonicalID:      conflict.CanonicalID,
			IncomingID:       conflict.IncomingID,
			Field:            conflict.Field,
			AliasField:       conflict.AliasField,
			ExistingSource:   conflict.ExistingSource,
			ExistingPriority: conflict.ExistingPriority,
			IncomingSource:   conflict.IncomingSource,
			IncomingPriority: conflict.IncomingPriority,
			ExistingValue:    conflict.ExistingValue,
			IncomingValue:    conflict.IncomingValue,
			Message:          conflict.Message,
		})
	}
	return out
}

// ingestConflictItemIndex keeps the earliest input item for every identifier
// that a conflict can use. A batch can produce one suppression per field, so
// scanning the entire batch for each conflict makes the response path O(n*m).
type ingestConflictItemIndex struct {
	items []IngestItem

	entityIncoming map[string]int
	entityIDs      map[string]int

	edgeUpsertIncoming  map[string]int
	edgeUpsertCanonical map[string]int
	edgeDeleteIncoming  map[string]int
	edgeDeleteCanonical map[string]int
}

func newIngestConflictItemIndex(items []IngestItem) ingestConflictItemIndex {
	index := ingestConflictItemIndex{
		items: items,
	}
	for itemIndex, item := range items {
		index.addEntityItem(itemIndex, item)
		index.addEdgeItem(itemIndex, item)
	}
	return index
}

func (index *ingestConflictItemIndex) addEntityItem(itemIndex int, item IngestItem) {
	if item.Entity != nil {
		index.addEntityIdentifiers(itemIndex, item.ExternalID, item.Entity.ID, item.Entity.ExternalID)
		return
	}
	if item.DeleteEntity != nil {
		index.addEntityIdentifiers(itemIndex, item.ExternalID, item.DeleteEntity.ID, item.DeleteEntity.ExternalID)
	}
}

func (index *ingestConflictItemIndex) addEntityIdentifiers(itemIndex int, itemExternalID string, entityID string, entityExternalID string) {
	index.add(&index.entityIncoming, entityExternalID, itemIndex)
	index.add(&index.entityIncoming, itemExternalID, itemIndex)
	index.add(&index.entityIncoming, entityID, itemIndex)
	index.add(&index.entityIDs, entityID, itemIndex)
}

func (index *ingestConflictItemIndex) addEdgeItem(itemIndex int, item IngestItem) {
	if item.Edge != nil {
		index.add(&index.edgeUpsertIncoming, firstTrimmed(item.Edge.ID, item.Edge.ExternalID, item.ExternalID), itemIndex)
		if canonicalID, ok := canonicalEdgeIDFromParts(item.Edge.Type, item.Edge.From, item.Edge.To); ok {
			index.add(&index.edgeUpsertCanonical, canonicalID, itemIndex)
		}
	}
	if item.DeleteEdge != nil {
		index.add(&index.edgeDeleteIncoming, firstTrimmed(item.DeleteEdge.ID, item.ExternalID), itemIndex)
		if canonicalID, ok := canonicalEdgeIDFromParts(item.DeleteEdge.Type, item.DeleteEdge.From, item.DeleteEdge.To); ok {
			index.add(&index.edgeDeleteCanonical, canonicalID, itemIndex)
		}
	}
}

func (index *ingestConflictItemIndex) add(items *map[string]int, identifier string, itemIndex int) {
	identifier = strings.TrimSpace(identifier)
	if identifier == "" {
		return
	}
	if *items == nil {
		*items = make(map[string]int, len(index.items))
	}
	if _, exists := (*items)[identifier]; !exists {
		(*items)[identifier] = itemIndex
	}
}

func findIngestConflictItem(items []IngestItem, itemIndex *ingestConflictItemIndex, conflict graph.FieldConflict) (int, string, bool) {
	if itemIndex != nil {
		if index, ok := itemIndex.find(conflict); ok {
			return index, items[index].ExternalID, true
		}
	}
	return findIngestConflictItemLinear(items, conflict)
}

func (index *ingestConflictItemIndex) find(conflict graph.FieldConflict) (int, bool) {
	candidate := -1
	consider := func(items map[string]int, identifier string) {
		if itemIndex, ok := items[identifier]; ok && (candidate < 0 || itemIndex < candidate) {
			candidate = itemIndex
		}
	}
	if conflict.ResourceType == "edge" {
		consider(index.edgeUpsertIncoming, conflict.IncomingID)
		consider(index.edgeDeleteIncoming, conflict.IncomingID)
		consider(index.edgeDeleteCanonical, conflict.IncomingID)
		consider(index.edgeUpsertCanonical, conflict.CanonicalID)
		consider(index.edgeDeleteCanonical, conflict.CanonicalID)
		consider(index.edgeUpsertCanonical, conflict.EdgeID)
		consider(index.edgeDeleteCanonical, conflict.EdgeID)
	} else if conflict.IncomingID != "" {
		consider(index.entityIncoming, conflict.IncomingID)
	} else {
		consider(index.entityIDs, conflict.EntityID)
	}
	if candidate < 0 || !ingestConflictMatchesItem(conflict, index.items[candidate]) {
		return 0, false
	}
	return candidate, true
}

func findIngestConflictItemLinear(items []IngestItem, conflict graph.FieldConflict) (int, string, bool) {
	for index, item := range items {
		if ingestConflictMatchesItem(conflict, item) {
			return index, item.ExternalID, true
		}
	}
	return 0, "", false
}

func ingestConflictMatchesItem(conflict graph.FieldConflict, item IngestItem) bool {
	if conflict.ResourceType == "edge" {
		return edgeConflictMatchesItem(conflict, item)
	}
	return entityConflictMatchesItem(conflict, item)
}

func entityConflictMatchesItem(conflict graph.FieldConflict, item IngestItem) bool {
	if item.Entity != nil {
		entityID := strings.TrimSpace(item.Entity.ID)
		entityExternalID := strings.TrimSpace(item.Entity.ExternalID)
		itemExternalID := strings.TrimSpace(item.ExternalID)
		if conflict.IncomingID != "" {
			return conflict.IncomingID == entityExternalID ||
				conflict.IncomingID == itemExternalID ||
				conflict.IncomingID == entityID
		}
		return conflict.EntityID != "" && conflict.EntityID == entityID
	}
	if item.DeleteEntity == nil {
		return false
	}
	entityID := strings.TrimSpace(item.DeleteEntity.ID)
	entityExternalID := strings.TrimSpace(item.DeleteEntity.ExternalID)
	itemExternalID := strings.TrimSpace(item.ExternalID)
	if conflict.IncomingID != "" {
		return conflict.IncomingID == entityExternalID ||
			conflict.IncomingID == itemExternalID ||
			conflict.IncomingID == entityID
	}
	return conflict.EntityID != "" && conflict.EntityID == entityID
}

func edgeConflictMatchesItem(conflict graph.FieldConflict, item IngestItem) bool {
	if item.Edge != nil && edgeUpsertConflictMatchesItem(conflict, item) {
		return true
	}
	if item.DeleteEdge != nil && edgeDeleteConflictMatchesItem(conflict, item) {
		return true
	}
	return false
}

func edgeUpsertConflictMatchesItem(conflict graph.FieldConflict, item IngestItem) bool {
	edge := item.Edge
	incomingID := firstTrimmed(edge.ID, edge.ExternalID, item.ExternalID)
	if conflict.IncomingID != "" && conflict.IncomingID == incomingID {
		return true
	}
	canonicalID, ok := canonicalEdgeIDFromParts(edge.Type, edge.From, edge.To)
	if !ok {
		return false
	}
	return conflict.CanonicalID == canonicalID || conflict.EdgeID == canonicalID
}

func edgeDeleteConflictMatchesItem(conflict graph.FieldConflict, item IngestItem) bool {
	request := item.DeleteEdge
	incomingID := firstTrimmed(request.ID, item.ExternalID)
	if conflict.IncomingID != "" && conflict.IncomingID == incomingID {
		return true
	}
	canonicalID, ok := canonicalEdgeIDFromParts(request.Type, request.From, request.To)
	if !ok {
		return false
	}
	return conflict.IncomingID == canonicalID || conflict.CanonicalID == canonicalID || conflict.EdgeID == canonicalID
}

func canonicalEdgeIDFromParts(edgeType string, from string, to string) (string, bool) {
	edgeType = strings.TrimSpace(edgeType)
	from = strings.TrimSpace(from)
	to = strings.TrimSpace(to)
	if edgeType == "" || from == "" || to == "" {
		return "", false
	}
	return graph.CanonicalEdgeIDParts(edgeType, from, to), true
}

func firstTrimmed(values ...string) string {
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			return value
		}
	}
	return ""
}

func buildIngestMutations(request IngestRequest) (IngestResult, graph.Mutations, []int) {
	var mutations graph.Mutations
	result := IngestResult{}
	appliedIndices := make([]int, 0, len(request.Items))
	observed := make([]string, 0, len(request.Items))
	for idx, item := range request.Items {
		if count := ingestItemPayloadCount(item); count != 1 {
			result.Failed++
			result.Failures = append(result.Failures, IngestFailure{Index: idx, ExternalID: item.ExternalID, Error: ingestItemPayloadError(count)})
			continue
		}
		if item.CIType != nil {
			mutations.UpsertCITypes = append(mutations.UpsertCITypes, *item.CIType)
			result.Applied++
			appliedIndices = append(appliedIndices, idx)
			continue
		}
		if item.Relation != nil {
			mutations.UpsertRelationTypes = append(mutations.UpsertRelationTypes, *item.Relation)
			result.Applied++
			appliedIndices = append(appliedIndices, idx)
			continue
		}
		if item.Entity != nil {
			entity := *item.Entity
			if entity.Source == "" {
				entity.Source = request.Source
			}
			if entity.ExternalID == "" {
				entity.ExternalID = firstValue(item.ExternalID, entity.ID)
			}
			if entity.ExternalID != "" &&
				strings.TrimSpace(entity.Source) == request.Source &&
				(request.StaleKind == "" ||
					strings.TrimSpace(entity.Kind) == request.StaleKind) {
				observed = append(observed, entity.ExternalID)
			}
			mutations.UpsertEntities = append(mutations.UpsertEntities, entity)
			result.Applied++
			appliedIndices = append(appliedIndices, idx)
			continue
		}
		if item.Edge != nil {
			edge := *item.Edge
			if edge.Source == "" {
				edge.Source = request.Source
			}
			if edge.ExternalID == "" {
				edge.ExternalID = firstValue(item.ExternalID, edge.ID)
			}
			mutations.UpsertEdges = append(mutations.UpsertEdges, edge)
			result.Applied++
			appliedIndices = append(appliedIndices, idx)
			continue
		}
		if item.DeleteEntity != nil {
			deleteEntity := *item.DeleteEntity
			if deleteEntity.Source == "" {
				deleteEntity.Source = request.Source
			}
			if deleteEntity.ID == "" {
				deleteEntity.ID = item.ExternalID
			}
			mutations.DeleteEntityRequests = append(mutations.DeleteEntityRequests, deleteEntity)
			result.Applied++
			appliedIndices = append(appliedIndices, idx)
			continue
		}
		if item.DeleteEdge != nil {
			deleteEdge := *item.DeleteEdge
			if deleteEdge.Source == "" {
				deleteEdge.Source = request.Source
			}
			if deleteEdge.ID == "" {
				deleteEdge.ID = item.ExternalID
			}
			mutations.DeleteEdgeRequests = append(mutations.DeleteEdgeRequests, deleteEdge)
			result.Applied++
			appliedIndices = append(appliedIndices, idx)
			continue
		}
	}
	if request.FullSync && result.Failed == 0 {
		mutations.MarkSourceStale = append(mutations.MarkSourceStale, graph.SourceStaleRequest{
			Source:              request.Source,
			Kind:                request.StaleKind,
			ObservedExternalIDs: observed,
			Action:              firstValue(request.StaleAction, "mark_stale"),
		})
		if result.Applied == 0 && result.Failed == 0 {
			result.Applied = 1
		}
	}
	return result, mutations, appliedIndices
}

func ingestItemPayloadCount(item IngestItem) int {
	count := 0
	if item.CIType != nil {
		count++
	}
	if item.Relation != nil {
		count++
	}
	if item.Entity != nil {
		count++
	}
	if item.Edge != nil {
		count++
	}
	if item.DeleteEntity != nil {
		count++
	}
	if item.DeleteEdge != nil {
		count++
	}
	return count
}

func ingestItemPayloadError(count int) string {
	if count == 0 {
		return "item must include exactly one of entity, edge, delete_entity, delete_edge, relation_type, ci_type"
	}
	return "item must not include more than one of entity, edge, delete_entity, delete_edge, relation_type, ci_type"
}

func firstValue(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func defaultIngestBatchID(request IngestRequest) (string, error) {
	if request.IdempotencyKey != "" {
		sum := sha256.Sum256([]byte(request.Source + "\x00" + request.CollectorID + "\x00" + request.IdempotencyKey))
		return request.Source + "-" + request.CollectorID + "-" + hex.EncodeToString(sum[:])[:16], nil
	}
	nonce, err := newCommitID()
	if err != nil {
		return "", err
	}
	return request.Source + "-" + request.CollectorID + "-" + nonce, nil
}
