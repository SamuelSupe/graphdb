package graph

import (
	"errors"
	"fmt"
	"slices"
	"time"
)

var ErrBatchApplyRequiresIsolation = errors.New("batch apply requires per-commit isolation")

// ApplyCommit requires exclusive ownership of g. Concurrent readers must use
// an immutable published graph and ApplyCommitStorageCopyWithOptions.
func (g *Graph) ApplyCommit(commit Commit) error {
	_, err := g.ApplyCommitWithOptions(commit, ApplyOptions{})
	return err
}

func (g *Graph) ApplyCommitWithOptions(commit Commit, options ApplyOptions) (ApplyReport, error) {
	clone, report, err := g.ApplyCommitCopyWithOptions(commit, options)
	if err != nil {
		return ApplyReport{}, err
	}
	g.replaceState(clone)
	return report, nil
}

func (g *Graph) replaceState(next *Graph) {
	fingerprint, fingerprintReady := next.contentFingerprintState()
	logicalHashCache := next.shareLogicalHashCache()
	g.contentFingerprintMu.Lock()
	defer g.contentFingerprintMu.Unlock()
	g.logicalHashMu.Lock()
	defer g.logicalHashMu.Unlock()
	g.Version = next.Version
	g.CITypes = next.CITypes
	g.Entities = next.Entities
	g.entityPartitions = next.entityPartitions
	g.RelationTypes = next.RelationTypes
	g.Edges = next.Edges
	g.out = next.out
	g.in = next.in
	g.edgeAliasIndex = next.edgeAliasIndex
	g.edgeTypeIndex = next.edgeTypeIndex
	g.entityAliasIndex = next.entityAliasIndex
	g.kindCounts = next.kindCounts
	g.kindEntityIDs = next.kindEntityIDs
	g.nonScalarFields = next.nonScalarFields
	g.fieldIndex = next.fieldIndex
	g.identityIndex = next.identityIndex
	g.legacyIdentity = next.legacyIdentity
	g.cow = next.cow
	g.contentFingerprint = fingerprint
	g.contentFingerprintReady = fingerprintReady
	g.logicalHashCache = logicalHashCache
	g.inheritReadOrder(next)
}

func (g *Graph) ApplyCommitCopyWithOptions(commit Commit, options ApplyOptions) (*Graph, ApplyReport, error) {
	if commit.Version <= g.Version {
		return nil, ApplyReport{}, fmt.Errorf("commit version %d must be greater than graph version %d", commit.Version, g.Version)
	}
	if err := g.ensureContentFingerprint(); err != nil {
		return nil, ApplyReport{}, err
	}
	return g.applyCommitToCopy(g.Clone(), commit, options)
}

// ApplyCommitStorageCopyWithOptions returns a mutation copy optimized for the
// storage commit path. The result must be treated as immutable after publish;
// unlike Clone, unchanged entity and edge values may be shared.
func (g *Graph) ApplyCommitStorageCopyWithOptions(commit Commit, options ApplyOptions) (*Graph, ApplyReport, error) {
	if commit.Version <= g.Version {
		return nil, ApplyReport{}, fmt.Errorf("commit version %d must be greater than graph version %d", commit.Version, g.Version)
	}
	if err := g.ensureContentFingerprint(); err != nil {
		return nil, ApplyReport{}, err
	}
	return g.applyCommitToCopy(g.cloneForStorageMutation(commit.Mutations), commit, options)
}

// ApplyCommitBatchStorageCopyWithOptions applies an ordered batch to one
// private storage COW graph. A no-op or invalid commit asks the caller to
// discard the private graph and retry with per-commit isolation.
func (g *Graph) ApplyCommitBatchStorageCopyWithOptions(commits []Commit, options []ApplyOptions) (*Graph, []ApplyReport, error) {
	return g.ApplyCheckedCommitBatch(commits, options, nil)
}

// ApplyCheckedCommitBatch checks each logical version before applying its
// successor to the same private graph. validate must neither retain nor mutate
// the borrowed graph or report. An error discards the entire candidate batch.
func (g *Graph) ApplyCheckedCommitBatch(commits []Commit, options []ApplyOptions, validate func(int, *Graph, ApplyReport) error) (*Graph, []ApplyReport, error) {
	if len(commits) == 0 {
		return g, nil, nil
	}
	if len(options) != 0 && len(options) != len(commits) {
		return nil, nil, fmt.Errorf("batch apply options length %d does not match commits length %d", len(options), len(commits))
	}
	if err := g.ensureContentFingerprint(); err != nil {
		return nil, nil, err
	}
	impact := storageMutationImpact{}
	previousVersion := g.Version
	for _, commit := range commits {
		if commit.Version <= previousVersion {
			return nil, nil, fmt.Errorf("commit version %d must be greater than graph version %d", commit.Version, previousVersion)
		}
		commitImpact := storageMutationImpactFor(commit.Mutations)
		impact.ciTypes = impact.ciTypes || commitImpact.ciTypes
		impact.entities = impact.entities || commitImpact.entities
		impact.relationTypes = impact.relationTypes || commitImpact.relationTypes
		impact.edges = impact.edges || commitImpact.edges
		previousVersion = commit.Version
	}
	next := g.cloneForStorageImpact(impact)
	reports := make([]ApplyReport, 0, len(commits))
	for index, commit := range commits {
		option := ApplyOptions{}
		if len(options) != 0 {
			option = options[index]
		}
		var policyReport ApplyReport
		fieldsPrepared := false
		if option.SourcePolicy != nil {
			var err error
			resolveKind := func(id string) string {
				resolved := next.ResolveEntityReference(id)
				if resolved == "" {
					return ""
				}
				if entity, ok := next.GetEntity(resolved); ok {
					return entity.Kind
				}
				return ""
			}
			commit.Mutations, policyReport, err = ApplySourcePolicyWithKindResolver(commit.Mutations, *option.SourcePolicy, resolveKind)
			if err != nil {
				return nil, reports, fmt.Errorf("%w: commit %d: %v", ErrBatchApplyRequiresIsolation, index, err)
			}
			fieldsPrepared = true
		}
		next.Version = commit.Version
		legacyMerge, err := commitUsesLegacyMergeSemantics(commit, option.LegacyUntaggedMergeSemantics)
		if err != nil {
			return nil, reports, fmt.Errorf("%w: commit %d: %v", ErrBatchApplyRequiresIsolation, index, err)
		}
		report, err := next.applyMutations(commit, fieldsPrepared, legacyMerge)
		if err != nil {
			return nil, reports, fmt.Errorf("%w: commit %d: %v", ErrBatchApplyRequiresIsolation, index, err)
		}
		if len(policyReport.Suppressed) > 0 {
			report.Suppressed = append(policyReport.Suppressed, report.Suppressed...)
		}
		if !report.Changed {
			return nil, reports, fmt.Errorf("%w: commit %d is a logical no-op", ErrBatchApplyRequiresIsolation, index)
		}
		if validate != nil {
			if err := validate(index, next, report); err != nil {
				return nil, reports, fmt.Errorf("%w: commit %d: %w", ErrBatchApplyRequiresIsolation, index, err)
			}
		}
		reports = append(reports, report)
	}
	next.cow = nil
	return next, reports, nil
}

// ApplyCommitInPlaceForStorage replays a commit into a private graph being
// loaded from storage. The caller must discard the graph when an error occurs.
func (g *Graph) ApplyCommitInPlaceForStorage(commit Commit) error {
	return g.ApplyCommitInPlaceForStorageWithOptions(commit, ApplyOptions{})
}

// ApplyCommitInPlaceForStorageWithOptions replays a commit into a private graph
// being loaded from storage with explicit compatibility options.
func (g *Graph) ApplyCommitInPlaceForStorageWithOptions(commit Commit, options ApplyOptions) error {
	if commit.Version <= g.Version {
		return fmt.Errorf("commit version %d must be greater than graph version %d", commit.Version, g.Version)
	}
	legacyMerge, err := commitUsesLegacyMergeSemantics(commit, options.LegacyUntaggedMergeSemantics)
	if err != nil {
		return err
	}
	if err := g.ensureContentFingerprint(); err != nil {
		return err
	}
	g.Version = commit.Version
	_, err = g.applyMutations(commit, false, legacyMerge)
	return err
}

func commitUsesLegacyMergeSemantics(commit Commit, legacyUntagged bool) (bool, error) {
	if commit.MergeSemantics < 0 || commit.MergeSemantics > MergeSemanticsV1 {
		return false, fmt.Errorf("unsupported commit merge semantics %d", commit.MergeSemantics)
	}
	if commit.MergeSemantics >= MergeSemanticsV1 {
		return false, nil
	}
	return legacyUntagged, nil
}

// ApplyCommitInPlaceForStorageDroppingMissingRelationTypeEdges is reserved for
// explicit data-loss repair. Invalid edge upserts are omitted while every other
// mutation in the commit is replayed normally.
func (g *Graph) ApplyCommitInPlaceForStorageDroppingMissingRelationTypeEdges(commit Commit, options ApplyOptions) ([]Edge, error) {
	available := make(map[string]struct{}, len(g.RelationTypes)+len(commit.Mutations.UpsertRelationTypes))
	for name := range g.RelationTypes {
		available[name] = struct{}{}
	}
	for _, name := range commit.Mutations.DeleteRelationTypes {
		delete(available, name)
	}
	for _, relationType := range commit.Mutations.UpsertRelationTypes {
		normalized, err := normalizeRelationType(relationType)
		if err != nil {
			return nil, err
		}
		available[normalized.Name] = struct{}{}
	}
	kept := make([]Edge, 0, len(commit.Mutations.UpsertEdges))
	dropped := make([]Edge, 0)
	for _, edge := range commit.Mutations.UpsertEdges {
		normalized, err := normalizeEdge(edge)
		if err != nil {
			return nil, err
		}
		if _, ok := available[normalized.Type]; !ok {
			dropped = append(dropped, canonicalizeEdge(normalized, commit.Version, commit.CreatedAt))
			continue
		}
		kept = append(kept, edge)
	}
	commit.Mutations.UpsertEdges = kept
	if err := g.ApplyCommitInPlaceForStorageWithOptions(commit, options); err != nil {
		return nil, err
	}
	return dropped, nil
}

func (g *Graph) applyCommitToCopy(clone *Graph, commit Commit, options ApplyOptions) (*Graph, ApplyReport, error) {
	if commit.Version <= g.Version {
		return nil, ApplyReport{}, fmt.Errorf("commit version %d must be greater than graph version %d", commit.Version, g.Version)
	}
	policyReport := ApplyReport{}
	fieldsPrepared := false
	if options.SourcePolicy != nil {
		var err error
		resolveKind := func(id string) string {
			resolved := clone.ResolveEntityReference(id)
			if resolved == "" {
				return ""
			}
			if entity, ok := clone.GetEntity(resolved); ok {
				return entity.Kind
			}
			return ""
		}
		commit.Mutations, policyReport, err = ApplySourcePolicyWithKindResolver(commit.Mutations, *options.SourcePolicy, resolveKind)
		if err != nil {
			return nil, ApplyReport{}, err
		}
		fieldsPrepared = true
	}
	clone.Version = commit.Version
	legacyMerge, err := commitUsesLegacyMergeSemantics(commit, options.LegacyUntaggedMergeSemantics)
	if err != nil {
		return nil, ApplyReport{}, err
	}
	report, err := clone.applyMutations(commit, fieldsPrepared, legacyMerge)
	if err != nil {
		return nil, ApplyReport{}, err
	}
	report.Suppressed = append(policyReport.Suppressed, report.Suppressed...)
	clone.cow = nil
	return clone, report, nil
}

func (g *Graph) applyMutations(commit Commit, fieldsPrepared bool, legacyMerge bool) (ApplyReport, error) {
	if err := g.useCommitIdentity(commit); err != nil {
		return ApplyReport{}, err
	}
	report := ApplyReport{}
	tracker := newMutationFingerprintTracker(g)
	affected := newUniqueStringCollector(&report.AffectedEntityIDs)
	affectedEdges := newUniqueStringCollector(&report.AffectedEdgeIDs)
	now := commit.CreatedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	for _, edgeID := range commit.Mutations.DeleteEdges {
		if edgeID == "" {
			return ApplyReport{}, fmt.Errorf("delete edge id is required")
		}
		resolved, err := g.resolveEdgeReference(edgeID)
		if err != nil {
			return ApplyReport{}, err
		}
		if resolved != "" {
			tracker.touchEdge(resolved)
			affectedEdges.add(resolved)
			edge := g.Edges.At(resolved)
			g.removeEdgeFromIndexes(resolved, edge)
			g.Edges.Delete(resolved)
		}
	}
	for _, request := range commit.Mutations.DeleteEdgeRequests {
		edgeID, err := g.resolveEdgeDeleteRequest(request)
		if err != nil {
			return ApplyReport{}, err
		}
		if edgeID == "" {
			continue
		}
		edge, ok := g.Edges.Get(edgeID)
		if !ok {
			continue
		}
		existingOwner := ownerFromEdge(edge, edge.Version, edge.UpdatedAt)
		if edge.ExistenceSource != nil {
			existingOwner = *edge.ExistenceSource
		}
		incomingOwner := sourceForDelete(request, commit.Version, now)
		if sourceCanDeleteEdge(existingOwner, incomingOwner) {
			tracker.touchEdge(edgeID)
			affectedEdges.add(edgeID)
			g.removeEdgeFromIndexes(edgeID, edge)
			g.Edges.Delete(edgeID)
			continue
		}
		report.Suppressed = append(report.Suppressed, existenceConflict(edgeID, request, existingOwner, incomingOwner))
	}
	for _, request := range commit.Mutations.DeleteEntityRequests {
		entityID, err := g.resolveEntityDeleteRequest(request)
		if err != nil {
			return ApplyReport{}, err
		}
		if entityID == "" {
			continue
		}
		entity, ok := g.Entities.Get(entityID)
		if !ok {
			continue
		}
		existingOwner := ownerFromEntity(entity, entity.Version, entity.UpdatedAt)
		if entity.ExistenceSource != nil {
			existingOwner = *entity.ExistenceSource
		}
		incomingOwner := sourceForEntityDelete(request, commit.Version, now)
		if sourceCanDeleteEntity(existingOwner, incomingOwner) {
			incident := g.incidentEdgeIDs(entityID)
			tracker.touchEntity(entityID)
			for _, edgeID := range incident {
				tracker.touchEdge(edgeID)
			}
			affectedEdges.add(incident...)
			g.deleteEntityForceWithEdges(entityID, incident)
			affected.add(entityID)
			continue
		}
		report.Suppressed = append(report.Suppressed, entityExistenceConflict(entityID, request, existingOwner, incomingOwner))
	}
	for _, entityID := range commit.Mutations.DeleteEntities {
		if entityID == "" {
			return ApplyReport{}, fmt.Errorf("delete entity id is required")
		}
		resolved := g.ResolveEntityReference(entityID)
		if resolved == "" {
			continue
		}
		incident := g.incidentEdgeIDs(resolved)
		tracker.touchEntity(resolved)
		for _, edgeID := range incident {
			tracker.touchEdge(edgeID)
		}
		affectedEdges.add(incident...)
		g.deleteEntityForceWithEdges(resolved, incident)
		affected.add(resolved)
	}
	if err := g.applyRelationTypeDeletes(
		commit.Mutations.DeleteRelationTypes,
		tracker,
		affectedEdges,
	); err != nil {
		return ApplyReport{}, err
	}
	if err := g.applyCITypeMutations(
		commit.Mutations.DeleteCITypes,
		commit.Mutations.UpsertCITypes,
		tracker,
	); err != nil {
		return ApplyReport{}, err
	}
	if err := g.applyRelationTypeUpserts(
		commit.Mutations.UpsertRelationTypes,
		tracker,
	); err != nil {
		return ApplyReport{}, err
	}
	uniqueValidator, err := newUniqueEntityValidator(
		g,
		entityMutationKinds(g, commit.Mutations),
	)
	if err != nil {
		return ApplyReport{}, err
	}
	fieldSpecsByKind := make(map[string]map[string]FieldSpec)
	for _, entity := range commit.Mutations.UpsertEntities {
		prepared, err := g.prepareEntityUpsert(
			entity,
			fieldSpecsByKind,
			commit.Version,
			now,
			fieldsPrepared,
			legacyMerge,
		)
		if err != nil {
			return ApplyReport{}, err
		}
		normalized := prepared.entity
		tracker.touchEntity(prepared.targetID)
		report.CanonicalEntities = append(report.CanonicalEntities, prepared.canonical)
		report.Suppressed = append(report.Suppressed, prepared.suppressed...)
		if !prepared.existed {
			stampFieldSources(&normalized, commit.Version, now)
		}
		normalized.UpdatedAt = now
		normalized.Version = commit.Version
		if err := uniqueValidator.validate(normalized); err != nil {
			return ApplyReport{}, err
		}
		newIdentities := g.identitySignatures(normalized)
		if err := g.validateIdentityIndexAvailableWithSignatures(normalized, newIdentities); err != nil {
			return ApplyReport{}, err
		}
		if prepared.existed {
			g.updateEntityIndexesWithSignatures(normalized.ID, prepared.previous, normalized, newIdentities)
		} else {
			g.addEntityToIndexesWithSignatures(normalized.ID, normalized, newIdentities)
		}
		clearEntityWriteMetadata(&normalized)
		g.Entities.Set(normalized.ID, normalized)
		uniqueValidator.add(normalized)
		affected.add(normalized.ID)
	}
	for _, mutation := range commit.Mutations.ConditionalEntities {
		if mutation.Delete {
			continue
		}
		if err := g.applyConditionalEntityMutation(
			mutation, commit.Version, now, uniqueValidator, fieldSpecsByKind,
			tracker, affected, affectedEdges,
		); err != nil {
			return ApplyReport{}, err
		}
	}
	for _, mutation := range commit.Mutations.ConditionalEntities {
		if !mutation.Delete {
			continue
		}
		if err := g.applyConditionalEntityMutation(
			mutation, commit.Version, now, uniqueValidator, fieldSpecsByKind,
			tracker, affected, affectedEdges,
		); err != nil {
			return ApplyReport{}, err
		}
	}
	for _, request := range commit.Mutations.MarkSourceStale {
		staleReport, err := g.applySourceStale(request, commit.Version, now, tracker, legacyMerge)
		if err != nil {
			return ApplyReport{}, err
		}
		report.Suppressed = append(report.Suppressed, staleReport.Suppressed...)
		affected.add(staleReport.AffectedEntityIDs...)
		affectedEdges.add(staleReport.AffectedEdgeIDs...)
	}
	for _, merge := range commit.Mutations.MergeEntities {
		tracker.touchMerge(merge)
		if err := g.applyMerge(
			merge,
			commit.Version,
			now,
			uniqueValidator,
			fieldSpecsByKind,
			tracker,
			affected,
			affectedEdges,
			legacyMerge,
		); err != nil {
			return ApplyReport{}, err
		}
	}
	for _, split := range commit.Mutations.SplitEntities {
		if err := g.applySplit(
			split,
			commit.Version,
			now,
			uniqueValidator,
			fieldSpecsByKind,
			tracker,
			affected,
			affectedEdges,
			&report.Suppressed,
			fieldsPrepared,
			legacyMerge,
		); err != nil {
			return ApplyReport{}, err
		}
	}
	for _, edge := range commit.Mutations.UpsertEdges {
		normalized, err := normalizeEdge(edge)
		if err != nil {
			return ApplyReport{}, err
		}
		sanitizeIncomingEdgeSources(&normalized)
		incomingID := firstNonEmpty(normalized.ID, normalized.ExternalID)
		normalized = canonicalizeEdge(normalized, commit.Version, now)
		tracker.touchEdge(normalized.ID)
		affectedEdges.add(normalized.ID)
		report.CanonicalEdges = append(report.CanonicalEdges, EdgeCanonicalization{
			CanonicalID: normalized.ID,
			IncomingID:  incomingID,
			Type:        normalized.Type,
			From:        normalized.From,
			To:          normalized.To,
		})
		if err := g.validateEdge(normalized); err != nil {
			return ApplyReport{}, err
		}
		previous, exists := g.Edges.Get(normalized.ID)
		if exists {
			if err := previous.checkIdentity(normalized.Type, normalized.From, normalized.To); err != nil {
				return ApplyReport{}, err
			}
			var mergeReport ApplyReport
			normalized, mergeReport = mergeEdgeForUpsertWithLegacy(previous, normalized, normalized.ID, incomingID, commit.Version, now, legacyMerge)
			report.Suppressed = append(report.Suppressed, mergeReport.Suppressed...)
			if !previous.CreatedAt.IsZero() {
				normalized.CreatedAt = previous.CreatedAt
			}
		} else {
			if normalized.CreatedAt.IsZero() {
				normalized.CreatedAt = now
			}
			stampEdgeSources(&normalized, commit.Version, now)
		}
		normalized.UpdatedAt = now
		normalized.Version = commit.Version
		var prevAliases, nextAliases []string
		indexChanged := !exists || previous.Type != normalized.Type || previous.From != normalized.From || previous.To != normalized.To
		if exists {
			prevAliases = edgeAliasValues(previous)
			nextAliases = edgeAliasValues(normalized)
			if !indexChanged {
				indexChanged = !slices.Equal(prevAliases, nextAliases)
			}
		}
		if exists && indexChanged {
			g.removeEdgeFromIndexesWithAliases(normalized.ID, previous, prevAliases)
		}
		g.Edges.Set(normalized.ID, normalized)
		if indexChanged {
			if exists {
				g.addEdgeToIndexesWithAliases(normalized.ID, normalized, nextAliases)
			} else {
				g.addEdgeToIndexes(normalized.ID, normalized)
			}
		}
		if err := g.validateCardinality(normalized); err != nil {
			return ApplyReport{}, err
		}
	}
	g.refreshEntityPartitions(tracker)
	if err := tracker.finish(&report); err != nil {
		return ApplyReport{}, err
	}
	return report, nil
}
