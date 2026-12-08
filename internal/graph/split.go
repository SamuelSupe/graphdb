package graph

import (
	"fmt"
	"time"
)

func (g *Graph) applySplit(
	request SplitRequest,
	version int64,
	now time.Time,
	uniqueValidator *uniqueEntityValidator,
	fieldSpecsByKind map[string]map[string]FieldSpec,
	tracker *mutationFingerprintTracker,
	affected *uniqueStringCollector,
	affectedEdges *uniqueStringCollector,
	suppressed *[]FieldConflict,
	fieldsPrepared bool,
	legacyMerge bool,
) error {
	if request.SourceID == "" {
		return fmt.Errorf("split source_id is required")
	}
	source, ok := g.Entities.Get(request.SourceID)
	if !ok {
		return fmt.Errorf("split source entity %q not found", request.SourceID)
	}
	if tracker != nil {
		tracker.touchEntityWithEdges(request.SourceID)
	}
	g.removeEntityFromIndexes(request.SourceID, source)
	g.Entities.Delete(request.SourceID)
	affected.add(request.SourceID)
	for _, edgeID := range g.incidentEdgeIDs(request.SourceID) {
		edge, ok := g.Edges.Get(edgeID)
		if !ok {
			continue
		}
		g.removeEdgeFromIndexes(edgeID, edge)
		g.Edges.Delete(edgeID)
		affectedEdges.add(edgeID)
	}
	for _, entity := range request.Entities {
		normalized, err := normalizeEntityWithOptions(entity, fieldsPrepared)
		if err != nil {
			return err
		}
		sanitizeIncomingEntitySourcesWithLegacy(&normalized, legacyMerge)
		if normalized.ID == "" {
			if normalized.Source != "" && normalized.ExternalID != "" {
				normalized.ID = canonicalEntityID(normalized)
			}
			if normalized.ID == "" {
				return fmt.Errorf("split replacement entity id is required")
			}
		}
		fields, err := g.effectiveFieldsCached(
			normalized.Kind,
			fieldSpecsByKind,
		)
		if err != nil {
			return err
		}
		if err := g.applyEntitySchemaWithSpecs(
			&normalized,
			fields,
		); err != nil {
			return err
		}
		if normalized.ID == request.SourceID {
			return fmt.Errorf(
				"split replacement cannot reuse source id %q",
				request.SourceID,
			)
		}
		if _, exists := g.Entities.Get(normalized.ID); exists {
			return fmt.Errorf(
				"split replacement entity %q already exists",
				normalized.ID,
			)
		}
		if tracker != nil {
			tracker.touchEntity(normalized.ID)
		}
		normalized.SplitFrom = request.SourceID
		normalized.Version = version
		normalized.CreatedAt = now
		normalized.UpdatedAt = now
		stampFieldSources(&normalized, version, now)
		if err := uniqueValidator.validate(normalized); err != nil {
			return err
		}
		if err := g.validateIdentityIndexAvailable(normalized); err != nil {
			return err
		}
		if suppressed != nil {
			*suppressed = append(*suppressed, entityFieldConflictsForTarget(normalized, normalized.ID)...)
		}
		clearEntityWriteMetadata(&normalized)
		g.Entities.Set(normalized.ID, normalized)
		g.addEntityToIndexes(normalized.ID, normalized)
		uniqueValidator.add(normalized)
		affected.add(normalized.ID)
	}
	return nil
}
