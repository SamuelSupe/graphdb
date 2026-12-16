package graph

import (
	"reflect"
	"sort"
	"time"
)

func mergeEdgeForUpsert(existing Edge, incoming Edge, canonicalID string, incomingID string, version int64, updatedAt time.Time) (Edge, ApplyReport) {
	return mergeEdgeForUpsertWithLegacy(existing, incoming, canonicalID, incomingID, version, updatedAt, false)
}

func mergeEdgeForUpsertWithLegacy(existing Edge, incoming Edge, canonicalID string, incomingID string, version int64, updatedAt time.Time, legacyMerge bool) (Edge, ApplyReport) {
	merged := copyEdge(existing)
	backfillEdgeSources(&merged, merged.Version, merged.UpdatedAt)
	incomingOwner := writeOwnerFromEdge(incoming, version, updatedAt)
	report := ApplyReport{}
	if len(incoming.Fields) > 0 && merged.Fields == nil {
		merged.Fields = make(Fields, len(incoming.Fields))
	}
	for _, field := range sortedFieldKeys(incoming.Fields) {
		value := incoming.Fields[field]
		current, exists := merged.Fields[field]
		if !exists {
			merged.Fields[field] = copyAny(value)
			setEdgeFieldSource(&merged, field, incomingOwner)
			continue
		}
		if isEmptyFieldValue(current) {
			if legacyMerge || !isEmptyFieldValue(value) || incomingCanOverwrite(edgeFieldSourceOrOwner(merged, field), incomingOwner) {
				merged.Fields[field] = copyAny(value)
				setEdgeFieldSource(&merged, field, incomingOwner)
			}
			continue
		}
		existingOwner := edgeFieldSourceOrOwner(merged, field)
		if isEmptyFieldValue(value) {
			report.Suppressed = append(report.Suppressed, edgeConflict(canonicalID, incomingID, field, existingOwner, incomingOwner, current, value, "incoming empty edge field value was ignored because upsert does not clear existing values"))
			continue
		}
		if incomingCanOverwrite(existingOwner, incomingOwner) {
			merged.Fields[field] = copyAny(value)
			setEdgeFieldSource(&merged, field, incomingOwner)
			continue
		}
		if reflect.DeepEqual(current, value) {
			continue
		}
		report.Suppressed = append(report.Suppressed, edgeConflict(canonicalID, incomingID, field, existingOwner, incomingOwner, current, value, "incoming edge field value was ignored because source priority is lower"))
	}
	merged.Sources = mergeEdgeSources(merged.Sources, incoming.Sources)
	merged.Confidence = maxFloat(existing.Confidence, incoming.Confidence)
	merged.SourceRank = maxInt(existing.SourceRank, incoming.SourceRank)
	merged.Source = firstNonEmpty(existing.Source, incoming.Source)
	merged.ExternalID = firstNonEmpty(existing.ExternalID, incoming.ExternalID)
	if merged.ExistenceSource == nil || incomingCanOverwrite(*merged.ExistenceSource, incomingOwner) {
		merged.ExistenceSource = &incomingOwner
	}
	merged.ID = canonicalID
	merged.Type = incoming.Type
	merged.From = incoming.From
	merged.To = incoming.To
	return merged, report
}

func edgeConflict(edgeID string, incomingID string, field string, existing FieldSource, incoming FieldSource, existingValue any, incomingValue any, message string) FieldConflict {
	return FieldConflict{
		ResourceType:     "edge",
		EdgeID:           edgeID,
		CanonicalID:      edgeID,
		IncomingID:       incomingID,
		Field:            field,
		ExistingSource:   existing.Source,
		ExistingPriority: existing.Priority,
		IncomingSource:   incoming.Source,
		IncomingPriority: incoming.Priority,
		ExistingValue:    copyAny(existingValue),
		IncomingValue:    copyAny(incomingValue),
		Message:          message,
	}
}

func sourceForDelete(request EdgeDeleteRequest, version int64, updatedAt time.Time) FieldSource {
	return FieldSource{
		Source:     request.Source,
		Priority:   request.SourceRank,
		Confidence: request.Confidence,
		Version:    version,
		UpdatedAt:  updatedAt,
	}
}

func sourceCanDeleteEdge(existing FieldSource, incoming FieldSource) bool {
	return incoming.Priority >= existing.Priority
}

func existenceConflict(edgeID string, request EdgeDeleteRequest, existing FieldSource, incoming FieldSource) FieldConflict {
	incomingID := request.ID
	if incomingID == "" {
		incomingID = CanonicalEdgeIDParts(request.Type, request.From, request.To)
	}
	return edgeConflict(edgeID, incomingID, "__existence__", existing, incoming, true, false, "incoming edge delete was ignored because source priority is lower")
}

func mergeEdgeSet(edges *ShardedMap[Edge],
	version int64, updatedAt time.Time) (*ShardedMap[Edge], ApplyReport, error) {
	items := make([]Edge, 0, edges.Len())
	for _, edge := range edges.All() {
		items = append(items, edge)
	}
	sortEdgesForMerge(items)
	return mergeEdgeList(items, version, updatedAt)
}

func sortEdgesForMerge(edges []Edge) {
	sort.SliceStable(edges, func(i, j int) bool {
		left := edges[i]
		right := edges[j]
		if left.Version != right.Version {
			return left.Version < right.Version
		}
		if !left.UpdatedAt.Equal(right.UpdatedAt) {
			return left.UpdatedAt.Before(right.UpdatedAt)
		}
		if left.ID != right.ID {
			return left.ID < right.ID
		}
		leftKey := left.Type + "\x00" + left.From + "\x00" + left.To
		rightKey := right.Type + "\x00" + right.From + "\x00" + right.To
		return leftKey < rightKey
	})
}

func mergeStoredEdge(existing Edge, incoming Edge, canonicalID string, incomingID string, version int64, updatedAt time.Time) (Edge, ApplyReport) {
	merged := copyEdge(existing)
	backfillEdgeSources(&merged, merged.Version, merged.UpdatedAt)
	incomingCopy := copyEdge(incoming)
	incomingVersion := firstNonZero(incomingCopy.Version, version)
	incomingUpdatedAt := firstNonZeroTime(incomingCopy.UpdatedAt, updatedAt)
	backfillEdgeSources(&incomingCopy, incomingVersion, incomingUpdatedAt)
	report := ApplyReport{}
	if len(incomingCopy.Fields) > 0 && merged.Fields == nil {
		merged.Fields = make(Fields, len(incomingCopy.Fields))
	}
	for _, field := range sortedFieldKeys(incomingCopy.Fields) {
		value := incomingCopy.Fields[field]
		incomingOwner := edgeFieldSourceOrOwner(incomingCopy, field)
		current, exists := merged.Fields[field]
		if !exists || isEmptyFieldValue(current) {
			if !exists || !isEmptyFieldValue(value) {
				merged.Fields[field] = copyAny(value)
				setEdgeFieldSource(&merged, field, incomingOwner)
			}
			continue
		}
		existingOwner := edgeFieldSourceOrOwner(merged, field)
		if isEmptyFieldValue(value) {
			report.Suppressed = append(report.Suppressed, edgeConflict(canonicalID, incomingID, field, existingOwner, incomingOwner, current, value, "incoming empty edge field value was ignored because upsert does not clear existing values"))
			continue
		}
		if incomingCanOverwrite(existingOwner, incomingOwner) {
			merged.Fields[field] = copyAny(value)
			setEdgeFieldSource(&merged, field, incomingOwner)
			continue
		}
		if reflect.DeepEqual(current, value) {
			continue
		}
		report.Suppressed = append(report.Suppressed, edgeConflict(canonicalID, incomingID, field, existingOwner, incomingOwner, current, value, "incoming edge field value was ignored because source priority is lower"))
	}
	merged.Sources = mergeEdgeSources(merged.Sources, incomingCopy.Sources)
	merged.Confidence = maxFloat(existing.Confidence, incomingCopy.Confidence)
	merged.SourceRank = maxInt(existing.SourceRank, incomingCopy.SourceRank)
	merged.Source = firstNonEmpty(existing.Source, incomingCopy.Source)
	merged.ExternalID = firstNonEmpty(existing.ExternalID, incomingCopy.ExternalID)
	incomingExistence := writeOwnerFromEdge(incomingCopy, incomingVersion, incomingUpdatedAt)
	if incomingCopy.ExistenceSource != nil {
		incomingExistence = *incomingCopy.ExistenceSource
	}
	if merged.ExistenceSource == nil || incomingCanOverwrite(*merged.ExistenceSource, incomingExistence) {
		ownerCopy := incomingExistence
		merged.ExistenceSource = &ownerCopy
	}
	merged.ID = canonicalID
	merged.Type = incomingCopy.Type
	merged.From = incomingCopy.From
	merged.To = incomingCopy.To
	return merged, report
}

func mergeEdgeList(edges []Edge, version int64, updatedAt time.Time) (*ShardedMap[Edge], ApplyReport, error) {
	return mergeEdgeListWithLegacy(edges, version, updatedAt, false)
}

func mergeEdgeListWithLegacy(edges []Edge, version int64, updatedAt time.Time, legacyMerge bool) (*ShardedMap[Edge], ApplyReport, error) {
	next := NewShardedMap[Edge]()
	report := ApplyReport{}
	for _, edge := range edges {
		edge = copyEdge(edge)
		incomingID := firstNonEmpty(edge.ID, edge.ExternalID)
		edge = canonicalizeEdge(edge, firstNonZero(edge.Version, version), firstNonZeroTime(edge.UpdatedAt, updatedAt))
		if existing, ok := next.Get(edge.ID); ok {
			if err := existing.checkIdentity(edge.Type, edge.From, edge.To); err != nil {
				return nil, ApplyReport{}, err
			}
			var mergeReport ApplyReport
			if legacyMerge {
				edge, mergeReport = mergeEdgeForUpsertWithLegacy(existing, edge, edge.ID, incomingID, firstNonZero(edge.Version, version), firstNonZeroTime(edge.UpdatedAt, updatedAt), true)
			} else {
				edge, mergeReport = mergeStoredEdge(existing, edge, edge.ID, incomingID, firstNonZero(edge.Version, version), firstNonZeroTime(edge.UpdatedAt, updatedAt))
			}
			report.Suppressed = append(report.Suppressed, mergeReport.Suppressed...)
			if !existing.CreatedAt.IsZero() {
				edge.CreatedAt = existing.CreatedAt
			}
		}
		next.Set(edge.ID, edge)
	}
	return next, report, nil
}

func firstNonZero(left int64, right int64) int64 {
	if left != 0 {
		return left
	}
	return right
}

func firstNonZeroTime(left time.Time, right time.Time) time.Time {
	if !left.IsZero() {
		return left
	}
	return right
}
