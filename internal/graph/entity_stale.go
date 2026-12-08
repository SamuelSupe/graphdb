package graph

import (
	"fmt"
	"strings"
	"time"
)

func (g *Graph) applySourceStale(request SourceStaleRequest, version int64, now time.Time, tracker *mutationFingerprintTracker, legacyMerge bool) (ApplyReport, error) {
	request.Source = strings.TrimSpace(request.Source)
	request.Kind = strings.TrimSpace(request.Kind)
	request.Action = strings.TrimSpace(request.Action)
	if request.Source == "" {
		return ApplyReport{}, fmt.Errorf("mark source stale requires source")
	}
	if request.Action == "" {
		request.Action = "mark_stale"
	}
	if !legacyMerge && request.Action != "mark_stale" && request.Action != "delete" {
		return ApplyReport{}, fmt.Errorf("unsupported source stale action %q", request.Action)
	}
	observed := observedExternalIDSet(request.ObservedExternalIDs)
	report := ApplyReport{}
	affected := newUniqueStringCollector(&report.AffectedEntityIDs)
	affectedEdges := newUniqueStringCollector(&report.AffectedEdgeIDs)
	var ids []string
	if request.Kind != "" && g.kindEntityIDs.Len() > 0 {
		if kindIDs := g.kindEntityIDs.At(request.Kind); kindIDs != nil {
			ids = sortedFieldIDs(kindIDs)
		}
	} else {
		ids = sortedEntityIDs(g.Entities)
	}
	for _, entityID := range ids {
		current, ok := g.Entities.Get(entityID)
		if !ok {
			continue
		}
		if request.Kind != "" && current.Kind != request.Kind {
			continue
		}
		if !entitySourceMissing(current, request.Source, observed) {
			continue
		}
		switch request.Action {
		case "mark_stale":
			entity := copyEntity(current)
			tracker.touchEntity(entityID)
			markEntitySourceStale(&entity, request.Source, version, now)
			entity.Version = version
			entity.UpdatedAt = now
			g.Entities.Set(entityID, entity)
			affected.add(entityID)
		case "delete":
			var existingOwner FieldSource
			if current.ExistenceSource != nil {
				existingOwner = *current.ExistenceSource
			} else {
				existingOwner = ownerFromEntity(current, current.Version, current.UpdatedAt)
			}
			incomingOwner := sourceForStaleDelete(request, version, now)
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
			report.Suppressed = append(report.Suppressed, staleDeleteConflict(entityID, request, existingOwner, incomingOwner))
		default:
			return ApplyReport{}, fmt.Errorf("unsupported source stale action %q", request.Action)
		}
	}
	return report, nil
}

func observedExternalIDSet(values []string) map[string]struct{} {
	out := make(map[string]struct{}, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			out[value] = struct{}{}
		}
	}
	return out
}

func entitySourceMissing(entity Entity, source string, observed map[string]struct{}) bool {
	matched := false
	for _, item := range entity.Sources {
		if item.Source != source || item.ExternalID == "" {
			continue
		}
		matched = true
		if _, ok := observed[item.ExternalID]; ok {
			return false
		}
	}
	return matched
}

func markEntitySourceStale(entity *Entity, source string, version int64, staleAt time.Time) {
	for i := range entity.Sources {
		if entity.Sources[i].Source != source {
			continue
		}
		entity.Sources[i].Stale = true
		entity.Sources[i].StaleAt = staleAt
	}
}

func sourceForStaleDelete(request SourceStaleRequest, version int64, updatedAt time.Time) FieldSource {
	return FieldSource{
		Source:     request.Source,
		Priority:   request.SourceRank,
		Confidence: request.Confidence,
		Version:    version,
		UpdatedAt:  updatedAt,
	}
}

func staleDeleteConflict(entityID string, request SourceStaleRequest, existing FieldSource, incoming FieldSource) FieldConflict {
	return FieldConflict{
		ResourceType:     "entity",
		EntityID:         entityID,
		Field:            "__existence__",
		ExistingSource:   existing.Source,
		ExistingPriority: existing.Priority,
		IncomingSource:   incoming.Source,
		IncomingPriority: incoming.Priority,
		ExistingValue:    true,
		IncomingValue:    false,
		Message:          "stale entity delete was ignored because source priority is lower",
	}
}
