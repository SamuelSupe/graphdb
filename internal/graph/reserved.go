package graph

import "time"

// ResolveEntityMetaField resolves standard entity metadata fields consistently
// across query filtering and conditional entity mutations.
func ResolveEntityMetaField(entity Entity, field string) (any, bool) {
	switch field {
	case "", "id":
		return entity.ID, true
	case "kind":
		return entity.Kind, true
	case "source":
		return entity.Source, true
	case "external_id":
		return entity.ExternalID, true
	case "confidence":
		return entity.Confidence, true
	case "source_priority":
		return entity.SourceRank, true
	case "version":
		return entity.Version, true
	case "created_at":
		return entity.CreatedAt.Format(time.RFC3339Nano), true
	case "updated_at":
		return entity.UpdatedAt.Format(time.RFC3339Nano), true
	case "labels":
		labels := EntityLabels(entity)
		return labels, len(labels) > 0
	default:
		return nil, false
	}
}
