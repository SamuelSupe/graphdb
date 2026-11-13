package storage

import (
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

// entityPageHashJSONStable recognizes pages whose persisted JSON is unchanged by
// normalizeGraphEntities. Decoded Parquet values normally satisfy this check,
// avoiding a full-page marshal/unmarshal and its temporary graph. This is only
// a read-only fast path: unusual values keep the legacy normalization contract.
func entityPageHashJSONStable(entities []graph.Entity) bool {
	for _, entity := range entities {
		if !hashJSONStringsStable(entity.ID, entity.Kind, entity.Source, entity.ExternalID, entity.SplitFrom) ||
			!hashJSONTimeStable(entity.CreatedAt) || !hashJSONTimeStable(entity.UpdatedAt) ||
			!hashJSONValueStable(entity.Fields, 0) || !hashJSONValueStable(entity.Identity, 0) {
			return false
		}
		for key, mode := range entity.FieldWriteModes {
			if !hashJSONStringsStable(key, mode) {
				return false
			}
		}
		for key, source := range entity.FieldSources {
			if !hashJSONStringsStable(key, source.Source) || !hashJSONTimeStable(source.UpdatedAt) {
				return false
			}
		}
		if source := entity.ExistenceSource; source != nil &&
			(!utf8.ValidString(source.Source) || !hashJSONTimeStable(source.UpdatedAt)) {
			return false
		}
		for _, source := range entity.Sources {
			if !hashJSONStringsStable(source.Source, source.ExternalID) ||
				!hashJSONTimeStable(source.ObservedAt) || !hashJSONTimeStable(source.StaleAt) {
				return false
			}
		}
		if !hashJSONStringsStable(entity.MergedFrom...) {
			return false
		}
		// Entity.UnmarshalJSON canonicalizes API labels stored in this field.
		// Only already sorted, distinct, trimmed labels may bypass that method.
		if value := entity.Fields[graph.ReservedLabelsField]; value != nil {
			labels, ok := value.([]any)
			if !ok {
				return false
			}
			previous := ""
			for i, value := range labels {
				label, ok := value.(string)
				if !ok || label == "" || strings.TrimSpace(label) != label || (i > 0 && label <= previous) {
					return false
				}
				previous = label
			}
		}
	}
	return true
}

func hashJSONStringsStable(values ...string) bool {
	for _, value := range values {
		if !utf8.ValidString(value) {
			return false
		}
	}
	return true
}

func hashJSONTimeStable(value time.Time) bool {
	// RFC3339 drops timezone offset seconds. Let the old round trip handle
	// such times instead of changing their historical UTC hash representation.
	_, offset := value.Zone()
	return offset%60 == 0
}

func hashJSONValueStable(value any, depth int) bool {
	// Cycles and deeply nested values must go through encoding/json's existing
	// validation rather than recurse indefinitely in this optimization.
	if depth > 64 {
		return false
	}
	switch typed := value.(type) {
	case nil, bool:
		return true
	case string:
		return utf8.ValidString(typed)
	case float64:
		return !math.IsNaN(typed) && !math.IsInf(typed, 0)
	case graph.Fields:
		return hashJSONValueStable(map[string]any(typed), depth)
	case map[string]any:
		for key, item := range typed {
			if !utf8.ValidString(key) || !hashJSONValueStable(item, depth+1) {
				return false
			}
		}
		return true
	case []any:
		for _, item := range typed {
			if !hashJSONValueStable(item, depth+1) {
				return false
			}
		}
		return true
	default:
		// Integers, json.Number, typed collections and custom JSON marshalers
		// may change after normalization; preserve the original fallback.
		return false
	}
}
