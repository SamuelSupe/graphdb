package query

import (
	"cmp"
	"encoding/base64"
	"encoding/json"
	"strings"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

const timeSortLayout = "2006-01-02T15:04:05.000000000Z07:00"

var defaultIDSortSpec = []SortSpec{{Field: "id"}}

func compareResults(left, right Result, specs []SortSpec) int {
	if len(specs) == 0 && left.Path != nil && right.Path != nil {
		return comparePathIdentityOrder(*left.Path, *right.Path)
	}
	if len(specs) == 0 {
		specs = defaultIDSortSpec
	}
	for _, spec := range specs {
		lv := resultValue(left, spec.Field)
		rv := resultValue(right, spec.Field)
		cmp := compareAny(lv, rv)
		if cmp == 0 {
			continue
		}
		if spec.Desc {
			return -cmp
		}
		return cmp
	}
	if left.Edge == nil && right.Edge == nil && left.Entity != nil && right.Entity != nil {
		return strings.Compare(left.Entity.ID, right.Entity.ID)
	}
	if left.Edge != nil && right.Edge != nil && left.Direction == right.Direction {
		return strings.Compare(left.Edge.ID, right.Edge.ID)
	}
	return strings.Compare(resultIdentity(left), resultIdentity(right))
}

func comparePathIdentityOrder(left, right graph.Path) int {
	n := min(len(left.Edges), len(right.Edges))
	for i := 0; i < n; i++ {
		if order := strings.Compare(left.Edges[i].ID, right.Edges[i].ID); order != 0 {
			return order
		}
	}
	if order := cmp.Compare(len(left.Edges), len(right.Edges)); order != 0 {
		return order
	}
	m := min(len(left.Entities), len(right.Entities))
	for i := 0; i < m; i++ {
		if order := strings.Compare(left.Entities[i].ID, right.Entities[i].ID); order != 0 {
			return order
		}
	}
	return cmp.Compare(len(left.Entities), len(right.Entities))
}

func resultValue(result Result, field string) any {
	if result.Entity != nil {
		value := entityValue(result.Entity, field)
		if value != nil || result.Edge == nil || strings.HasPrefix(field, "fields.") || strings.HasPrefix(field, "identity.") {
			return value
		}
		// A null entity field still owns its name when a neighbor also has an edge.
		if _, exists := entityFilterValue(result.Entity, field); exists {
			return nil
		}
	}
	if result.Edge != nil {
		switch field {
		case "id":
			return result.Edge.ID
		case "type", "relation_type":
			return result.Edge.Type
		case "from":
			return result.Edge.From
		case "to":
			return result.Edge.To
		}
		return result.Edge.Fields[field]
	}
	if result.Path != nil {
		switch field {
		case "length", "depth":
			return len(result.Path.Edges)
		case "end_id":
			return pathEnd(*result.Path).ID
		}
		if len(result.Path.Entities) > 0 {
			end := pathEnd(*result.Path)
			return entityValue(&end, field)
		}
	}
	return nil
}

func resultIdentity(result Result) string {
	if result.identity != "" {
		return result.identity
	}
	if result.Edge != nil {
		if result.Direction != "" {
			return "edge:" + result.Direction + ":" + result.Edge.ID
		}
		return "edge:" + result.Edge.ID
	}
	if result.Entity != nil {
		return "entity:" + result.Entity.ID
	}
	if result.Path != nil {
		entityIDs := make([]string, 0, len(result.Path.Entities))
		for _, entity := range result.Path.Entities {
			entityIDs = append(entityIDs, entity.ID)
		}
		encoded, _ := json.Marshal(entityIDs)
		return legacyPathIdentity(*result.Path) + "\x1f" +
			base64.RawURLEncoding.EncodeToString(encoded)
	}
	return "empty"
}

func legacyPathIdentity(path graph.Path) string {
	parts := make([]string, 0, len(path.Edges))
	for _, edge := range path.Edges {
		parts = append(parts, edge.ID)
	}
	return "path:" + strings.Join(parts, ">")
}

func resultMatchesCursor(result Result, after string) bool {
	if resultIdentity(result) == after {
		return true
	}
	return result.Path != nil && legacyPathIdentity(*result.Path) == after
}

func compareAny(left, right any) int {
	if ls, lok := left.(string); lok {
		if rs, rok := right.(string); rok {
			return strings.Compare(ls, rs)
		}
	}
	lf, lok := asFloat(left)
	rf, rok := asFloat(right)
	if lok && rok {
		return cmp.Compare(lf, rf)
	}
	if lok != rok {
		if lok {
			return -1
		}
		return 1
	}
	return strings.Compare(filterText(left), filterText(right))
}

func applyProjection(result *Result, fields []string) {
	if len(fields) == 0 || result.Entity == nil {
		return
	}
	projected := map[string]any{}
	entityFields := graph.Fields{}
	for _, field := range fields {
		value := entityValue(result.Entity, field)
		projected[field] = value
		name, ok := projectionEntityFieldName(field)
		if !ok {
			continue
		}
		if field == "labels" {
			if _, exists := result.Entity.Fields[graph.ReservedLabelsField]; !exists {
				name = "labels"
			}
		}
		if _, ok := result.Entity.Fields[name]; ok {
			entityFields[name] = value
		}
	}
	result.Fields = projected
	result.Entity.Fields = entityFields
	trimEntityFieldSources(result.Entity, entityFields)
	trimEntityFieldWriteModes(result.Entity, entityFields)
}

func projectionEntityFieldName(field string) (string, bool) {
	if field == "labels" {
		return graph.ReservedLabelsField, true
	}
	switch field {
	case "", "id", "kind", "source", "external_id", "confidence", "source_priority", "created_at", "updated_at":
		return "", false
	}
	if strings.HasPrefix(field, "identity.") {
		return "", false
	}
	if strings.HasPrefix(field, "fields.") {
		name := strings.TrimPrefix(field, "fields.")
		return name, name != ""
	}
	return field, true
}

func trimEntityFieldSources(entity *graph.Entity, fields graph.Fields) {
	if entity == nil || len(entity.FieldSources) == 0 {
		return
	}
	if len(fields) == 0 {
		entity.FieldSources = nil
		return
	}
	next := map[string]graph.FieldSource{}
	for field := range fields {
		if source, ok := entity.FieldSources[field]; ok {
			next[field] = source
		}
	}
	if len(next) == 0 {
		entity.FieldSources = nil
		return
	}
	entity.FieldSources = next
}

func trimEntityFieldWriteModes(entity *graph.Entity, fields graph.Fields) {
	if entity == nil || len(entity.FieldWriteModes) == 0 {
		return
	}
	if len(fields) == 0 {
		entity.FieldWriteModes = nil
		return
	}
	next := make(map[string]string, min(len(entity.FieldWriteModes), len(fields)))
	for field := range fields {
		if mode, ok := entity.FieldWriteModes[field]; ok {
			next[field] = mode
		}
	}
	if len(next) == 0 {
		entity.FieldWriteModes = nil
		return
	}
	entity.FieldWriteModes = next
}

func pathEnd(path graph.Path) graph.Entity {
	if len(path.Entities) == 0 {
		return graph.Entity{}
	}
	return path.Entities[len(path.Entities)-1]
}
