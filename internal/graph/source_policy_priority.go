package graph

import "strings"

func applyFieldPrioritiesToEntity(entity *Entity, idx *sourcePolicyIndex) {
	if entity.Source == "" || len(entity.Fields) == 0 || len(idx.fieldPriorities) == 0 {
		return
	}
	source := strings.TrimSpace(entity.Source)
	kind := strings.TrimSpace(entity.Kind)
	if source == "" {
		return
	}
	for field := range entity.Fields {
		priority, ok := idx.fieldPriorityFor(source, kind, strings.TrimSpace(field))
		if !ok {
			continue
		}
		if entity.FieldSources == nil {
			entity.FieldSources = make(map[string]FieldSource, len(entity.Fields))
		}
		entity.FieldSources[field] = FieldSource{
			Source:     entity.Source,
			Priority:   priority,
			Confidence: entity.Confidence,
		}
	}
}
