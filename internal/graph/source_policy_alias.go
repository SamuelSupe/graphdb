package graph

import (
	"maps"
	"sort"
)

func applyFieldAliasesToEntity(entity *Entity, policy SourcePolicy) []FieldConflict {
	return applyFieldAliasesToEntityIndexed(entity, newSourcePolicyIndex(policy))
}

func applyFieldAliasesToEntityIndexed(entity *Entity, idx *sourcePolicyIndex) []FieldConflict {
	if entity.Source == "" || len(entity.Fields) == 0 || len(idx.aliases) == 0 {
		return nil
	}
	aliases := idx.aliasesFor(entity.Source, entity.Kind)
	if len(aliases) == 0 {
		return nil
	}
	groups := map[string][]fieldAliasValue{}
	for alias, canonical := range aliases {
		value, ok := entity.Fields[alias]
		if ok {
			groups[canonical] = append(groups[canonical], fieldAliasValue{Alias: alias, Value: value, Mode: entity.FieldWriteModes[alias]})
		}
	}
	if len(groups) == 0 {
		return nil
	}
	fields := maps.Clone(entity.Fields)
	fieldSources := copyFieldSources(entity.FieldSources)
	fieldModes := copyFieldWriteModes(entity.FieldWriteModes)
	conflicts := make([]FieldConflict, 0)
	for _, canonical := range sortedAliasGroupKeys(groups) {
		values := groups[canonical]
		sort.Slice(values, func(i, j int) bool {
			return values[i].Alias < values[j].Alias
		})
		if canonicalValue, ok := fields[canonical]; ok {
			if fieldModes[canonical] != FieldMergeReplace {
				if marked, ok := firstMarkedAlias(values); ok {
					delete(fields, marked.Alias)
					moveAliasFieldSource(fieldSources, marked.Alias, canonical)
					moveAliasFieldMode(fieldModes, marked.Alias, canonical)
					if !fieldValuesEqual(canonicalValue, marked.Value) {
						conflicts = append(conflicts, aliasFieldConflict(*entity, canonical, canonical, marked.Value, canonicalValue, "incoming canonical field value was ignored because override alias field is present"))
					}
					fields[canonical] = marked.Value
					for _, incoming := range values {
						if incoming.Alias == marked.Alias {
							continue
						}
						delete(fields, incoming.Alias)
						delete(fieldSources, incoming.Alias)
						delete(fieldModes, incoming.Alias)
						if !fieldValuesEqual(marked.Value, incoming.Value) {
							conflicts = append(conflicts, aliasFieldConflict(*entity, canonical, incoming.Alias, marked.Value, incoming.Value, "incoming alias field value was ignored because another override alias mapped to the same canonical field"))
						}
					}
					continue
				}
			}
			for _, incoming := range values {
				delete(fields, incoming.Alias)
				delete(fieldSources, incoming.Alias)
				delete(fieldModes, incoming.Alias)
				if !fieldValuesEqual(canonicalValue, incoming.Value) {
					conflicts = append(conflicts, aliasFieldConflict(*entity, canonical, incoming.Alias, canonicalValue, incoming.Value, "incoming alias field value was ignored because canonical field is present"))
				}
			}
			continue
		}
		chosen := values[0]
		chosenMsg := "incoming alias field value was ignored because another alias mapped to the same canonical field"
		if marked, ok := firstMarkedAlias(values); ok {
			chosen = marked
			chosenMsg = "incoming alias field value was ignored because another override alias mapped to the same canonical field"
		}
		fields[canonical] = chosen.Value
		moveAliasFieldSource(fieldSources, chosen.Alias, canonical)
		moveAliasFieldMode(fieldModes, chosen.Alias, canonical)
		delete(fields, chosen.Alias)
		for _, incoming := range values {
			if incoming.Alias == chosen.Alias {
				continue
			}
			delete(fields, incoming.Alias)
			delete(fieldSources, incoming.Alias)
			delete(fieldModes, incoming.Alias)
			if !fieldValuesEqual(chosen.Value, incoming.Value) {
				conflicts = append(conflicts, aliasFieldConflict(*entity, canonical, incoming.Alias, chosen.Value, incoming.Value, chosenMsg))
			}
		}
	}
	entity.Fields = fields
	remapFieldConflicts(entity.FieldConflicts, aliases)
	if len(fieldSources) == 0 {
		entity.FieldSources = nil
	} else {
		entity.FieldSources = fieldSources
	}
	entity.FieldWriteModes = trimFieldWriteModesToFields(fieldModes, fields)
	return conflicts
}

type fieldAliasValue struct {
	Alias string
	Value any
	Mode  string
}

func aliasFieldConflict(entity Entity, canonical string, alias string, existing any, incoming any, message string) FieldConflict {
	return FieldConflict{
		ResourceType:     "entity",
		EntityID:         entity.ID,
		IncomingID:       firstNonEmpty(entity.ExternalID, entity.ID),
		Field:            canonical,
		AliasField:       alias,
		ExistingSource:   entity.Source,
		ExistingPriority: entity.SourceRank,
		IncomingSource:   entity.Source,
		IncomingPriority: entity.SourceRank,
		ExistingValue:    copyAny(existing),
		IncomingValue:    copyAny(incoming),
		Message:          message,
	}
}

func moveAliasFieldSource(values map[string]FieldSource, alias string, canonical string) {
	if len(values) == 0 {
		return
	}
	if _, ok := values[canonical]; ok {
		delete(values, alias)
		return
	}
	if source, ok := values[alias]; ok {
		values[canonical] = source
		delete(values, alias)
	}
}

func moveAliasFieldMode(values map[string]string, alias string, canonical string) {
	if len(values) == 0 {
		return
	}
	if mode, ok := values[alias]; ok {
		values[canonical] = mode
		delete(values, alias)
	}
}

func firstMarkedAlias(values []fieldAliasValue) (fieldAliasValue, bool) {
	for _, value := range values {
		if value.Mode == FieldMergeReplace {
			return value, true
		}
	}
	return fieldAliasValue{}, false
}

func remapFieldConflicts(conflicts []FieldConflict, aliases map[string]string) {
	for i := range conflicts {
		if canonical, ok := aliases[conflicts[i].Field]; ok {
			conflicts[i].Field = canonical
		}
	}
}

func sortedAliasGroupKeys(groups map[string][]fieldAliasValue) []string {
	keys := make([]string, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
