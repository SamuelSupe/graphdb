package graph

import "encoding/json"

// PartitionEntityReferences uses the same normalization, identity confidence
// thresholds and inherited unique fields as commit validation. The returned
// signatures identify authoritative distributed constraint records.
func (g *Graph) PartitionEntityReferences(entity Entity, incoming bool) (Entity, []string, error) {
	var fields map[string]FieldSpec
	var err error
	if incoming {
		entity, err = normalizeEntity(entity)
		if err != nil {
			return Entity{}, nil, err
		}
		sanitizeIncomingEntitySources(&entity)
		fields, err = g.EffectiveFields(entity.Kind)
		if err != nil {
			return Entity{}, nil, err
		}
		if err := g.validateExplicitEntityFieldsWithSpecs(&entity, fields); err != nil {
			return Entity{}, nil, err
		}
		// Apply schema defaults without enforcing Required so partial upserts on
		// CITypes with required fields can still discover default unique/identity
		// references during planning before merging with the existing entity.
		for name, spec := range fields {
			if spec.Default == nil {
				continue
			}
			if _, exists := entity.Fields[name]; !exists {
				if entity.Fields == nil {
					entity.Fields = Fields{}
				}
				entity.Fields[name] = copyAny(spec.Default)
			}
		}
		g.populateIdentity(&entity)
		if entity.ID == "" {
			entity.ID = canonicalEntityID(entity)
		}
	}
	signatures := g.identitySignatures(entity)
	if incoming {
		signatures = g.lookupIdentitySignatures(entity)
	}
	refs := make([]string, 0, len(signatures))
	for _, signature := range signatures {
		refs = append(refs, IdentityTuple("identity", entity.Kind, signature.Value))
	}
	if fields == nil {
		fields, err = g.EffectiveFields(entity.Kind)
		if err != nil {
			return Entity{}, nil, err
		}
	}
	for field, spec := range fields {
		if !spec.Unique {
			continue
		}
		value, ok := entity.Fields[field]
		if !ok {
			continue
		}
		key, scalar := ScalarIndexKey(value)
		if !scalar {
			encoded, err := json.Marshal(EqualityValue(value))
			if err != nil {
				return Entity{}, nil, err
			}
			key = "json:" + string(encoded)
		}
		refs = append(refs, IdentityTuple("unique", entity.Kind, field, key))
	}
	return entity, refs, nil
}
