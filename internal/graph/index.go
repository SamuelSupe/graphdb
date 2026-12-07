package graph

import (
	"slices"
)

func (g *Graph) rebuildIndexes() {
	g.neighborOrderMu.Lock()
	g.neighborOrder = nil
	g.neighborOrderBytes = 0
	g.neighborOrderShared = false
	g.neighborOrderMu.Unlock()
	g.entityPartitions = nil
	g.invalidateEntityOrder()
	g.invalidateFieldIndexOrder()
	g.cow = nil
	g.out = NewShardedMap[*ShardedMap[struct{}]]()
	g.in = NewShardedMap[*ShardedMap[struct{}]]()
	g.edgeAliasIndex = NewShardedMap[*ShardedMap[struct{}]]()
	g.edgeTypeIndex = NewShardedMap[*ShardedMap[struct{}]]()
	g.entityAliasIndex = NewShardedMap[*ShardedMap[struct{}]]()
	g.kindCounts = map[string]int{}
	g.kindEntityIDs = NewShardedMap[*ShardedMap[struct{}]]()
	g.nonScalarFields = NewShardedMap[int]()
	g.fieldIndex = map[string]map[string]*fieldValueIndex{}
	g.identityIndex = map[string]*ShardedMap[string]{}

	for id, entity := range g.Entities.All() {
		g.kindCounts[entity.Kind]++
		g.writableKindEntityIDs(entity.Kind).Set(id, struct{}{})
		g.addEntityAliasesToIndex(id, entity)
		if g.identityIndex[entity.Kind] == nil {
			g.identityIndex[entity.Kind] = NewShardedMap[string]()
		}
		for _, signature := range g.identitySignatures(entity) {
			g.identityIndex[entity.Kind].Set(signature.Value, id)
		}
		for field, value := range entity.Fields {
			key, ok := ScalarIndexKey(value)
			if !ok {
				g.adjustNonScalarField(entity.Kind, field, 1)
				continue
			}
			byKind := g.fieldIndex[entity.Kind]
			if byKind == nil {
				byKind = map[string]*fieldValueIndex{}
				g.fieldIndex[entity.Kind] = byKind
			}
			byField := byKind[field]
			if byField == nil {
				byField = NewShardedMap[*ShardedMap[struct{}]]()
				byKind[field] = byField
			}
			ids := byField.At(key)
			if ids == nil {
				ids = NewShardedMap[struct{}]()
				byField.Set(key, ids)
			}
			ids.Set(id, struct{}{})
		}
	}

	for id, edge := range g.Edges.All() {
		g.addEdgeToIndexes(id, edge)
	}
}

func (g *Graph) removeEntityFromIndexes(id string, entity Entity) {
	ids := g.writableKindEntityIDs(entity.Kind)
	ids.Delete(id)
	if ids.Len() == 0 {
		g.kindEntityIDs.Delete(entity.Kind)
	}
	g.invalidateEntityKindOrder(entity.Kind)
	if count := g.kindCounts[entity.Kind]; count <= 1 {
		delete(g.kindCounts, entity.Kind)
	} else {
		g.kindCounts[entity.Kind] = count - 1
	}
	g.removeEntityAliasesFromIndex(id, entity)
	for _, signature := range g.identitySignatures(entity) {
		if identities := g.identityIndex[entity.Kind]; identities != nil && identities.At(signature.Value) == id {
			g.writableIdentityKind(entity.Kind).Delete(signature.Value)
		}
	}
	for field, value := range entity.Fields {
		if key, ok := ScalarIndexKey(value); ok {
			g.removeEntityFieldIndex(id, entity.Kind, field, key)
		} else {
			g.adjustNonScalarField(entity.Kind, field, -1)
		}
	}
}

func (g *Graph) removeEntityAliasesFromIndex(id string, entity Entity) {
	for _, alias := range entityAliasValues(entity) {
		entityIDs := g.entityAliasIndex.At(alias)
		if entityIDs == nil {
			continue
		}
		entityIDs = g.writableEntityAlias(alias)
		entityIDs.Delete(id)
		if entityIDs.Len() == 0 {
			g.entityAliasIndex.Delete(alias)
		}
	}
}

func (g *Graph) addEntityToIndexes(id string, entity Entity) {
	g.addEntityToIndexesWithSignatures(id, entity, g.identitySignatures(entity))
}

func (g *Graph) addEntityToIndexesWithSignatures(id string, entity Entity, signatures []identitySignature) {
	g.invalidateEntityKindOrder(entity.Kind)
	g.kindCounts[entity.Kind]++
	g.writableKindEntityIDs(entity.Kind).Set(id, struct{}{})
	g.addEntityAliasesToIndex(id, entity)
	for _, signature := range signatures {
		g.writableIdentityKind(entity.Kind).Set(signature.Value, id)
	}
	for field, value := range entity.Fields {
		key, ok := ScalarIndexKey(value)
		if !ok {
			g.adjustNonScalarField(entity.Kind, field, 1)
			continue
		}
		g.addEntityFieldIndex(id, entity.Kind, field, key)
	}
}

func (g *Graph) updateEntityIndexes(id string, before, after Entity) {
	g.updateEntityIndexesWithSignatures(id, before, after, g.identitySignatures(after))
}

func (g *Graph) updateEntityIndexesWithSignatures(id string, before, after Entity, newIdentities []identitySignature) {
	if before.Kind != after.Kind {
		g.removeEntityFromIndexes(id, before)
		g.addEntityToIndexesWithSignatures(id, after, newIdentities)
		return
	}
	if !slices.Equal(before.MergedFrom, after.MergedFrom) {
		g.removeEntityAliasesFromIndex(id, before)
		g.addEntityAliasesToIndex(id, after)
	}
	oldIdentities := g.identitySignatures(before)
	if !slices.Equal(oldIdentities, newIdentities) {
		identities := g.writableIdentityKind(after.Kind)
		for _, signature := range oldIdentities {
			if identities.At(signature.Value) == id {
				identities.Delete(signature.Value)
			}
		}
		for _, signature := range newIdentities {
			identities.Set(signature.Value, id)
		}
	}
	for field, value := range before.Fields {
		nextValue, exists := after.Fields[field]
		if exists && sameScalarFast(value, nextValue) {
			continue
		}
		key, indexed := ScalarIndexKey(value)
		var nextKey string
		var nextIndexed bool
		if exists {
			nextKey, nextIndexed = ScalarIndexKey(nextValue)
		}
		if !indexed && (!exists || nextIndexed) {
			g.adjustNonScalarField(before.Kind, field, -1)
		}
		if indexed && (!exists || !nextIndexed || key != nextKey) {
			g.removeEntityFieldIndex(id, before.Kind, field, key)
		}
	}
	for field, value := range after.Fields {
		previousValue, exists := before.Fields[field]
		if exists && sameScalarFast(value, previousValue) {
			continue
		}
		key, indexed := ScalarIndexKey(value)
		var previousKey string
		var previousIndexed bool
		if exists {
			previousKey, previousIndexed = ScalarIndexKey(previousValue)
		}
		if !indexed && (!exists || previousIndexed) {
			g.adjustNonScalarField(after.Kind, field, 1)
		}
		if indexed && (!exists || !previousIndexed || key != previousKey) {
			g.addEntityFieldIndex(id, after.Kind, field, key)
		}
	}
}

func sameScalarFast(a, b any) bool {
	if a == nil && b == nil {
		return true
	}
	switch x := a.(type) {
	case string:
		y, ok := b.(string)
		return ok && x == y
	case bool:
		y, ok := b.(bool)
		return ok && x == y
	case float64:
		y, ok := b.(float64)
		return ok && x == y
	case int:
		y, ok := b.(int)
		return ok && x == y
	case int64:
		y, ok := b.(int64)
		return ok && x == y
	}
	return false
}

func (g *Graph) removeEntityFieldIndex(id, kind, field, key string) {
	if g.fieldIndex[kind][field].At(key) == nil {
		return
	}
	g.invalidateFieldValueOrder(kind, field, key)
	ids := g.writableFieldValue(kind, field, key)
	ids.Delete(id)
	if ids.Len() == 0 {
		byField := g.writableFieldName(kind, field)
		byField.Delete(key)
		g.invalidateFieldKeyOrder(kind, field)
		if byField.Len() == 0 {
			byKind := g.writableFieldKind(kind)
			delete(byKind, field)
			if len(byKind) == 0 {
				delete(g.fieldIndex, kind)
			}
		}
	}
}

func (g *Graph) addEntityFieldIndex(id, kind, field, key string) {
	g.invalidateFieldValueOrder(kind, field, key)
	if g.fieldIndex[kind][field].At(key).Len() == 0 {
		g.invalidateFieldKeyOrder(kind, field)
	}
	g.writableFieldValue(kind, field, key).Set(id, struct{}{})
}

func (g *Graph) addEntityAliasesToIndex(id string, entity Entity) {
	for _, alias := range entityAliasValues(entity) {
		g.writableEntityAlias(alias).Set(id, struct{}{})
	}
}

func entityAliasValues(entity Entity) []string {
	aliases := make([]string, 0, len(entity.MergedFrom))
	for _, alias := range entity.MergedFrom {
		if alias != "" {
			aliases = append(aliases, alias)
		}
	}
	return aliases
}

func (g *Graph) removeEdgeFromIndexes(id string, edge Edge) {
	g.removeEdgeFromIndexesWithAliases(id, edge, edgeAliasValues(edge))
}

func (g *Graph) removeEdgeFromIndexesWithAliases(id string, edge Edge, aliases []string) {
	g.invalidateNeighborOrder(edge.From, edge.To)
	if edges := g.out.At(edge.From); edges != nil {
		edges = g.writableOut(edge.From)
		edges.Delete(id)
		if edges.Len() == 0 {
			g.out.Delete(edge.From)
		}
	}
	if edges := g.in.At(edge.To); edges != nil {
		edges = g.writableIn(edge.To)
		edges.Delete(id)
		if edges.Len() == 0 {
			g.in.Delete(edge.To)
		}
	}
	for _, alias := range aliases {
		edgeIDs := g.edgeAliasIndex.At(alias)
		if edgeIDs == nil {
			continue
		}
		edgeIDs = g.writableEdgeAlias(alias)
		edgeIDs.Delete(id)
		if edgeIDs.Len() == 0 {
			g.edgeAliasIndex.Delete(alias)
		}
	}
	if edgeIDs := g.edgeTypeIndex.At(edge.Type); edgeIDs != nil {
		edgeIDs = g.writableEdgeType(edge.Type)
		edgeIDs.Delete(id)
		if edgeIDs.Len() == 0 {
			g.edgeTypeIndex.Delete(edge.Type)
		}
	}
}

func (g *Graph) addEdgeToIndexes(id string, edge Edge) {
	g.addEdgeToIndexesWithAliases(id, edge, edgeAliasValues(edge))
}

func (g *Graph) addEdgeToIndexesWithAliases(id string, edge Edge, aliases []string) {
	g.invalidateNeighborOrder(edge.From, edge.To)
	g.writableOut(edge.From).Set(id, struct{}{})
	g.writableIn(edge.To).Set(id, struct{}{})
	for _, alias := range aliases {
		g.writableEdgeAlias(alias).Set(id, struct{}{})
	}
	g.writableEdgeType(edge.Type).Set(id, struct{}{})
}

func edgeAliasValues(edge Edge) []string {
	if edge.ExternalID == "" && len(edge.Sources) == 0 {
		return nil
	}
	aliases := make([]string, 0, 1+len(edge.Sources)*2)
	if edge.ExternalID != "" {
		aliases = append(aliases, edge.ExternalID)
	}
	for _, source := range edge.Sources {
		if source.EdgeID != "" {
			aliases = append(aliases, source.EdgeID)
		}
		if source.ExternalID != "" {
			aliases = append(aliases, source.ExternalID)
		}
	}
	return aliases
}
