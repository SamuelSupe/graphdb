package graph

import "maps"

// copyOnWriteState tracks index buckets shared with the source graph by a
// storage-only mutation copy. Public graph copies continue to be fully deep.
type copyOnWriteState struct {
	outNodes         map[string]struct{}
	inNodes          map[string]struct{}
	edgeAliases      map[string]struct{}
	edgeAliasCopy    bool
	edgeTypes        map[string]struct{}
	edgeTypeCopy     bool
	entityAliases    map[string]struct{}
	entityAliasCopy  bool
	identityKinds    map[string]struct{}
	fieldKinds       map[string]struct{}
	kindEntityCopies map[string]struct{}
	fieldNames       map[string]map[string]struct{}
	fieldValues      map[string]map[string]map[string]struct{}
}

type storageMutationImpact struct {
	ciTypes       bool
	entities      bool
	relationTypes bool
	edges         bool
}

func storageMutationImpactFor(mutations Mutations) storageMutationImpact {
	entityChanges := len(mutations.UpsertEntities) > 0 ||
		len(mutations.ConditionalEntities) > 0 ||
		len(mutations.DeleteEntities) > 0 ||
		len(mutations.DeleteEntityRequests) > 0 ||
		len(mutations.MarkSourceStale) > 0 ||
		len(mutations.MergeEntities) > 0 ||
		len(mutations.SplitEntities) > 0
	edgeChanges := len(mutations.UpsertEdges) > 0 ||
		len(mutations.DeleteEdges) > 0 ||
		len(mutations.DeleteEdgeRequests) > 0 ||
		len(mutations.DeleteRelationTypes) > 0 ||
		len(mutations.DeleteEntities) > 0 ||
		len(mutations.DeleteEntityRequests) > 0 ||
		len(mutations.MarkSourceStale) > 0 ||
		len(mutations.MergeEntities) > 0 ||
		len(mutations.SplitEntities) > 0
	for _, mutation := range mutations.ConditionalEntities {
		if mutation.Delete {
			// Conditional deletes also remove incident edges and adjacency entries.
			edgeChanges = true
			break
		}
	}
	return storageMutationImpact{
		ciTypes: len(mutations.UpsertCITypes) > 0 ||
			len(mutations.DeleteCITypes) > 0,
		entities: entityChanges,
		relationTypes: len(mutations.UpsertRelationTypes) > 0 ||
			len(mutations.DeleteRelationTypes) > 0,
		edges: edgeChanges,
	}
}

func (g *Graph) cloneForStorageMutation(mutations Mutations) *Graph {
	return g.cloneForStorageImpact(storageMutationImpactFor(mutations))
}

func (g *Graph) cloneForStorageImpact(impact storageMutationImpact) *Graph {
	fingerprint, fingerprintReady := g.contentFingerprintState()
	logicalHashCache := g.shareLogicalHashCache()
	clone := &Graph{
		Version:                 g.Version,
		CITypes:                 storageMutationMap(g.CITypes, impact.ciTypes),
		Entities:                g.Entities.Clone(),
		RelationTypes:           storageMutationMap(g.RelationTypes, impact.relationTypes),
		Edges:                   g.Edges.Clone(),
		out:                     g.out.Clone(),
		in:                      g.in.Clone(),
		edgeAliasIndex:          g.edgeAliasIndex,
		edgeTypeIndex:           g.edgeTypeIndex,
		entityAliasIndex:        g.entityAliasIndex,
		kindCounts:              storageMutationMap(g.kindCounts, impact.entities),
		kindEntityIDs:           g.kindEntityIDs.Clone(),
		nonScalarFields:         g.nonScalarFields.Clone(),
		fieldIndex:              storageMutationMap(g.fieldIndex, impact.entities),
		identityIndex:           storageMutationMap(g.identityIndex, impact.entities || impact.ciTypes),
		legacyIdentity:          g.legacyIdentity,
		contentFingerprint:      fingerprint,
		contentFingerprintReady: fingerprintReady,
		logicalHashCache:        logicalHashCache,
		cow: &copyOnWriteState{
			outNodes:      map[string]struct{}{},
			inNodes:       map[string]struct{}{},
			edgeAliases:   map[string]struct{}{},
			edgeTypes:     map[string]struct{}{},
			entityAliases: map[string]struct{}{},
			identityKinds: map[string]struct{}{},
			fieldKinds:    map[string]struct{}{},
			fieldNames:    map[string]map[string]struct{}{},
			fieldValues:   map[string]map[string]map[string]struct{}{},
		},
	}
	clone.inheritReadOrder(g)
	return clone
}

func storageMutationMap[K comparable, V any](source map[K]V, writable bool) map[K]V {
	if !writable {
		return source
	}
	return shallowCopyMap(source)
}

func shallowCopyMap[K comparable, V any](source map[K]V) map[K]V {
	if source == nil {
		return map[K]V{}
	}
	return maps.Clone(source)
}

func copyStringSet(source map[string]struct{}) map[string]struct{} {
	return shallowCopyMap(source)
}

func (g *Graph) writableOut(node string) map[string]struct{} {
	if g.cow == nil {
		if g.out.At(node) == nil {
			g.out.Set(node, map[string]struct{}{})
		}
		return g.out.At(node)
	}
	if _, ok := g.cow.outNodes[node]; !ok {
		g.out.Set(node, copyStringSet(g.out.At(node)))
		g.cow.outNodes[node] = struct{}{}
	}
	if g.out.At(node) == nil {
		g.out.Set(node, map[string]struct{}{})
	}
	return g.out.At(node)
}

func (g *Graph) writableIn(node string) map[string]struct{} {
	if g.cow == nil {
		if g.in.At(node) == nil {
			g.in.Set(node, map[string]struct{}{})
		}
		return g.in.At(node)
	}
	if _, ok := g.cow.inNodes[node]; !ok {
		g.in.Set(node, copyStringSet(g.in.At(node)))
		g.cow.inNodes[node] = struct{}{}
	}
	if g.in.At(node) == nil {
		g.in.Set(node, map[string]struct{}{})
	}
	return g.in.At(node)
}

func (g *Graph) writableEntityAlias(alias string) map[string]struct{} {
	if g.cow == nil {
		if g.entityAliasIndex == nil {
			g.entityAliasIndex = map[string]map[string]struct{}{}
		}
		if g.entityAliasIndex[alias] == nil {
			g.entityAliasIndex[alias] = map[string]struct{}{}
		}
		return g.entityAliasIndex[alias]
	}
	if !g.cow.entityAliasCopy {
		g.entityAliasIndex = shallowCopyMap(g.entityAliasIndex)
		g.cow.entityAliasCopy = true
	}
	if _, ok := g.cow.entityAliases[alias]; !ok {
		g.entityAliasIndex[alias] = copyStringSet(
			g.entityAliasIndex[alias],
		)
		g.cow.entityAliases[alias] = struct{}{}
	}
	if g.entityAliasIndex[alias] == nil {
		g.entityAliasIndex[alias] = map[string]struct{}{}
	}
	return g.entityAliasIndex[alias]
}

func (g *Graph) writableEdgeAlias(alias string) map[string]struct{} {
	if g.cow == nil {
		if g.edgeAliasIndex == nil {
			g.edgeAliasIndex = map[string]map[string]struct{}{}
		}
		if g.edgeAliasIndex[alias] == nil {
			g.edgeAliasIndex[alias] = map[string]struct{}{}
		}
		return g.edgeAliasIndex[alias]
	}
	if !g.cow.edgeAliasCopy {
		g.edgeAliasIndex = shallowCopyMap(g.edgeAliasIndex)
		g.cow.edgeAliasCopy = true
	}
	if _, ok := g.cow.edgeAliases[alias]; !ok {
		g.edgeAliasIndex[alias] = copyStringSet(
			g.edgeAliasIndex[alias],
		)
		g.cow.edgeAliases[alias] = struct{}{}
	}
	if g.edgeAliasIndex[alias] == nil {
		g.edgeAliasIndex[alias] = map[string]struct{}{}
	}
	return g.edgeAliasIndex[alias]
}

func (g *Graph) writableEdgeType(edgeType string) map[string]struct{} {
	if g.cow == nil {
		if g.edgeTypeIndex == nil {
			g.edgeTypeIndex = map[string]map[string]struct{}{}
		}
		if g.edgeTypeIndex[edgeType] == nil {
			g.edgeTypeIndex[edgeType] = map[string]struct{}{}
		}
		return g.edgeTypeIndex[edgeType]
	}
	if !g.cow.edgeTypeCopy {
		g.edgeTypeIndex = shallowCopyMap(g.edgeTypeIndex)
		g.cow.edgeTypeCopy = true
	}
	if _, ok := g.cow.edgeTypes[edgeType]; !ok {
		g.edgeTypeIndex[edgeType] = copyStringSet(
			g.edgeTypeIndex[edgeType],
		)
		g.cow.edgeTypes[edgeType] = struct{}{}
	}
	if g.edgeTypeIndex[edgeType] == nil {
		g.edgeTypeIndex[edgeType] = map[string]struct{}{}
	}
	return g.edgeTypeIndex[edgeType]
}

func (g *Graph) writableIdentityKind(kind string) map[string]string {
	if g.cow == nil {
		if g.identityIndex[kind] == nil {
			g.identityIndex[kind] = map[string]string{}
		}
		return g.identityIndex[kind]
	}
	if _, ok := g.cow.identityKinds[kind]; !ok {
		g.identityIndex[kind] = shallowCopyMap(g.identityIndex[kind])
		g.cow.identityKinds[kind] = struct{}{}
	}
	return g.identityIndex[kind]
}

func (g *Graph) writableFieldKind(kind string) map[string]*fieldValueIndex {
	if g.cow == nil {
		if g.fieldIndex[kind] == nil {
			g.fieldIndex[kind] = map[string]*fieldValueIndex{}
		}
		return g.fieldIndex[kind]
	}
	if _, ok := g.cow.fieldKinds[kind]; !ok {
		g.fieldIndex[kind] = shallowCopyMap(g.fieldIndex[kind])
		g.cow.fieldKinds[kind] = struct{}{}
	}
	return g.fieldIndex[kind]
}

func (g *Graph) writableFieldName(kind, field string) *fieldValueIndex {
	byKind := g.writableFieldKind(kind)
	if g.cow == nil {
		if byKind[field] == nil {
			byKind[field] = NewShardedMap[*ShardedMap[struct{}]]()
		}
		return byKind[field]
	}
	if g.cow.fieldNames[kind] == nil {
		g.cow.fieldNames[kind] = map[string]struct{}{}
	}
	if _, ok := g.cow.fieldNames[kind][field]; !ok {
		byKind[field] = byKind[field].Clone()
		g.cow.fieldNames[kind][field] = struct{}{}
	}
	return byKind[field]
}

func (g *Graph) writableFieldValue(kind, field, value string) *ShardedMap[struct{}] {
	byField := g.writableFieldName(kind, field)
	if g.cow == nil {
		if byField.At(value) == nil {
			byField.Set(value, NewShardedMap[struct{}]())
		}
		return byField.At(value)
	}
	if g.cow.fieldValues[kind] == nil {
		g.cow.fieldValues[kind] = map[string]map[string]struct{}{}
	}
	if g.cow.fieldValues[kind][field] == nil {
		g.cow.fieldValues[kind][field] = map[string]struct{}{}
	}
	if _, ok := g.cow.fieldValues[kind][field][value]; !ok {
		byField.Set(value, byField.At(value).Clone())
		g.cow.fieldValues[kind][field][value] = struct{}{}
	}
	if byField.At(value) == nil {
		byField.Set(value, NewShardedMap[struct{}]())
	}
	return byField.At(value)
}
