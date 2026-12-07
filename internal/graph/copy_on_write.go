package graph

import "maps"

// copyOnWriteState tracks index buckets shared with the source graph by a
// storage-only mutation copy. Public graph copies continue to be fully deep.
type copyOnWriteState struct {
	outNodes         map[string]struct{}
	inNodes          map[string]struct{}
	edgeAliases      map[string]struct{}
	edgeTypes        map[string]struct{}
	entityAliases    map[string]struct{}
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

func storageMutationShardedMap[V any](source *ShardedMap[V], writable bool) *ShardedMap[V] {
	if !writable {
		return source
	}
	return source.Clone()
}

func (g *Graph) cloneForStorageImpact(impact storageMutationImpact) *Graph {
	fingerprint, fingerprintReady := g.contentFingerprintState()
	logicalHashCache := g.shareLogicalHashCache()
	cow := &copyOnWriteState{}
	if impact.edges {
		cow.outNodes = map[string]struct{}{}
		cow.inNodes = map[string]struct{}{}
		cow.edgeAliases = map[string]struct{}{}
		cow.edgeTypes = map[string]struct{}{}
	}
	if impact.entities {
		cow.entityAliases = map[string]struct{}{}
		cow.fieldKinds = map[string]struct{}{}
		cow.fieldNames = map[string]map[string]struct{}{}
		cow.fieldValues = map[string]map[string]map[string]struct{}{}
	}
	if impact.entities || impact.ciTypes {
		cow.identityKinds = map[string]struct{}{}
	}
	clone := &Graph{
		Version:                 g.Version,
		CITypes:                 storageMutationMap(g.CITypes, impact.ciTypes),
		Entities:                storageMutationShardedMap(g.Entities, impact.entities),
		RelationTypes:           storageMutationMap(g.RelationTypes, impact.relationTypes),
		Edges:                   storageMutationShardedMap(g.Edges, impact.edges),
		out:                     storageMutationShardedMap(g.out, impact.edges),
		in:                      storageMutationShardedMap(g.in, impact.edges),
		edgeAliasIndex:          storageMutationShardedMap(g.edgeAliasIndex, impact.edges),
		edgeTypeIndex:           storageMutationShardedMap(g.edgeTypeIndex, impact.edges),
		entityAliasIndex:        storageMutationShardedMap(g.entityAliasIndex, impact.entities),
		kindCounts:              storageMutationMap(g.kindCounts, impact.entities),
		kindEntityIDs:           storageMutationShardedMap(g.kindEntityIDs, impact.entities),
		nonScalarFields:         storageMutationShardedMap(g.nonScalarFields, impact.entities),
		fieldIndex:              storageMutationMap(g.fieldIndex, impact.entities),
		identityIndex:           storageMutationMap(g.identityIndex, impact.entities || impact.ciTypes),
		legacyIdentity:          g.legacyIdentity,
		contentFingerprint:      fingerprint,
		contentFingerprintReady: fingerprintReady,
		logicalHashCache:        logicalHashCache,
		entityPartitions:        g.inheritedEntityPartitions(),
		cow:                     cow,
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

func (g *Graph) writableCOWIndexSet(index *ShardedMap[*ShardedMap[struct{}]], key string, tracked *map[string]struct{}) *ShardedMap[struct{}] {
	if g.cow == nil {
		return writableIndexSet(index, key, nil)
	}
	if *tracked == nil {
		*tracked = map[string]struct{}{}
	}
	return writableIndexSet(index, key, *tracked)
}

func (g *Graph) writableOut(node string) *ShardedMap[struct{}] {
	if g.cow == nil {
		return writableIndexSet(g.out, node, nil)
	}
	return g.writableCOWIndexSet(g.out, node, &g.cow.outNodes)
}

func (g *Graph) writableIn(node string) *ShardedMap[struct{}] {
	if g.cow == nil {
		return writableIndexSet(g.in, node, nil)
	}
	return g.writableCOWIndexSet(g.in, node, &g.cow.inNodes)
}

func (g *Graph) writableEntityAlias(alias string) *ShardedMap[struct{}] {
	if g.cow == nil {
		return writableIndexSet(g.entityAliasIndex, alias, nil)
	}
	return g.writableCOWIndexSet(g.entityAliasIndex, alias, &g.cow.entityAliases)
}

func (g *Graph) writableEdgeAlias(alias string) *ShardedMap[struct{}] {
	if g.cow == nil {
		return writableIndexSet(g.edgeAliasIndex, alias, nil)
	}
	return g.writableCOWIndexSet(g.edgeAliasIndex, alias, &g.cow.edgeAliases)
}

func (g *Graph) writableEdgeType(edgeType string) *ShardedMap[struct{}] {
	if g.cow == nil {
		return writableIndexSet(g.edgeTypeIndex, edgeType, nil)
	}
	return g.writableCOWIndexSet(g.edgeTypeIndex, edgeType, &g.cow.edgeTypes)
}

func writableIndexSet(index *ShardedMap[*ShardedMap[struct{}]], key string, copied map[string]struct{}) *ShardedMap[struct{}] {
	ids := index.At(key)
	_, owned := copied[key]
	if ids == nil || (copied != nil && !owned) {
		ids = ids.Clone()
		index.Set(key, ids)
		if copied != nil {
			copied[key] = struct{}{}
		}
	}
	return ids
}

func (g *Graph) writableIdentityKind(kind string) *ShardedMap[string] {
	identities := g.identityIndex[kind]
	if g.cow == nil {
		if identities == nil {
			identities = NewShardedMap[string]()
			g.identityIndex[kind] = identities
		}
	} else {
		if g.cow.identityKinds == nil {
			g.cow.identityKinds = map[string]struct{}{}
		}
		if _, ok := g.cow.identityKinds[kind]; !ok {
			identities = identities.Clone()
			g.identityIndex[kind] = identities
			g.cow.identityKinds[kind] = struct{}{}
		}
	}
	return identities
}

func (g *Graph) writableFieldKind(kind string) map[string]*fieldValueIndex {
	if g.cow == nil {
		if g.fieldIndex[kind] == nil {
			g.fieldIndex[kind] = map[string]*fieldValueIndex{}
		}
		return g.fieldIndex[kind]
	}
	if g.cow.fieldKinds == nil {
		g.cow.fieldKinds = map[string]struct{}{}
	}
	if _, ok := g.cow.fieldKinds[kind]; !ok {
		g.fieldIndex[kind] = shallowCopyMap(g.fieldIndex[kind])
		g.cow.fieldKinds[kind] = struct{}{}
	}
	if g.fieldIndex[kind] == nil {
		g.fieldIndex[kind] = map[string]*fieldValueIndex{}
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
	if g.cow.fieldNames == nil {
		g.cow.fieldNames = map[string]map[string]struct{}{}
	}
	if g.cow.fieldNames[kind] == nil {
		g.cow.fieldNames[kind] = map[string]struct{}{}
	}
	if _, ok := g.cow.fieldNames[kind][field]; !ok {
		byKind[field] = byKind[field].Clone()
		g.cow.fieldNames[kind][field] = struct{}{}
	}
	if byKind[field] == nil {
		byKind[field] = NewShardedMap[*ShardedMap[struct{}]]()
	}
	return byKind[field]
}

func (g *Graph) writableFieldValue(kind, field, value string) *ShardedMap[struct{}] {
	byField := g.writableFieldName(kind, field)
	if g.cow == nil {
		return writableIndexSet(byField, value, nil)
	}
	if g.cow.fieldValues == nil {
		g.cow.fieldValues = map[string]map[string]map[string]struct{}{}
	}
	byKind := g.cow.fieldValues[kind]
	if byKind == nil {
		byKind = map[string]map[string]struct{}{}
		g.cow.fieldValues[kind] = byKind
	}
	copied := byKind[field]
	if copied == nil {
		copied = map[string]struct{}{}
		byKind[field] = copied
	}
	return writableIndexSet(byField, value, copied)
}
