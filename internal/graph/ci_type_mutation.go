package graph

import "fmt"

func (g *Graph) applyCITypeMutations(
	deletes []string,
	upserts []CIType,
	tracker *mutationFingerprintTracker,
) error {
	if len(deletes) == 0 && len(upserts) == 0 {
		return nil
	}
	usedKinds := g.usedEntityKindSet()
	changedKinds := make(map[string]struct{}, len(deletes)+len(upserts))
	for _, name := range deletes {
		if name == "" {
			return fmt.Errorf("delete ci type name is required")
		}
		if _, used := usedKinds[name]; used {
			return fmt.Errorf(
				"cannot delete ci type %q while entities of that kind exist",
				name,
			)
		}
		tracker.touchCIType(name)
		delete(g.CITypes, name)
		changedKinds[name] = struct{}{}
	}
	for _, ciType := range upserts {
		normalized, err := normalizeCIType(ciType)
		if err != nil {
			return err
		}
		tracker.touchCIType(normalized.Name)
		g.CITypes[normalized.Name] = normalized
		changedKinds[normalized.Name] = struct{}{}
	}
	if err := g.validateCITypes(); err != nil {
		return err
	}
	affectedKinds := g.affectedCITypeKinds(changedKinds)
	affectedUsedKinds := intersectStringSets(affectedKinds, usedKinds)
	if len(affectedUsedKinds) > 0 {
		if err := g.validateEntitiesAgainstCITypesForKinds(affectedUsedKinds); err != nil {
			return err
		}
	}
	g.rebuildIdentityIndexesForKinds(
		intersectStringSets(changedKinds, usedKinds),
	)
	return nil
}

func (g *Graph) usedEntityKindSet() map[string]struct{} {
	if g.Entities.Len() > 0 && len(g.kindCounts) == 0 {
		return entityKindSet(g.Entities)
	}
	kinds := make(map[string]struct{}, len(g.kindCounts))
	for kind, count := range g.kindCounts {
		if count > 0 {
			kinds[kind] = struct{}{}
		}
	}
	return kinds
}

func entityKindSet(entities *ShardedMap[Entity],
) map[string]struct{} {
	kinds := make(map[string]struct{})
	for _, entity := range entities.All() {
		kinds[entity.Kind] = struct{}{}
	}
	return kinds
}

func (g *Graph) affectedCITypeKinds(
	changed map[string]struct{},
) map[string]struct{} {
	affected := shallowCopyMap(changed)
	children := make(map[string][]string)
	for name, ciType := range g.CITypes {
		for _, parent := range ciType.Extends {
			children[parent] = append(children[parent], name)
		}
	}
	queue := make([]string, 0, len(affected))
	for name := range affected {
		queue = append(queue, name)
	}
	for len(queue) > 0 {
		parent := queue[0]
		queue = queue[1:]
		for _, child := range children[parent] {
			if _, seen := affected[child]; seen {
				continue
			}
			affected[child] = struct{}{}
			queue = append(queue, child)
		}
	}
	return affected
}

func intersectStringSets(
	left map[string]struct{},
	right map[string]struct{},
) map[string]struct{} {
	intersection := make(map[string]struct{})
	for value := range left {
		if _, ok := right[value]; ok {
			intersection[value] = struct{}{}
		}
	}
	return intersection
}

func (g *Graph) rebuildIdentityIndexesForKinds(
	kinds map[string]struct{},
) {
	if len(kinds) == 0 {
		return
	}
	next := make(map[string]*ShardedMap[string], len(kinds))
	for kind := range kinds {
		next[kind] = NewShardedMap[string]()
	}
	for kind, identities := range next {
		if kindIDs := g.kindEntityIDs.At(kind); kindIDs != nil {
			for id := range kindIDs.Keys() {
				entity, ok := g.Entities.Get(id)
				if !ok {
					continue
				}
				for _, signature := range g.identitySignatures(entity) {
					identities.Set(signature.Value, id)
				}
			}
		}
	}
	for kind, identities := range next {
		g.identityIndex[kind] = identities
		if g.cow != nil {
			g.cow.identityKinds[kind] = struct{}{}
		}
	}
}
