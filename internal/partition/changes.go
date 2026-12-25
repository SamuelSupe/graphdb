package partition

import (
	"bytes"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

func equalJSON(a, b any) bool {
	left, _ := json.Marshal(a)
	right, _ := json.Marshal(b)
	return bytes.Equal(left, right)
}

func equalTimeJSON(a, b time.Time) bool {
	if !a.Equal(b) {
		return false
	}
	if a.Location() == b.Location() {
		return true
	}
	_, ao := a.Zone()
	_, bo := b.Zone()
	return ao == bo
}

func equalFieldSource(a, b graph.FieldSource) bool {
	return a.Source == b.Source && a.Priority == b.Priority && a.Confidence == b.Confidence &&
		a.Version == b.Version && equalTimeJSON(a.UpdatedAt, b.UpdatedAt)
}

func equalFieldSourcePtr(a, b *graph.FieldSource) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return equalFieldSource(*a, *b)
}

func equalFieldSourceMap(a, b map[string]graph.FieldSource) bool {
	if len(a) != len(b) {
		return false
	}
	for k, av := range a {
		bv, ok := b[k]
		if !ok || !equalFieldSource(av, bv) {
			return false
		}
	}
	return true
}

func equalAnyMap(a, b map[string]any) bool {
	if len(a) != len(b) {
		return false
	}
	for k, av := range a {
		bv, ok := b[k]
		if !ok {
			return false
		}
		if !equalAnyValue(av, bv) {
			return false
		}
	}
	return true
}

func equalAnyValue(a, b any) bool {
	switch av := a.(type) {
	case nil:
		return b == nil
	case string:
		bv, ok := b.(string)
		return ok && av == bv
	case bool:
		bv, ok := b.(bool)
		return ok && av == bv
	case float64:
		if bv, ok := b.(float64); ok {
			return av == bv
		}
	case int:
		if bv, ok := b.(int); ok {
			return av == bv
		}
	case int64:
		if bv, ok := b.(int64); ok {
			return av == bv
		}
	}
	return equalJSON(a, b)
}

func equalEntity(a, b graph.Entity) bool {
	if a.ID != b.ID || a.Kind != b.Kind || a.Source != b.Source || a.ExternalID != b.ExternalID ||
		a.Confidence != b.Confidence || a.SourceRank != b.SourceRank || a.SplitFrom != b.SplitFrom ||
		a.Version != b.Version || !equalTimeJSON(a.CreatedAt, b.CreatedAt) || !equalTimeJSON(a.UpdatedAt, b.UpdatedAt) ||
		!equalFieldSourcePtr(a.ExistenceSource, b.ExistenceSource) ||
		len(a.Fields) != len(b.Fields) || len(a.FieldWriteModes) != len(b.FieldWriteModes) ||
		len(a.FieldSources) != len(b.FieldSources) || len(a.Identity) != len(b.Identity) ||
		len(a.Sources) != len(b.Sources) || len(a.MergedFrom) != len(b.MergedFrom) {
		return false
	}
	if !slices.Equal(a.MergedFrom, b.MergedFrom) || !maps.Equal(a.FieldWriteModes, b.FieldWriteModes) ||
		!equalFieldSourceMap(a.FieldSources, b.FieldSources) {
		return false
	}
	for i := range a.Sources {
		as, bs := a.Sources[i], b.Sources[i]
		if as.Source != bs.Source || as.ExternalID != bs.ExternalID || as.Confidence != bs.Confidence ||
			as.Priority != bs.Priority || as.Stale != bs.Stale ||
			!equalTimeJSON(as.ObservedAt, bs.ObservedAt) || !equalTimeJSON(as.StaleAt, bs.StaleAt) {
			return false
		}
	}
	return equalAnyMap(a.Fields, b.Fields) && equalAnyMap(a.Identity, b.Identity)
}

func equalEdge(a, b graph.Edge) bool {
	if a.ID != b.ID || a.Type != b.Type || a.From != b.From || a.To != b.To ||
		a.Source != b.Source || a.ExternalID != b.ExternalID ||
		a.Confidence != b.Confidence || a.SourceRank != b.SourceRank ||
		a.Version != b.Version || !equalTimeJSON(a.CreatedAt, b.CreatedAt) || !equalTimeJSON(a.UpdatedAt, b.UpdatedAt) ||
		!equalFieldSourcePtr(a.ExistenceSource, b.ExistenceSource) ||
		len(a.Fields) != len(b.Fields) || len(a.FieldSources) != len(b.FieldSources) || len(a.Sources) != len(b.Sources) {
		return false
	}
	if !equalFieldSourceMap(a.FieldSources, b.FieldSources) {
		return false
	}
	for i := range a.Sources {
		as, bs := a.Sources[i], b.Sources[i]
		if as.Source != bs.Source || as.ExternalID != bs.ExternalID || as.EdgeID != bs.EdgeID ||
			as.Confidence != bs.Confidence || as.Priority != bs.Priority ||
			!equalTimeJSON(as.ObservedAt, bs.ObservedAt) {
			return false
		}
	}
	return equalAnyMap(a.Fields, b.Fields)
}

type changeBuilder struct {
	changes    ChangeSet
	ownerEdits map[string]map[string]int
}

func (b *changeBuilder) directory(key, owner string, add bool) {
	edits := b.ownerEdits[key]
	if edits == nil {
		edits = map[string]int{}
		b.ownerEdits[key] = edits
	}
	if add {
		edits[owner]++
	} else {
		edits[owner]--
	}
	if edits[owner] == 0 {
		delete(edits, owner)
		if len(edits) == 0 {
			delete(b.ownerEdits, key)
		}
	}
}

func (b *changeBuilder) finishDirectories(d *directoryReads, violation string) error {
	if len(b.ownerEdits) == 0 {
		return nil
	}
	if err := d.prefetch(slices.Collect(maps.Keys(b.ownerEdits))); err != nil {
		return err
	}
	constraintPrefix := Key("constraint")
	cardinalityPrefix := Key("cardinality")
	for key, edits := range b.ownerEdits {
		owners := d.owners[key]
		before := make(map[string]bool, len(owners))
		for _, id := range owners {
			before[id] = true
		}
		after := maps.Clone(before)
		for id, delta := range edits {
			if delta > 0 {
				after[id] = true
			} else if delta < 0 {
				delete(after, id)
			}
		}
		if len(after) > 1 && (strings.HasPrefix(key, constraintPrefix) || strings.HasPrefix(key, cardinalityPrefix)) {
			return invalid(violation)
		}
		if maps.Equal(before, after) {
			continue
		}
		var value any
		if len(after) > 0 {
			value = slices.Sorted(maps.Keys(after))
		}
		if err := b.changes.Set(Bucket(key), key, value); err != nil {
			return err
		}
	}
	return nil
}

func (b *changeBuilder) entityDirectories(g *graph.Graph, entity graph.Entity, add bool) error {
	_, refs, err := g.PartitionEntityReferences(entity, false)
	if err != nil {
		return err
	}
	if len(refs) > 0 {
		seen := make(map[string]struct{}, len(refs))
		for _, ref := range refs {
			key := ConstraintKey(ref)
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			b.directory(key, entity.ID, add)
		}
	}
	if aliases := graph.PartitionEntityAliases(entity); len(aliases) > 0 {
		seen := make(map[string]struct{}, len(aliases))
		for _, alias := range aliases {
			key := EntityAliasKey(alias)
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			b.directory(key, entity.ID, add)
		}
	}
	return nil
}

func (b *changeBuilder) entity(g *graph.Graph, entity graph.Entity, add bool) error {
	var value any
	if add {
		value = entity
	}
	if err := b.changes.Set(Bucket(entity.ID), EntityKey(entity.ID), value); err != nil {
		return err
	}
	var header any
	if add {
		header = entityScanEntry{ID: entity.ID, Kind: entity.Kind}
	}
	if err := b.changes.Set(Bucket(entity.ID), Key("entity_scan", entity.ID), header); err != nil {
		return err
	}
	if err := b.changes.Logical(1, entity.ID, value); err != nil {
		return err
	}
	return b.entityDirectories(g, entity, add)
}

func (b *changeBuilder) entityUpdate(beforeG *graph.Graph, old graph.Entity, afterG *graph.Graph, next graph.Entity) error {
	if err := b.changes.Set(Bucket(next.ID), EntityKey(next.ID), next); err != nil {
		return err
	}
	if old.Kind != next.Kind {
		if err := b.changes.Set(Bucket(next.ID), Key("entity_scan", next.ID), entityScanEntry{ID: next.ID, Kind: next.Kind}); err != nil {
			return err
		}
	}
	if err := b.changes.Logical(1, next.ID, next); err != nil {
		return err
	}
	if err := b.entityDirectories(beforeG, old, false); err != nil {
		return err
	}
	return b.entityDirectories(afterG, next, true)
}

func (b *changeBuilder) edgeDirectories(g *graph.Graph, edge graph.Edge, add bool) {
	if aliases := graph.PartitionEdgeAliases(edge); len(aliases) > 0 {
		seen := make(map[string]struct{}, len(aliases))
		for _, alias := range aliases {
			key := EdgeAliasKey(alias)
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			b.directory(key, edge.ID, add)
		}
	}
	if keys := cardinalityKeys(edge, g.RelationTypes); len(keys) > 0 {
		seen := make(map[string]struct{}, len(keys))
		for _, key := range keys {
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			b.directory(key, edge.ID, add)
		}
	}
}

func (b *changeBuilder) edge(g *graph.Graph, edge graph.Edge, add bool) error {
	loc := edgeLocation{ID: edge.ID, Partition: Bucket(edge.From)}
	var value, reference any
	if add {
		value = edge
		reference = loc
	}
	if err := b.changes.Set(loc.Partition, EdgeKey(edge.ID), value); err != nil {
		return err
	}
	for _, row := range []struct {
		bucket uint8
		key    string
	}{{Bucket(edge.From), AdjacencyKey(edge.From, "out", edge.ID)}, {Bucket(edge.To), AdjacencyKey(edge.To, "in", edge.ID)}, {Bucket(EdgeLocatorKey(edge.ID)), EdgeLocatorKey(edge.ID)}} {
		if err := b.changes.Set(row.bucket, row.key, reference); err != nil {
			return err
		}
	}
	if err := b.changes.Logical(3, edge.ID, value); err != nil {
		return err
	}
	b.edgeDirectories(g, edge, add)
	return nil
}

func (b *changeBuilder) edgeUpdate(beforeG *graph.Graph, old graph.Edge, afterG *graph.Graph, next graph.Edge) error {
	oldLoc := edgeLocation{ID: old.ID, Partition: Bucket(old.From)}
	nextLoc := edgeLocation{ID: next.ID, Partition: Bucket(next.From)}
	if oldLoc.Partition != nextLoc.Partition {
		if err := b.changes.Set(oldLoc.Partition, EdgeKey(old.ID), nil); err != nil {
			return err
		}
		if err := b.changes.Set(Bucket(EdgeLocatorKey(next.ID)), EdgeLocatorKey(next.ID), nextLoc); err != nil {
			return err
		}
	}
	if err := b.changes.Set(nextLoc.Partition, EdgeKey(next.ID), next); err != nil {
		return err
	}
	if old.From != next.From {
		if err := b.changes.Set(Bucket(old.From), AdjacencyKey(old.From, "out", old.ID), nil); err != nil {
			return err
		}
		if err := b.changes.Set(Bucket(next.From), AdjacencyKey(next.From, "out", next.ID), nextLoc); err != nil {
			return err
		}
	}
	if old.To != next.To || oldLoc.Partition != nextLoc.Partition {
		if old.To != next.To {
			if err := b.changes.Set(Bucket(old.To), AdjacencyKey(old.To, "in", old.ID), nil); err != nil {
				return err
			}
		}
		if err := b.changes.Set(Bucket(next.To), AdjacencyKey(next.To, "in", next.ID), nextLoc); err != nil {
			return err
		}
	}
	if err := b.changes.Logical(3, next.ID, next); err != nil {
		return err
	}
	b.edgeDirectories(beforeG, old, false)
	b.edgeDirectories(afterG, next, true)
	return nil
}

func buildChanges(d *directoryReads, before, after *graph.Graph, report graph.ApplyReport) (Plan, error) {
	view := d.view
	b := &changeBuilder{changes: ChangeSet{}, ownerEdits: map[string]map[string]int{}}
	plan := Plan{Changes: b.changes, CITypes: after.ListCITypes(), RelationTypes: after.ListRelationTypes(), Report: report, EntityCount: view.Graph.EntityCount, EdgeCount: view.Graph.EdgeCount}
	handledEntities := make(map[string]struct{}, before.Entities.Len())
	for id, entity := range before.Entities.All() {
		next, ok := after.Entities.Get(id)
		if !ok {
			if err := b.entity(before, entity, false); err != nil {
				return Plan{}, err
			}
			plan.EntityCount--
			continue
		}
		handledEntities[id] = struct{}{}
		if equalEntity(entity, next) {
			continue
		}
		if err := b.entityUpdate(before, entity, after, next); err != nil {
			return Plan{}, err
		}
	}
	for id, entity := range after.Entities.All() {
		if _, handled := handledEntities[id]; handled {
			continue
		}
		if err := b.entity(after, entity, true); err != nil {
			return Plan{}, err
		}
		plan.EntityCount++
	}
	handledEdges := make(map[string]struct{}, before.Edges.Len())
	for id, edge := range before.Edges.All() {
		next, ok := after.Edges.Get(id)
		if !ok {
			if err := b.edge(before, edge, false); err != nil {
				return Plan{}, err
			}
			plan.EdgeCount--
			continue
		}
		handledEdges[id] = struct{}{}
		if equalEdge(edge, next) {
			continue
		}
		if err := b.edgeUpdate(before, edge, after, next); err != nil {
			return Plan{}, err
		}
	}
	for id, edge := range after.Edges.All() {
		if _, handled := handledEdges[id]; handled {
			continue
		}
		if err := b.edge(after, edge, true); err != nil {
			return Plan{}, err
		}
		plan.EdgeCount++
	}
	if err := b.finishDirectories(d, "mutation violates a global identity, unique or cardinality constraint"); err != nil {
		return Plan{}, err
	}
	oldTypes := map[string]graph.CIType{}
	for _, v := range view.Graph.CITypes {
		oldTypes[v.Name] = v
	}
	for name, old := range oldTypes {
		if _, ok := after.CITypes[name]; !ok {
			if err := b.changes.Logical(0, old.Name, nil); err != nil {
				return Plan{}, err
			}
		}
	}
	for name, next := range after.CITypes {
		old, ok := oldTypes[name]
		if !ok || !equalJSON(old, next) {
			if err := b.changes.Logical(0, name, next); err != nil {
				return Plan{}, err
			}
		}
	}
	oldRelations := map[string]graph.RelationType{}
	for _, v := range view.Graph.RelationTypes {
		oldRelations[v.Name] = v
	}
	for name := range oldRelations {
		if _, ok := after.RelationTypes[name]; !ok {
			if err := b.changes.Logical(2, name, nil); err != nil {
				return Plan{}, err
			}
		}
	}
	for name, next := range after.RelationTypes {
		old, ok := oldRelations[name]
		if !ok || !equalJSON(old, next) {
			if err := b.changes.Logical(2, name, next); err != nil {
				return Plan{}, err
			}
		}
	}
	for id := range plan.Changes {
		if len(plan.Changes[id]) > maxFragmentChanges {
			return Plan{}, &MutationBudgetError{Reason: "partition mutation count exceeds its transaction budget"}
		}
		var totalBytes int64
		for _, row := range plan.Changes[id] {
			totalBytes += int64(len(row.Key) + len(row.Value))
			if totalBytes > MaxChangeBytes {
				return Plan{}, &MutationBudgetError{Reason: "partition mutation byte size exceeds its transaction budget"}
			}
		}
	}
	return plan, nil
}
