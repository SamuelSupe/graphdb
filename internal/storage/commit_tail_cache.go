package storage

import (
	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

const (
	commitTailCacheMaxBytes = int64(8 * 1024 * 1024)
	commitTailCacheOverhead = int64(256)
)

type commitTailCache struct {
	items    []commitSegmentItem
	bytes    int64
	complete bool
}

func emptyCommitTailCache() commitTailCache {
	return commitTailCache{complete: true}
}

func buildCommitTailCache(
	items []commitSegmentItem,
	keys []string,
) commitTailCache {
	if len(items) != len(keys) {
		return commitTailCache{}
	}
	cache := commitTailCache{
		items:    make([]commitSegmentItem, 0, len(items)),
		complete: true,
	}
	for i, item := range items {
		if item.Key != keys[i] || !cache.add(item) {
			return commitTailCache{}
		}
	}
	return cache
}

func appendCommitTailCache(
	cache commitTailCache,
	keys []string,
	item commitSegmentItem,
) commitTailCache {
	if !cache.matches(keys) {
		return commitTailCache{}
	}
	next := commitTailCache{
		items:    append([]commitSegmentItem(nil), cache.items...),
		bytes:    cache.bytes,
		complete: true,
	}
	if !next.add(item) {
		return commitTailCache{}
	}
	return next
}

func (cache *commitTailCache) add(item commitSegmentItem) bool {
	size := estimateCommitTailBytes(item.Commit)*4 +
		int64(len(item.Key)) +
		commitTailCacheOverhead
	if size < 0 ||
		size > commitTailCacheMaxBytes ||
		cache.bytes > commitTailCacheMaxBytes-size {
		return false
	}
	cache.items = append(cache.items, item)
	cache.bytes += size
	return true
}

func estimateCommitTailBytes(commit graph.Commit) int64 {
	size := int64(96 + len(commit.ID) + len(commit.TenantID))
	m := commit.Mutations
	for _, ct := range m.UpsertCITypes {
		size += int64(64 + len(ct.Name) + len(ct.DisplayName) + len(ct.Extends)*16 + len(ct.IdentityKeys)*32)
		for name, spec := range ct.Fields {
			size += int64(32 + len(name) + len(spec.Type) + len(spec.Enum)*16)
		}
	}
	for _, name := range m.DeleteCITypes {
		size += int64(len(name) + 8)
	}
	for _, rt := range m.UpsertRelationTypes {
		size += int64(80 + len(rt.Name) + len(rt.DisplayName) + len(rt.ReverseName) + len(rt.Cardinality) + len(rt.ImpactDirection) + (len(rt.FromKinds)+len(rt.ToKinds))*16)
	}
	for _, name := range m.DeleteRelationTypes {
		size += int64(len(name) + 8)
	}
	for _, e := range m.UpsertEntities {
		size += estimateTailEntityBytes(e)
	}
	for _, id := range m.DeleteEntities {
		size += int64(len(id) + 8)
	}
	for _, req := range m.DeleteEntityRequests {
		size += int64(32 + len(req.ID) + len(req.Source))
	}
	for _, req := range m.MarkSourceStale {
		size += int64(32 + len(req.Source) + len(req.Kind) + len(req.ObservedExternalIDs)*24)
	}
	for _, e := range m.UpsertEdges {
		size += int64(96 + len(e.ID) + len(e.Type) + len(e.From) + len(e.To) + len(e.Source) + len(e.ExternalID))
		size += estimateTailAnyMapBytes(e.Fields)
		size += int64(len(e.FieldSources)*48 + len(e.Sources)*64)
	}
	for _, id := range m.DeleteEdges {
		size += int64(len(id) + 8)
	}
	for _, req := range m.DeleteEdgeRequests {
		size += int64(32 + len(req.ID) + len(req.Source))
	}
	for _, req := range m.MergeEntities {
		size += int64(48 + len(req.TargetID) + len(req.SourceIDs)*24)
	}
	for _, split := range m.SplitEntities {
		size += int64(32 + len(split.SourceID))
		for _, e := range split.Entities {
			size += estimateTailEntityBytes(e)
		}
	}
	return size
}

func estimateTailEntityBytes(e graph.Entity) int64 {
	size := int64(96 + len(e.ID) + len(e.Kind) + len(e.Source) + len(e.ExternalID) + len(e.SplitFrom))
	size += estimateTailAnyMapBytes(e.Fields)
	size += estimateTailAnyMapBytes(e.Identity)
	size += int64(len(e.FieldSources)*48 + len(e.FieldWriteModes)*24 + len(e.FieldConflicts)*64 + len(e.Sources)*64 + len(e.MergedFrom)*24)
	return size
}

func estimateTailAnyMapBytes(values map[string]any) int64 {
	var size int64
	for k, v := range values {
		size += int64(len(k)+12) + estimateTailAnyBytes(v, 0)
	}
	return size
}

func estimateTailAnyBytes(v any, depth int) int64 {
	if depth >= 8 {
		return 32
	}
	switch x := v.(type) {
	case nil, bool, float64, float32, int, int64, int32, uint, uint64:
		return 16
	case string:
		return int64(len(x) + 4)
	case []string:
		n := int64(len(x) * 4)
		for _, s := range x {
			n += int64(len(s))
		}
		return n
	case []any:
		n := int64(len(x) * 4)
		for _, item := range x {
			n += estimateTailAnyBytes(item, depth+1)
		}
		return n
	case map[string]any:
		var n int64
		for k, item := range x {
			n += int64(len(k)+8) + estimateTailAnyBytes(item, depth+1)
		}
		return n
	case graph.Fields:
		var n int64
		for k, item := range x {
			n += int64(len(k)+8) + estimateTailAnyBytes(item, depth+1)
		}
		return n
	default:
		return 32
	}
}

func (cache commitTailCache) matches(keys []string) bool {
	if !cache.complete || len(cache.items) != len(keys) {
		return false
	}
	for i, key := range keys {
		if cache.items[i].Key != key {
			return false
		}
	}
	return true
}
