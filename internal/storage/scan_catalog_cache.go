package storage

import (
	"fmt"
	"sort"
	"strconv"
)

const maxCompiledScanCatalogEntries = 512
const maxCompiledScanCatalogBytes int64 = 64 << 20

type compiledScanCatalog struct {
	bytes        int64
	contentHash  string
	entityShards []string
	entitySpecs  map[string]*compiledEntitySpec
	edgeTargets  []edgeShardTarget
	edgeSpecs    map[string]EdgeShard
}

func (s *TenantStore) compiledScanCatalog(tenantID string, catalog IndexCatalog, expectedHash string) (*compiledScanCatalog, error) {
	contentHash := catalog.contentHash
	if contentHash == "" {
		var err error
		contentHash, err = indexCatalogContentHash(catalog)
		if err != nil {
			return nil, err
		}
	}
	if expectedHash != "" && contentHash != expectedHash {
		return nil, fmt.Errorf("cursor index catalog content hash mismatch")
	}
	key := compiledScanCatalogKey(tenantID, catalog.Version, contentHash)
	if compiled, ok := s.getCompiledScanCatalog(key); ok {
		return compiled, nil
	}
	compiled := &compiledScanCatalog{
		contentHash: contentHash,
		entitySpecs: make(map[string]*compiledEntitySpec, len(catalog.EntityPages)),
		edgeSpecs:   make(map[string]EdgeShard, len(catalog.EdgeShards)),
	}
	compiled.entityShards = make([]string, 0, len(catalog.EntityPages))
	for _, page := range catalog.EntityPages {
		if compiled.entitySpecs[page.Shard] != nil {
			return nil, fmt.Errorf("duplicate entity shard %q", page.Shard)
		}
		if hasIndexRanges(page.Objects) {
			if page.Codec != parquetEntityRangeCodec {
				return nil, fmt.Errorf("unsupported entity range layout")
			}
			if err := validateRangeObjects(page.Objects, page.EntityCount, page.ContentHash); err != nil {
				return nil, err
			}
		}
		page.Objects = cacheIndexRanges(page.Objects)
		route, routeBytes := s.compileEntitySpec(tenantID, catalog.Version, page)
		compiled.entitySpecs[page.Shard] = route
		compiled.bytes += routeBytes
		compiled.bytes += 256 + int64(len(page.Shard)) + rangeReferenceBytes(page.Objects)
		compiled.entityShards = append(compiled.entityShards, page.Shard)
	}
	sort.Strings(compiled.entityShards)
	compiled.edgeTargets = make([]edgeShardTarget, 0, len(catalog.EdgeShards))
	for _, shard := range catalog.EdgeShards {
		if r := shard.AdjacencyRoot; r != nil {
			if !hasIndexRanges(shard.Objects) || r.Count != shard.EdgeCount || r.Height < 0 || r.Height > 32 || len(r.Hash) != 64 || r.Key == "" || r.Last.less(r.First) {
				return nil, fmt.Errorf("invalid adjacency root")
			}
			compiled.bytes += int64(256 + len(r.Key) + len(r.Hash) + len(r.First.Endpoint) + len(r.First.ID) + len(r.Last.Endpoint) + len(r.Last.ID))
		}
		if hasIndexRanges(shard.Objects) {
			if shard.Codec != parquetEdgeRangeCodec {
				return nil, fmt.Errorf("unsupported edge range layout")
			}
			if err := validateRangeObjects(shard.Objects, shard.EdgeCount, shard.ContentHash); err != nil {
				return nil, err
			}
		}
		shard.Objects = cacheIndexRanges(shard.Objects)
		slot := edgeShardTargetKey(shard.RelationType, shard.Shard)
		if _, exists := compiled.edgeSpecs[slot]; exists {
			return nil, fmt.Errorf("duplicate edge shard %q for %q", shard.Shard, shard.RelationType)
		}
		compiled.edgeSpecs[slot] = shard
		compiled.bytes += 256 + int64(len(shard.Shard)+len(shard.RelationType)) + rangeReferenceBytes(shard.Objects)
		compiled.edgeTargets = append(compiled.edgeTargets, edgeShardTarget{RelationType: shard.RelationType, Shard: shard.Shard})
	}
	sort.Slice(compiled.edgeTargets, func(i, j int) bool {
		return edgeShardTargetKey(compiled.edgeTargets[i].RelationType, compiled.edgeTargets[i].Shard) <
			edgeShardTargetKey(compiled.edgeTargets[j].RelationType, compiled.edgeTargets[j].Shard)
	})
	s.lockMu.Lock()
	if cached := s.compiledScanCatalogCache[key]; cached != nil {
		s.lockMu.Unlock()
		return cached, nil
	}
	if compiled.bytes > maxCompiledScanCatalogBytes {
		s.lockMu.Unlock()
		return compiled, nil
	}
	var used int64
	for _, entry := range s.compiledScanCatalogCache {
		used += entry.bytes
	}
	for cacheKey, entry := range s.compiledScanCatalogCache {
		if len(s.compiledScanCatalogCache) < maxCompiledScanCatalogEntries && used+compiled.bytes <= maxCompiledScanCatalogBytes {
			break
		}
		delete(s.compiledScanCatalogCache, cacheKey)
		used -= entry.bytes
	}
	s.compiledScanCatalogCache[key] = compiled
	s.lockMu.Unlock()
	return compiled, nil
}

func rangeReferenceBytes(objects []IndexObject) int64 {
	var bytes int64
	for _, o := range objects {
		bytes += 384 + int64(len(o.Role)*2+len(o.Key)+len(o.Format)+len(o.Codec)+len(o.ContentHash)+len(o.SchemaHash))
	}
	return bytes
}

func (s *TenantStore) getCompiledScanCatalog(key string) (*compiledScanCatalog, bool) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	compiled, ok := s.compiledScanCatalogCache[key]
	return compiled, ok
}

func compiledScanCatalogKey(tenantID string, version int64, contentHash string) string {
	return tenantID + "\x00" + strconv.FormatInt(version, 10) + "\x00" + contentHash
}

func (catalog *compiledScanCatalog) entitySpec(shard string) (EntityPageSpec, bool) {
	if page := catalog.entitySpecs[shard]; page != nil {
		return page.EntityPageSpec, true
	}
	return EntityPageSpec{}, false
}

func (catalog *compiledScanCatalog) entityTargets(requested string) []string {
	if requested == "" {
		return catalog.entityShards
	}
	var targets []string
	for _, physical := range catalog.entityShards {
		if scanShardMayMatch(physical, requested) {
			targets = append(targets, physical)
		}
	}
	return targets
}

func (catalog *compiledScanCatalog) edgeScanTargets(options EdgeScanOptions) []edgeShardTarget {
	if options.Type == "" && options.FromShard == "" && options.From == "" {
		return catalog.edgeTargets
	}
	items := make([]edgeShardTarget, 0, len(catalog.edgeTargets))
	for _, target := range catalog.edgeTargets {
		if options.Type != "" && target.RelationType != options.Type {
			continue
		}
		if !scanShardMayMatch(target.Shard, options.FromShard) {
			continue
		}
		if options.From != "" && target.Shard != "default" && !indexShardIDMatches(options.From, target.Shard) {
			continue
		}
		items = append(items, target)
	}
	return items
}
