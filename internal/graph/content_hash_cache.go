package graph

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"hash"
	"maps"
	"slices"
)

type logicalHashEntry struct {
	digest [sha256.Size]byte
	bytes  int64
}

type logicalHashBlock struct {
	entries map[string]logicalHashEntry
	digest  [sha256.Size]byte
}

type logicalHashCache struct {
	categories   [4][graphMapShards]*logicalHashBlock
	owned        [4][graphMapShards]bool
	digest       string
	logicalBytes int64
	finalReady   bool
}

var logicalHashKindPrefixes = [...][]byte{
	[]byte("ci_type\x00"),
	[]byte("entity\x00"),
	[]byte("relation_type\x00"),
	[]byte("edge\x00"),
}

// Bucket assignment is part of the persisted digest contract.
func logicalHashShard(key string) uint8 {
	var hash uint32 = 2166136261
	for i := 0; i < len(key); i++ {
		hash = (hash ^ uint32(key[i])) * 16777619
	}
	return uint8(hash ^ hash>>16)
}

func (g *Graph) hasLogicalHashCache() bool {
	g.logicalHashMu.Lock()
	has := g.logicalHashCache != nil
	g.logicalHashMu.Unlock()
	return has
}

func (g *Graph) CachedLogicalSize() int64 {
	g.logicalHashMu.Lock()
	defer g.logicalHashMu.Unlock()
	if g.logicalHashCache == nil {
		return 0
	}
	return g.logicalHashCache.logicalBytes
}

func hashLogicalEntryBytes(h hash.Hash, category int, key string, data []byte) logicalHashEntry {
	h.Reset()
	_, _ = h.Write(logicalHashKindPrefixes[category])
	var length [8]byte
	binary.BigEndian.PutUint64(length[:], uint64(len(key)))
	_, _ = h.Write(length[:])
	_, _ = h.Write([]byte(key))
	_, _ = h.Write(data)
	var digest [sha256.Size]byte
	h.Sum(digest[:0])
	return logicalHashEntry{digest: digest, bytes: int64(len(data))}
}

func (block *logicalHashBlock) rehashWith(h hash.Hash, keysBuf []string) []string {
	keys := keysBuf[:0]
	for key := range block.entries {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	h.Reset()
	for _, key := range keys {
		entry := block.entries[key]
		_, _ = h.Write(entry.digest[:])
	}
	h.Sum(block.digest[:0])
	return keys
}

func buildLogicalHashCache(g *Graph) (*logicalHashCache, error) {
	cache := &logicalHashCache{}
	enc := newLogicalJSONEncoder()
	h := sha256.New()
	addBytes := func(category int, key string, data []byte) {
		entry := hashLogicalEntryBytes(h, category, key, data)
		index := logicalHashShard(key)
		block := cache.categories[category][index]
		if block == nil {
			block = &logicalHashBlock{entries: make(map[string]logicalHashEntry)}
			cache.categories[category][index] = block
		}
		block.entries[key] = entry
		cache.logicalBytes += entry.bytes
	}
	for key, value := range g.CITypes {
		data, err := json.Marshal(value)
		if err != nil {
			return nil, err
		}
		addBytes(0, key, data)
	}
	for key, value := range g.Entities.All() {
		data, err := enc.encodeEntity(value)
		if err != nil {
			return nil, err
		}
		addBytes(1, key, data)
	}
	for key, value := range g.RelationTypes {
		data, err := json.Marshal(value)
		if err != nil {
			return nil, err
		}
		addBytes(2, key, data)
	}
	for key, value := range g.Edges.All() {
		data, err := enc.encodeEdge(value)
		if err != nil {
			return nil, err
		}
		addBytes(3, key, data)
	}
	var keysBuf []string
	for _, category := range cache.categories {
		for _, block := range category {
			if block != nil {
				keysBuf = block.rehashWith(h, keysBuf)
			}
		}
	}
	return cache, nil
}

func (g *Graph) shareLogicalHashCache() *logicalHashCache {
	g.logicalHashMu.Lock()
	defer g.logicalHashMu.Unlock()
	if g.logicalHashCache == nil {
		return nil
	}
	// Reset ownership on both sides so neither mutates shared shard maps.
	g.logicalHashCache.owned = [4][graphMapShards]bool{}
	shared := *g.logicalHashCache
	return &shared
}

func (g *Graph) applyLogicalHashUpdates(updates [4][]logicalHashUpdate) {
	g.logicalHashMu.Lock()
	defer g.logicalHashMu.Unlock()
	cache := g.logicalHashCache
	if cache == nil {
		return
	}
	var h hash.Hash
	var keysBuf []string
	for category, list := range updates {
		if len(list) == 0 {
			continue
		}
		var dirty [graphMapShards]bool
		for _, upd := range list {
			index := logicalHashShard(upd.key)
			block := cache.categories[category][index]
			if !cache.owned[category][index] {
				if block == nil {
					block = &logicalHashBlock{entries: make(map[string]logicalHashEntry)}
				} else {
					block = &logicalHashBlock{entries: maps.Clone(block.entries)}
				}
				cache.categories[category][index] = block
				cache.owned[category][index] = true
			} else if block == nil {
				block = &logicalHashBlock{entries: make(map[string]logicalHashEntry)}
				cache.categories[category][index] = block
			}
			cache.logicalBytes -= block.entries[upd.key].bytes
			if upd.exists {
				block.entries[upd.key] = upd.entry
				cache.logicalBytes += upd.entry.bytes
			} else {
				delete(block.entries, upd.key)
			}
			dirty[index] = true
		}
		for index, changed := range dirty {
			if !changed {
				continue
			}
			block := cache.categories[category][index]
			if len(block.entries) == 0 {
				cache.categories[category][index] = nil
			} else {
				if h == nil {
					h = sha256.New()
				}
				keysBuf = block.rehashWith(h, keysBuf)
			}
		}
	}
	cache.finalReady = false
}
