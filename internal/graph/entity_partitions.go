package graph

import (
	"context"
	"crypto/sha256"
	"strings"
)

const entityPartitionCount = 64

var entityPartitionShardNames = func() [entityPartitionCount]string {
	const hex = "0123456789abcdef"
	var names [entityPartitionCount]string
	for n := range names {
		names[n] = string([]byte{hex[n>>4], hex[n&15]})
	}
	return names
}()

type entityPartitions [entityPartitionCount]*ShardedMap[struct{}]

// EntityStorageShard preserves the persisted 64-bucket entity page layout.
func EntityStorageShard(id string) string {
	if id == "" {
		return "default"
	}
	return entityPartitionShardNames[entityPartition(id)]
}

// EntityStorageShardIndex returns the 0..63 storage shard bucket index for id.
func EntityStorageShardIndex(id string) byte {
	return entityPartition(id)
}

func entityPartition(id string) byte {
	var sum [sha256.Size]byte
	if len(id) <= 128 {
		var buf [128]byte
		allASCII := true
		for i := 0; i < len(id); i++ {
			c := id[i]
			if c >= 0x80 {
				allASCII = false
				break
			}
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			buf[i] = c
		}
		if allASCII {
			sum = sha256.Sum256(buf[:len(id)])
			return sum[0] % entityPartitionCount
		}
	}
	sum = sha256.Sum256([]byte(strings.ToLower(id)))
	return sum[0] % entityPartitionCount
}

func parseEntityStorageShard(shard string) (int, bool) {
	if len(shard) != 2 {
		return 0, false
	}
	hi, ok1 := parseLowerHexNibble(shard[0])
	lo, ok2 := parseLowerHexNibble(shard[1])
	if !ok1 || !ok2 {
		return 0, false
	}
	n := (hi << 4) | lo
	if n >= entityPartitionCount {
		return 0, false
	}
	return n, true
}

func parseLowerHexNibble(c byte) (int, bool) {
	switch {
	case c >= '0' && c <= '9':
		return int(c - '0'), true
	case c >= 'a' && c <= 'f':
		return int(c-'a') + 10, true
	default:
		return 0, false
	}
}

func (g *Graph) inheritedEntityPartitions() *entityPartitions {
	g.entityPartitionsMu.Lock()
	parts := g.entityPartitions
	g.entityPartitionsMu.Unlock()
	return parts
}

func (g *Graph) shareEntityPartitions() *entityPartitions {
	g.entityPartitionsMu.Lock()
	defer g.entityPartitionsMu.Unlock()
	if g.entityPartitions == nil {
		parts := new(entityPartitions)
		for id := range g.Entities.All() {
			n := entityPartition(id)
			if parts[n] == nil {
				parts[n] = NewShardedMap[struct{}]()
			}
			parts[n].Set(id, struct{}{})
		}
		g.entityPartitions = parts
	}
	return g.entityPartitions
}

// EntityStorageShardCount is the fixed number of hex entity storage shards (00..3f).
const EntityStorageShardCount = entityPartitionCount

// EntityStorageShardName returns the two-character lowercase hex name for shard index 0..63.
func EntityStorageShardName(index int) string {
	return entityPartitionShardNames[index]
}

// ParseEntityStorageShardIndex parses a two-character lowercase hex shard name into 0..63.
func ParseEntityStorageShardIndex(shard string) (int, bool) {
	return parseEntityStorageShard(shard)
}

// AppendEntityStorageShardIDs appends all entity IDs in storage shard index (0..63) to dst.
func (g *Graph) AppendEntityStorageShardIDs(index int, dst []string) []string {
	if index < 0 || index >= entityPartitionCount {
		return dst
	}
	parts := g.shareEntityPartitions()
	ids := parts[index]
	if ids == nil || ids.Len() == 0 {
		return dst
	}
	if cap(dst)-len(dst) < ids.Len() {
		grown := make([]string, len(dst), len(dst)+ids.Len())
		copy(grown, dst)
		dst = grown
	}
	ids.ForEachKey(func(id string) bool {
		dst = append(dst, id)
		return true
	})
	return dst
}

// VisitEntityStorageShard visits one page's entities without scanning other
// pages. Values are borrowed from the immutable graph and must not be modified.
func (g *Graph) VisitEntityStorageShard(shard string, visit func(Entity) error) error {
	n, ok := parseEntityStorageShard(shard)
	if !ok {
		return nil
	}
	parts := g.shareEntityPartitions()
	ids := parts[n]
	if ids == nil {
		return nil
	}
	var visitErr error
	ids.ForEachKey(func(id string) bool {
		if err := visit(g.Entities.At(id)); err != nil {
			visitErr = err
			return false
		}
		return true
	})
	return visitErr
}

// VisitEdgeStorageShard uses endpoint membership and adjacency to visit only
// the selected persisted edge shard. An empty relationType visits all types.
// Values are borrowed and read-only.
func (g *Graph) VisitEdgeStorageShard(ctx context.Context, relationType, shard string, reverse bool, visit func(Edge) error) error {
	return g.VisitEntityStorageShard(shard, func(entity Entity) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		ids := g.out.At(entity.ID)
		if reverse {
			ids = g.in.At(entity.ID)
		}
		for id := range ids.Keys() {
			edge := g.Edges.At(id)
			if relationType == "" || edge.Type == relationType {
				if err := visit(edge); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (g *Graph) refreshEntityPartitions(tracker *mutationFingerprintTracker) {
	if g.entityPartitions == nil {
		return
	}
	parts := *g.entityPartitions
	var copied [entityPartitionCount]bool
	for id, before := range tracker.entities {
		_, exists := g.Entities.Get(id)
		if exists == before.exists {
			continue
		}
		n := entityPartition(id)
		if !copied[n] {
			parts[n] = parts[n].Clone()
			copied[n] = true
		}
		if exists {
			parts[n].Set(id, struct{}{})
		} else {
			parts[n].Delete(id)
		}
	}
	g.entityPartitions = &parts
}
