package storage

import "sort"

// This is a logical payload estimate, not a limit on encoded Parquet size.
// It bounds the additional merging introduced here; an oversized existing or
// individual logical shard is still written alone, as before.
const incrementalSecondaryPackMaxEstimatedBytes int64 = 8 << 20

// Called once per field/spec. Only new logical shards from this update are
// combined. Existing physical groups retain their roles and rewrite boundary,
// and untouched objects remain referenced without being read or copied.
// Disabling packing preserves the groups, including packs written previously.
func packNewIncrementalSecondaryGroups(groups map[string]*incrementalSecondaryGroup, enabled bool) []*incrementalSecondaryGroup {
	keys := make([]string, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	result := make([]*incrementalSecondaryGroup, 0, len(groups))
	if !enabled {
		for _, key := range keys {
			result = append(result, groups[key])
		}
		return result
	}
	var pending []secondaryIndexShard
	rows := 0
	var estimatedBytes int64
	flush := func() {
		if len(pending) == 0 {
			return
		}
		pack := secondaryIndexPackGroup(pending)
		roles := make([]string, 0, len(pack.Shards))
		for _, id := range pack.Shards {
			roles = append(roles, secondaryIndexShardRole(id))
		}
		result = append(result, &incrementalSecondaryGroup{
			roles: roles, shardID: pack.ID, index: pack.Index, changed: true,
		})
		pending, rows, estimatedBytes = nil, 0, 0
	}
	for _, key := range keys {
		group := groups[key]
		if group.original != nil || !group.changed || len(group.index.Values) == 0 ||
			len(group.roles) != 1 || group.roles[0] != secondaryIndexShardRole(group.shardID) {
			result = append(result, group)
			continue
		}
		nextRows := secondaryIndexEntryCount(group.index)
		nextBytes := secondaryIndexEstimatedPayloadBytes(group.index)
		if nextRows >= secondaryIndexShardPackTargetRows || nextBytes >= incrementalSecondaryPackMaxEstimatedBytes {
			flush()
			result = append(result, group)
			continue
		}
		if len(pending) > 0 && (rows+nextRows > secondaryIndexShardPackTargetRows ||
			len(pending) >= secondaryIndexShardPackMaxShards || estimatedBytes+nextBytes > incrementalSecondaryPackMaxEstimatedBytes) {
			flush()
		}
		pending = append(pending, secondaryIndexShard{ID: group.shardID, Index: group.index})
		rows += nextRows
		estimatedBytes += nextBytes
	}
	flush()
	return result
}

func secondaryIndexEstimatedPayloadBytes(index SecondaryIndex) int64 {
	var size int64
	for value, ids := range index.Values {
		for _, id := range ids {
			// A posting repeats the scalar key and entity ID; include row overhead.
			size += int64(len(value)) + int64(len(id)) + 64
		}
	}
	return size
}
