package storage

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

type incrementalSecondaryGroup struct {
	original *IndexObject
	writeKey string // versioned destination of an existing physical group
	roles    []string
	shardID  string
	index    SecondaryIndex
	changed  bool
}

func (s *TenantStore) buildIncrementalSecondaryIndexes(ctx context.Context, tenantID string, previousVersion int64, previous []IndexSpec, before *graph.Graph, after *graph.Graph, entityIDs []string, version int64, now time.Time) ([]incrementalSecondaryIndexWrite, []IndexSpec, error) {
	// WAL groups may report the same entity from several logical commits.
	entityIDs = uniqueStrings(entityIDs)
	next := append([]IndexSpec(nil), previous...)
	layout := s.indexLayoutFor(ctx)
	writes := make([]incrementalSecondaryIndexWrite, 0)
	for specIndex, spec := range previous {
		if !secondaryIndexAffected(spec, before, after, entityIDs) {
			continue
		}
		objects := append([]IndexObject(nil), spec.Objects...)
		shardedObjects, sharded := secondaryIndexShardObjectMap(spec.Objects)
		postings, hasPostings := indexObjectByRole(spec.Objects, "postings")
		if !sharded && hasPostings && spec.EntryCount == 0 && postings.RowCount == 0 {
			objects = removeSecondaryIndexObjectGroup(objects, postings)
			hasPostings = false
		}
		groups := map[string]*incrementalSecondaryGroup{}

		loadGroup := func(value string) (*incrementalSecondaryGroup, error) {
			var object IndexObject
			var ok bool
			shardID := secondaryIndexShardID(value)
			if sharded {
				object, ok = secondaryIndexShardObjectForValue(shardedObjects, value)
				if !ok {
					var routable bool
					shardID, routable = secondaryIndexNewShardID(shardedObjects, value)
					if !routable {
						return nil, fmt.Errorf("incremental index cannot route new value %q without shadowing an existing shard", value)
					}
				}
			} else if hasPostings {
				object, ok = postings, true
			}
			if !ok {
				key := "new\x00" + shardID
				if group := groups[key]; group != nil {
					return group, nil
				}
				group := &incrementalSecondaryGroup{
					shardID: shardID,
					roles:   []string{secondaryIndexShardRole(shardID)},
					index: SecondaryIndex{
						LayoutVersion: CurrentObjectLayoutVersion,
						TenantID:      tenantID,
						Kind:          spec.Kind,
						Field:         spec.Field,
						Unique:        secondaryIndexSpecUnique(spec),
						Values:        map[string][]string{},
						hashCanonical: true,
					},
				}
				groups[key] = group
				return group, nil
			}
			key := object.Key + "\x00" + object.ContentHash
			if group := groups[key]; group != nil {
				return group, nil
			}
			writeKey, valid := layout.rebaseParquetIndexObject(tenantID, object.Key, version)
			if !valid {
				return nil, fmt.Errorf("incremental index object %q is outside the versioned parquet layout", object.Key)
			}
			index, valid, err := s.loadParquetSecondaryIndexShardObject(ctx, tenantID, previousVersion, spec, object)
			if err != nil {
				return nil, err
			}
			if !valid {
				return nil, fmt.Errorf("incremental index object %q is not readable at version %d", object.Key, previousVersion)
			}
			roles := make([]string, 0, 1)
			for _, candidate := range spec.Objects {
				if candidate.Key == object.Key && candidate.ContentHash == object.ContentHash {
					roles = append(roles, candidate.Role)
				}
			}
			group := &incrementalSecondaryGroup{original: &object, writeKey: writeKey, roles: roles, shardID: shardID, index: index}
			groups[key] = group
			return group, nil
		}

		entryCount := spec.EntryCount
		distinctValues := spec.DistinctValues
		removalsByValue := make(map[string][]string)
		additionsByValue := make(map[string][]string)
		touchedValues := make(map[string]struct{})
		for _, entityID := range entityIDs {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			oldValue, oldOK := secondaryIndexEntityValue(before, entityID, spec)
			newValue, newOK := secondaryIndexEntityValue(after, entityID, spec)
			if oldOK == newOK && oldValue == newValue {
				continue
			}
			if oldOK {
				removalsByValue[oldValue] = append(removalsByValue[oldValue], entityID)
				touchedValues[oldValue] = struct{}{}
			}
			if newOK {
				additionsByValue[newValue] = append(additionsByValue[newValue], entityID)
				touchedValues[newValue] = struct{}{}
			}
		}
		if len(touchedValues) > 0 {
			sortedValues := make([]string, 0, len(touchedValues))
			for valueKey := range touchedValues {
				sortedValues = append(sortedValues, valueKey)
			}
			sort.Strings(sortedValues)
			for _, valueKey := range sortedValues {
				if err := ctx.Err(); err != nil {
					return nil, nil, err
				}
				group, err := loadGroup(valueKey)
				if err != nil {
					return nil, nil, err
				}
				deltaEntries, deltaDistinct, err := applySecondaryIndexValueDelta(
					group.index.Values,
					valueKey,
					removalsByValue[valueKey],
					additionsByValue[valueKey],
					spec.Kind,
					spec.Field,
				)
				if err != nil {
					return nil, nil, err
				}
				group.changed = true
				entryCount += deltaEntries
				distinctValues += deltaDistinct
			}
		}

		for _, group := range packNewIncrementalSecondaryGroups(groups, layout.WriteIndexIncrementalPacking) {
			if !group.changed {
				continue
			}
			if group.original != nil {
				objects = removeSecondaryIndexObjectGroup(objects, *group.original)
			}
			if len(group.index.Values) == 0 {
				continue
			}
			group.index.LayoutVersion = CurrentObjectLayoutVersion
			group.index.TenantID = tenantID
			group.index.Version = version
			group.index.UpdatedAt = now
			group.index.cacheVerified = false
			group.index.logicalContentHash = ""
			group.index.cachedObjectGroups = nil
			// Every modified or newly created group has sorted, non-empty postings
			// maintained by applySecondaryIndexValueDelta.
			group.index.hashCanonical = true
			contentHash := secondaryIndexContentHash(group.index)
			objectKey := group.writeKey
			if objectKey == "" {
				objectKey = layout.parquetSecondaryIndexShardVersionKey(tenantID, version, spec.Kind, spec.Field, group.shardID)
			}
			rowCount := secondaryIndexEntryCount(group.index)
			for _, role := range group.roles {
				objects = append(objects, IndexObject{
					Role: role, Key: objectKey, Format: IndexFormatParquet, Codec: parquetSecondaryIndexCodec,
					RowCount: rowCount, ContentHash: contentHash, SchemaHash: parquetSecondaryIndexSchemaHash(),
				})
			}
			writes = append(writes, incrementalSecondaryIndexWrite{Key: objectKey, Index: group.index})
		}
		if len(objects) == 0 {
			empty := SecondaryIndex{
				LayoutVersion: CurrentObjectLayoutVersion,
				TenantID:      tenantID,
				Kind:          spec.Kind,
				Field:         spec.Field,
				Unique:        secondaryIndexSpecUnique(spec),
				Values:        map[string][]string{},
				Version:       version,
				UpdatedAt:     now,
			}
			key := layout.parquetSecondaryIndexVersionKey(tenantID, version, spec.Kind, spec.Field)
			contentHash := secondaryIndexContentHash(empty)
			objects = append(objects, IndexObject{
				Role: "postings", Key: key, Format: IndexFormatParquet, Codec: parquetSecondaryIndexCodec,
				ContentHash: contentHash, SchemaHash: parquetSecondaryIndexSchemaHash(),
			})
			writes = append(writes, incrementalSecondaryIndexWrite{Key: key, Index: empty})
		}
		sort.Slice(objects, func(i, j int) bool { return objects[i].Role < objects[j].Role })
		nextSpec := spec
		nextSpec.Format = IndexFormatParquet
		nextSpec.Codec = parquetSecondaryIndexCodec
		nextSpec.Objects = objects
		nextSpec.RowCount = entryCount
		nextSpec.EntryCount = entryCount
		nextSpec.DistinctValues = distinctValues
		nextSpec.TopValues = nil
		nextSpec.ContentHash = secondaryIndexObjectSetContentHash(objects)
		nextSpec.SchemaHash = parquetSecondaryIndexSchemaHash()
		nextSpec.UpdatedAt = now
		next[specIndex] = nextSpec
	}
	return writes, next, nil
}

func secondaryIndexNewShardID(shards map[string]IndexObject, valueKey string) (string, bool) {
	base := secondaryIndexShardID(valueKey)
	if !secondaryIndexShardShadowsExisting(shards, base) {
		return base, true
	}
	if !strings.HasPrefix(valueKey, "s:") {
		return "", false
	}
	for prefixBytes := secondaryIndexStringShardPrefixBytes + 1; prefixBytes <= secondaryIndexStringShardMaxBytes; prefixBytes++ {
		candidate := secondaryIndexStringShardID(valueKey, prefixBytes)
		if candidate == base || secondaryIndexShardShadowsExisting(shards, candidate) {
			continue
		}
		return candidate, true
	}
	return "", false
}

func secondaryIndexShardShadowsExisting(shards map[string]IndexObject, candidate string) bool {
	for shardID := range shards {
		if shardID != candidate && strings.HasPrefix(shardID, candidate) {
			return true
		}
	}
	return false
}

func secondaryIndexAffected(spec IndexSpec, before *graph.Graph, after *graph.Graph, entityIDs []string) bool {
	for _, entityID := range entityIDs {
		oldValue, oldOK := secondaryIndexEntityValue(before, entityID, spec)
		newValue, newOK := secondaryIndexEntityValue(after, entityID, spec)
		if oldOK != newOK || oldValue != newValue {
			return true
		}
	}
	return false
}

func secondaryIndexEntityValue(g *graph.Graph, entityID string, spec IndexSpec) (string, bool) {
	if g == nil {
		return "", false
	}
	entity, ok := g.Entities.Get(entityID)
	if !ok || entity.Kind != spec.Kind {
		return "", false
	}
	value, ok := entity.Fields[spec.Field]
	if !ok {
		return "", false
	}
	return graph.ScalarIndexKey(value)
}

// applySecondaryIndexValueDelta merges sorted removals and additions into an
// existing sorted posting list in a single O(N + K log K) linear pass instead
// of shifting the slice O(N) per entity.
func applySecondaryIndexValueDelta(
	values map[string][]string,
	value string,
	removes []string,
	adds []string,
	kind string,
	field string,
) (deltaEntries int, deltaDistinct int, err error) {
	if len(removes) > 1 {
		sort.Strings(removes)
	}
	if len(adds) > 1 {
		sort.Strings(adds)
	}
	for i := 1; i < len(adds); i++ {
		if adds[i] == adds[i-1] {
			return 0, 0, fmt.Errorf("incremental index %s.%s already contains entity %q", kind, field, adds[i])
		}
	}
	existing, existed := values[value]
	if len(existing) == 0 && len(removes) > 0 {
		return 0, 0, fmt.Errorf("incremental index %s.%s is missing entity %q", kind, field, removes[0])
	}
	outCap := len(existing) - len(removes) + len(adds)
	if outCap < 0 {
		outCap = 0
	}
	out := make([]string, 0, outCap)
	ei, ri, ai := 0, 0, 0
	for ei < len(existing) || ai < len(adds) {
		if ei < len(existing) && ri < len(removes) {
			if existing[ei] == removes[ri] {
				ei++
				ri++
				continue
			}
			if removes[ri] < existing[ei] {
				return 0, 0, fmt.Errorf("incremental index %s.%s is missing entity %q", kind, field, removes[ri])
			}
		}
		if ei < len(existing) && (ai >= len(adds) || existing[ei] < adds[ai]) {
			out = append(out, existing[ei])
			ei++
			continue
		}
		if ei < len(existing) && existing[ei] == adds[ai] {
			return 0, 0, fmt.Errorf("incremental index %s.%s already contains entity %q", kind, field, adds[ai])
		}
		out = append(out, adds[ai])
		ai++
	}
	if ri < len(removes) {
		return 0, 0, fmt.Errorf("incremental index %s.%s is missing entity %q", kind, field, removes[ri])
	}
	deltaEntries = len(adds) - len(removes)
	if len(out) == 0 {
		if existed {
			delete(values, value)
			deltaDistinct = -1
		}
		return deltaEntries, deltaDistinct, nil
	}
	if !existed {
		deltaDistinct = 1
	}
	values[value] = out
	return deltaEntries, deltaDistinct, nil
}

func removeSecondaryIndexObjectGroup(objects []IndexObject, target IndexObject) []IndexObject {
	next := objects[:0]
	for _, object := range objects {
		if object.Key == target.Key && object.ContentHash == target.ContentHash {
			continue
		}
		next = append(next, object)
	}
	return next
}

func (s parquetIndexLayout) rebaseParquetIndexObject(tenantID string, key string, version int64) (string, bool) {
	suffix, ok := s.parquetObjectSuffix(tenantID, key)
	if !ok {
		return "", false
	}
	return s.parquetVersionObjectKey(tenantID, version, suffix), true
}
