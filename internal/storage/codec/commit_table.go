package codec

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

const commitDeltaKey = "graphdb.delta.v1."

func MarshalCommitItems(ctx context.Context, tenantID string, items []CommitTableItem, compact bool) ([]byte, error) {
	normalized := make([]CommitTableItem, 0, len(items))
	for _, item := range items {
		commit, hash, err := NormalizeCommitForParquet(item.Commit)
		if err != nil {
			return nil, err
		}
		item.Commit = commit
		if item.ContentHash == "" {
			item.ContentHash = hash
		}
		normalized = append(normalized, item)
	}
	return MarshalNormalizedCommitItems(ctx, tenantID, normalized, compact)
}

func MarshalNormalizedCommitItems(
	ctx context.Context,
	tenantID string,
	items []CommitTableItem,
	compact bool,
) ([]byte, error) {
	schema := ParquetCommitArrowSchema()
	// File metadata keeps the original columns and payload hashes readable
	// by older binaries. Never require hints to recover or replay a commit.
	var keys, values []string
	for _, item := range items {
		if item.Commit.DeltaFingerprint != "" && len(keys) < 64 {
			keys = append(keys, commitDeltaKey+item.Commit.ID)
			values = append(values, item.Commit.DeltaFingerprint)
		}
	}
	if len(keys) > 0 {
		md := arrow.NewMetadata(keys, values)
		schema = arrow.NewSchema(schema.Fields(), &md)
	}
	props := ParquetCommitNoStatsWriterProperties()
	if compact {
		props = parquetio.CompactNoStatsWriterProperties()
	}
	return parquetio.WriteRecordTable(ctx, schema, props, false, func(builder *array.RecordBuilder) error {
		rowWriter := NewParquetCommitRowWriter(builder)
		for _, item := range items {
			rowTenant := tenantID
			if rowTenant == "" {
				rowTenant = item.Commit.TenantID
			}
			if err := VisitCommitRows(item.Commit, func(row ParquetCommitRow) error {
				rowWriter.Append(rowTenant, item.Key, item.Commit, item.ContentHash, row)
				return nil
			}); err != nil {
				return err
			}
		}
		return nil
	})
}

func DecodeCommitItems(ctx context.Context, data []byte) ([]CommitTableItem, error) {
	table, release, err := parquetio.ReadTable(ctx, data)
	if err != nil {
		return nil, err
	}
	defer release()
	defer table.Release()
	if table.NumRows() < 1 {
		return nil, fmt.Errorf("parquet commit table is empty")
	}
	if table.NumCols() < int64(ParquetCommitColumnEdgeSourceObservedAt+1) {
		return nil, fmt.Errorf("parquet commit table has %d columns, want at least %d", table.NumCols(), ParquetCommitColumnEdgeSourceObservedAt+1)
	}

	builders := map[string]*CommitBuilder{}
	entityOrdinals := table.NumRows()
	order := []string{}
	var lastBuild *CommitBuilder
	var lastSegKey, lastCommitID string
	var lastVersion int64
	reader := array.NewTableReader(table, 4096)
	defer reader.Release()
	for reader.Next() {
		batch := reader.RecordBatch()
		columns, err := ParquetCommitColumns(batch)
		if err != nil {
			return nil, err
		}
		for i := 0; i < int(batch.NumRows()); i++ {
			if err := columns.ValidateOrdinals(i, table.NumRows(), true); err != nil {
				return nil, err
			}
			segKey := columns.segmentKey.Value(i)
			commitID := columns.commitID.Value(i)
			version := columns.version.Value(i)
			var build *CommitBuilder
			if lastBuild != nil && segKey == lastSegKey && commitID == lastCommitID && version == lastVersion {
				build = lastBuild
			} else {
				key := commitBuildKey(segKey, commitID, version)
				build = builders[key]
				if build == nil {
					build = &CommitBuilder{
						entityOrdinals: &entityOrdinals,
						key:            strings.Clone(segKey),
						contentHash:    strings.Clone(columns.contentHash.Value(i)),
						commit: graph.Commit{
							LayoutVersion: CurrentObjectLayoutVersion,
							TenantID:      strings.Clone(columns.commitTenantID.Value(i)),
							ID:            strings.Clone(commitID),
							Version:       version,
							CreatedAt:     parquetio.ParseTime(columns.createdAt.Value(i)),
						},
					}
					builders[key] = build
					order = append(order, key)
				}
				lastBuild = build
				lastSegKey = build.key
				lastCommitID = build.commit.ID
				lastVersion = version
			}
			if build.contentHash != columns.contentHash.Value(i) ||
				build.commit.TenantID != columns.commitTenantID.Value(i) ||
				build.commit.ID != commitID ||
				build.commit.Version != version {
				return nil, fmt.Errorf("parquet commit row identity mismatch")
			}
			if err := build.ApplyFromColumns(columns, i); err != nil {
				return nil, err
			}
		}
	}

	items := make([]CommitTableItem, 0, len(order))
	for _, key := range order {
		item, err := builders[key].finish()
		if err != nil {
			return nil, err
		}
		if hint, ok := table.Schema().Metadata().GetValue(commitDeltaKey + item.Commit.ID); ok && len(hint) == 64 {
			item.Commit.DeltaFingerprint = hint
		}
		items = append(items, item)
	}
	return items, nil
}

func NormalizeCommitForParquet(commit graph.Commit) (graph.Commit, string, error) {
	if normalized, ok := normalizeCommitDirect(commit); ok {
		hash, err := CommitPayloadHash(normalized)
		if err != nil {
			return graph.Commit{}, "", err
		}
		return normalized, hash, nil
	}
	payload, err := CommitPayloadJSON(commit)
	if err != nil {
		return graph.Commit{}, "", err
	}
	var normalized graph.Commit
	if err := json.Unmarshal(payload, &normalized); err != nil {
		return graph.Commit{}, "", err
	}
	if len(commit.Mutations.ConditionalEntities) > 0 && len(normalized.Mutations.ConditionalEntities) == len(commit.Mutations.ConditionalEntities) {
		for i, src := range commit.Mutations.ConditionalEntities {
			if len(src.FieldPriorities) > 0 {
				fp := make(map[string]int, len(src.FieldPriorities))
				for k, v := range src.FieldPriorities {
					fp[k] = v
				}
				normalized.Mutations.ConditionalEntities[i].FieldPriorities = fp
			}
		}
	}
	normalized.DeltaFingerprint = commit.DeltaFingerprint
	return normalized, ContentHash(payload), nil
}

func normalizeCommitDirect(commit graph.Commit) (graph.Commit, bool) {
	m := commit.Mutations
	if len(m.ConditionalEntities) > 0 || len(m.UpsertCITypes) > 0 || len(m.UpsertRelationTypes) > 0 ||
		len(m.DeleteEntityRequests) > 0 || len(m.MarkSourceStale) > 0 ||
		len(m.DeleteEdgeRequests) > 0 || len(m.MergeEntities) > 0 ||
		len(m.SplitEntities) > 0 {
		return graph.Commit{}, false
	}
	out := commit
	out.LayoutVersion = CurrentObjectLayoutVersion
	out.CreatedAt = normalizeTimeUTC(out.CreatedAt)
	out.Mutations = graph.Mutations{
		DeleteCITypes:       nilIfEmptyStrings(m.DeleteCITypes),
		DeleteRelationTypes: nilIfEmptyStrings(m.DeleteRelationTypes),
		DeleteEntities:      nilIfEmptyStrings(m.DeleteEntities),
		DeleteEdges:         nilIfEmptyStrings(m.DeleteEdges),
	}
	if len(m.UpsertEntities) > 0 {
		entities := make([]graph.Entity, len(m.UpsertEntities))
		for i, entity := range m.UpsertEntities {
			normalized, ok := normalizeEntityDirect(entity)
			if !ok {
				return graph.Commit{}, false
			}
			entities[i] = normalized
		}
		out.Mutations.UpsertEntities = entities
	}
	if len(m.UpsertEdges) > 0 {
		edges := make([]graph.Edge, len(m.UpsertEdges))
		for i, edge := range m.UpsertEdges {
			normalized, ok := normalizeEdgeDirect(edge)
			if !ok {
				return graph.Commit{}, false
			}
			edges[i] = normalized
		}
		out.Mutations.UpsertEdges = edges
	}
	return out, true
}

func normalizeEntityDirect(entity graph.Entity) (graph.Entity, bool) {
	if len(entity.FieldConflicts) > 0 || math.IsNaN(entity.Confidence) || math.IsInf(entity.Confidence, 0) {
		return graph.Entity{}, false
	}
	if !isJSONNormalizedAnyMap(entity.Fields) || !isJSONNormalizedAnyMap(entity.Identity) {
		return graph.Entity{}, false
	}
	out := EntityTimesUTC(entity)
	out.CreatedAt = normalizeTimeUTC(out.CreatedAt)
	out.UpdatedAt = normalizeTimeUTC(out.UpdatedAt)
	if len(out.Fields) == 0 {
		out.Fields = nil
	}
	if len(out.FieldWriteModes) == 0 {
		out.FieldWriteModes = nil
	}
	if len(out.FieldSources) == 0 {
		out.FieldSources = nil
	} else {
		var cloned map[string]graph.FieldSource
		for k, fs := range out.FieldSources {
			if math.IsNaN(fs.Confidence) || math.IsInf(fs.Confidence, 0) {
				return graph.Entity{}, false
			}
			normUpdated := normalizeTimeUTC(fs.UpdatedAt)
			if normUpdated != fs.UpdatedAt {
				if cloned == nil {
					cloned = maps.Clone(out.FieldSources)
				}
				fs.UpdatedAt = normUpdated
				cloned[k] = fs
			}
		}
		if cloned != nil {
			out.FieldSources = cloned
		}
	}
	if out.ExistenceSource != nil {
		if math.IsNaN(out.ExistenceSource.Confidence) || math.IsInf(out.ExistenceSource.Confidence, 0) {
			return graph.Entity{}, false
		}
		es := *out.ExistenceSource
		es.UpdatedAt = normalizeTimeUTC(es.UpdatedAt)
		out.ExistenceSource = &es
	}
	if len(out.Identity) == 0 {
		out.Identity = nil
	}
	if len(out.Sources) == 0 {
		out.Sources = nil
	} else {
		var cloned []graph.EntitySource
		for i := range out.Sources {
			if math.IsNaN(out.Sources[i].Confidence) || math.IsInf(out.Sources[i].Confidence, 0) {
				return graph.Entity{}, false
			}
			obs := normalizeTimeUTC(out.Sources[i].ObservedAt)
			stale := normalizeTimeUTC(out.Sources[i].StaleAt)
			if obs != out.Sources[i].ObservedAt || stale != out.Sources[i].StaleAt {
				if cloned == nil {
					cloned = slices.Clone(out.Sources)
				}
				cloned[i].ObservedAt = obs
				cloned[i].StaleAt = stale
			}
		}
		if cloned != nil {
			out.Sources = cloned
		}
	}
	out.MergedFrom = nilIfEmptyStrings(out.MergedFrom)
	out.FieldConflicts = nil
	return out, true
}

func normalizeEdgeDirect(edge graph.Edge) (graph.Edge, bool) {
	if math.IsNaN(edge.Confidence) || math.IsInf(edge.Confidence, 0) {
		return graph.Edge{}, false
	}
	if !isJSONNormalizedAnyMap(edge.Fields) {
		return graph.Edge{}, false
	}
	out := edgeTimesUTC(edge)
	out.CreatedAt = normalizeTimeUTC(out.CreatedAt)
	out.UpdatedAt = normalizeTimeUTC(out.UpdatedAt)
	if len(out.Fields) == 0 {
		out.Fields = nil
	}
	if len(out.FieldSources) == 0 {
		out.FieldSources = nil
	} else {
		var cloned map[string]graph.FieldSource
		for k, fs := range out.FieldSources {
			if math.IsNaN(fs.Confidence) || math.IsInf(fs.Confidence, 0) {
				return graph.Edge{}, false
			}
			normUpdated := normalizeTimeUTC(fs.UpdatedAt)
			if normUpdated != fs.UpdatedAt {
				if cloned == nil {
					cloned = maps.Clone(out.FieldSources)
				}
				fs.UpdatedAt = normUpdated
				cloned[k] = fs
			}
		}
		if cloned != nil {
			out.FieldSources = cloned
		}
	}
	if out.ExistenceSource != nil {
		if math.IsNaN(out.ExistenceSource.Confidence) || math.IsInf(out.ExistenceSource.Confidence, 0) {
			return graph.Edge{}, false
		}
		es := *out.ExistenceSource
		es.UpdatedAt = normalizeTimeUTC(es.UpdatedAt)
		out.ExistenceSource = &es
	}
	if len(out.Sources) == 0 {
		out.Sources = nil
	} else {
		var cloned []graph.EdgeSource
		for i := range out.Sources {
			if math.IsNaN(out.Sources[i].Confidence) || math.IsInf(out.Sources[i].Confidence, 0) {
				return graph.Edge{}, false
			}
			obs := normalizeTimeUTC(out.Sources[i].ObservedAt)
			if obs != out.Sources[i].ObservedAt {
				if cloned == nil {
					cloned = slices.Clone(out.Sources)
				}
				cloned[i].ObservedAt = obs
			}
		}
		if cloned != nil {
			out.Sources = cloned
		}
	}
	return out, true
}

func isJSONNormalizedAnyMap(values map[string]any) bool {
	for _, v := range values {
		if !isJSONNormalizedValue(v) {
			return false
		}
	}
	return true
}

func isJSONNormalizedValue(v any) bool {
	switch x := v.(type) {
	case nil, string, bool:
		return true
	case float64:
		return !math.IsNaN(x) && !math.IsInf(x, 0)
	case []any:
		if x == nil {
			return false
		}
		for _, item := range x {
			if !isJSONNormalizedValue(item) {
				return false
			}
		}
		return true
	case map[string]any:
		if x == nil {
			return false
		}
		for _, item := range x {
			if !isJSONNormalizedValue(item) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func normalizeTimeUTC(t time.Time) time.Time {
	if t.IsZero() {
		return time.Time{}
	}
	return t.UTC().Round(0)
}

func nilIfEmptyStrings(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	return values
}
