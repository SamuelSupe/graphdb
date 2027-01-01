package storage

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func (s *TenantStore) ListEdges(ctx context.Context, tenantID string, options EdgeScanOptions) (result EdgeScanResult, err error) {
	ctx, span := startStorageSpan(ctx, "graphdb.storage.scan.edges", edgeScanTraceAttrs(tenantID, options)...)
	defer func() {
		span.SetAttributes(edgeScanResultTraceAttrs(result)...)
		endStorageSpan(span, err)
	}()
	if err := ValidateTenantID(tenantID); err != nil {
		return EdgeScanResult{}, err
	}
	ctx, releaseView, err := s.ReadViewContext(ctx, tenantID)
	if err != nil {
		return EdgeScanResult{}, err
	}
	defer releaseView()
	binding, err := s.ValidateScanCursor(ctx, tenantID, options.Cursor)
	if err != nil {
		return EdgeScanResult{}, err
	}
	defer func() {
		if err == nil {
			result.NextCursor, err = binding.PinGeneration(result.NextCursor)
		}
	}()
	options.normalize()
	cursorVersion, cursorCatalogHash, hasCursorVersion, err := scanCursorPinnedCatalog(options.Cursor)
	if err != nil {
		return EdgeScanResult{}, err
	}
	head, err := s.QueryManifest(ctx, tenantID)
	manifestVersion := head.Version
	if err != nil {
		return EdgeScanResult{}, err
	}
	cursorGraphFallback := false
	if hasCursorVersion {
		if options.MinVersion > 0 && cursorVersion < options.MinVersion {
			return EdgeScanResult{}, &VersionBelowRequiredError{
				Subject:         "cursor",
				VisibleVersion:  cursorVersion,
				RequiredVersion: options.MinVersion,
			}
		}
		if catalog, err := s.GetIndexCatalogSnapshot(ctx, tenantID, cursorVersion, cursorCatalogHash); err == nil {
			cursor, err := parseScanCursor(options.Cursor, cursorVersion, edgeScanQueryHash(options))
			if err != nil {
				return EdgeScanResult{}, err
			}
			result, ok, err := s.listEdgesFromShards(ctx, tenantID, cursorVersion, catalog, options, cursor)
			if err != nil {
				return EdgeScanResult{}, err
			}
			if ok {
				return result, nil
			}
		} else if !errors.Is(err, ErrNotFound) {
			return EdgeScanResult{}, err
		}
		if cursorCatalogHash != "" || manifestVersion != cursorVersion {
			return EdgeScanResult{}, fmt.Errorf("cursor version %d is no longer available", cursorVersion)
		}
		cursorGraphFallback = true
	}
	var catalog IndexCatalog
	indexedRead := false
	if !cursorGraphFallback {
		catalog, indexedRead, err = s.scanCatalog(ctx, tenantID, manifestVersion, options.MinVersion)
		if err != nil {
			return EdgeScanResult{}, err
		}
	}
	scanVersion := manifestVersion
	if indexedRead {
		scanVersion = catalog.Version
	}
	if options.MinVersion > 0 && scanVersion < options.MinVersion {
		indexedRead = false
		scanVersion = manifestVersion
	}
	cursor, err := parseScanCursor(options.Cursor, scanVersion, edgeScanQueryHash(options))
	if err != nil {
		return EdgeScanResult{}, err
	}
	if indexedRead {
		result, ok, err := s.listEdgesFromShards(ctx, tenantID, scanVersion, catalog, options, cursor)
		if err != nil {
			return EdgeScanResult{}, err
		}
		if ok {
			return result, nil
		}
	}
	if options.SkipGraphFallback {
		return EdgeScanResult{}, ErrGraphScanFallbackRequired
	}
	minVersion := manifestVersion
	if options.MinVersion > minVersion {
		minVersion = options.MinVersion
	}
	g, loaded, err := s.LoadAtLeast(ctx, tenantID, minVersion)
	if err != nil {
		return EdgeScanResult{}, err
	}
	return ListEdgesFromGraph(ctx, tenantID, g, loaded, options)
}

func (s *TenantStore) listEdgesFromShards(ctx context.Context, tenantID string, version int64, catalog IndexCatalog, options EdgeScanOptions, cursor scanCursor) (EdgeScanResult, bool, error) {
	compiled, err := s.compiledScanCatalog(tenantID, catalog, cursor.CatalogHash)
	if err != nil {
		return EdgeScanResult{}, false, err
	}
	cursor, err = s.normalizeLegacyEdgeCursor(ctx, tenantID, version, catalog, cursor)
	if err != nil {
		return EdgeScanResult{}, false, err
	}
	lastAfter := ""
	limit := normalizedScanLimit(options.Limit)
	items := make([]graph.Edge, 0, limit)
	afterPosition, parsed := parseEdgeScanPosition(cursor.After)
	consume := func(edge graph.Edge, group string) bool {
		pos := scanPosition{group: group, id: edge.ID}
		if !edgeMatchesScan(edge, options) || !pos.follows(afterPosition, parsed, cursor.After) {
			return false
		}
		if len(items) == limit {
			return true
		}
		items = append(items, edge)
		if len(items) == limit {
			lastAfter = scanKey(group, edge.ID)
		}
		return false
	}
	targets := compiled.edgeScanTargets(options)
	specs := compiled.edgeSpecs
	targets = targets[edgeScanStart(targets, cursor.After):]
	filtered := options.Source != "" || options.From != "" || options.FromShard != ""
	prefetch := rangeScanPrefetch{store: s, ctx: ctx}
	defer prefetch.close()
	for i, target := range targets {
		spec, ok := specs[edgeShardTargetKey(target.RelationType, target.Shard)]
		if !ok {
			return EdgeScanResult{}, false, nil
		}
		group := target.RelationType + "\x00" + target.Shard
		if hasIndexRanges(spec.Objects) {
			after := ""
			if parsed && group == afterPosition.group {
				after = afterPosition.id
			}
			start := rangeObjectIndex(spec.Objects, after)
			for n := start; n < len(spec.Objects); n++ {
				next := prefetch.needNext(spec.Objects[n].RowCount, limit-len(items), filtered || (n == start && after != ""))
				if err := prefetch.edge(tenantID, version, spec, n, next); err != nil {
					return EdgeScanResult{}, false, err
				}
				rows, ok, err := s.scanEdgeRange(ctx, tenantID, version, spec, n, options)
				if err != nil || !ok {
					return EdgeScanResult{}, false, err
				}
				for _, edge := range rows {
					if err := ctx.Err(); err != nil {
						return EdgeScanResult{}, false, err
					}
					if consume(edge, group) {
						return edgeScanPage(tenantID, version, items, options, true, compiled.contentHash, lastAfter), true, nil
					}
				}
			}
			continue
		}
		if specFormat(spec.Format) == IndexFormatParquet {
			if i+1 < len(targets) && prefetch.needNext(spec.EdgeCount, limit-len(items), filtered || (parsed && group == afterPosition.group)) {
				nextTarget := targets[i+1]
				if next, ok := specs[edgeShardTargetKey(nextTarget.RelationType, nextTarget.Shard)]; ok && specFormat(next.Format) == IndexFormatParquet && !hasIndexRanges(next.Objects) {
					s.prefetchParquetEdgeShardObject(ctx, tenantID, version, next)
				}
			}
			shard, ok, err := s.loadParquetEdgeShardObject(ctx, tenantID, version, spec)
			if err != nil || !ok {
				return EdgeScanResult{}, ok, err
			}
			if !edgeShardReadable(shard, tenantID, version, spec) {
				return EdgeScanResult{}, false, nil
			}
			for _, edge := range shard.Edges {
				if consume(edge, group) {
					return edgeScanPage(tenantID, version, items, options, true, compiled.contentHash, lastAfter), true, nil
				}
			}
			continue
		}
		return EdgeScanResult{}, false, nil
	}
	return edgeScanPage(tenantID, version, items, options, false, compiled.contentHash), true, nil
}

func pageEdges(candidates []graph.Edge, version int64, options EdgeScanOptions, cursor scanCursor) ([]graph.Edge, string) {
	items := make([]graph.Edge, 0, normalizedScanLimit(options.Limit)+1)
	after, parsed := parseEdgeScanPosition(cursor.After)
	for _, edge := range candidates {
		pos := scanPosition{group: edgeShardTargetKey(edge.Type, edgeShardID(edge.From)), id: edge.ID}
		if !edgeMatchesScan(edge, options) || !pos.follows(after, parsed, cursor.After) {
			continue
		}
		items = append(items, edge)
		if len(items) > normalizedScanLimit(options.Limit) {
			break
		}
	}
	page := edgeScanPage("", version, items, options, len(items) > normalizedScanLimit(options.Limit), "")
	return page.Edges, page.NextCursor
}

func edgeScanPage(tenantID string, version int64, items []graph.Edge, options EdgeScanOptions, hasMore bool, catalogHash string, afterOverride ...string) EdgeScanResult {
	limit := normalizedScanLimit(options.Limit)
	page := items
	if len(page) > limit {
		page = page[:limit]
	}
	next := ""
	if hasMore && len(page) > 0 {
		var after string
		if len(afterOverride) > 0 {
			after = afterOverride[0]
		}
		if after == "" {
			last := page[len(page)-1]
			after = scanKey(last.Type+"\x00"+edgeShardID(last.From), last.ID)
		}
		next = encodeScanCursor(scanCursor{Version: version, CatalogHash: catalogHash, After: after, Query: edgeScanQueryHash(options)})
	}
	edges := make([]graph.Edge, len(page))
	for i := range page {
		edges[i] = graph.CopyEdge(page[i])
	}
	return EdgeScanResult{TenantID: tenantID, Version: version, Edges: edges, NextCursor: next, IndexedRead: true}
}

func edgeMatchesScan(edge graph.Edge, options EdgeScanOptions) bool {
	if options.Type != "" && edge.Type != options.Type {
		return false
	}
	if options.From != "" && edge.From != options.From {
		return false
	}
	if options.FromShard != "" && !indexShardIDMatches(edge.From, options.FromShard) {
		return false
	}
	return edgeMatchesSource(edge, options.Source)
}

func edgeMatchesSource(edge graph.Edge, source string) bool {
	if source == "" {
		return true
	}
	if edge.Source == source || (edge.ExistenceSource != nil && edge.ExistenceSource.Source == source) {
		return true
	}
	for _, item := range edge.Sources {
		if item.Source == source {
			return true
		}
	}
	return false
}

type edgeShardTarget struct {
	RelationType string
	Shard        string
}

func edgeShardReadable(shard EdgeShardData, tenantID string, version int64, spec EdgeShard) bool {
	if !indexTenantMatches(shard.TenantID, tenantID) ||
		shard.RelationType != spec.RelationType ||
		shard.Shard != spec.Shard ||
		shard.Version > version {
		return false
	}
	return spec.ContentHash != "" && edgeShardContentHash(shard) == spec.ContentHash
}

func (options *EdgeScanOptions) normalize() {
	options.Type = strings.TrimSpace(options.Type)
	options.From = strings.TrimSpace(options.From)
	options.FromShard = strings.TrimSpace(options.FromShard)
	options.Source = strings.TrimSpace(options.Source)
}

// Older readers encoded the 64-bucket hash even when scanning a 256-bucket
// catalog. At most four legacy buckets can contain that cursor edge; repair
// its position without changing the cursor format or current range-page path.
func (s *TenantStore) normalizeLegacyEdgeCursor(ctx context.Context, tenant string, version int64, catalog IndexCatalog, cursor scanCursor) (scanCursor, error) {
	pos, ok := parseEdgeScanPosition(cursor.After)
	if !ok {
		return cursor, nil
	}
	relation, shard := splitShard(pos.group)
	bucket, err := strconv.ParseUint(shard, 16, 8)
	if err != nil || bucket >= 64 {
		return cursor, nil
	}
	legacy := false
	for _, spec := range catalog.EdgeShards {
		if spec.RelationType == relation && spec.Shard > "3f" && spec.Shard != "default" {
			legacy = true
			break
		}
	}
	if !legacy {
		return cursor, nil
	}
	for _, spec := range catalog.EdgeShards {
		n, err := strconv.ParseUint(spec.Shard, 16, 8)
		if err != nil || spec.RelationType != relation || n%64 != bucket || hasIndexRanges(spec.Objects) {
			continue
		}
		rows, ok, err := s.loadParquetEdgeShardObject(ctx, tenant, version, spec)
		if err != nil {
			return cursor, err
		}
		if !ok || !edgeShardReadable(rows, tenant, version, spec) {
			continue
		}
		nrow := sort.Search(len(rows.Edges), func(i int) bool { return rows.Edges[i].ID >= pos.id })
		if nrow < len(rows.Edges) && rows.Edges[nrow].ID == pos.id {
			cursor.After = scanKey(spec.RelationType+"\x00"+spec.Shard, pos.id)
			return cursor, nil
		}
	}
	return cursor, nil
}
