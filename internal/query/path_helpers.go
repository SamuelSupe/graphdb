package query

import "github.com/SamuelSupe/graphdb/v3/internal/graph"

func stringSliceAllows(value string, allowed []string) bool {
	if len(allowed) == 0 {
		return true
	}
	for _, candidate := range allowed {
		if value == candidate {
			return true
		}
	}
	return false
}

func pathAllowsKind(kind string, filter PathFilter) bool {
	return stringSliceAllows(kind, filter.NodeKinds)
}

func pathResults(paths []graph.Path, projection []string) []Result {
	results := make([]Result, 0, len(paths))
	for _, path := range paths {
		results = append(results, pathResult(path, projection))
	}
	return results
}

func pathResult(path graph.Path, projection []string) Result {
	result := Result{Path: &path}
	projectPathResult(&result, projection)
	return result
}

func projectPathResult(result *Result, projection []string) {
	if len(projection) == 0 || result.Path == nil || len(result.Path.Entities) == 0 {
		return
	}
	end := &result.Path.Entities[len(result.Path.Entities)-1]
	projected := make(map[string]any, len(projection))
	for _, field := range projection {
		projected[field] = entityValue(end, field)
	}
	result.Fields = projected
}

func maxPathResults(request Request) int {
	return maxPathResultsForVersion(0, request)
}

func maxPathResultsForVersion(version int64, request Request) int {
	if request.Path.MaxPaths > 0 {
		capLimit := maxQueryLimit + 1
		if request.Cursor != "" {
			capLimit = max(capLimit, pathPageResultLimitForVersion(version, request))
		}
		if request.Path.MaxPaths > capLimit {
			return capLimit
		}
		return request.Path.MaxPaths
	}
	if requiresCompletePathScan(request) {
		return costResultLimit(request)
	}
	return pathPageResultLimitForVersion(version, request)
}

func pathPageResultLimit(request Request) int {
	return pathPageResultLimitForVersion(0, request)
}

func pathPageResultLimitForVersion(version int64, request Request) int {
	page := normalizedLimit(request.Limit)
	if request.Cursor == "" {
		return page + 1
	}
	cursor, err := parseCursor(request.Cursor)
	if err != nil {
		return page + 1
	}
	if !cursor.Legacy && cursor.After != "" && version > 0 && cursor.Version != version {
		// Concurrent graph mutations may have shifted rows before cursor.After;
		// avoid truncating the sorted window below the new cursor position.
		return costResultLimit(request)
	}
	offset := cursor.Offset
	if offset <= 0 && !cursor.Legacy {
		// Stable cursors emitted before offsets were added can only point into
		// the first maximum-sized page.
		offset = maxQueryLimit
	}
	required := offset + page + 1
	if required < offset || required > costResultLimit(request) {
		return costResultLimit(request)
	}
	return required
}

func costResultLimit(request Request) int {
	limit := normalizedCostLimit(request.CostLimit)
	maxInt := int(^uint(0) >> 1)
	if limit >= maxInt {
		return maxInt
	}
	return limit + 1
}

func normalizedDepth(depth int) int {
	if depth <= 0 {
		return 1
	}
	if depth > 16 {
		return 16
	}
	return depth
}

func clonePath(path graph.Path) graph.Path {
	entities := append([]graph.Entity(nil), path.Entities...)
	edges := append([]graph.Edge(nil), path.Edges...)
	return graph.Path{Entities: entities, Edges: edges}
}

// Query depth is capped at16; a bounded path scan avoids cloning a map on
// every expansion without changing breadth-first traversal or cycle semantics.
func pathContainsEntity(path graph.Path, id string) bool {
	for _, entity := range path.Entities {
		if entity.ID == id {
			return true
		}
	}
	return false
}
