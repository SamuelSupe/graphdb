package storage

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/query"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
)

// A cursor retains only the current immutable physical page. Moving a query
// cursor never requires decoding the preceding pages of a logical bucket.
type rangeEdgeCursor struct {
	lookup                     *PersistedIndexLookup
	spec                       EdgeShard
	direction, endpoint, start string
	object, offset             int
	rows                       []graph.Edge
	current                    graph.Edge
	legacyLoaded               bool
	adjacency                  *adjacencyIterator
	adjacencyReady             bool
	payloadObject              int
}

func edgeRangeRowsCacheKey(tenantID string, version int64, spec EdgeShard, object IndexObject) string {
	return edgeLookupCacheKey(tenantID, version, edgeRangeSpec(spec, object), "range_rows")
}

func (s *TenantStore) borrowEdgeRange(ctx context.Context, tenantID string, version int64, spec EdgeShard, n int) ([]graph.Edge, bool, error) {
	object := spec.Objects[n]
	partSpec := edgeRangeSpec(spec, object)
	key := edgeRangeRowsCacheKey(tenantID, version, spec, object)
	decoded, ok, err := s.edgeLookupCache.load(ctx, key, func() (map[string][]graph.Edge, bool, error) {
		part, ok, err := s.loadParquetEdgeShardObject(ctx, tenantID, version, partSpec)
		if err != nil || !ok {
			return nil, false, err
		}
		if !edgeShardObjectMatchesCatalog(part, partSpec, version) || !indexTenantMatches(part.TenantID, tenantID) {
			return nil, false, fmt.Errorf("%w: invalid index edge range", ErrNotFound)
		}
		return map[string][]graph.Edge{"": part.Edges}, true, nil
	})
	if err != nil || !ok {
		return nil, false, err
	}
	rows := decoded[""]
	err = validateEdgeRangeRows(rows, object)
	return rows, err == nil, err
}

func validateEdgeRangeRows(rows []graph.Edge, object IndexObject) error {
	routing, _ := objectIndexRange(object)
	for _, edge := range rows {
		if !routing.contains(edge.ID) {
			return fmt.Errorf("%w: edge is outside its index range", ErrNotFound)
		}
	}
	return nil
}

func (c *rangeEdgeCursor) advance(ctx context.Context) (bool, error) {
	if c.spec.AdjacencyRoot != nil {
		if !c.adjacencyReady {
			c.adjacencyReady = true
			root := c.spec.AdjacencyRoot
			// Dense buckets already have exactly the required ID order. Validate
			// the root once, then avoid reading a duplicate stream of IDs.
			if root.First.Endpoint == c.endpoint && root.Last.Endpoint == c.endpoint {
				if _, err := c.lookup.Store.loadAdjacencyNode(ctx, c.lookup.TenantID, *root); err != nil {
					return false, fmt.Errorf("adjacency root: %v", err)
				}
			} else {
				var err error
				c.adjacency, err = c.lookup.Store.seekAdjacency(ctx, c.lookup.TenantID, *root, adjacencyKey{c.endpoint, c.start})
				if err != nil {
					return false, fmt.Errorf("adjacency seek: %v", err)
				}
				c.payloadObject = -1
			}
		}
		if c.adjacency != nil {
			return c.advanceAdjacency(ctx)
		}
	}
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		for c.offset < len(c.rows) {
			edge := c.rows[c.offset]
			c.offset++
			if (c.direction == "out" && edge.From == c.endpoint) || (c.direction == "in" && edge.To == c.endpoint) {
				c.current = edge
				return true, nil
			}
			if err := query.ConsumeIndexScanCost(ctx, 1); err != nil {
				return false, err
			}
		}
		c.rows = nil
		if !hasIndexRanges(c.spec.Objects) {
			if c.legacyLoaded {
				return false, nil
			}
			c.legacyLoaded = true
			var byEndpoint map[string][]graph.Edge
			var ok bool
			var err error
			if c.direction == "out" {
				byEndpoint, ok, err = c.lookup.cachedParquetOutEdgeMap(ctx, c.spec)
			} else {
				byEndpoint, ok, err = c.lookup.cachedParquetInEdgeMap(ctx, c.spec)
			}
			if err != nil {
				return false, err
			}
			if !ok {
				return false, ErrNotFound
			}
			c.rows = byEndpoint[c.endpoint]
		} else {
			if c.object >= len(c.spec.Objects) {
				return false, nil
			}
			rows, ok, err := c.lookup.Store.borrowEdgeRange(ctx, c.lookup.TenantID, c.lookup.Version, c.spec, c.object)
			if err != nil {
				return false, err
			}
			if !ok {
				return false, ErrNotFound
			}
			c.object++
			c.rows = rows
		}
		c.offset = sort.Search(len(c.rows), func(i int) bool { return c.rows[i].ID >= c.start })
	}
}

func (c *rangeEdgeCursor) advanceAdjacency(ctx context.Context) (bool, error) {
	id, ok, err := c.adjacency.next(ctx)
	if err != nil {
		return false, fmt.Errorf("adjacency read: %v", err)
	}
	if !ok {
		return false, nil
	}
	if err := query.ConsumeIndexScanCost(ctx, 1); err != nil {
		return false, err
	}
	n := rangeObjectIndex(c.spec.Objects, id)
	if n != c.payloadObject {
		c.rows, ok, err = c.lookup.Store.borrowEdgeRange(ctx, c.lookup.TenantID, c.lookup.Version, c.spec, n)
		if err != nil || !ok {
			return false, fmt.Errorf("adjacency payload unavailable: %v", err)
		}
		c.payloadObject = n
	}
	i := sort.Search(len(c.rows), func(i int) bool { return c.rows[i].ID >= id })
	if i == len(c.rows) || c.rows[i].ID != id {
		return false, fmt.Errorf("adjacency payload ID mismatch")
	}
	e := c.rows[i]
	if c.direction == "out" && e.From != c.endpoint || c.direction == "in" && e.To != c.endpoint {
		return false, fmt.Errorf("adjacency endpoint mismatch")
	}
	c.current = e
	return true, nil
}

type rangeEdgeHeap []*rangeEdgeCursor

func (h rangeEdgeHeap) Len() int { return len(h) }
func (h rangeEdgeHeap) Less(i, j int) bool {
	a, b := h[i], h[j]
	return edgeVisitLess(&a.current, a.direction, &b.current, b.direction)
}

func edgeVisitLess(a *graph.Edge, aDir string, b *graph.Edge, bDir string) bool {
	if a.ID != b.ID {
		return a.ID < b.ID
	}
	x, y := bothEdgeNeighborID(*a, aDir), bothEdgeNeighborID(*b, bDir)
	if x != y {
		return x < y
	}
	return aDir < bDir
}

func (h rangeEdgeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *rangeEdgeHeap) Push(v any)   { *h = append(*h, v.(*rangeEdgeCursor)) }
func (h *rangeEdgeHeap) Pop() any {
	old := *h
	n := len(old) - 1
	v := old[n]
	old[n] = nil
	*h = old[:n]
	return v
}

func (l *PersistedIndexLookup) visitRangeEdges(ctx context.Context, endpoint string, allowed map[string]struct{}, start, direction string, visit func(graph.Edge, string) (bool, error)) (bool, error) {
	if err := l.compileCatalog(); err != nil {
		for _, spec := range l.Catalog.EdgeShards {
			if spec.AdjacencyRoot != nil {
				return false, err
			}
		}
		return false, nil
	}
	if direction != "out" {
		if l.compileReverseCatalog() != nil {
			for _, spec := range l.ReverseCatalog.EdgeShards {
				if spec.AdjacencyRoot != nil {
					return false, l.reverseErr
				}
			}
			return false, nil
		}
	}
	var queue rangeEdgeHeap
	var cursors []*rangeEdgeCursor
	directions := []string{direction}
	if direction == "both" {
		directions = []string{"out", "in"}
	}
	for _, dir := range directions {
		for _, shard := range indexShardIDCandidates(endpoint) {
			types := l.relationTypesForShard(shard, allowed)
			if dir == "in" {
				types = l.reverseRelationTypesForShard(shard, allowed)
			}
			for _, relation := range types {
				spec, ok := l.catalogEdgeShardSpec(relation, shard)
				if dir == "in" {
					spec, ok = l.reverseEdgeShardSpec(relation, shard)
				}
				if !ok || specFormat(spec.Format) != IndexFormatParquet {
					return false, nil
				}
				cursor := &rangeEdgeCursor{lookup: l, spec: spec, direction: dir, endpoint: endpoint, start: start}
				if hasIndexRanges(spec.Objects) {
					cursor.object = rangeObjectIndex(spec.Objects, start)
				}
				cursors = append(cursors, cursor)
			}
		}
	}
	if len(cursors) > 1 {
		l.warmColdRangeEdgeCursors(ctx, cursors)
	}
	for _, cursor := range cursors {
		found, err := cursor.advance(ctx)
		if errors.Is(err, ErrNotFound) {
			if cursor.spec.AdjacencyRoot != nil {
				return false, fmt.Errorf("adjacency payload unavailable: %v", err)
			}
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if found {
			queue = append(queue, cursor)
		}
	}
	heap.Init(&queue)
	last := ""
	for len(queue) > 0 {
		cursor := heap.Pop(&queue).(*rangeEdgeCursor)
		key := cursor.direction + "\x00" + cursor.current.ID
		if key != last {
			last = key
			keep, err := visit(graph.CopyEdge(cursor.current), cursor.direction)
			if err != nil || !keep {
				return true, err
			}
		}
		found, err := cursor.advance(ctx)
		if errors.Is(err, ErrNotFound) {
			if cursor.spec.AdjacencyRoot != nil {
				return false, fmt.Errorf("adjacency payload unavailable after traversal: %v", err)
			}
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if found {
			heap.Push(&queue, cursor)
		}
	}
	return true, nil
}

// warmColdRangeEdgeCursors decodes the initial cold range objects of a node's
// edge cursors concurrently into edgeLookupCache without touching query budget
// state, reducing serial decode queue round-trips for multi-relation traversals.
func (l *PersistedIndexLookup) warmColdRangeEdgeCursors(ctx context.Context, cursors []*rangeEdgeCursor) {
	if l.Store.edgeLookupCache == nil {
		return
	}
	type warmTarget struct {
		spec   EdgeShard
		object int
	}
	seen := make(map[string]struct{}, len(cursors))
	var targets []warmTarget
	for _, cursor := range cursors {
		if cursor.spec.AdjacencyRoot != nil || !hasIndexRanges(cursor.spec.Objects) || cursor.object >= len(cursor.spec.Objects) {
			continue
		}
		key := edgeRangeRowsCacheKey(l.TenantID, l.Version, cursor.spec, cursor.spec.Objects[cursor.object])
		if _, dup := seen[key]; dup || l.Store.edgeLookupCache.has(key) {
			continue
		}
		seen[key] = struct{}{}
		targets = append(targets, warmTarget{spec: cursor.spec, object: cursor.object})
	}
	if len(targets) <= 1 {
		return
	}
	workers := min(len(targets), max(2, parquetio.BatchLookupConcurrency(ctx, 4)))
	jobs := make(chan warmTarget, len(targets))
	for _, target := range targets {
		jobs <- target
	}
	close(jobs)
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for target := range jobs {
				if ctx.Err() != nil {
					return
				}
				_, _, _ = l.Store.borrowEdgeRange(ctx, l.TenantID, l.Version, target.spec, target.object)
			}
		}()
	}
	wg.Wait()
}
