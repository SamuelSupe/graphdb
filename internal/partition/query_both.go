package partition

import (
	"context"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

type edgeIterator struct {
	lookup                 *Lookup
	id, direction, nextKey string
	allowed                map[string]struct{}
	page                   []graph.Edge
	done                   bool
}

func (it *edgeIterator) advance(ctx context.Context) (bool, error) {
	if len(it.page) > 0 {
		it.page = it.page[1:]
	}
	if len(it.page) > 0 {
		return true, nil
	}
	if it.done {
		return false, nil
	}
	batchSize := 16
	// Sparse type filters may scan many references before producing a page.
	// Retain all fetched edges in the batch so none are discarded and re-fetched.
	if len(it.allowed) > 0 {
		batchSize = 64
	}
	page, nextKey, done, err := it.lookup.edgePage(ctx, it.id, it.direction, it.allowed, it.nextKey, batchSize, 16)
	if err != nil {
		return false, err
	}
	it.page = page
	it.nextKey = nextKey
	it.done = done
	return len(it.page) > 0, nil
}

func (l *Lookup) VisitBothEdges(ctx context.Context, id string, allowed map[string]struct{}, start string, visit func(graph.Edge, string) (bool, error)) (bool, error) {
	outStart, inStart := "", ""
	if start != "" {
		outStart = AdjacencyKey(id, "out", start)
		inStart = AdjacencyKey(id, "in", start)
	}
	out := edgeIterator{lookup: l, id: id, direction: "out", allowed: allowed, nextKey: outStart}
	in := edgeIterator{lookup: l, id: id, direction: "in", allowed: allowed, nextKey: inStart}
	hasOut, err := out.advance(ctx)
	if err != nil {
		return false, err
	}
	hasIn, err := in.advance(ctx)
	if err != nil {
		return false, err
	}
	for hasOut || hasIn {
		selected := &out
		if !hasOut || hasIn && in.page[0].ID <= out.page[0].ID {
			selected = &in
		}
		more, err := visit(selected.page[0], selected.direction)
		if err != nil || !more {
			return true, err
		}
		available, err := selected.advance(ctx)
		if err != nil {
			return false, err
		}
		if selected == &out {
			hasOut = available
		} else {
			hasIn = available
		}
	}
	return true, nil
}
