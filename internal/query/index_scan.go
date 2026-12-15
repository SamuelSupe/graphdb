package query

import (
	"context"
	"sort"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func scanFieldIndexIDs(ctx context.Context, scanner FieldIndexScanLookup, kind string, field string, filters []Filter) ([]string, bool, error) {
	fieldFilters := filtersForIndexField(field, filters)
	var entries map[string][]string
	var ok bool
	var err error
	if filtered, supportsFilteredScan := scanner.(FieldIndexFilterScanLookup); supportsFilteredScan {
		entries, ok, err = filtered.ScanFieldIndexWithFilters(ctx, kind, field, fieldFilters)
	} else {
		entries, ok, err = scanner.ScanFieldIndex(ctx, kind, field)
	}
	if err != nil || !ok {
		return nil, ok, err
	}
	matchesKey := IndexScanKeyMatcher(fieldFilters)
	seen := map[string]struct{}{}
	for key, ids := range entries {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if !matchesKey(key) {
			continue
		}
		for _, id := range ids {
			seen[id] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}
	sort.Strings(out)
	return out, true, nil
}

func scanRuntimeFieldIndexIDs(
	budget *budget,
	g *graph.Graph,
	kind string,
	field string,
	filters []Filter,
) ([]string, error) {
	if err := budget.check(); err != nil {
		return nil, err
	}
	fieldFilters := filtersForIndexField(field, filters)
	match := runtimeIndexKeyMatcher(fieldFilters, budget)
	bounds := runtimeIndexBounds(fieldFilters)
	if len(bounds) > 0 {
		return g.ScanFieldIndexRangeIDs(kind, field, bounds, match)
	}
	return g.ScanFieldIndexIDs(kind, field, match)
}

func runtimeIndexKeyMatcher(filters []Filter, budget *budget) func(string) (bool, error) {
	matchesKey := IndexScanKeyMatcher(filters)
	return func(key string) (bool, error) {
		if err := budget.check(); err != nil {
			return false, err
		}
		if err := budget.add(1); err != nil {
			return false, err
		}
		budget.scanned++
		return matchesKey(key), nil
	}
}

func filtersForIndexField(field string, filters []Filter) []Filter {
	out := make([]Filter, 0)
	for _, filter := range filters {
		name, ok := indexedField(filter.Field)
		if ok && name == field && indexScanFilterSupported(filter) {
			out = append(out, filter)
		}
	}
	return out
}

func indexKeyComparableValue(value any) bool {
	switch value.(type) {
	case string, bool, float64, int, int64:
		return true
	default:
		return false
	}
}

func runtimeIndexBounds(fieldFilters []Filter) []graph.FieldIndexRange {
	bounds := make([]graph.FieldIndexRange, 0, len(fieldFilters))
	for _, filter := range fieldFilters {
		switch filter.Op {
		case "gt", "gte", "lt", "lte", "prefix":
			number, numeric := asFloat(filter.Value)
			bounds = append(bounds, graph.FieldIndexRange{
				Op: filter.Op, Text: canonicalScalarText(filter.Value), Number: number, Numeric: numeric,
			})
		}
	}
	return bounds
}
