package query

import (
	"fmt"
	"strings"
	"sync"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

// DirectionStrategyFunc resolves the effective traversal direction ("out", "in",
// "both", or "" to skip) for a relation type when expanding from a node.
type DirectionStrategyFunc func(rel graph.RelationType) string

var (
	directionStrategyMu sync.RWMutex
	directionStrategies = map[string]DirectionStrategyFunc{
		"impact": impactDirectionResolver,
	}
)

func impactDirectionResolver(rel graph.RelationType) string {
	switch rel.ImpactDirection {
	case "forward":
		return "out"
	case "reverse":
		return "in"
	case "both":
		return "both"
	default:
		return ""
	}
}

// RegisterDirectionStrategy registers a named traversal direction strategy.
// Built-in "impact" is registered by default.
func RegisterDirectionStrategy(name string, fn DirectionStrategyFunc) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return fmt.Errorf("direction strategy name is required")
	}
	if fn == nil {
		return fmt.Errorf("direction strategy resolver is required")
	}
	directionStrategyMu.Lock()
	directionStrategies[name] = fn
	directionStrategyMu.Unlock()
	return nil
}

func isSupportedDirectionStrategy(strategy string) bool {
	if strategy == "" {
		return true
	}
	directionStrategyMu.RLock()
	_, ok := directionStrategies[strategy]
	directionStrategyMu.RUnlock()
	return ok
}

func resolveDirectionStrategy(strategy string) (DirectionStrategyFunc, bool) {
	if strategy == "" {
		return nil, false
	}
	directionStrategyMu.RLock()
	fn, ok := directionStrategies[strategy]
	directionStrategyMu.RUnlock()
	return fn, ok
}

func directionStrategyAllowsEdge(g *graph.Graph, relationType string, direction string, resolver DirectionStrategyFunc) bool {
	if resolver == nil || g == nil {
		return false
	}
	rel, ok := g.RelationTypes[relationType]
	if !ok {
		return false
	}
	allowed := resolver(rel)
	return allowed == "both" || allowed == direction
}

func filterNeighborsByDirectionStrategy(g *graph.Graph, neighbors []graph.Neighbor, resolver DirectionStrategyFunc) []graph.Neighbor {
	if resolver == nil {
		return neighbors
	}
	out := neighbors[:0]
	for _, neighbor := range neighbors {
		if directionStrategyAllowsEdge(g, neighbor.Edge.Type, neighbor.Direction, resolver) {
			out = append(out, neighbor)
		}
	}
	return out
}
