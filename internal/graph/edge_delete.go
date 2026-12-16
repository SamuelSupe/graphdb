package graph

import (
	"fmt"
	"strings"
)

func (g *Graph) resolveEdgeDeleteRequest(request EdgeDeleteRequest) (string, error) {
	request.ID = strings.TrimSpace(request.ID)
	request.Type = strings.TrimSpace(request.Type)
	request.From = strings.TrimSpace(request.From)
	request.To = strings.TrimSpace(request.To)
	if request.Type != "" || request.From != "" || request.To != "" {
		if request.Type == "" || request.From == "" || request.To == "" {
			return "", fmt.Errorf("delete edge request requires type, from and to when using relation identity")
		}
		id := CanonicalEdgeIDParts(request.Type, request.From, request.To)
		if edge, ok := g.Edges.Get(id); ok {
			if err := edge.checkIdentity(request.Type, request.From, request.To); err != nil {
				return "", err
			}
		}
		return id, nil
	}
	if request.ID == "" {
		return "", fmt.Errorf("delete edge request requires id or type/from/to")
	}
	return g.resolveEdgeReference(request.ID)
}

func (g *Graph) resolveEdgeReference(id string) (string, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return "", nil
	}
	if _, ok := g.Edges.Get(id); ok {
		return id, nil
	}
	matches := g.edgeAliasIndex.At(id)
	if matches.Len() > 1 {
		return "", fmt.Errorf(
			"edge reference %q is ambiguous; use canonical id or type/from/to",
			id,
		)
	}
	for edgeID := range matches.Keys() {
		if _, ok := g.Edges.Get(edgeID); ok {
			return edgeID, nil
		}
	}
	return "", nil
}
