package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"slices"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

// Keep the read view for the entire response and encode one record at a time;
// neither a copied snapshot nor a tenant-sized encoder buffer is required.
func writeGraphSnapshotJSON(w http.ResponseWriter, ctx context.Context, tenant string, version int64, g *graph.Graph) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/json")
	flusher := newBufferedStreamFlusher(w)
	defer flusher.release()
	defer flusher.clearDeadline()
	out := flusher.writer()
	encoder := json.NewEncoder(out)
	var err error
	write := func(text string) {
		if err == nil {
			if err = flusher.beforeWrite(); err == nil {
				_, err = io.WriteString(out, text)
			}
		}
	}
	encode := func(value any) {
		if err == nil {
			err = ctx.Err()
			if err == nil {
				err = flusher.beforeWrite()
			}
			if err == nil {
				err = encoder.Encode(value)
			}
			if err == nil {
				err = flusher.afterWrite()
			}
		}
	}
	write(`{"tenant_id":`)
	encode(tenant)
	write(`,"version":`)
	encode(version)
	write(`,"snapshot":{"version":`)
	encode(g.Version)
	if len(g.CITypes) > 0 {
		write(`,"ci_types":`)
		encode(g.ListCITypes())
	}
	write(`,"relation_types":`)
	encode(g.ListRelationTypes())
	write(`,"entities":[`)
	enc := getFastJSONEncoder()
	defer putFastJSONEncoder(enc)
	writeFastEntity := func(entity *graph.Entity) {
		if err != nil {
			return
		}
		if err = ctx.Err(); err != nil {
			return
		}
		if err = flusher.beforeWrite(); err != nil {
			return
		}
		enc.buf = enc.buf[:0]
		if err = enc.appendEntity(entity); err != nil {
			return
		}
		if _, err = out.Write(enc.buf); err != nil {
			return
		}
		err = flusher.afterWrite()
	}
	writeFastEdge := func(edge *graph.Edge) {
		if err != nil {
			return
		}
		if err = ctx.Err(); err != nil {
			return
		}
		if err = flusher.beforeWrite(); err != nil {
			return
		}
		enc.buf = enc.buf[:0]
		if err = enc.appendEdge(edge); err != nil {
			return
		}
		if _, err = out.Write(enc.buf); err != nil {
			return
		}
		err = flusher.afterWrite()
	}
	first := true
	if err == nil {
		err = g.VisitEntitiesByID("", "", func(entity graph.Entity) (bool, error) {
			if !first {
				write(",")
			}
			first = false
			writeFastEntity(&entity)
			return err == nil, err
		})
	}
	write(`],"edges":[`)
	if err != nil {
		return err
	}
	for i, id := range slices.Sorted(g.Edges.Keys()) {
		if err != nil {
			break
		}
		if i > 0 {
			write(",")
		}
		edge := g.Edges.At(id)
		writeFastEdge(&edge)
	}
	write("]}}\n")
	if err == nil {
		err = flusher.finish()
	}
	return err
}

type scanGraphVisitor func(*graph.Graph, storage.Manifest, func(string) (string, error)) error

func (s *Server) withFallbackScanGraph(ctx context.Context, tenantID string, target readTarget, cursor string, visit scanGraphVisitor) error {
	// Store.List* validates and pins its own pages. A fallback switches to a
	// separate read path, so check the generation again before borrowing it.
	binding, err := s.Store.ValidateScanCursor(ctx, tenantID, cursor)
	if err != nil {
		return err
	}
	return s.withReadOnlyGraphForRead(ctx, tenantID, target, func(g *graph.Graph, manifest storage.Manifest) error {
		return visit(g, manifest, binding.PinGeneration)
	})
}

func (s *Server) withCachedScanGraph(ctx context.Context, tenantID string, minVersion int64, visit scanGraphVisitor) (bool, error) {
	if s.Mode != "all" || s.Cache == nil {
		return false, nil
	}
	used := false
	_, err := s.Cache.WithCachedReadOnlyGraph(ctx, tenantID, minVersion, func(g *graph.Graph, manifest storage.Manifest) error {
		binding, err := s.Store.GetScanCursorBinding(ctx, tenantID, manifest.Version)
		if errors.Is(err, storage.ErrNotFound) {
			// If the cached graph already matches the current manifest head,
			// the persisted index catalog is absent or behind and Store.List*
			// would fall back to this exact cached graph anyway.
			if currentVersion, verErr := s.Store.CurrentVersion(ctx, tenantID); verErr == nil && currentVersion == manifest.Version {
				used = true
				return visit(g, manifest, binding.PinGeneration)
			}
			return nil
		}
		if err != nil {
			return err
		}
		// A returned cursor must remain readable through the persisted catalog
		// after this in-memory version has been replaced or evicted.
		used = true
		return visit(g, manifest, binding.Pin)
	})
	return used, err
}

type streamSnapshotHeader struct {
	Stream   string `json:"stream"`
	TenantID string `json:"tenant_id"`
	Version  int64  `json:"version"`
}

type streamCITypeItem struct {
	CIType graph.CIType `json:"ci_type"`
}

type streamRelationTypeItem struct {
	RelationType graph.RelationType `json:"relation_type"`
}

func (s *Server) streamGraphSnapshot(w http.ResponseWriter, r *http.Request, tenantID string, g *graph.Graph, version int64) {
	w.Header().Set("Content-Type", "application/x-ndjson")
	flusher := newBufferedStreamFlusher(w)
	defer flusher.release()
	defer flusher.clearDeadline()
	encoder := json.NewEncoder(flusher.writer())
	abortScanWrite(encodeStreamItem(r.Context(), encoder, streamSnapshotHeader{
		Stream: "snapshot", TenantID: tenantID, Version: version,
	}, flusher))
	for _, name := range slices.Sorted(maps.Keys(g.CITypes)) {
		abortScanWrite(encodeStreamItem(r.Context(), encoder, streamCITypeItem{CIType: g.CITypes[name]}, flusher))
	}
	for _, name := range slices.Sorted(maps.Keys(g.RelationTypes)) {
		abortScanWrite(encodeStreamItem(r.Context(), encoder, streamRelationTypeItem{RelationType: g.RelationTypes[name]}, flusher))
	}
	abortScanWrite(g.VisitEntitiesByID("", "", func(entity graph.Entity) (bool, error) {
		err := encodeStreamItem(r.Context(), encoder, streamEntityItem{Entity: entity.JSONValue()}, flusher)
		return err == nil, err
	}))
	for _, id := range slices.Sorted(g.Edges.Keys()) {
		abortScanWrite(encodeStreamItem(r.Context(), encoder, streamEdgeItem{Edge: g.Edges.At(id)}, flusher))
	}
	abortScanWrite(encodeStreamItem(r.Context(), encoder, streamDoneItem{Done: true, Version: version}, flusher))
	abortScanWrite(flusher.finish())
}
