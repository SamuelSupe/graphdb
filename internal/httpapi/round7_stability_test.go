package httpapi

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

// TestProp_Round7_StreamIndexedSnapshotMatchesCatalogVersionSchemaAndFallsBack verifies P1-R7-26:
//  1. When index catalog lags behind HEAD manifest (catalog=v1, manifest=v2),
//     streamIndexedSnapshot emits schema reconstructed at catalog.Version (v1),
//     NEVER mixing HEAD v2 schema into a v1 indexed snapshot stream.
//  2. When HEAD manifest has already compacted past catalog.Version (SnapshotVersion=v2 > catalog=v1),
//     ReadSchemaAtVersion returns ok=false BEFORE headers are written, falling back cleanly
//     to streamLoadedSnapshot (v2) with no torn stream or schema/data mismatch.
func TestProp_Round7_StreamIndexedSnapshotMatchesCatalogVersionSchemaAndFallsBack(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemoryStore()
	store := storage.NewTenantStore(mem, "test-r7")

	// Commit v1: schema with CI type "server" and relation type "hosted_on".
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "server"}},
		UpsertRelationTypes: []graph.RelationType{{
			Name: "hosted_on", FromKind: "host", ToKind: "host", Directed: true,
		}},
		UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("commit v1: %v", err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatalf("rebuild indexes v1: %v", err)
	}
	catalogKey := "test-r7/tenants/tenant-a/indexes/catalog.parquet"
	v1CatalogRaw, err := mem.Get(ctx, catalogKey)
	if err != nil {
		t.Fatalf("capture v1 catalog: %v", err)
	}

	// Commit v2: adds CI type "v2_only_type" and deletes "hosted_on".
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertCITypes:       []graph.CIType{{Name: "v2_only_type"}},
		DeleteRelationTypes: []string{"hosted_on"},
		UpsertEntities:      []graph.Entity{{ID: "host:2", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		t.Fatalf("commit v2: %v", err)
	}
	// Pin catalog back to v1 to simulate lagging index catalog while manifest is at v2 (uncompacted).
	if err := mem.Put(ctx, catalogKey, v1CatalogRaw); err != nil {
		t.Fatalf("restore v1 catalog: %v", err)
	}
	store.InvalidateTenantCaches("tenant-a")

	handler := (&Server{Store: store, Mode: "all"}).Handler()
	resp1 := serveJSON(handler, http.MethodGet, "/v1/export/snapshot/stream?inline=true&allow_stale=true", "tenant-a", nil)
	if resp1.Code != http.StatusOK {
		t.Fatalf("v1 indexed snapshot stream status=%d body=%s", resp1.Code, resp1.Body.String())
	}
	body1 := resp1.Body.String()
	if !strings.Contains(body1, `"indexed_read":true`) || !strings.Contains(body1, `"version":1`) {
		t.Fatalf("expected v1 indexed snapshot stream, got body=%s", body1)
	}
	if !strings.Contains(body1, `"hosted_on"`) || !strings.Contains(body1, `"server"`) {
		t.Fatalf("expected v1 schema (server, hosted_on) in v1 indexed stream, got body=%s", body1)
	}
	if strings.Contains(body1, `"v2_only_type"`) {
		t.Fatalf("v1 indexed snapshot stream leaked v2 HEAD schema (v2_only_type)! body=%s", body1)
	}

	// Now compact at v2 (manifest.SnapshotVersion = 2 > catalog.Version = 1) while catalog stays at v1.
	if _, err := store.Compact(ctx, "tenant-a"); err != nil {
		t.Fatalf("Compact v2: %v", err)
	}
	if err := mem.Put(ctx, catalogKey, v1CatalogRaw); err != nil {
		t.Fatalf("re-pin v1 catalog after compact: %v", err)
	}
	store.InvalidateTenantCaches("tenant-a")

	resp2 := serveJSON(handler, http.MethodGet, "/v1/export/snapshot/stream?inline=true&allow_stale=true", "tenant-a", nil)
	if resp2.Code != http.StatusOK {
		t.Fatalf("fallback snapshot stream after compact status=%d body=%s", resp2.Code, resp2.Body.String())
	}
	body2 := resp2.Body.String()
	if !strings.Contains(body2, `"version":2`) || !strings.Contains(body2, `"v2_only_type"`) || !strings.Contains(body2, `"done":true`) {
		t.Fatalf("expected clean fallback to v2 loaded snapshot stream, got body=%s", body2)
	}
	if strings.Contains(body2, `"error"`) {
		t.Fatalf("unexpected stream error on fallback: %s", body2)
	}
}
