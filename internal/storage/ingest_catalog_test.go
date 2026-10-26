package storage

import (
	"context"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

// Kodo submits relation types together with their dependent data, including
// low-priority endpoint placeholders. These must preserve normal source merge
// semantics while invalid graph mutations must not publish part of the batch.
func TestIngestServiceCatalogRelationBatch(t *testing.T) {
	for _, invalidEdge := range []bool{false, true} {
		name := "valid-with-suppressed-placeholder"
		if invalidEdge {
			name = "invalid-edge-does-not-publish-schema"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			store := NewTenantStore(NewMemoryStore(), "test")
			_, err := store.Commit(ctx, "tenant-catalog", graph.Mutations{
				UpsertEntities: []graph.Entity{{ID: "host:app", Kind: "host", Source: "catalog", SourceRank: 10000,
					Fields: graph.Fields{"display_name": "real host"}}},
			}, CommitOptions{})
			if err != nil {
				t.Fatal(err)
			}
			config := testIngestServiceConfig(t)
			config.FlushMaxRequests = 1
			service, err := OpenIngestService(store, config)
			if err != nil {
				t.Fatal(err)
			}
			defer closeIngestService(t, service)

			from := "service:api"
			if invalidEdge {
				from = "service:missing"
			}
			request := IngestRequest{
				Source: "catalog", CollectorID: "kodo", BatchID: "relations-1",
				Items: []IngestItem{
					// Item order deliberately puts edges before schema.
					{Edge: &graph.Edge{ID: "edge:api-host", From: from, To: "host:app", Type: "catalog_test_runs_on"}},
					{Entity: &graph.Entity{ID: "service:api", Kind: "service", SourceRank: -1}},
					{Entity: &graph.Entity{ID: "host:app", Kind: "host", SourceRank: -1,
						Fields: graph.Fields{"display_name": "inferred name"}}},
					{Relation: &graph.RelationType{Name: "catalog_test_runs_on", Directed: true, AllowCrossKind: true}},
				},
			}
			accepted, err := service.Accept(ctx, "tenant-catalog", request)
			if err != nil {
				t.Fatal(err)
			}
			result, err := service.Wait(ctx, accepted)
			if err != nil {
				t.Fatal(err)
			}
			loaded, manifest, err := store.Load(ctx, "tenant-catalog")
			if err != nil {
				t.Fatal(err)
			}
			host, ok := loaded.GetEntity("host:app")
			if !ok || host.Fields["display_name"] != "real host" {
				t.Fatalf("placeholder overwrote real host: %#v", host)
			}
			if invalidEdge {
				if result.Failed != len(request.Items) || result.Applied != 0 || manifest.Version != 1 {
					t.Fatalf("invalid batch partially published: result=%#v version=%d", result, manifest.Version)
				}
				if _, ok := loaded.RelationTypes["catalog_test_runs_on"]; ok {
					t.Fatal("failed batch left relation schema behind")
				}
				if _, ok := loaded.GetEntity("service:api"); ok {
					t.Fatal("failed batch left entity behind")
				}
				return
			}
			if result.Failed != 0 || result.Applied != len(request.Items) || result.Suppressed == 0 {
				t.Fatalf("normal placeholder suppression must not fail the batch: %#v", result)
			}
			if _, ok := loaded.Edges.Get(graph.CanonicalEdgeIDParts("catalog_test_runs_on", "service:api", "host:app")); !ok {
				t.Fatal("relation was not published")
			}
			if _, ok := loaded.RelationTypes["catalog_test_runs_on"]; !ok {
				t.Fatal("relation schema was not published")
			}
			// Repeat schema in the next batch without waiting on a Kodo schema
			// cache. Re-applying an identical schema must remain valid.
			request.BatchID = "relations-2"
			accepted, err = service.Accept(ctx, "tenant-catalog", request)
			if err != nil {
				t.Fatal(err)
			}
			result, err = service.Wait(ctx, accepted)
			if err != nil || result.Failed != 0 {
				t.Fatalf("repeat schema: %#v, %v", result, err)
			}
		})
	}
}
