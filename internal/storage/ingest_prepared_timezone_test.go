package storage

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestPreparedIngestReplayReceiptTimeZone(t *testing.T) {
	for _, variant := range []string{
		"same_request", "unprepared_retry_new_batch", "different_instant", "different_field",
		"different_prepared_version", "different_prepared_count",
	} {
		t.Run(variant, func(t *testing.T) {
			ctx := context.Background()
			store := NewTenantStore(NewMemoryStore(), "tz-replay")
			const tenant = "example"
			req := ingestEntityRequest("migration-example", "node:example")
			req.IdempotencyKey = req.BatchID
			at := time.Date(2026, 11, 20, 13, 30, 0, 0, time.FixedZone("UTC+8", 8*60*60))
			req.Items[0].Entity.CreatedAt = at
			peer := ingestEntityRequest("peer", "node:peer").Items[0]
			req.Items = append(req.Items, peer,
				IngestItem{ExternalID: "links", Relation: &graph.RelationType{Name: "links", Directed: true, AllowCrossKind: true}},
				IngestItem{ExternalID: "example-link", Edge: &graph.Edge{
					Type: "links", From: "node:example", To: "node:peer", CreatedAt: at, UpdatedAt: at,
				}},
			)
			entries := []IngestBatchEntry{{Request: req}}
			var plan *IngestPreparedRequest
			hooks := IngestBatchHooks{Prepared: func(_ context.Context, plans []*IngestPreparedRequest) error {
				data, err := json.Marshal(plans[0])
				if err != nil {
					return err
				}
				return json.Unmarshal(data, &plan)
			}}
			first, err := store.IngestDurableBatchWithHooks(ctx, tenant, entries, hooks)
			if err != nil || len(first) != 1 || first[0].Applied != len(req.Items) || plan == nil || plan.Commit == nil {
				t.Fatalf("initial publish: result=%+v plan=%+v err=%v", first, plan, err)
			}
			data, err := json.Marshal(req)
			if err != nil {
				t.Fatal(err)
			}
			var replay IngestRequest
			if err := json.Unmarshal(data, &replay); err != nil {
				t.Fatal(err)
			}
			switch variant {
			case "unprepared_retry_new_batch":
				replay.BatchID = "retried-migration"
				plan = nil
			case "different_instant":
				edge := replay.Items[len(replay.Items)-1].Edge
				edge.UpdatedAt = edge.UpdatedAt.Add(time.Second)
			case "different_field":
				replay.Items[0].Entity.Fields["name"] = "different"
			case "different_prepared_version":
				plan.Result.Version++
			case "different_prepared_count":
				plan.Result.Applied--
			}
			got, err := store.IngestDurableBatch(ctx, tenant, []IngestBatchEntry{{Request: replay, Prepared: plan}})
			if variant == "same_request" || variant == "unprepared_retry_new_batch" {
				if err != nil || len(got) != 1 || !got[0].Skipped || got[0].SkipReason != IngestSkipReasonIdempotentReplay ||
					got[0].Version != first[0].Version || got[0].BatchID != first[0].BatchID {
					t.Fatalf("equivalent replay: result=%+v err=%v", got, err)
				}
			} else if !errors.Is(err, ErrIngestRepairRequired) {
				t.Fatalf("inconsistent replay: got %v, want ErrIngestRepairRequired", err)
			}
			manifest, err := store.CurrentManifest(ctx, tenant)
			if err != nil || manifest.Version != first[0].Version {
				t.Fatalf("graph version after replay: manifest=%+v err=%v", manifest, err)
			}
		})
	}
}
