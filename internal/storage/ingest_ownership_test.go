package storage

import (
	"context"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"testing"
	"time"
)

func TestIngestServiceAcceptOwnsDeferredPayload(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	objects := NewMemoryStore()
	store := NewTenantStore(objects, "data")
	cfg := testIngestServiceConfig(t)
	cfg.FlushInterval = time.Hour
	s, err := OpenIngestService(store, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, s)
	var expected int64
	labels := []any{"east"}
	req := IngestRequest{
		Source: "agent", CollectorID: "worker", BatchID: "fixed", IdempotencyKey: "key", ExpectedVersion: &expected,
		Preconditions: []IngestPrecondition{{ResourceType: " ENTITY ", ID: "new", Op: "NOT_EXISTS"}},
		Items:         []IngestItem{{Entity: &graph.Entity{ID: "new", Kind: "host", Fields: graph.Fields{"zones": labels}}}},
	}
	a, err := s.Accept(ctx, "tenant", req)
	if err != nil {
		t.Fatal(err)
	}
	if req.Preconditions[0].Op != "NOT_EXISTS" {
		t.Error("accept modified the caller's precondition")
	}
	expected = 99
	req.Preconditions[0].Op = "exists"
	labels[0] = "west"
	req.Items[0].Entity.ID = "later"
	req.Items[0].ExternalID = "other"
	result, err := s.WaitCommitted(ctx, a)
	if err != nil || result.Applied != 1 {
		t.Fatalf("accepted payload changed before flush: %+v %v", result, err)
	}
	cold := NewTenantStore(objects, "data")
	g, _, err := cold.Load(ctx, "tenant")
	if err != nil {
		t.Fatal(err)
	}
	entity, ok := g.GetEntity("new")
	if !ok || entity.Fields["zones"].([]any)[0] != "east" {
		t.Fatalf("cold entity=%+v found=%t", entity, ok)
	}
	rec, err := cold.GetIngestBatch(ctx, "tenant", req.Source, req.CollectorID, req.BatchID)
	if err != nil || *rec.Request.ExpectedVersion != 0 || rec.Request.Preconditions[0].Op != "not_exists" || rec.Request.Items[0].ExternalID != "" {
		t.Fatalf("stored receipt=%+v err=%v", rec.Request, err)
	}
}

func TestIngestServiceWaitAndStatusOwnTerminalDetails(t *testing.T) {
	s := &IngestService{runCtx: t.Context(), activeByStatus: map[string]*ingestPending{}}
	req := IngestRequest{Source: "agent", CollectorID: "worker", BatchID: "bad"}
	p := &ingestPending{envelope: walIngestEnvelope{RecordID: "record", TenantID: "t", Request: req}, done: make(chan struct{}), state: IngestStateFailed,
		result: IngestResult{Failed: 1, Failures: []IngestFailure{{Index: 3, Error: "initial"}}, Conflicts: []IngestConflict{{Field: "location", ExistingValue: map[string]any{"rack": "one"}, IncomingValue: []any{"two"}}}}}
	close(p.done)
	s.activeByStatus[ingestStatusKey("t", req.Source, req.CollectorID, req.BatchID)] = p
	a := acceptanceFromPending(p, "writer", IngestWALDurabilitySync)
	for i := 0; i < 4; i++ {
		var r IngestResult
		if i%2 == 0 {
			var err error
			r, err = s.WaitCommitted(t.Context(), a)
			if err != nil {
				t.Fatal(err)
			}
		} else {
			status, err := s.Status(t.Context(), "t", req.Source, req.CollectorID, req.BatchID)
			if err != nil || status.Result == nil {
				t.Fatalf("status=%+v err=%v", status, err)
			}
			r = *status.Result
		}
		c := &r.Conflicts[0]
		if r.Failures[0].Error != "initial" || c.Field != "location" || c.ExistingValue.(map[string]any)["rack"] != "one" || c.IncomingValue.([]any)[0] != "two" {
			t.Errorf("read %d inherited another reader's changes: %+v", i, r)
		}
		r.Failures[0].Error = "changed"
		c.Field = "moved"
		c.ExistingValue.(map[string]any)["rack"] = "modified"
		c.IncomingValue.([]any)[0] = "modified"
	}
}

func TestIngestServicePendingAndPersistedReplayUseSameTime(t *testing.T) {
	ctx := t.Context()
	store := NewTenantStore(NewMemoryStore(), "data")
	cfg := testIngestServiceConfig(t)
	cfg.FlushInterval = time.Hour
	s, err := OpenIngestService(store, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, s)
	submit := func(at time.Time) (IngestAcceptance, error) {
		return s.Accept(ctx, "t", IngestRequest{Source: "agent", CollectorID: "c", BatchID: "one", Items: []IngestItem{{Entity: &graph.Entity{ID: "e", Kind: "host", UpdatedAt: at}}}})
	}
	at := time.Date(2026, 12, 12, 12, 30, 0, 0, time.FixedZone("offset", 8*3600))
	orig, err := submit(at)
	if err != nil {
		t.Fatal(err)
	}
	shared, err := submit(at.UTC())
	if err != nil || shared.acceptedLSN != orig.acceptedLSN {
		t.Errorf("pending UTC replay returned LSN %d and %v, want %d", shared.acceptedLSN, err, orig.acceptedLSN)
	}
	if r, err := s.WaitCommitted(ctx, orig); err != nil || r.Applied != 1 {
		t.Fatalf("first result=%+v err=%v", r, err)
	}
	again, err := submit(at.UTC())
	if err != nil {
		t.Fatal(err)
	}
	if r, err := s.WaitCommitted(ctx, again); err != nil || r.Failed != 0 || !r.Skipped {
		t.Fatalf("stored replay=%+v err=%v", r, err)
	}
}
