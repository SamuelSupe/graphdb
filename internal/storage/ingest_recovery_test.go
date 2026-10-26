package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

type recoveryTestStore struct {
	*TenantStore
	ingest func(context.Context, string, []IngestBatchEntry, IngestBatchHooks) ([]IngestResult, error)
}

func (s *recoveryTestStore) IngestDurableBatchWithHooks(ctx context.Context, tenant string, entries []IngestBatchEntry, hooks IngestBatchHooks) ([]IngestResult, error) {
	return s.ingest(ctx, tenant, entries, hooks)
}

func recoveryTestEnvelopes(t testing.TB, count, payloadBytes int) []walIngestEnvelope {
	t.Helper()
	envelopes := make([]walIngestEnvelope, count)
	for i := range envelopes {
		request := ingestEntityRequest(fmt.Sprintf("recovery-%d", i), fmt.Sprintf("host:%d", i))
		request.Items[0].Entity.Fields = map[string]any{"payload": strings.Repeat("x", payloadBytes)}
		request, err := PrepareIngestRequest("tenant-a", request)
		if err != nil {
			t.Fatal(err)
		}
		payload, err := json.Marshal(request)
		if err != nil {
			t.Fatal(err)
		}
		envelopes[i] = walIngestEnvelope{
			RecordID: ingestRecordID(ingestRequestIdentity("tenant-a", request)),
			TenantID: "tenant-a", Request: request, Digest: sha256Sum(payload),
			State: IngestStateAccepted, AcceptedAt: time.Now().UTC(),
		}
	}
	return envelopes
}

func seedRecoveryWAL(t testing.TB, config IngestWALConfig, envelopes []walIngestEnvelope, prepared any) {
	t.Helper()
	wal, err := OpenIngestWAL(config, func(IngestWALRecord) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	for _, envelope := range envelopes {
		payload, err := json.Marshal(envelope)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := wal.Append(context.Background(), IngestWALAccepted, payload); err != nil {
			t.Fatal(err)
		}
	}
	if prepared != nil {
		payload, err := json.Marshal(prepared)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := wal.Append(context.Background(), IngestWALPrepared, payload); err != nil {
			t.Fatal(err)
		}
	}
}

func TestIngestRecoveryDropsFinalizedPayloadsBeforeOwnerCheck(t *testing.T) {
	config := testIngestServiceConfig(t)
	config.OwnerID = "current-writer"
	envelopes := recoveryTestEnvelopes(t, 32, 64<<10)
	for i := range envelopes {
		envelopes[i].WriterID = "previous-writer"
	}
	seedRecoveryWAL(t, config.WAL, envelopes, nil)
	wal, err := OpenIngestWAL(config.WAL, func(IngestWALRecord) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	for _, envelope := range envelopes {
		payload, err := json.Marshal(walPendingStateEnvelope{RecordID: envelope.RecordID, State: IngestStateCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := wal.Append(context.Background(), IngestWALFinalized, payload); err != nil {
			t.Fatal(err)
		}
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := OpenIngestService(NewTenantStore(NewMemoryStore(), "test"), config)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, s)
	if readiness := s.Readiness(); readiness.Pending != 0 || readiness.PendingBytes != 0 {
		t.Fatalf("finalized payload retained: %#v", readiness)
	}
	// Startup pruning must reclaim completed closed segments without replay.
	entries, err := os.ReadDir(config.WAL.Dir)
	if err != nil {
		t.Fatal(err)
	}
	segments := 0
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ingestWALFileExtension) {
			segments++
		}
	}
	if segments != 1 {
		t.Fatalf("completed WAL segments = %d, want only the open segment", segments)
	}
}
