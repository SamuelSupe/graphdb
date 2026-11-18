package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestOfflineReceiptGCPreservesWALReplayConflict(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dir := t.TempDir()
	store := NewTenantStore(NewFileStore(dir), "test")
	config := testIngestServiceConfig(t)
	envelopes := recoveryTestEnvelopes(t, 2, 0)
	envelope := envelopes[0]
	conflicting := ingestEntityRequest(envelope.Request.BatchID, "host:different")
	unrelated := envelopes[1].Request
	old := time.Now().UTC().Add(-24 * time.Hour)
	for _, request := range []IngestRequest{conflicting, unrelated} {
		if _, err := store.Ingest(ReplicatedContext(ctx, request.BatchID, old), envelope.TenantID, request); err != nil {
			t.Fatal(err)
		}
	}
	before, err := store.CurrentManifest(ctx, envelope.TenantID)
	if err != nil {
		t.Fatal(err)
	}
	wal, err := OpenIngestWAL(config.WAL, func(IngestWALRecord) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	for _, entry := range envelopes {
		appendRecoveryRecord(t, wal, IngestWALAccepted, entry)
	}
	// Both requests move into the checkpoint. Only the second becomes
	// terminal in the remaining WAL segment before the service stops.
	if err := wal.prune(ctx, 0, true); err != nil {
		t.Fatal(err)
	}
	appendRecoveryRecord(t, wal, IngestWALFinalized, walPendingStateEnvelope{RecordID: envelopes[1].RecordID, State: IngestStateCommitted})
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	offline := NewTenantStore(NewFileStore(dir), "test")
	offline.ConfigureOfflineReceiptGC(config.WAL.Dir, true)
	report, err := offline.RunGC(ctx, envelope.TenantID, GCOptions{IngestReceiptMaxAge: time.Hour})
	if err != nil || report.DeletedIngestReceipts != 1 {
		t.Fatalf("offline receipt GC: deleted=%d err=%v", report.DeletedIngestReceipts, err)
	}
	if _, err := offline.GetIngestBatch(ctx, envelope.TenantID, unrelated.Source, unrelated.CollectorID, unrelated.BatchID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unrelated expired receipt should be removed, got %v", err)
	}

	restarted := NewTenantStore(NewFileStore(dir), "test")
	service, err := OpenIngestService(restarted, config)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, service)
	if err := service.FlushTenant(ctx, envelope.TenantID); err != nil {
		t.Fatal(err)
	}
	status, err := service.Status(ctx, envelope.TenantID, conflicting.Source, conflicting.CollectorID, conflicting.BatchID)
	if err != nil || status.State != IngestStateFailed || status.Result == nil || status.Result.ErrorCode != "idempotency_conflict" {
		t.Fatalf("WAL replay lost the original conflict: status=%+v err=%v", status, err)
	}
	after, err := restarted.CurrentManifest(ctx, envelope.TenantID)
	if err != nil || after.Version != before.Version {
		t.Fatalf("replay published a second mutation: before=%d after=%d err=%v", before.Version, after.Version, err)
	}
}

func TestOfflineReceiptGCLeavesTornWALForRecovery(t *testing.T) {
	dir := t.TempDir()
	store := NewTenantStore(NewMemoryStore(), "test")
	store.ConfigureOfflineReceiptGC(dir, true)
	path := filepath.Join(dir, ingestWALSegmentName(1))
	if err := os.WriteFile(path, []byte("torn"), 0600); err != nil {
		t.Fatal(err)
	}
	_, err := store.RunGC(context.Background(), "tenant", GCOptions{IngestReceiptMaxAge: time.Hour})
	if !errors.Is(err, ErrIngestWALCorrupt) {
		t.Fatalf("expected unreadable WAL to block receipt GC, got %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "torn" {
		t.Fatalf("offline GC changed the WAL: %q %v", data, err)
	}
	wal, err := OpenIngestWAL(testIngestWALConfigWithDir(dir), func(IngestWALRecord) error { return nil })
	if err != nil {
		t.Fatalf("normal recovery after GC: %v", err)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
}
