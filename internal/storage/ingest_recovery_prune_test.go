package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func appendRecoveryRecord(t *testing.T, wal *IngestWAL, kind IngestWALRecordType, value any) IngestWALAppendResult {
	t.Helper()
	payload, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	result, err := wal.Append(context.Background(), kind, payload)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func TestIngestRecoveryPrunedPreparedBatch(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		for _, terminal := range []IngestWALRecordType{IngestWALFinalized, IngestWALFailed} {
			t.Run(fmt.Sprintf("legacy_%v_terminal_%d", legacy, terminal), func(t *testing.T) {
				ctx := context.Background()
				config := testIngestServiceConfig(t)
				config.FlushInterval = time.Hour
				envelopes := recoveryTestEnvelopes(t, 2, 4096)
				// Each ACCEPTED fills its own segment. PREPARED and terminal
				// records for A remain after B's ACCEPTED, which pins the suffix.
				config.WAL.SegmentBytes = 0
				for _, envelope := range envelopes {
					payload, err := json.Marshal(envelope)
					if err != nil {
						t.Fatal(err)
					}
					config.WAL.SegmentBytes = max(config.WAL.SegmentBytes, int64(len(payload)+ingestWALHeaderBytes+ingestWALChecksumBytes))
				}
				wal, _, err := OpenIngestWAL(config.WAL)
				if err != nil {
					t.Fatal(err)
				}
				defer wal.Close()
				acceptedA := appendRecoveryRecord(t, wal, IngestWALAccepted, envelopes[0])
				acceptedB := appendRecoveryRecord(t, wal, IngestWALAccepted, envelopes[1])
				if acceptedA.Segment == acceptedB.Segment {
					t.Fatal("ACCEPTED records must be in different segments")
				}
				plans := make([]*IngestPreparedRequest, 2)
				batch := walPreparedBatchEnvelope{}
				legacyBatch := struct {
					Items []walIngestEnvelope `json:"items"`
				}{}
				for i, envelope := range envelopes {
					plans[i] = &IngestPreparedRequest{
						FlushID: "mixed-prepared-group", FinalVersion: 2,
						Commit: &graph.Commit{ID: fmt.Sprintf("commit-%d", i), TenantID: "tenant-a", Version: int64(i + 1)},
						Result: IngestResult{BatchID: envelope.Request.BatchID, Version: int64(i + 1), Applied: 1},
					}
					batch.Items = append(batch.Items, walPreparedEnvelope{RecordID: envelope.RecordID, Prepared: plans[i]})
					legacyBatch.Items = append(legacyBatch.Items, walIngestEnvelope{
						RecordID: envelope.RecordID, TenantID: envelope.TenantID,
						State: IngestStatePrepared, Prepared: plans[i],
					})
				}
				var prepared any = batch
				if legacy {
					prepared = legacyBatch
				}
				appendRecoveryRecord(t, wal, IngestWALPrepared, prepared)
				terminalState := IngestStateCommitted
				if terminal == IngestWALFailed {
					terminalState = IngestStateFailed
				}
				finished := appendRecoveryRecord(t, wal, terminal, walPendingStateEnvelope{
					RecordID: envelopes[0].RecordID, State: terminalState,
				})
				// Use the production prune watermark; do not manually remove WAL files.
				beforeRestart := &IngestService{
					wal: wal, highestLSN: finished.LSN,
					active: map[string]*ingestPending{"B": {acceptedLSN: acceptedB.LSN}},
				}
				if err := beforeRestart.prune(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err := os.Stat(filepath.Join(config.WAL.Dir, acceptedA.Segment)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("A's completed ACCEPTED segment was not pruned: %v", err)
				}
				if err := wal.Close(); err != nil {
					t.Fatal(err)
				}
				var index ingestRecoveryIndex
				if _, _, _, err := scanIngestWAL(config.WAL.Dir, index.visit); err != nil {
					t.Fatal(err)
				}
				if err := index.validate(); err != nil {
					t.Fatal(err)
				}
				if len(index.pending) != 1 || len(index.unmatchedPrepared) != 0 {
					t.Fatalf("pending=%d unmatched=%d, want only B pending", len(index.pending), len(index.unmatchedPrepared))
				}
				pendingB := index.pending[envelopes[1].RecordID]
				if pendingB == nil || pendingB.envelope.Prepared == nil || pendingB.envelope.Prepared.Commit != nil || len(pendingB.envelope.Request.Items) != 0 {
					t.Fatal("pending B lost its prepared metadata or eagerly retained graph payloads")
				}
				var calls atomic.Int32
				store := &recoveryTestStore{TenantStore: NewTenantStore(NewMemoryStore(), "test")}
				store.ingest = func(_ context.Context, _ string, entries []IngestBatchEntry, _ IngestBatchHooks) ([]IngestResult, error) {
					calls.Add(1)
					if len(entries) != 1 || !reflect.DeepEqual(entries[0].Request, envelopes[1].Request) || !reflect.DeepEqual(entries[0].Prepared, plans[1]) {
						return nil, fmt.Errorf("replayed completed A or lost B's accepted/prepared payload: %#v", entries)
					}
					return []IngestResult{plans[1].Result}, nil
				}
				service, err := OpenIngestService(store, config)
				if err != nil {
					t.Fatalf("recover normally pruned WAL: %v", err)
				}
				defer closeIngestService(t, service)
				flushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				if err := service.FlushTenant(flushCtx, "tenant-a"); err != nil {
					t.Fatal(err)
				}
				if calls.Load() != 1 || service.Readiness().Pending != 0 {
					t.Fatalf("replay calls=%d pending=%d, want only B replayed once", calls.Load(), service.Readiness().Pending)
				}
				closeIngestService(t, service)
				second, err := OpenIngestService(store, config)
				if err != nil {
					t.Fatalf("second restart after draining recovered WAL: %v", err)
				}
				defer closeIngestService(t, second)
				if second.Readiness().Pending != 0 || calls.Load() != 1 {
					t.Fatal("second restart replayed completed requests")
				}
			})
		}
	}
}

func TestIngestRecoveryUnmatchedPreparedRequiresSubsequentTerminal(t *testing.T) {
	prepared := func(id string, plan *IngestPreparedRequest) walPreparedBatchEnvelope {
		return walPreparedBatchEnvelope{Items: []walPreparedEnvelope{{RecordID: id, Prepared: plan}}}
	}
	plan := &IngestPreparedRequest{FlushID: "orphan-flush"}
	type step struct {
		kind    IngestWALRecordType
		payload any
	}
	orphan := step{IngestWALPrepared, prepared("A", plan)}
	final := step{IngestWALFinalized, walPendingStateEnvelope{RecordID: "A", State: IngestStateCommitted}}
	failed := step{IngestWALFailed, walPendingStateEnvelope{RecordID: "A", State: IngestStateFailed}}
	accepted := step{IngestWALAccepted, walIngestEnvelope{RecordID: "A", TenantID: "tenant-a", State: IngestStateAccepted}}
	for _, tc := range []struct {
		name    string
		steps   []step
		wantErr bool
	}{
		{"finalized", []step{orphan, final}, false},
		{"failed", []step{orphan, failed}, false},
		{"missing_terminal", []step{orphan}, true},
		{"published_is_not_terminal", []step{orphan, {IngestWALPublished, walPendingStateEnvelope{RecordID: "A", State: IngestStatePublished}}}, true},
		{"different_record_terminal", []step{orphan, {IngestWALFinalized, walPendingStateEnvelope{RecordID: "B", State: IngestStateCommitted}}}, true},
		{"earlier_terminal", []step{final, orphan}, true},
		{"new_attempt_cannot_hide_gap", []step{orphan, accepted, final}, true},
		{"reuse_after_confirmed_completion", []step{orphan, final, accepted, failed}, false},
		{"repeated_prepared", []step{orphan, orphan, final}, false},
		{"missing_plan_even_with_terminal", []step{{IngestWALPrepared, prepared("A", nil)}, final}, true},
		{"missing_record_id_even_with_terminal", []step{{IngestWALPrepared, prepared("", plan)}, final}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var index ingestRecoveryIndex
			var err error
			for i, step := range tc.steps {
				data, marshalErr := json.Marshal(step.payload)
				if marshalErr != nil {
					t.Fatal(marshalErr)
				}
				err = index.visit(IngestWALRecord{Type: step.kind, LSN: uint64(100 + i), Payload: data})
				if err != nil {
					break
				}
			}
			if err == nil {
				err = index.validate()
			}
			if tc.wantErr {
				if !errors.Is(err, ErrIngestWALCorrupt) {
					t.Fatalf("error=%v, want ErrIngestWALCorrupt", err)
				}
			} else if err != nil || len(index.pending) != 0 || len(index.unmatchedPrepared) != 0 {
				t.Fatalf("err=%v pending=%d unmatched=%d", err, len(index.pending), len(index.unmatchedPrepared))
			}
		})
	}
}

func TestIngestRecoveryUnresolvedPreparedFailsBeforeInstall(t *testing.T) {
	config := testIngestServiceConfig(t)
	wal, _, err := OpenIngestWAL(config.WAL)
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	envelopes := recoveryTestEnvelopes(t, 1, 0)
	appendRecoveryRecord(t, wal, IngestWALAccepted, envelopes[0])
	appendRecoveryRecord(t, wal, IngestWALPrepared, walPreparedBatchEnvelope{Items: []walPreparedEnvelope{
		{RecordID: "missing-accepted", Prepared: &IngestPreparedRequest{FlushID: "orphan"}},
	}})
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	store := &recoveryTestStore{TenantStore: NewTenantStore(NewMemoryStore(), "test")}
	store.ingest = func(context.Context, string, []IngestBatchEntry, IngestBatchHooks) ([]IngestResult, error) {
		calls.Add(1)
		return nil, errors.New("must not replay before full validation")
	}
	service, err := OpenIngestService(store, config)
	if service != nil {
		closeIngestService(t, service)
	}
	if !errors.Is(err, ErrIngestWALCorrupt) || !strings.Contains(err.Error(), "LSN 2") || !strings.Contains(err.Error(), "missing-accepted") {
		t.Fatalf("startup error=%v, want actionable unresolved PREPARED error", err)
	}
	if calls.Load() != 0 {
		t.Fatal("replay started before recovery validation")
	}
	wal, records, err := OpenIngestWAL(config.WAL)
	if err != nil {
		t.Fatalf("failed startup left WAL locked or damaged: %v", err)
	}
	defer wal.Close()
	if len(records) != 2 || records[0].Type != IngestWALAccepted || records[1].Type != IngestWALPrepared {
		t.Fatalf("failed startup pruned or appended WAL: %#v", records)
	}
	// The in-memory compatibility path must apply the same post-scan validation,
	// before installing even the valid pending request.
	s := &IngestService{active: map[string]*ingestPending{}, activeByStatus: map[string]*ingestPending{}}
	if _, err := s.recover(records); !errors.Is(err, ErrIngestWALCorrupt) {
		t.Fatalf("compatibility recovery error=%v", err)
	}
	if len(s.active) != 0 || len(s.activeByStatus) != 0 {
		t.Fatal("unresolved recovery partially installed pending requests")
	}
}

func TestIngestRecoveryPrunedPreparedStillValidatesTerminalChecksum(t *testing.T) {
	config := testIngestServiceConfig(t)
	wal, _, err := OpenIngestWAL(config.WAL)
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	appendRecoveryRecord(t, wal, IngestWALPrepared, walPreparedBatchEnvelope{Items: []walPreparedEnvelope{
		{RecordID: "A", Prepared: &IngestPreparedRequest{FlushID: "orphan"}},
	}})
	terminal := appendRecoveryRecord(t, wal, IngestWALFinalized, walPendingStateEnvelope{RecordID: "A", State: IngestStateCommitted})
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(filepath.Join(config.WAL.Dir, terminal.Segment), os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := file.WriteAt([]byte{0}, terminal.Offset+ingestWALHeaderBytes)
	closeErr := file.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		t.Fatal(err)
	}
	service, err := OpenIngestService(NewTenantStore(NewMemoryStore(), "test"), config)
	if service != nil {
		closeIngestService(t, service)
	}
	if !errors.Is(err, ErrIngestWALCorrupt) || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("error=%v, want corrupt terminal record rejected", err)
	}
}
