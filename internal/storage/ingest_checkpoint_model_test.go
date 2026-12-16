package storage

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"
)

// For each legal prefix, exercise the real checkpoint writer and decoder,
// then replay the original segments as if cleanup had not started. Check
// every possible split, including an empty tail and a split PREPARED cohort.
func TestObjectWALTwoRequestCrashCuts(t *testing.T) {
	const depth = 6
	var trace [depth]IngestWALRecord
	var cuts [depth][]byte
	var prefixes, comparisons int
	type phase uint8
	const (
		idle phase = iota
		accepted
		prepared
		published
	)
	ids := [2]string{"a", "b"}
	var walk func([2]phase, int, string)
	walk = func(states [2]phase, n int, path string) {
		if n > 0 {
			prefixes++
			var direct ingestRecovery
			live := map[string]*objectWALLiveRecord{}
			for _, rec := range trace[:n] {
				if err := direct.apply(rec); err != nil {
					t.Fatalf("%s direct: %v", path, err)
				}
				trackObjectWALLiveRecord(live, rec, "")
			}
			for i, id := range ids {
				p := direct.pending[id]
				expected := [4]string{"", IngestStateAccepted, IngestStatePrepared, IngestStatePublished}[states[i]]
				if (states[i] == idle) != (p == nil) || p != nil && (p.state != expected || (p.envelope.Prepared != nil) != (states[i] >= prepared)) {
					t.Fatalf("%s direct %s: phase=%d pending=%+v", path, id, states[i], p)
				}
			}
			cuts[n-1] = writeCrashCut(t, live, uint64(n))
			for cut, data := range cuts[:n] {
				comparisons++
				var got ingestRecovery
				through, err := decodeIngestWALFrames(data, ingestWALCheckpointObject, got.apply)
				if err != nil || through != uint64(cut+1) {
					t.Fatalf("%s cut %d: through=%d err=%v", path, cut+1, through, err)
				}
				replay := objectWALReplay{watermark: through, through: through, hasCheckpoint: true, apply: got.apply}
				for _, rec := range trace[:n] {
					if err := replay.accept(rec); err != nil {
						t.Fatalf("%s cut %d: %v", path, cut+1, err)
					}
				}
				if err := got.validate(); err != nil || got.highestLSN != uint64(n) || len(got.pending) != len(direct.pending) {
					t.Fatalf("%s cut %d: high=%d pending=%d err=%v", path, cut+1, got.highestLSN, len(got.pending), err)
				}
				for id, want := range direct.pending {
					p := got.pending[id]
					if p == nil || p.acceptedLSN != want.acceptedLSN || p.state != want.state || !reflect.DeepEqual(p.envelope, want.envelope) {
						t.Fatalf("%s cut %d: request %q differs from direct replay", path, cut+1, id)
					}
				}
			}
		}
		if n == depth {
			return
		}
		step := func(next [2]phase, kind IngestWALRecordType, payload []byte, label string) {
			trace[n] = IngestWALRecord{Type: kind, LSN: uint64(n + 1), Payload: payload}
			walk(next, n+1, path+" "+label)
		}
		for i, id := range ids {
			advance := func(to phase, kind IngestWALRecordType, label string, v any) {
				b, err := json.Marshal(v)
				if err != nil {
					t.Fatal(err)
				}
				next := states
				next[i] = to
				step(next, kind, b, id+label)
			}
			if states[i] == idle {
				advance(accepted, IngestWALAccepted, "+", walIngestEnvelope{RecordID: id, TenantID: "t", State: IngestStateAccepted, Request: IngestRequest{Source: "s", CollectorID: "c", BatchID: id}, Digest: fmt.Sprint(n)})
				continue
			}
			terminal := map[string]string{"record_id": id}
			if states[i] == accepted {
				advance(idle, IngestWALFailed, "!", terminal)
				plan := &IngestPreparedRequest{FlushID: fmt.Sprint(n), Result: IngestResult{BatchID: id, Version: int64(n)}}
				advance(prepared, IngestWALPrepared, "?", walPreparedBatchEnvelope{Items: []walPreparedEnvelope{{RecordID: id, Prepared: plan}}})
			}
			if states[i] == prepared {
				advance(published, IngestWALPublished, "*", walIngestEnvelope{RecordID: id, State: IngestStatePublished})
			}
			advance(idle, IngestWALFinalized, "-", terminal)
		}
		if states == [2]phase{accepted, accepted} {
			step([2]phase{prepared, prepared}, IngestWALPrepared, []byte(`{"items":[{"record_id":"a","prepared":{"flush_id":"f","result":{"batch_id":"a"}}},{"record_id":"b","prepared":{"flush_id":"f","result":{"batch_id":"b"}}}]}`), "ab?")
		}
	}
	walk([2]phase{}, 0, "")
	t.Logf("%d prefixes, %d crash cuts", prefixes, comparisons)
}

func writeCrashCut(t *testing.T, live map[string]*objectWALLiveRecord, n uint64) []byte {
	t.Helper()
	ctx := t.Context()
	objects := NewMemoryStore()
	if err := objects.Put(ctx, "seg", nil); err != nil {
		t.Fatal(err)
	}
	wal := &IngestWAL{objects: objects, checkpointKey: ingestWALCheckpointObject, leaseEpoch: 1, leaseDeadlineMono: time.Now().Add(time.Hour), config: IngestWALConfig{LeaseTTL: time.Hour}}
	ckpt := objectWALCheckpoint{wal: wal, nextLSN: n + 1, writtenLSN: n, segments: []objectWALSegmentMeta{{key: "seg", lastLSN: n, epoch: 1}}}
	for _, entry := range live {
		ckpt.live = append(ckpt.live, *entry)
	}
	if err := ckpt.writeCheckpointAndPrune(ctx); err != nil {
		t.Fatal(err)
	}
	data, err := objects.Get(ctx, wal.checkpointKey)
	if err != nil {
		t.Fatal(err)
	}
	return data
}
