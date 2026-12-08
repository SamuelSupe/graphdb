package storage

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type walStorageSample struct {
	segments                      int
	segmentBytes, checkpointBytes int64
}
type walPruneSample struct {
	status   string
	segments int
	bytes    int64
}
type walStorageTestObserver struct {
	ingestWALTestObserver
	spaceMu sync.Mutex
	space   walStorageSample
	prunes  []walPruneSample
}

func (o *walStorageTestObserver) RecordIngestWALStorageState(segments int, segmentBytes, checkpointBytes int64) {
	o.spaceMu.Lock()
	defer o.spaceMu.Unlock()
	o.space = walStorageSample{segments, segmentBytes, checkpointBytes}
}
func (o *walStorageTestObserver) RecordIngestWALPrune(status string, segments int, bytes int64) {
	o.spaceMu.Lock()
	defer o.spaceMu.Unlock()
	o.prunes = append(o.prunes, walPruneSample{status, segments, bytes})
}
func (o *walStorageTestObserver) snapshot() (walStorageSample, []walPruneSample) {
	o.spaceMu.Lock()
	defer o.spaceMu.Unlock()
	return o.space, append([]walPruneSample(nil), o.prunes...)
}

func TestWALStorageMetricsCountPartialPruneOnce(t *testing.T) {
	dir := t.TempDir()
	first, missing, blocked, current := filepath.Join(dir, "first"), filepath.Join(dir, "missing"), filepath.Join(dir, "blocked"), filepath.Join(dir, "current")
	if err := os.WriteFile(first, make([]byte, 10), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(current, make([]byte, 40), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(blocked, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(blocked, "child"), []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	o := &walStorageTestObserver{}
	s := ingestWALWriterState{wal: &IngestWAL{config: IngestWALConfig{Dir: dir, Observer: o}}, current: 3, totalBytes: 100, segments: []ingestWALSegment{
		{path: first, size: 10, maxLSN: 1}, {path: missing, size: 20, maxLSN: 2}, {path: blocked, size: 30, maxLSN: 3}, {path: current, size: 40, maxLSN: 4},
	}}
	if err := s.prune(4); err == nil {
		t.Fatal("expected blocked-file prune error")
	}
	space, prunes := o.snapshot()
	if space != (walStorageSample{2, 70, 0}) || len(prunes) != 1 || prunes[0] != (walPruneSample{"error", 1, 10}) {
		t.Fatalf("partial progress accounting: %+v %+v", space, prunes)
	}
	if err := os.RemoveAll(blocked); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(blocked, make([]byte, 30), 0600); err != nil {
		t.Fatal(err)
	}
	if err := s.prune(4); err != nil {
		t.Fatal(err)
	}
	if err := s.prune(4); err != nil {
		t.Fatal(err)
	}
	space, prunes = o.snapshot()
	if space != (walStorageSample{1, 40, 0}) || len(prunes) != 3 || prunes[1] != (walPruneSample{"ok", 1, 30}) || prunes[2] != (walPruneSample{"ok", 0, 0}) {
		t.Fatalf("retry counted deletion twice: %+v %+v", space, prunes)
	}
}

func TestWALStorageMetricsRestoreCheckpointFootprint(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg := testIngestServiceConfig(t).WAL
	observer := &walStorageTestObserver{}
	cfg.Observer = observer
	w, err := OpenIngestWAL(cfg, func(IngestWALRecord) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	envelopes := recoveryTestEnvelopes(t, 2, 0)
	for _, record := range []struct {
		kind IngestWALRecordType
		data any
	}{
		{IngestWALAccepted, envelopes[0]},
		{IngestWALFinalized, walPendingStateEnvelope{RecordID: envelopes[0].RecordID, State: IngestStateCommitted}},
		// A drained checkpoint is removed. Keep one accepted request to
		// exercise the on-disk footprint across restart.
		{IngestWALAccepted, envelopes[1]},
	} {
		payload, err := json.Marshal(record.data)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Append(ctx, record.kind, payload); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.prune(ctx, 0, true); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(filepath.Join(cfg.Dir, ingestWALCheckpointFile))
	if err != nil {
		t.Fatal(err)
	}
	space, prunes := observer.snapshot()
	if space.segments != 1 || space.segmentBytes != 0 || space.checkpointBytes != info.Size() || space.checkpointBytes == 0 || len(prunes) == 0 || prunes[len(prunes)-1].bytes == 0 {
		t.Fatalf("checkpoint/prune metrics: %+v %+v", space, prunes)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	restarted := &walStorageTestObserver{}
	cfg.Observer = restarted
	w, err = OpenIngestWAL(cfg, func(IngestWALRecord) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	after, _ := restarted.snapshot()
	if after != space {
		t.Fatalf("restart lost existing WAL footprint: before=%+v after=%+v", space, after)
	}
}
