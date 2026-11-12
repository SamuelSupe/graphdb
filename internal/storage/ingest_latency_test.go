package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type checkpointGateLogger struct {
	started chan struct{}
	resume  chan struct{}
	once    sync.Once
}

func (l *checkpointGateLogger) Info(event string, _ map[string]any) {
	if event == "ingest_wal_checkpoint_started" {
		l.once.Do(func() { close(l.started); <-l.resume })
	}
}

func (*checkpointGateLogger) Error(string, map[string]any) {}

func TestWALCheckpointAllowsAppendsAndRecoversConcurrentSuffix(t *testing.T) {
	for _, durability := range []string{IngestWALDurabilitySync, IngestWALDurabilityOS} {
		for _, rotate := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/rotate_%t", durability, rotate), func(t *testing.T) {
				cfg := DefaultIngestWALConfig(t.TempDir())
				cfg.Durability = durability
				cfg.FsyncInterval = time.Millisecond
				if rotate {
					cfg.SegmentBytes = 256
				}
				gate := &checkpointGateLogger{started: make(chan struct{}), resume: make(chan struct{})}
				cfg.Logger = gate
				wal, err := OpenIngestWAL(cfg, func(IngestWALRecord) error { return nil })
				if err != nil {
					t.Fatal(err)
				}
				defer wal.Close()
				release := sync.OnceFunc(func() { close(gate.resume) })
				defer release()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				appendRecord := func(kind IngestWALRecordType, id string) IngestWALAppendResult {
					t.Helper()
					payload, err := json.Marshal(map[string]string{"record_id": id, "tenant_id": "tenant-a", "state": IngestStateAccepted})
					if err != nil {
						t.Fatal(err)
					}
					result, err := wal.Append(ctx, kind, payload)
					if err != nil {
						t.Fatal(err)
					}
					return result
				}
				appendRecord(IngestWALAccepted, "finished-after-snapshot")
				old := appendRecord(IngestWALAccepted, "still-pending")
				completed := make(chan error, 1)
				go func() { completed <- wal.prune(ctx, 0, true) }()
				select {
				case <-gate.started:
				case <-ctx.Done():
					t.Fatal("checkpoint did not start")
				}
				// These ACKs must arrive while the checkpoint is deliberately
				// blocked. They may extend its last file or rotate a new suffix.
				appended := make(chan IngestWALAppendResult, 1)
				errs := make(chan error, 1)
				go func() {
					_, err := wal.Append(ctx, IngestWALFinalized, []byte(`{"record_id":"finished-after-snapshot","state":"committed"}`))
					if err != nil {
						errs <- err
						return
					}
					result, err := wal.Append(ctx, IngestWALAccepted, []byte(`{"record_id":"new-after-snapshot","tenant_id":"tenant-a","state":"accepted"}`))
					errs <- err
					appended <- result
				}()
				select {
				case err := <-errs:
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal("checkpoint blocked foreground WAL appends")
				}
				newRecord := <-appended
				release()
				if err := <-completed; err != nil {
					t.Fatal(err)
				}
				tail, err := loadIngestWALDurableTail(cfg.Dir)
				if err != nil || tail == nil || !tail.checkpoint || tail.lastLSN != newRecord.LSN {
					t.Fatalf("checkpoint dependency not durable before pruning: %+v %v", tail, err)
				}
				checkpoint, _, err := loadIngestWALCheckpoint(cfg.Dir)
				if err != nil || checkpoint.Through != old.LSN || len(checkpoint.Pending) != 2 {
					t.Fatalf("checkpoint included mutable suffix: %+v, %v", checkpoint, err)
				}
				if err := wal.Close(); err != nil {
					t.Fatal(err)
				}
				var recovered ingestRecovery
				reopened, err := OpenIngestWAL(cfg, recovered.apply)
				if err != nil {
					t.Fatal(err)
				}
				defer reopened.Close()
				if err := recovered.validate(); err != nil {
					t.Fatal(err)
				}
				if len(recovered.pending) != 2 || recovered.pending["finished-after-snapshot"] != nil ||
					recovered.pending["still-pending"] == nil || recovered.pending["new-after-snapshot"] == nil {
					t.Fatalf("recovery lost or resurrected requests: %+v", recovered.pending)
				}
				if recovered.pending["new-after-snapshot"].acceptedLSN != newRecord.LSN {
					t.Fatal("new request LSN changed during recovery")
				}
				// A second checkpoint folds the old checkpoint plus the suffix.
				if err := reopened.prune(ctx, 0, true); err != nil {
					t.Fatal(err)
				}
				checkpoint, _, err = loadIngestWALCheckpoint(cfg.Dir)
				if err != nil || checkpoint.Through != newRecord.LSN || len(checkpoint.Pending) != 2 {
					t.Fatalf("next checkpoint lost the suffix: %+v, %v", checkpoint, err)
				}
			})
		}
	}
}

func TestWALCloseJoinsCheckpointAndPreservesAcceptedRequests(t *testing.T) {
	cfg := DefaultIngestWALConfig(t.TempDir())
	gate := &checkpointGateLogger{started: make(chan struct{}), resume: make(chan struct{})}
	cfg.Logger = gate
	wal, err := OpenIngestWAL(cfg, func(IngestWALRecord) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	release := sync.OnceFunc(func() { close(gate.resume) })
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := wal.Append(ctx, IngestWALAccepted, []byte(`{"record_id":"a","tenant_id":"tenant-a","state":"accepted"}`)); err != nil {
		t.Fatal(err)
	}
	checkpointDone := make(chan error, 1)
	go func() { checkpointDone <- wal.prune(ctx, 0, true) }()
	select {
	case <-gate.started:
	case <-ctx.Done():
		t.Fatal("checkpoint did not start")
	}
	closed := make(chan error, 1)
	go func() { closed <- wal.Close() }()
	select {
	case <-wal.closeCh:
	case <-ctx.Done():
		t.Fatal("WAL close did not start")
	}
	release()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("WAL close did not join checkpoint worker")
	}
	if err := <-checkpointDone; err != nil && !errors.Is(err, ErrIngestWALClosed) && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var recovered ingestRecovery
	reopened, err := OpenIngestWAL(cfg, recovered.apply)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if len(recovered.pending) != 1 || recovered.pending["a"] == nil {
		t.Fatal("closing checkpoint lost durable acceptance")
	}
}

func TestWALSnapshotScanNeverConsumesOrTruncatesSuffix(t *testing.T) {
	prefix := encodeIngestWALFrame(IngestWALAccepted, 1, []byte(`{}`))
	suffix := encodeIngestWALFrame(IngestWALAccepted, 2, []byte(`{}`))
	path := filepath.Join(t.TempDir(), ingestWALSegmentName(1))
	contents := append(append([]byte(nil), prefix...), suffix...)
	if err := os.WriteFile(path, contents, 0600); err != nil {
		t.Fatal(err)
	}
	var visited []uint64
	last, _, err := scanIngestWALSegmentPrefix(path, false, 0, func(record IngestWALRecord) error { visited = append(visited, record.LSN); return nil }, nil, int64(len(prefix)))
	if err != nil || last != 1 || len(visited) != 1 {
		t.Fatalf("snapshot consumed concurrent suffix: %v %d %v", visited, last, err)
	}
	_, _, err = scanIngestWALSegmentPrefix(path, true, 0, func(IngestWALRecord) error { return nil }, nil, int64(len(prefix)-1))
	if !errors.Is(err, ErrIngestWALCorrupt) {
		t.Fatalf("partial snapshot was accepted: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != string(contents) {
		t.Fatal("snapshot scan truncated live WAL bytes")
	}
}

func TestIngestCompletionDoesNotHoldFlushWorkerDuringCheckpoint(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	config := DefaultIngestServiceConfig(t.TempDir())
	config.WAL.SegmentBytes = 64 << 10
	config.FlushWorkers = 1
	config.FlushInterval = time.Hour
	gate := &checkpointGateLogger{started: make(chan struct{}), resume: make(chan struct{})}
	config.Logger = gate
	service, err := OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, service)
	release := sync.OnceFunc(func() { close(gate.resume) })
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	for i := range 8 {
		request := ingestEntityRequest(fmt.Sprint(i), fmt.Sprintf("host:%d", i))
		request.Items[0].Entity.Fields = map[string]any{"payload": strings.Repeat("x", 16<<10)}
		accepted, err := service.Accept(ctx, "tenant-a", request)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := service.Wait(ctx, accepted); err != nil {
			t.Fatalf("optional checkpoint blocked the sole flush worker on request %d: %v", i, err)
		}
	}
	select {
	case <-gate.started:
	case <-ctx.Done():
		t.Fatal("completed bytes did not schedule checkpoint")
	}
	// The background checkpoint is still paused while all eight commits have
	// completed with only one flush worker.
	release()
	g, _, err := store.Load(ctx, "tenant-a")
	if err != nil || g.Entities.Len() != 8 {
		t.Fatalf("flush completion lost data: %v", err)
	}
}

func TestIngestWaitForcesFlushWithoutWaitingForBatchInterval(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	config := DefaultIngestServiceConfig(t.TempDir())
	config.FlushInterval = time.Hour
	service, err := OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, service)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	first, err := service.Accept(ctx, "tenant-a", ingestEntityRequest("first", "host:first"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := service.Accept(ctx, "tenant-a", ingestEntityRequest("second", "host:second"))
	if err != nil {
		t.Fatal(err)
	}
	result, err := service.Wait(ctx, second)
	if err != nil {
		t.Fatalf("synchronous wait did not force the one-hour batch interval: %v", err)
	}
	prior, err := service.Wait(ctx, first)
	if err != nil || prior.Version >= result.Version {
		t.Fatalf("forced flush changed accepted ordering: first=%+v second=%+v err=%v", prior, result, err)
	}
	g, manifest, err := store.Load(ctx, "tenant-a")
	if err != nil || g.Entities.Len() != 2 || manifest.Version != result.Version {
		t.Fatalf("forced flush did not publish both requests: manifest=%+v err=%v", manifest, err)
	}
}

func TestSynchronousIngestFlushPreservesRetryBackoff(t *testing.T) {
	for _, busy := range []bool{false, true} {
		t.Run(fmt.Sprintf("busy_%t", busy), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			pending := &ingestPending{acceptedLSN: 1, retryAttempts: 1, err: errors.New("transient storage failure"),
				envelope: walIngestEnvelope{TenantID: "tenant-a", AcceptedAt: time.Now()}}
			service := &IngestService{
				config: IngestServiceConfig{FlushInterval: time.Hour, FlushMaxRequests: 1, FlushMaxBytes: 1024, RetryInterval: time.Hour},
				runCtx: ctx, enqueueCh: make(chan *ingestPending), readyCh: make(chan ingestTenantFlush),
				forceCh: make(chan ingestForceRequest), completeCh: make(chan ingestWorkerCompletion),
				shutdownCh: make(chan struct{}), schedulerOK: make(chan struct{}),
			}
			go service.schedule()
			defer func() { cancel(); <-service.schedulerOK }()
			service.enqueueCh <- pending
			select {
			case <-service.readyCh:
			case <-time.After(time.Second):
				t.Fatal("first batch did not start")
			}
			completion := ingestWorkerCompletion{tenantID: "tenant-a", retry: []*ingestPending{pending}}
			force := ingestForceRequest{tenantID: "tenant-a", throughLSN: 1, flushOnly: true}
			if busy {
				service.forceCh <- force
				service.completeCh <- completion
			} else {
				service.completeCh <- completion
				service.forceCh <- force
			}
			select {
			case <-service.readyCh:
				t.Fatal("synchronous wait bypassed retry backoff")
			case <-time.After(25 * time.Millisecond):
			}
		})
	}
}

func TestSynchronousIngestFlushPreservesBackoffWhenEnqueueArrivesLate(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	pending := &ingestPending{acceptedLSN: 1, retryAttempts: 1, err: errors.New("transient storage failure"),
		envelope: walIngestEnvelope{TenantID: "tenant-a", AcceptedAt: time.Now(), Request: IngestRequest{FullSync: true}}}
	service := &IngestService{
		config: IngestServiceConfig{FlushInterval: time.Hour, FlushMaxRequests: 16, FlushMaxBytes: 1024, RetryInterval: time.Hour},
		runCtx: ctx, enqueueCh: make(chan *ingestPending), readyCh: make(chan ingestTenantFlush),
		forceCh: make(chan ingestForceRequest), completeCh: make(chan ingestWorkerCompletion),
		shutdownCh: make(chan struct{}), schedulerOK: make(chan struct{}),
	}
	go service.schedule()
	defer func() { cancel(); <-service.schedulerOK }()
	service.enqueueCh <- pending
	select {
	case <-service.readyCh:
	case <-time.After(time.Second):
		t.Fatal("first batch did not start")
	}
	service.completeCh <- ingestWorkerCompletion{tenantID: "tenant-a", retry: []*ingestPending{pending}}
	// Wait may submit its force watermark before the accepted request reaches
	// the scheduler. The later enqueue must retain the older request's backoff.
	service.forceCh <- ingestForceRequest{tenantID: "tenant-a", throughLSN: 2, flushOnly: true}
	service.enqueueCh <- &ingestPending{acceptedLSN: 2, envelope: walIngestEnvelope{TenantID: "tenant-a", AcceptedAt: time.Now()}}
	select {
	case <-service.readyCh:
		t.Fatal("late enqueue applied a force watermark over retry backoff")
	case <-time.After(25 * time.Millisecond):
	}
}
