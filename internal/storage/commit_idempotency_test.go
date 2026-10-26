package storage

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestLocalPreparedCommitSurvivesCompactionAndReopen(t *testing.T) {
	for _, retryBefore := range []bool{false, true} {
		for _, noop := range []bool{false, true} {
			name := "changed"
			if noop {
				name = "noop"
			}
			if retryBefore {
				name += "/retry_before_compact"
			} else {
				name += "/compact_before_retry"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				root := t.TempDir()
				files, err := OpenFileStore(root)
				if err != nil {
					t.Fatal(err)
				}
				defer files.Close()
				fault := &failNthIdempotencyPutStore{ObjectStore: files, failAt: 3}
				store := NewTenantStore(fault, "test")
				mutations := graph.Mutations{}
				if !noop {
					mutations.UpsertEntities = []graph.Entity{{ID: "host:a", Kind: "host"}}
				}
				opts := CommitOptions{IdempotencyKey: "recoverable"}
				first, err := store.CommitWithReport(ctx, "tenant", mutations, opts)
				if err == nil || first.DataHash == "" {
					t.Fatalf("expected finalization failure, got %+v, %v", first, err)
				}
				if retryBefore {
					if result, err := store.CommitWithReport(ctx, "tenant", mutations, opts); err != nil || !result.IdempotentReplay {
						t.Fatalf("retry = %+v, %v", result, err)
					}
				}
				if _, err := store.Commit(ctx, "tenant", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}}}, CommitOptions{}); err != nil {
					t.Fatal(err)
				}
				if _, err := store.Compact(ctx, "tenant"); err != nil {
					t.Fatal(err)
				}
				if _, err := store.RunGC(ctx, "tenant", GCOptions{KeepSnapshots: 1}); err != nil {
					t.Fatal(err)
				}
				if err := files.Close(); err != nil {
					t.Fatal(err)
				}
				reopened, err := OpenFileStore(root)
				if err != nil {
					t.Fatal(err)
				}
				defer reopened.Close()
				store = NewTenantStore(reopened, "test")
				result, err := store.CommitWithReport(ctx, "tenant", mutations, opts)
				if err != nil || !result.IdempotentReplay || result.Version != first.Version || result.DataHash != first.DataHash {
					t.Fatalf("replay after compact, GC and reopen = %+v, %v", result, err)
				}
				g, manifest, err := store.Load(ctx, "tenant")
				if err != nil || manifest.Version != first.Version+1 || g.Entities.Len() != int(first.Version)+1 {
					t.Fatalf("replay changed graph: manifest=%+v err=%v", manifest, err)
				}
			})
		}
	}
}

func TestDirectCommitResumesPersistedPendingRecord(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		ctx := context.Background()
		store := NewTenantStore(NewMemoryStore(), "test")
		request := graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}
		opts := CommitOptions{IdempotencyKey: "pending-retry"}
		if legacy {
			record := DirectCommitRecord{TenantID: "tenant", Status: directCommitStatusPending, Request: directCommitRequest(request, opts), StartedAt: time.Now().UTC()}
			data, err := marshalParquetDirectCommitRecord(ctx, record)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Objects.Put(ctx, store.commitIdempotencyKey("tenant", opts.IdempotencyKey), data); err != nil {
				t.Fatal(err)
			}
		} else {
			store.Objects = &failNthIdempotencyPutStore{ObjectStore: store.Objects, failAt: 2}
			if _, err := store.CommitWithReport(ctx, "tenant", request, opts); err == nil {
				t.Fatal("expected preparation failure")
			}
		}
		result, err := store.CommitWithReport(ctx, "tenant", request, opts)
		if err != nil || result.Version != 1 || result.IdempotentReplay {
			t.Fatalf("legacy=%v result=%+v err=%v", legacy, result, err)
		}
	}
}

func TestCompactionKeepsHistoryWhenIdempotencySettlementFails(t *testing.T) {
	ctx := context.Background()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	fault := &failNthIdempotencyPutStore{ObjectStore: files, failAt: 3}
	store := NewTenantStore(fault, "test")
	request := graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}
	opts := CommitOptions{IdempotencyKey: "failed-finalization"}
	if _, err := store.CommitWithReport(ctx, "tenant", request, opts); err == nil {
		t.Fatal("expected finalization failure")
	}
	if _, err := store.Commit(ctx, "tenant", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	fault.failAt = 4
	if _, err := store.Compact(ctx, "tenant"); err == nil {
		t.Fatal("compaction discarded history despite settlement failure")
	}
	manifest, err := store.CurrentManifest(ctx, "tenant")
	if err != nil || manifest.SnapshotVersion != 0 || manifest.Version != 2 {
		t.Fatalf("manifest=%+v err=%v", manifest, err)
	}
	if _, err := store.Compact(ctx, "tenant"); err != nil {
		t.Fatal(err)
	}
	if result, err := store.CommitWithReport(ctx, "tenant", request, opts); err != nil || result.Version != 1 || !result.IdempotentReplay {
		t.Fatalf("retry=%+v err=%v", result, err)
	}
}

func TestCompactIdempotencySettlementDoesNotBlockCommit(t *testing.T) {
	for _, mode := range []string{"direct", "task"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			store := NewTenantStore(NewMemoryStore(), "test")
			request := graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}
			opts := CommitOptions{IdempotencyKey: "settled"}
			if _, err := store.CommitWithReport(ctx, "tenant", request, opts); err != nil {
				t.Fatal(err)
			}
			task := Task{ID: "compact", TenantID: "tenant", Type: TaskTypeCompact,
				Status: TaskStatusRunning, OwnerID: store.InstanceID}
			if mode == "task" {
				store.registerTaskCancel("tenant", task.ID, cancel)
				defer store.unregisterTaskCancel("tenant", task.ID)
				if err := store.saveTask(ctx, task); err != nil {
					t.Fatal(err)
				}
			}
			blocking := &blockOnceGetWithMetaStore{ObjectStore: store.Objects,
				substring: store.commitIdempotencyKey("tenant", opts.IdempotencyKey),
				paused:    make(chan struct{}), resume: make(chan struct{})}
			store.Objects = blocking
			release := sync.OnceFunc(func() { close(blocking.resume) })
			defer release()
			done := make(chan error, 1)
			go func() {
				var err error
				if mode == "task" {
					_, _, err = store.compactTask(ctx, task)
				} else {
					_, err = store.Compact(ctx, "tenant")
				}
				done <- err
			}()
			select {
			case <-blocking.paused:
			case err := <-done:
				t.Fatalf("compaction stopped before idempotency settlement: %v", err)
			case <-ctx.Done():
				t.Fatal("compaction did not reach idempotency settlement")
			}
			commitCtx, commitCancel := context.WithTimeout(ctx, time.Second)
			_, commitErr := store.Commit(commitCtx, "tenant", graph.Mutations{
				UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}},
			}, CommitOptions{})
			commitCancel()
			release()
			if compactErr := <-done; compactErr != nil {
				t.Fatalf("compaction after concurrent commit: %v", compactErr)
			}
			if commitErr != nil {
				t.Fatalf("commit blocked by idempotency settlement: %v", commitErr)
			}
			store.deleteWriteCache("tenant")
			g, manifest, err := store.Load(ctx, "tenant")
			if err != nil || manifest.Version != 2 || manifest.SnapshotVersion != 1 ||
				manifestCommitTailLength(manifest) != 1 || g.Entities.Len() != 2 {
				t.Fatalf("concurrent commit lost: manifest=%+v err=%v", manifest, err)
			}
			if result, err := store.CommitWithReport(ctx, "tenant", request, opts); err != nil ||
				!result.IdempotentReplay || result.Version != 1 {
				t.Fatalf("compacted replay=%+v err=%v", result, err)
			}
		})
	}
}

func TestCompactionPreservesUnpublishedIdempotentRetry(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	store := NewTenantStore(objects, "test")
	store.Objects = &failPutOnceStore{ObjectStore: objects, contains: store.manifestKey("tenant")}
	request := graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}
	opts := CommitOptions{IdempotencyKey: "unpublished"}
	if _, err := store.CommitWithReport(ctx, "tenant", request, opts); err == nil {
		t.Fatal("expected manifest failure")
	}
	if _, err := store.Commit(ctx, "tenant", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Compact(ctx, "tenant"); err != nil {
		t.Fatal(err)
	}
	result, err := store.CommitWithReport(ctx, "tenant", request, opts)
	if err != nil || result.IdempotentReplay || result.Version != 2 {
		t.Fatalf("unpublished retry=%+v err=%v", result, err)
	}
}

func TestDirectCommitIdempotencyReplaysSameRequest(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	store := NewTenantStore(objects, "test")
	observedAt := time.Date(2026, 10, 3, 10, 11, 12, 13, time.FixedZone("UTC+8", 8*60*60))
	mutations := graph.Mutations{UpsertEntities: []graph.Entity{{
		ID: "host:a", Kind: "host", Source: "agent",
		Sources: []graph.EntitySource{{Source: "agent", ObservedAt: observedAt}},
	}}}

	first, err := store.CommitWithReport(ctx, "tenant-a", mutations, CommitOptions{IdempotencyKey: "idem-1"})
	if err != nil {
		t.Fatalf("first commit: %v", err)
	}
	if first.Version != 1 || first.IdempotentReplay || first.Skipped {
		t.Fatalf("first result = %#v", first)
	}
	recordData, err := objects.Get(ctx, store.commitIdempotencyKey("tenant-a", "idem-1"))
	if err != nil {
		t.Fatalf("get idempotency record: %v", err)
	}
	if !isParquetBytes(recordData) {
		t.Fatal("idempotency record is not parquet")
	}
	record, err := decodeParquetDirectCommitRecord(ctx, recordData)
	if err != nil {
		t.Fatalf("decode idempotency record: %v", err)
	}
	if record.TenantID != "tenant-a" || record.Request.IdempotencyKey != "idem-1" {
		t.Fatalf("idempotency record = %#v", record)
	}
	second, err := store.CommitWithReport(ctx, "tenant-a", mutations, CommitOptions{IdempotencyKey: " idem-1 "})
	if err != nil {
		t.Fatalf("replay commit: %v", err)
	}
	if second.Version != first.Version || !second.IdempotentReplay || !second.Skipped {
		t.Fatalf("replay result = %#v, first=%#v", second, first)
	}
	items, err := objects.List(ctx, store.commitPrefix("tenant-a"))
	if err != nil {
		t.Fatalf("list commits: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("commit prefix objects = %d, want only immutable commit object: %#v", len(items), items)
	}
}

func TestDirectCommitIdempotencyKeyCacheAvoidsHotMissRead(t *testing.T) {
	ctx := context.Background()
	objects := newCountingReadStore(NewMemoryStore())
	store := NewTenantStore(objects, "test")
	if _, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{IdempotencyKey: "idem-1"}); err != nil {
		t.Fatalf("first commit: %v", err)
	}
	objects.Reset()
	if _, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}},
	}, CommitOptions{IdempotencyKey: "idem-2"}); err != nil {
		t.Fatalf("second commit: %v", err)
	}
	if got := objects.CountContains("/idempotency/commits/"); got != 0 {
		t.Fatalf("commit idempotency GET count = %d, want 0", got)
	}
}

func TestDirectCommitIdempotencyRejectsDifferentPayload(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{IdempotencyKey: "idem-1"}); err != nil {
		t.Fatalf("first commit: %v", err)
	}
	_, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}},
	}, CommitOptions{IdempotencyKey: "idem-1"})
	if err == nil || !strings.Contains(err.Error(), "idempotency conflict") {
		t.Fatalf("conflict err = %v", err)
	}
	g, manifest, err := store.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if manifest.Version != 1 {
		t.Fatalf("version = %d, want original commit only", manifest.Version)
	}
	if _, ok := g.GetEntity("host:b"); ok {
		t.Fatal("conflicting idempotent commit wrote host:b")
	}
}

func TestDirectCommitPreparedRecordRecoversAmbiguousManifestPublish(t *testing.T) {
	ctx := context.Background()
	objects := &writeThenFailManifestStore{
		ObjectStore:       NewMemoryStore(),
		staleReadsToServe: 1,
	}
	store := NewTenantStore(objects, "test")
	mutations := graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}

	if _, err := store.CommitWithReport(ctx, "tenant-a", mutations, CommitOptions{IdempotencyKey: "idem-ambiguous"}); err == nil {
		t.Fatal("first commit succeeded despite injected ambiguous manifest response")
	}
	_, manifest, err := store.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("load published commit: %v", err)
	}
	if manifest.Version != 1 {
		t.Fatalf("manifest version = %d, want published version 1", manifest.Version)
	}
	if len(manifest.CommitKeys) != 1 {
		t.Fatalf("manifest commit keys = %#v, want one published commit", manifest.CommitKeys)
	}
	if _, err := objects.ObjectStore.Get(ctx, manifest.CommitKeys[0]); err != nil {
		t.Fatalf("published commit object was removed after ambiguous manifest response: %v", err)
	}

	replay, err := store.CommitWithReport(ctx, "tenant-a", mutations, CommitOptions{IdempotencyKey: "idem-ambiguous"})
	if err != nil {
		t.Fatalf("recover ambiguous commit: %v", err)
	}
	if replay.Version != 1 || !replay.Skipped || !replay.IdempotentReplay {
		t.Fatalf("replay result = %#v", replay)
	}
	_, manifest, err = store.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if manifest.Version != 1 {
		t.Fatalf("manifest version after replay = %d, want 1", manifest.Version)
	}
}

func TestDirectCommitPreparedRecordReplaysWhenFinalizationFails(t *testing.T) {
	ctx := context.Background()
	objects := &failNthIdempotencyPutStore{ObjectStore: NewMemoryStore(), failAt: 3}
	store := NewTenantStore(objects, "test")
	mutations := graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}

	first, err := store.CommitWithReport(ctx, "tenant-a", mutations, CommitOptions{IdempotencyKey: "idem-finalize"})
	if err == nil || !strings.Contains(err.Error(), "complete commit idempotency record") {
		t.Fatalf("first commit err = %v, want finalization failure", err)
	}
	if first.Version != 1 {
		t.Fatalf("first result = %#v", first)
	}
	record, _, err := store.loadDirectCommitRecordWithMeta(ctx, store.commitIdempotencyKey("tenant-a", "idem-finalize"))
	if err != nil {
		t.Fatalf("load prepared record: %v", err)
	}
	if record.Status != directCommitStatusPrepared || record.Result.Version != 1 {
		t.Fatalf("prepared record = %#v", record)
	}

	replay, err := store.CommitWithReport(ctx, "tenant-a", mutations, CommitOptions{IdempotencyKey: "idem-finalize"})
	if err != nil {
		t.Fatalf("replay prepared commit: %v", err)
	}
	if replay.Version != first.Version || !replay.Skipped || !replay.IdempotentReplay {
		t.Fatalf("replay result = %#v, first=%#v", replay, first)
	}
	_, manifest, err := store.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if manifest.Version != 1 {
		t.Fatalf("manifest version after replay = %d, want 1", manifest.Version)
	}
}

func TestDirectCommitFinalizationDoesNotHoldTenantLock(t *testing.T) {
	ctx := context.Background()
	objects := &blockIdempotencyFinalizationStore{
		ObjectStore: NewMemoryStore(),
		entered:     make(chan struct{}),
		release:     make(chan struct{}),
	}
	store := NewTenantStore(objects, "test")
	type commitOutcome struct {
		result CommitResult
		err    error
	}
	done := make(chan commitOutcome, 1)
	go func() {
		result, err := store.CommitWithReport(ctx, "tenant-a", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
		}, CommitOptions{IdempotencyKey: "idem-finalize-unlocked"})
		done <- commitOutcome{result: result, err: err}
	}()

	select {
	case <-objects.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("commit did not reach blocked idempotency finalization")
	}
	secondCtx, cancel := context.WithTimeout(ctx, time.Second)
	second, err := store.CommitWithReport(secondCtx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}},
	}, CommitOptions{})
	cancel()
	if err != nil {
		close(objects.release)
		t.Fatalf("second commit remained blocked by idempotency finalization: %v", err)
	}
	if second.Version != 2 {
		close(objects.release)
		t.Fatalf("second commit version = %d, want 2", second.Version)
	}
	if _, err := store.Compact(ctx, "tenant-a"); err != nil {
		close(objects.release)
		t.Fatalf("compact during idempotency finalization: %v", err)
	}
	close(objects.release)

	select {
	case outcome := <-done:
		if outcome.err != nil {
			t.Fatalf("commit: %v", outcome.err)
		}
		if outcome.result.Version != 1 {
			t.Fatalf("commit version = %d, want 1", outcome.result.Version)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("commit did not finish after finalization resumed")
	}
}

func TestDirectCommitWriterTakeoverInvalidatesIdempotencyMiss(t *testing.T) {
	ctx := context.Background()
	objects := &failNthIdempotencyPutStore{ObjectStore: NewMemoryStore(), failAt: 3}
	writerA := NewTenantStore(objects, "test")
	writerB := NewTenantStore(objects, "test")
	key := writerA.commitIdempotencyKey("tenant-a", "idem-takeover")
	mayExist, err := writerA.objectKeyMayExist(ctx, key)
	if err != nil || mayExist {
		t.Fatalf("prime writer A miss: exists=%v err=%v", mayExist, err)
	}
	mutations := graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}
	first, err := writerB.CommitWithReport(ctx, "tenant-a", mutations, CommitOptions{IdempotencyKey: "idem-takeover"})
	if err == nil || first.Version != 1 {
		t.Fatalf("writer B finalization result=%#v err=%v", first, err)
	}

	leaseKey := writerB.writerLeaseKey("tenant-a")
	lease, meta, err := writerB.getWriterLease(ctx, "tenant-a", leaseKey)
	if err != nil {
		t.Fatalf("load writer B lease: %v", err)
	}
	lease.ExpiresAt = time.Now().UTC().Add(-time.Second)
	lease.UpdatedAt = lease.ExpiresAt
	if _, err := writerB.putLease(ctx, leaseKey, lease, meta); err != nil {
		t.Fatalf("expire writer B lease: %v", err)
	}

	replay, err := writerA.CommitWithReport(ctx, "tenant-a", mutations, CommitOptions{IdempotencyKey: "idem-takeover"})
	if err != nil {
		t.Fatalf("writer A takeover replay: %v", err)
	}
	if replay.Version != first.Version || !replay.Skipped || !replay.IdempotentReplay {
		t.Fatalf("takeover replay = %#v, first=%#v", replay, first)
	}
	mayExist, err = writerA.objectKeyMayExist(ctx, key)
	if err != nil || !mayExist {
		t.Fatalf("writer A cache after takeover: exists=%v err=%v", mayExist, err)
	}
	_, manifest, err := writerA.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if manifest.Version != 1 {
		t.Fatalf("manifest version after takeover replay = %d, want 1", manifest.Version)
	}
}

type writeThenFailManifestStore struct {
	ObjectStore
	mu                sync.Mutex
	failed            bool
	ambiguous         bool
	staleReadsToServe int
}

func (s *writeThenFailManifestStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	if strings.HasSuffix(key, "/manifest.parquet") {
		manifest, err := decodeParquetManifest(ctx, data)
		if err == nil && manifest.Version == 1 {
			s.mu.Lock()
			shouldFail := !s.failed
			if shouldFail {
				s.failed = true
			}
			s.mu.Unlock()
			if shouldFail {
				meta, err := s.ObjectStore.PutConditional(ctx, key, data, condition)
				if err != nil {
					return meta, err
				}
				s.mu.Lock()
				s.ambiguous = true
				s.mu.Unlock()
				return meta, context.DeadlineExceeded
			}
		}
	}
	return s.ObjectStore.PutConditional(ctx, key, data, condition)
}

func (s *writeThenFailManifestStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	if strings.HasSuffix(key, "/manifest.parquet") {
		_, cleanupRead := ctx.Deadline()
		s.mu.Lock()
		serveStale := cleanupRead && s.ambiguous && s.staleReadsToServe > 0
		if serveStale {
			s.staleReadsToServe--
		}
		s.mu.Unlock()
		if serveStale {
			return nil, ObjectMeta{Key: key}, ErrNotFound
		}
	}
	return s.ObjectStore.GetWithMeta(ctx, key)
}

type failNthIdempotencyPutStore struct {
	ObjectStore
	mu     sync.Mutex
	count  int
	failAt int
}

func (s *failNthIdempotencyPutStore) UnwrapObjectStore() ObjectStore { return s.ObjectStore }

type blockIdempotencyFinalizationStore struct {
	ObjectStore
	mu      sync.Mutex
	count   int
	entered chan struct{}
	release chan struct{}
}

func (s *blockIdempotencyFinalizationStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	if strings.Contains(key, "/idempotency/commits/") {
		s.mu.Lock()
		s.count++
		finalizing := s.count == 3
		s.mu.Unlock()
		if finalizing {
			close(s.entered)
			select {
			case <-s.release:
			case <-ctx.Done():
				return ObjectMeta{Key: key}, ctx.Err()
			}
		}
	}
	return s.ObjectStore.PutConditional(ctx, key, data, condition)
}

func (s *failNthIdempotencyPutStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	if strings.Contains(key, "/idempotency/commits/") {
		s.mu.Lock()
		s.count++
		fail := s.count == s.failAt
		s.mu.Unlock()
		if fail {
			return ObjectMeta{Key: key}, errors.New("injected idempotency finalization failure")
		}
	}
	return s.ObjectStore.PutConditional(ctx, key, data, condition)
}

func TestTenantConfigQuotaOverridesGlobalDefaults(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	store.Backpressure = NewWritePressure(BackpressureConfig{})
	one := 1
	retry := int64(1500)
	compactObjects := 10
	compactBytes := int64(2048)
	if _, err := store.PutTenantConfig(ctx, "tenant-a", TenantConfig{
		Backpressure: TenantBackpressureConfig{RetryAfterMS: &retry},
		Quota:        TenantQuotaConfig{MaxEntitiesPerTenant: &one},
		Maintenance:  TenantMaintenanceConfig{CompactObjectCountThreshold: &compactObjects, CompactBytesThreshold: &compactBytes},
	}); err != nil {
		t.Fatalf("put tenant config: %v", err)
	}
	configData, err := store.Objects.Get(ctx, store.tenantConfigKey("tenant-a"))
	if err != nil {
		t.Fatalf("get tenant config object: %v", err)
	}
	if !isParquetBytes(configData) {
		t.Fatal("tenant config object is not parquet")
	}
	configRecord, err := decodeParquetTenantConfig(ctx, configData)
	if err != nil {
		t.Fatalf("decode tenant config object: %v", err)
	}
	if configRecord.TenantID != "tenant-a" || configRecord.Config.Quota.MaxEntitiesPerTenant == nil || configRecord.Config.Maintenance.CompactObjectCountThreshold == nil || configRecord.Config.Maintenance.CompactBytesThreshold == nil {
		t.Fatalf("config record = %#v", configRecord)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("seed tenant-a: %v", err)
	}
	_, err = store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}},
	}, CommitOptions{})
	var pressure *BackpressureError
	if !errors.As(err, &pressure) {
		t.Fatalf("err = %v, want BackpressureError", err)
	}
	if pressure.RetryAfterMS() != retry {
		t.Fatalf("retry_after_ms = %d, want %d", pressure.RetryAfterMS(), retry)
	}
	assertBackpressureReason(t, err, "tenant_entity_quota_exceeded")

	if _, err := store.Commit(ctx, "tenant-b", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}, {ID: "host:b", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("tenant-b should use global unlimited quota: %v", err)
	}
}

func TestTenantConfigRejectsNegativeNumbers(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	negative := -1
	negative64 := int64(-1)
	if _, err := store.PutTenantConfig(context.Background(), "tenant-a", TenantConfig{
		Quota: TenantQuotaConfig{MaxEntitiesPerTenant: &negative},
	}); err == nil || !strings.Contains(err.Error(), "quota.max_entities_per_tenant") {
		t.Fatalf("err = %v, want negative quota rejection", err)
	}
	if _, err := store.PutTenantConfig(context.Background(), "tenant-a", TenantConfig{
		Maintenance: TenantMaintenanceConfig{DeadLetterMaxAgeSeconds: &negative64},
	}); err == nil || !strings.Contains(err.Error(), "maintenance.deadletter_max_age_seconds") {
		t.Fatalf("err = %v, want negative deadletter retention rejection", err)
	}
	if _, err := store.PutTenantConfig(context.Background(), "tenant-a", TenantConfig{
		Maintenance: TenantMaintenanceConfig{TaskMaxAgeSeconds: &negative64},
	}); err == nil || !strings.Contains(err.Error(), "maintenance.task_max_age_seconds") {
		t.Fatalf("err = %v, want negative task retention rejection", err)
	}
	if _, err := store.PutTenantConfig(context.Background(), "tenant-a", TenantConfig{
		Maintenance: TenantMaintenanceConfig{CompactObjectCountThreshold: &negative},
	}); err == nil || !strings.Contains(err.Error(), "maintenance.compact_object_count_threshold") {
		t.Fatalf("err = %v, want negative compact object threshold rejection", err)
	}
	if _, err := store.PutTenantConfig(context.Background(), "tenant-a", TenantConfig{
		Maintenance: TenantMaintenanceConfig{CompactBytesThreshold: &negative64},
	}); err == nil || !strings.Contains(err.Error(), "maintenance.compact_bytes_threshold") {
		t.Fatalf("err = %v, want negative compact bytes threshold rejection", err)
	}
}
