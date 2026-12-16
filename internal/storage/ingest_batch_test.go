package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestIngestDurableBatchPublishesOneSegmentAndManifest(t *testing.T) {
	reads := &ingestPublishSlotObjectStore{ObjectStore: NewMemoryStore()}
	reads.reset()
	objects := newIngestBatchCountingStore(reads)
	store := NewTenantStore(objects, "test")
	if _, err := store.InitTenant(context.Background(), "tenant-a"); err != nil {
		t.Fatal(err)
	}
	objects.reset()
	reads.reset()

	results, err := store.IngestDurableBatch(context.Background(), "tenant-a", []IngestBatchEntry{
		{Request: ingestEntityRequest("batch-1", "host:1")},
		{Request: ingestEntityRequest("batch-2", "host:2")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 || results[0].Version != 1 || results[1].Version != 2 {
		t.Fatalf("results = %#v", results)
	}
	manifest, err := store.CurrentManifest(context.Background(), "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Version != 2 || len(manifest.CommitSegments) != 1 || len(manifest.CommitKeys) != 0 || manifest.CommitSegments[0].Count != 2 {
		t.Fatalf("manifest = %#v", manifest)
	}
	if puts := objects.count(store.manifestKey("tenant-a")); puts != 1 {
		t.Fatalf("manifest PUTs = %d, want 1", puts)
	}
	if puts := objects.countPrefix(store.commitSegmentPrefix("tenant-a")); puts != 1 {
		t.Fatalf("segment PUTs = %d, want 1", puts)
	}
	if puts := objects.countLooseCommits(store.commitPrefix("tenant-a"), store.commitSegmentPrefix("tenant-a")); puts != 0 {
		t.Fatalf("loose commit PUTs = %d, want 0", puts)
	}
	if gets := reads.getCount(store.relationSchemaCatalogKey("tenant-a")); gets != 1 {
		t.Fatalf("relation schema GETs = %d, want a single snapshot for this publication", gets)
	}
}

func TestIngestDurableBatchWaitsForOverlappingReceiptBeforeReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		const tenant = "tenant-a"
		objects := &blockOncePutStore{
			ObjectStore: NewMemoryStore(), substring: "/ingest/agent/batches/collector-a/shared.parquet",
			paused: make(chan struct{}), resume: make(chan struct{}),
		}
		store := NewTenantStore(objects, "test")
		defer store.ShutdownTasks(ctx)
		resume := sync.OnceFunc(func() { close(objects.resume) })
		defer resume()
		type outcome struct {
			results []IngestResult
			err     error
		}
		flush := func(entries ...IngestBatchEntry) <-chan outcome {
			done := make(chan outcome, 1)
			go func() {
				results, err := store.IngestDurableBatch(ctx, tenant, entries)
				done <- outcome{results, err}
			}()
			return done
		}
		first := flush(IngestBatchEntry{Request: ingestEntityRequest("shared", "host:first")})
		select {
		case <-objects.paused:
		case got := <-first:
			t.Fatalf("first batch ended before receipt write: %+v", got)
		}
		// An orphan stream can race a local flush after manifest publication.
		second := flush(
			IngestBatchEntry{Request: ingestEntityRequest("other", "host:other")},
			IngestBatchEntry{Request: ingestEntityRequest("shared", "host:conflict")},
		)
		synctest.Wait()
		if version, err := store.CurrentVersion(ctx, tenant); err != nil || version != 1 {
			t.Fatalf("second batch published before original receipt: version=%d err=%v", version, err)
		}
		probe, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		unlock, err := store.lockTenantForeground(probe, tenant)
		if err != nil {
			t.Fatalf("receipt I/O blocked unrelated foreground writes: %v", err)
		}
		unlock()
		resume()
		if got := <-first; got.err != nil || len(got.results) != 1 || got.results[0].Version != 1 {
			t.Fatalf("first batch: %+v", got)
		}
		if got := <-second; got.err != nil || len(got.results) != 2 || got.results[0].Version != 2 ||
			got.results[1].ErrorCode != IngestErrorIdempotencyConflict || got.results[1].Applied != 0 {
			t.Fatalf("overlapping batch: %+v", got)
		}
		if version, err := store.CurrentVersion(ctx, tenant); err != nil || version != 2 {
			t.Fatalf("conflicting request consumed a version: version=%d err=%v", version, err)
		}
	})
}

func TestConcurrentDirectIngestPreservesConflictAndReplay(t *testing.T) {
	for _, tc := range []struct {
		name     string
		prepare  func(*IngestRequest, *IngestRequest)
		wantCode string
	}{
		{"batch conflict", func(a, b *IngestRequest) { b.BatchID = a.BatchID }, IngestErrorIdempotencyConflict},
		{"idempotency conflict", func(a, b *IngestRequest) { a.IdempotencyKey, b.IdempotencyKey = "same", "same" }, IngestErrorIdempotencyConflict},
		{"replay", func(a, b *IngestRequest) { *b = *a }, ""},
		{"version conflict", func(a, b *IngestRequest) {
			version := int64(0)
			a.ExpectedVersion, b.ExpectedVersion = &version, &version
		}, IngestErrorVersionConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			files := NewMemoryStore()
			store := NewTenantStore(files, "test")
			const tenant = "tenant-a"
			a, b := ingestEntityRequest("batch-1", "host:1"), ingestEntityRequest("batch-2", "host:2")
			tc.prepare(&a, &b)
			type outcome struct {
				result IngestResult
				err    error
			}
			start := make(chan struct{})
			done := make(chan outcome, 2)
			for _, request := range []IngestRequest{a, b} {
				go func() {
					<-start
					result, err := store.Ingest(ctx, tenant, request)
					done <- outcome{result, err}
				}()
			}
			close(start)
			winner, next := <-done, <-done
			if winner.err != nil || winner.result.Version != 1 || winner.result.Skipped {
				winner, next = next, winner
			}
			if winner.err != nil || winner.result.Version != 1 || winner.result.Skipped {
				t.Fatalf("no applied ingest: %+v, %+v", winner, next)
			}
			switch tc.wantCode {
			case IngestErrorIdempotencyConflict:
				if !errors.Is(next.err, ErrIngestIdentityConflict) && !errors.Is(next.err, ErrIdempotencyConflict) {
					t.Fatalf("conflicting ingest = %+v", next)
				}
			case IngestErrorVersionConflict:
				if next.err != nil || next.result.ErrorCode != tc.wantCode {
					t.Fatalf("version-conflicting ingest = %+v", next)
				}
			default:
				if next.err != nil || next.result.SkipReason != IngestSkipReasonIdempotentReplay || next.result.Version != 1 {
					t.Fatalf("replayed ingest = %+v", next)
				}
			}
			if version, err := store.CurrentVersion(ctx, tenant); err != nil || version != 1 {
				t.Fatalf("graph version = %d, err = %v, want 1", version, err)
			}
		})
	}
}

func TestIngestDurableBatchDerivedCollectorTotalsMatchHistoryAfterRestart(t *testing.T) {
	ctx := t.Context()
	objects := NewMemoryStore()
	store := NewTenantStore(objects, "test")
	store.MaterializeCollectorStatus = false
	const tenant = "tenant-a"
	const source = "agent"
	const collector = "collector-a"
	for _, first := range []int{1, 3} {
		entries := make([]IngestBatchEntry, 0, 2)
		for i := first; i < first+2; i++ {
			request := ingestEntityRequest(fmt.Sprintf("batch-%d", i), fmt.Sprintf("host:%d", i))
			entries = append(entries, IngestBatchEntry{Request: request})
		}
		if _, err := store.IngestDurableBatch(ctx, tenant, entries); err != nil {
			t.Fatal(err)
		}
		status, err := store.GetCollectorStatus(ctx, tenant, source, collector)
		if err != nil {
			t.Fatal(err)
		}
		restarted := NewTenantStore(objects, "test")
		restarted.MaterializeCollectorStatus = false
		// The cold S3 path decodes a page concurrently. The latest
		// version must win independently of receipt completion order.
		restarted.s3IngestOptimizations = true
		derived, err := restarted.GetCollectorStatus(ctx, tenant, source, collector)
		if err != nil {
			t.Fatal(err)
		}
		if status != derived || derived.AppliedTotal != first+1 || derived.LastBatchID != entries[1].Request.BatchID {
			t.Fatalf("collector status after %d requests: cached=%+v restarted=%+v", first+1, status, derived)
		}
	}
}

func TestIngestDurableBatchMetadataAggregatesCollectorStatusUpdates(t *testing.T) {
	objects := newIngestBatchCountingStore(NewMemoryStore())
	store := NewTenantStore(objects, "test")
	store.MaterializeCollectorStatus = true
	ctx := context.Background()
	started := time.Unix(10, 0).UTC()
	candidates := []*ingestBatchCandidate{
		{
			request: IngestRequest{
				Source: "agent", CollectorID: "collector-a", BatchID: "batch-a-1", Cursor: "cursor-a-1",
			},
			result:  IngestResult{BatchID: "batch-a-1", Version: 1, Applied: 2},
			started: started,
		},
		{
			request: IngestRequest{
				Source: "agent", CollectorID: "collector-a", BatchID: "batch-a-2", Cursor: "cursor-a-2",
			},
			result:  IngestResult{BatchID: "batch-a-2", Version: 2, Applied: 1},
			started: started.Add(time.Second),
		},
		{
			request: IngestRequest{
				Source: "agent", CollectorID: "collector-b", BatchID: "batch-b-1", Cursor: "cursor-b-1",
			},
			result:  IngestResult{BatchID: "batch-b-1", Version: 3, Applied: 4},
			started: started.Add(2 * time.Second),
		},
	}
	if err := store.saveIngestBatchResultMetadata(ctx, "tenant-a", candidates); err != nil {
		t.Fatalf("save aggregated ingest metadata: %v", err)
	}

	for _, candidate := range candidates {
		key := store.ingestBatchKey("tenant-a", candidate.request.Source, candidate.request.CollectorID, candidate.request.BatchID)
		if got := objects.count(key); got != 1 {
			t.Fatalf("ingest record %q PUTs = %d, want 1", key, got)
		}
	}
	collectorAKey := store.collectorStatusKey("tenant-a", "agent", "collector-a")
	collectorBKey := store.collectorStatusKey("tenant-a", "agent", "collector-b")
	if got := objects.count(collectorAKey); got != 1 {
		t.Fatalf("collector-a status PUTs = %d, want one aggregated write", got)
	}
	if got := objects.count(collectorBKey); got != 1 {
		t.Fatalf("collector-b status PUTs = %d, want one write", got)
	}

	statusA, err := decodeParquetCollectorStatus(ctx, mustGetObject(t, ctx, store, collectorAKey))
	if err != nil {
		t.Fatalf("decode collector-a status: %v", err)
	}
	if statusA.LastBatchID != "batch-a-2" || statusA.LastCursor != "cursor-a-2" ||
		statusA.LastVersion != 2 || statusA.AppliedTotal != 3 || statusA.FailedTotal != 0 {
		t.Fatalf("collector-a status = %#v, want aggregate through version 2", statusA)
	}
	statusB, err := decodeParquetCollectorStatus(ctx, mustGetObject(t, ctx, store, collectorBKey))
	if err != nil {
		t.Fatalf("decode collector-b status: %v", err)
	}
	if statusB.LastBatchID != "batch-b-1" || statusB.LastCursor != "cursor-b-1" ||
		statusB.LastVersion != 3 || statusB.AppliedTotal != 4 || statusB.FailedTotal != 0 {
		t.Fatalf("collector-b status = %#v, want version 3", statusB)
	}
}

func TestIngestDurableBatchMetadataDAGOverlapsIndependentCollectorStatus(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	objects := &ingestMetadataDAGStore{
		ObjectStore:  NewMemoryStore(),
		slowStarted:  make(chan struct{}),
		releaseSlow:  make(chan struct{}),
		statusWrites: make(chan string, 4),
	}
	store := NewTenantStore(objects, "test")
	store.MaterializeCollectorStatus = true
	slow := &ingestBatchCandidate{
		request: IngestRequest{
			Source: "agent", CollectorID: "collector-slow", BatchID: "batch-slow", Cursor: "cursor-slow",
		},
		result:  IngestResult{BatchID: "batch-slow", Version: 1, Applied: 1},
		started: time.Unix(30, 0).UTC(),
	}
	fast := &ingestBatchCandidate{
		request: IngestRequest{
			Source: "agent", CollectorID: "collector-fast", BatchID: "batch-fast", Cursor: "cursor-fast",
		},
		result:  IngestResult{BatchID: "batch-fast", Version: 1, Applied: 1},
		started: time.Unix(31, 0).UTC(),
	}
	slowRecordKey := store.ingestBatchKey("tenant-a", slow.request.Source, slow.request.CollectorID, slow.request.BatchID)
	slowStatusKey := store.collectorStatusKey("tenant-a", slow.request.Source, slow.request.CollectorID)
	fastStatusKey := store.collectorStatusKey("tenant-a", fast.request.Source, fast.request.CollectorID)
	objects.slowKey = slowRecordKey

	done := make(chan error, 1)
	go func() {
		done <- store.saveIngestBatchResultMetadata(ctx, "tenant-a", []*ingestBatchCandidate{slow, fast})
	}()
	select {
	case <-objects.slowStarted:
	case <-ctx.Done():
		t.Fatalf("slow record did not start: %v", ctx.Err())
	}

	fastStatusObserved := false
	for !fastStatusObserved {
		select {
		case key := <-objects.statusWrites:
			switch key {
			case slowStatusKey:
				t.Fatalf("slow collector status was written before its record completed")
			case fastStatusKey:
				fastStatusObserved = true
			}
		case <-ctx.Done():
			t.Fatalf("fast collector status did not overlap slow record: %v", ctx.Err())
		}
	}
	select {
	case err := <-done:
		t.Fatalf("metadata DAG completed while slow record was blocked: %v", err)
	default:
	}
	close(objects.releaseSlow)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("metadata DAG: %v", err)
		}
	case <-ctx.Done():
		t.Fatalf("metadata DAG did not finish: %v", ctx.Err())
	}

	for key, want := range map[string]string{
		slowStatusKey: "batch-slow",
		fastStatusKey: "batch-fast",
	} {
		status, err := decodeParquetCollectorStatus(ctx, mustGetObject(t, ctx, store, key))
		if err != nil {
			t.Fatalf("decode collector status %s: %v", key, err)
		}
		if status.LastBatchID != want || status.LastVersion != 1 || status.AppliedTotal != 1 || status.FailedTotal != 0 {
			t.Fatalf("collector status %s = %#v, want completed version 1", key, status)
		}
	}
}

func TestIngestDurableBatchMetadataSkipsCollectorStatusAfterRecordFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	objects := &ingestMetadataDAGStore{
		ObjectStore:  NewMemoryStore(),
		statusWrites: make(chan string, 1),
	}
	store := NewTenantStore(objects, "test")
	store.MaterializeCollectorStatus = true
	candidate := &ingestBatchCandidate{
		request: IngestRequest{
			Source: "agent", CollectorID: "collector-failed", BatchID: "batch-failed", Cursor: "cursor-failed",
		},
		result:  IngestResult{BatchID: "batch-failed", Version: 1, Applied: 1},
		started: time.Unix(40, 0).UTC(),
	}
	recordKey := store.ingestBatchKey("tenant-a", candidate.request.Source, candidate.request.CollectorID, candidate.request.BatchID)
	statusKey := store.collectorStatusKey("tenant-a", candidate.request.Source, candidate.request.CollectorID)
	objects.failKey = recordKey
	if err := store.saveIngestBatchResultMetadata(ctx, "tenant-a", []*ingestBatchCandidate{candidate}); err == nil ||
		!strings.Contains(err.Error(), "save ingest batch") {
		t.Fatalf("failed record metadata err = %v, want record failure", err)
	}
	if _, err := objects.ObjectStore.Get(ctx, statusKey); !errors.Is(err, ErrNotFound) {
		t.Fatalf("collector status after failed record err = %v, want ErrNotFound", err)
	}
	select {
	case key := <-objects.statusWrites:
		t.Fatalf("collector status %s was written after failed record", key)
	default:
	}
}

type ingestMetadataDAGStore struct {
	ObjectStore
	slowKey      string
	failKey      string
	slowStarted  chan struct{}
	releaseSlow  chan struct{}
	statusWrites chan string
	slowOnce     sync.Once
}

func (s *ingestMetadataDAGStore) PutConditional(
	ctx context.Context,
	key string,
	data []byte,
	condition PutCondition,
) (ObjectMeta, error) {
	if key == s.slowKey {
		s.slowOnce.Do(func() { close(s.slowStarted) })
		select {
		case <-s.releaseSlow:
		case <-ctx.Done():
			return ObjectMeta{Key: key}, ctx.Err()
		}
	}
	if key == s.failKey {
		return ObjectMeta{Key: key}, errors.New("injected ingest record failure")
	}
	if strings.Contains(key, "/collectors/") && s.statusWrites != nil {
		s.statusWrites <- key
	}
	return s.ObjectStore.PutConditional(ctx, key, data, condition)
}

type ingestPublishSlotObjectStore struct {
	ObjectStore
	mu           sync.Mutex
	gets         map[string]int
	puts         []string
	canceledPuts int
}

func (s *ingestPublishSlotObjectStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.recordGet(key)
	return s.ObjectStore.Get(ctx, key)
}

func (s *ingestPublishSlotObjectStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	s.recordGet(key)
	return s.ObjectStore.GetWithMeta(ctx, key)
}

func (s *ingestPublishSlotObjectStore) PutConditional(
	ctx context.Context,
	key string,
	data []byte,
	condition PutCondition,
) (ObjectMeta, error) {
	s.mu.Lock()
	s.puts = append(s.puts, key)
	if ctx != nil && ctx.Err() != nil {
		s.canceledPuts++
	}
	s.mu.Unlock()
	return s.ObjectStore.PutConditional(ctx, key, data, condition)
}

func (s *ingestPublishSlotObjectStore) recordGet(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gets[key]++
}

func (s *ingestPublishSlotObjectStore) reset() {
	s.mu.Lock()
	s.gets = map[string]int{}
	s.puts = nil
	s.canceledPuts = 0
	s.mu.Unlock()
}

func (s *ingestPublishSlotObjectStore) getCount(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gets[key]
}

func (s *ingestPublishSlotObjectStore) putCountPrefix(prefix string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	for _, key := range s.puts {
		if strings.HasPrefix(key, prefix) {
			count++
		}
	}
	return count
}

func (s *ingestPublishSlotObjectStore) canceledPutCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.canceledPuts
}

func TestIngestDurableBatchPublishedHookRunsAfterManifestPublish(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	var hookCalls int
	var hookManifest Manifest
	var hookErr error
	results, err := store.IngestDurableBatchWithHooks(ctx, "tenant-a", []IngestBatchEntry{
		{Request: ingestEntityRequest("batch-1", "host:1")},
	}, IngestBatchHooks{
		Published: func() {
			hookCalls++
			hookManifest, hookErr = store.CurrentManifest(ctx, "tenant-a")
			probe, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			defer cancel()
			status, err := store.GetCollectorStatus(probe, "tenant-a", "agent", "collector-a")
			if err != nil || status.AppliedTotal != 0 {
				t.Errorf("collector before receipt publication: %+v, err=%v", status, err)
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0].Version != 1 {
		t.Fatalf("results = %#v", results)
	}
	if hookCalls != 1 || hookErr != nil || hookManifest.Version != 1 {
		t.Fatalf("published hook calls=%d manifest=%#v err=%v, want one post-publish callback", hookCalls, hookManifest, hookErr)
	}
}

func TestIngestDurableBatchMergesExistingLooseTail(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	defer store.ShutdownTasks(context.Background())
	if _, err := store.Commit(context.Background(), "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:seed", Kind: "host"}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	before, err := store.CurrentManifest(context.Background(), "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if len(before.CommitKeys) != 1 {
		t.Fatalf("seed manifest = %#v, want one loose commit", before)
	}
	if _, err := store.RebuildIndexes(context.Background(), "tenant-a"); err != nil {
		t.Fatal(err)
	}
	results, err := store.IngestDurableBatch(context.Background(), "tenant-a", []IngestBatchEntry{
		{Request: ingestEntityRequest("batch-1", "host:1")},
		{Request: ingestEntityRequest("batch-2", "host:2")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if results[0].Version != 2 || results[1].Version != 3 {
		t.Fatalf("results = %#v", results)
	}
	manifest, err := store.CurrentManifest(context.Background(), "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if len(manifest.CommitKeys) != 0 || len(manifest.CommitSegments) != 1 {
		t.Fatalf("manifest tail = %#v", manifest)
	}
	ref := manifest.CommitSegments[0]
	if ref.FirstVersion != 1 || ref.LastVersion != 3 || ref.Count != 3 {
		t.Fatalf("segment ref = %#v", ref)
	}
	reloaded := NewTenantStore(store.Objects, "test")
	loaded, loadedManifest, err := reloaded.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if loadedManifest.Version != 3 || loaded.Entities.Len() != 3 {
		t.Fatalf("reloaded graph/manifest = %d entities, version %d", loaded.Entities.Len(), loadedManifest.Version)
	}
	store.indexUpdateMu.Lock()
	indexDone := store.indexUpdateTails["tenant-a"]
	store.indexUpdateMu.Unlock()
	if indexDone != nil {
		select {
		case <-indexDone:
		case <-time.After(5 * time.Second):
			t.Fatal("background index update did not catch up")
		}
	}
	catalog, err := reloaded.GetIndexCatalog(context.Background(), "tenant-a")
	if err != nil || catalog.Version != manifest.Version {
		t.Fatalf("batch index version = %d, want %d: %v", catalog.Version, manifest.Version, err)
	}
	lookup := &PersistedIndexLookup{Store: reloaded, TenantID: "tenant-a", Version: catalog.Version, Catalog: catalog}
	for _, id := range []string{"host:seed", "host:1", "host:2"} {
		entity, ok, err := lookup.GetEntity(context.Background(), id, nil)
		if err != nil || !ok || entity.ID != id {
			t.Fatalf("batch indexed entity %s: entity=%v available=%v err=%v", id, entity, ok, err)
		}
	}
	reverse, _, err := reloaded.getReverseIndexCatalogWithMeta(context.Background(), "tenant-a")
	if err != nil || reverse.Version != manifest.Version {
		t.Fatalf("batch reverse index version = %d, want %d: %v", reverse.Version, manifest.Version, err)
	}
}

func TestLocalIngestPublishesWhileIndexesCatchUp(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	files := NewMemoryStore()
	store := NewTenantStore(files, "test")
	store.WriteEntityRecords = false
	if _, err := store.Commit(ctx, "tenant-a", indexMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	blocked := &blockOncePutStore{ObjectStore: files, substring: "/indexes/parquet/", paused: make(chan struct{}), resume: make(chan struct{})}
	resume := sync.OnceFunc(func() { close(blocked.resume) })
	t.Cleanup(resume)
	store.Objects = blocked
	if _, err := store.IngestDurableBatch(ctx, "tenant-a", []IngestBatchEntry{
		{Request: ingestEntityRequest("batch-1", "host:1")},
		{Request: ingestEntityRequest("batch-2", "host:2")},
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-blocked.paused:
	case <-ctx.Done():
		t.Fatal("index update did not start")
	}
	for i, id := range []string{"host:3", "host:4", "host:3"} {
		request := ingestEntityRequest("next-"+id, id)
		request.BatchID += string(rune('a' + i))
		request.Items[0].Entity.Fields["revision"] = i
		if i == 0 {
			// Cross the pending-delta bound. Ordered incremental batches must
			// include both the large batch and its tail without a full rebuild.
			for n := 0; n < maxPendingIndexChanges; n++ {
				id := fmt.Sprintf("host:bulk-%d", n)
				request.Items = append(request.Items, IngestItem{ExternalID: id, Entity: &graph.Entity{ID: id, Kind: "host"}})
			}
		}
		var results []IngestResult
		var err error
		if i == 1 {
			var result IngestResult
			result, err = store.Ingest(ctx, "tenant-a", request)
			results = []IngestResult{result}
		} else {
			results, err = store.IngestDurableBatch(ctx, "tenant-a", []IngestBatchEntry{{Request: request}})
		}
		if err != nil || results[0].Version != int64(4+i) {
			t.Fatalf("WAL publication while indexes are blocked: %v, %v", results, err)
		}
	}
	store.indexUpdateMu.Lock()
	done := store.indexUpdateTails["tenant-a"]
	store.indexUpdateMu.Unlock()
	resume()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("indexes did not catch up after publication")
	}
	catalog, err := store.GetIndexCatalog(ctx, "tenant-a")
	if err != nil || catalog.Version != 6 {
		t.Fatalf("caught-up catalog: %d, %v", catalog.Version, err)
	}
	lookup := &PersistedIndexLookup{Store: store, TenantID: "tenant-a", Version: catalog.Version, Catalog: catalog}
	for _, id := range []string{"host:1", "host:2", "host:3", "host:4", "host:bulk-8191"} {
		entity, ok, err := lookup.GetEntity(ctx, id, nil)
		if err != nil || !ok || entity.ID != id {
			t.Fatalf("coalesced indexed entity %s: available=%v err=%v", id, ok, err)
		}
		if id == "host:3" && entity.Fields["revision"] != float64(2) {
			t.Fatalf("coalesced update lost the last revision: %v", entity.Fields)
		}
	}
}

func TestLocalMaintenanceAllowsWALPublicationAndCatchesUp(t *testing.T) {
	for _, maintenanceType := range []string{TaskTypeIndexRebuild, TaskTypeCompact, "direct_rebuild"} {
		for _, byteLimit := range []int64{1, defaultMaintenanceBytes} {
			t.Run(fmt.Sprintf("%s/budget_%d", maintenanceType, byteLimit), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
				defer cancel()
				files := NewMemoryStore()
				store := NewTenantStore(files, "test")
				store.WriteEntityRecords = false
				store.PipelinedIndexRebuild = true
				store.MaxMaintenanceBytes = byteLimit
				store.Backpressure = NewWritePressure(BackpressureConfig{})
				defer store.ShutdownTasks(context.Background())
				seed := indexMutations()
				for i := range seed.UpsertEntities {
					seed.UpsertEntities[i].Source = "agent"
					seed.UpsertEntities[i].ExternalID = seed.UpsertEntities[i].ID
				}
				seed.UpsertEdges[0].Source = "agent"
				if _, err := store.Commit(ctx, "tenant-a", seed, CommitOptions{}); err != nil {
					t.Fatal(err)
				}
				substring := "/indexes/parquet/"
				if maintenanceType == TaskTypeCompact {
					if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
						t.Fatal(err)
					}
					substring = "/snapshots/sharded/"
				}
				blocked := &blockOncePutStore{ObjectStore: files, substring: substring, paused: make(chan struct{}), resume: make(chan struct{})}
				resume := sync.OnceFunc(func() { close(blocked.resume) })
				defer resume()
				store.Objects = blocked
				var task Task
				var err error
				var directDone chan struct{}
				var directErr error
				if maintenanceType == "direct_rebuild" {
					directDone = make(chan struct{})
					go func() {
						_, directErr = store.RebuildIndexes(ctx, "tenant-a")
						close(directDone)
					}()
					defer func() { resume(); <-directDone }()
				} else {
					task, err = store.StartTask(ctx, "tenant-a", maintenanceType, nil)
					if err != nil {
						t.Fatal(err)
					}
				}
				select {
				case <-blocked.paused:
				case <-ctx.Done():
					t.Fatal("rebuild did not start")
				}
				// All 32 durable publications must finish while the rebuild is
				// blocked. Give this phase its own deadline for disk IO.
				writeCtx, cancelWrites := context.WithTimeout(ctx, 30*time.Second)
				defer cancelWrites()
				committed := make(chan error, 1)
				go func() {
					for i := 0; i < 32; i++ {
						request := ingestEntityRequest(fmt.Sprint(i), fmt.Sprintf("host:online-%d", i))
						request.Items = append(request.Items, IngestItem{ExternalID: "host:app-01", Entity: &graph.Entity{ID: "host:app-01", Kind: "host", Fields: graph.Fields{"hostname": fmt.Sprintf("renamed-%d", i)}}})
						switch i {
						case 0:
							request.Items = append(request.Items, IngestItem{ExternalID: "old-edge", DeleteEdge: &graph.EdgeDeleteRequest{Type: "runs_on", From: "service:api", To: "host:app-01"}})
						case 1, 3:
							request.Items = append(request.Items, IngestItem{ExternalID: "new-edge", Edge: &graph.Edge{Type: "runs_on", From: "service:api", To: "host:online-0"}})
						case 2:
							request.Items = append(request.Items, IngestItem{ExternalID: "new-edge", DeleteEdge: &graph.EdgeDeleteRequest{Type: "runs_on", From: "service:api", To: "host:online-0"}})
						}
						results, err := store.IngestDurableBatch(writeCtx, "tenant-a", []IngestBatchEntry{{Request: request}})
						if err != nil {
							committed <- err
							return
						}
						if results[0].Version != int64(i+2) {
							committed <- fmt.Errorf("publication version = %d, want %d", results[0].Version, i+2)
							return
						}
					}
					committed <- nil
				}()
				select {
				case err := <-committed:
					if err != nil {
						t.Fatalf("WAL publication during rebuild: %v", err)
					}
				case <-writeCtx.Done():
					resume()
					<-committed
					t.Fatalf("WAL publication did not finish while rebuild was blocked: %v", writeCtx.Err())
				}
				store.indexUpdateMu.Lock()
				pending := store.pendingIngestIndexes["tenant-a"]
				retainedGraphs := directDone == nil && (pending == nil || pending.before != nil || pending.after != nil || pending.ephemeralAfter != nil)
				done := store.indexUpdateTails["tenant-a"]
				store.indexUpdateMu.Unlock()
				if retainedGraphs {
					t.Fatal("deferred catch-up retained intermediate graph inputs")
				}
				store.maintenance.mu.Lock()
				queuedBytes := store.maintenance.queued
				store.maintenance.mu.Unlock()
				if directDone == nil && queuedBytes != 0 {
					t.Fatalf("catch-up reserved %d bytes needed by its predecessor", queuedBytes)
				}
				resume()
				if directDone != nil {
					select {
					case <-directDone:
						if directErr != nil {
							t.Fatalf("rebuild rejected its captured version after WAL publication advanced the head: %v", directErr)
						}
					case <-ctx.Done():
						t.Fatal("direct rebuild did not finish")
					}
				}
				select {
				case <-done:
				case <-ctx.Done():
					t.Fatal("deferred index catch-up did not finish")
				}
				if directDone == nil {
					if finished := waitForTask(t, ctx, store, "tenant-a", task.ID); finished.Status != TaskStatusSucceeded {
						t.Fatalf("rebuild task: %+v", finished)
					}
				}
				catalog, err := store.GetIndexCatalog(ctx, "tenant-a")
				if err != nil || catalog.Version != 33 {
					t.Fatalf("catalog version = %d, %v", catalog.Version, err)
				}
				lookup := &PersistedIndexLookup{Store: store, TenantID: "tenant-a", Version: 33, Catalog: catalog}
				for i := 0; i < 32; i++ {
					id := fmt.Sprintf("host:online-%d", i)
					if entity, ok, err := lookup.GetEntity(ctx, id, nil); err != nil || !ok || entity.ID != id {
						t.Fatalf("indexed entity %s: found=%v err=%v", id, ok, err)
					}
				}
				ids, available, err := lookup.MatchFieldIndex(ctx, "host", "hostname", []any{"renamed-31"})
				if err != nil || !available || len(ids) != 1 || ids[0] != "host:app-01" {
					t.Fatalf("coalesced field update: %v, available=%v, %v", ids, available, err)
				}
				ids, available, err = lookup.MatchFieldIndex(ctx, "host", "hostname", []any{"app-01"})
				if err != nil || !available || len(ids) != 0 {
					t.Fatalf("old field value retained: %v, available=%v, %v", ids, available, err)
				}
				edges, available, err := lookup.OutEdges(ctx, "service:api", nil)
				if err != nil || !available || len(edges) != 1 || edges[0].To != "host:online-0" {
					t.Fatalf("coalesced edge replacement: %v, available=%v, %v", edges, available, err)
				}
				reverse, err := store.GetReverseIndexCatalog(ctx, "tenant-a", 33)
				if err != nil {
					t.Fatal(err)
				}
				lookup.ReverseCatalog = &reverse
				edges, available, err = lookup.InEdges(ctx, "host:app-01", nil)
				if err != nil || !available || len(edges) != 0 {
					t.Fatalf("old reverse edge retained: %v, available=%v, %v", edges, available, err)
				}
				edges, available, err = lookup.InEdges(ctx, "host:online-0", nil)
				if err != nil || !available || len(edges) != 1 {
					t.Fatalf("new reverse edge missing: %v, available=%v, %v", edges, available, err)
				}

			})
		}
	}
}

func TestLocalIngestByteBudgetFallsBackAfterPublishing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	files := NewMemoryStore()
	store := NewTenantStore(files, "test")
	store.MaxMaintenanceBytes = 1
	if _, err := store.Commit(ctx, "tenant-a", indexMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	blocked := &blockOncePutStore{ObjectStore: files, substring: "/indexes/parquet/", paused: make(chan struct{}), resume: make(chan struct{})}
	resume := sync.OnceFunc(func() { close(blocked.resume) })
	t.Cleanup(resume)
	counted := newIngestBatchCountingStore(blocked)
	store.Objects = counted
	done := make(chan error, 1)
	go func() { _, err := store.Ingest(ctx, "tenant-a", ingestEntityRequest("bytes", "host:new")); done <- err }()
	select {
	case <-blocked.paused:
	case <-ctx.Done():
		t.Fatal("index fallback did not start")
	}
	select {
	case err := <-done:
		t.Fatalf("oversized update escaped asynchronously: %v", err)
	default:
	}
	manifest, _, err := store.getManifest(ctx, "tenant-a")
	if err != nil || manifest.Version != 2 {
		t.Fatalf("commit not published before waiting: %v %v", manifest, err)
	}
	unlock, err := store.lockTenantForeground(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	unlock()
	queued := make(chan error, 3)
	for revision, id := range []string{"host:queued-a", "host:queued-b", "host:queued-a"} {
		request := ingestEntityRequest(fmt.Sprintf("queued-%d", revision), id)
		request.Items[0].Entity.Fields["revision"] = revision
		go func() {
			_, err := store.Ingest(ctx, "tenant-a", request)
			queued <- err
		}()
		for {
			manifest, err := store.CurrentManifest(ctx, "tenant-a")
			if err != nil {
				t.Fatal(err)
			}
			if manifest.Version == int64(3+revision) {
				break
			}
			if ctx.Err() != nil {
				t.Fatal("queued commit did not publish")
			}
			time.Sleep(time.Millisecond)
		}
	}
	select {
	case err := <-queued:
		t.Fatalf("queued caller returned before index publication: %v", err)
	default:
	}
	resume()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if err := <-queued; err != nil {
			t.Fatal(err)
		}
	}
	if got := counted.count(store.indexCatalogKey("tenant-a")); got != 2 {
		t.Fatalf("catalog publications = %d, want active update plus merged tail", got)
	}
	catalog, err := store.GetIndexCatalog(ctx, "tenant-a")
	if err != nil || catalog.Version != 5 {
		t.Fatalf("merged catalog version = %d, error = %v", catalog.Version, err)
	}
	lookup := &PersistedIndexLookup{Store: store, TenantID: "tenant-a", Version: catalog.Version, Catalog: catalog}
	for _, id := range []string{"host:new", "host:queued-a", "host:queued-b"} {
		entity, ok, err := lookup.GetEntity(ctx, id, nil)
		if err != nil || !ok || (id == "host:queued-a" && entity.Fields["revision"] != float64(2)) {
			t.Fatalf("merged entity %s: %#v, available=%v error=%v", id, entity, ok, err)
		}
	}
}

func TestLocalIngestBoundsBackgroundIndexWorkAcrossTenants(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	files := NewMemoryStore()
	store := NewTenantStore(files, "test")
	store.WriteEntityRecords = false
	var objects ObjectStore = files
	blocked := make([]*blockOncePutStore, maxBackgroundIndexUpdates+2)
	resumes := make([]func(), len(blocked))
	for i := range blocked {
		tenant := fmt.Sprintf("tenant-%d", i)
		if _, err := store.Commit(ctx, tenant, indexMutations(), CommitOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.RebuildIndexes(ctx, tenant); err != nil {
			t.Fatal(err)
		}
		blocked[i] = &blockOncePutStore{ObjectStore: objects, substring: "/tenants/" + tenant + "/indexes/parquet/", paused: make(chan struct{}), resume: make(chan struct{})}
		objects = blocked[i]
		resumes[i] = sync.OnceFunc(func() { close(blocked[i].resume) })
		t.Cleanup(resumes[i])
	}
	store.Objects = objects
	for i := 0; i < maxBackgroundIndexUpdates; i++ {
		if _, err := store.Ingest(ctx, fmt.Sprintf("tenant-%d", i), ingestEntityRequest("batch", "host:new")); err != nil {
			t.Fatal(err)
		}
		if i < 2 {
			select {
			case <-blocked[i].paused:
			case <-ctx.Done():
				t.Fatal("background index did not start")
			}
		}
	}
	// A durable WAL publication may queue a compact target while the direct
	// ingest below must still respect the normal background limit.
	walTenant := fmt.Sprintf("tenant-%d", maxBackgroundIndexUpdates+1)
	results, err := store.IngestDurableBatch(ctx, walTenant, []IngestBatchEntry{{Request: ingestEntityRequest("durable", "host:wal")}})
	if err != nil || len(results) != 1 || results[0].Version != 2 {
		t.Fatalf("deferred WAL result=%+v err=%v", results, err)
	}
	resumes[maxBackgroundIndexUpdates+1]()
	tenant := fmt.Sprintf("tenant-%d", maxBackgroundIndexUpdates)
	completed := make(chan error, 1)
	go func() {
		_, err := store.Ingest(ctx, tenant, ingestEntityRequest("batch", "host:new"))
		completed <- err
	}()
	for {
		manifest, _, err := store.getManifest(ctx, tenant)
		if err == nil && manifest.Version == 2 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("foreground fallback did not publish")
		case <-time.After(time.Millisecond):
		}
	}
	select {
	case err := <-completed:
		t.Fatalf("ingest escaped background limit before finishing indexes: %v", err)
	default:
	}
	// Capacity pressure must not hold the publication lock while indexing.
	unlock, err := store.lockTenantForeground(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	unlock()
	for i := 0; i < maxBackgroundIndexUpdates; i++ {
		resumes[i]()
	}
	select {
	case <-blocked[maxBackgroundIndexUpdates].paused:
	case <-ctx.Done():
		t.Fatal("foreground fallback did not resume after capacity release")
	}
	resumes[maxBackgroundIndexUpdates]()
	select {
	case err := <-completed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("foreground fallback did not finish")
	}
	select {
	case <-blocked[maxBackgroundIndexUpdates+1].paused:
	case <-ctx.Done():
		t.Fatal("deferred WAL target never reached index publication")
	}
	store.StopBackground()
}

func TestIngestDurableBatchIsolatesBadRequestAndContinues(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	bad := IngestRequest{
		Source:      "agent",
		CollectorID: "collector-a",
		BatchID:     "bad",
		Items: []IngestItem{{
			Edge: &graph.Edge{Type: "runs_on", From: "service:missing", To: "host:missing"},
		}},
	}
	results, err := store.IngestDurableBatch(context.Background(), "tenant-a", []IngestBatchEntry{
		{Request: bad},
		{Request: ingestEntityRequest("good", "host:1")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if results[0].Applied != 0 || results[0].Failed != 1 || results[1].Version != 1 {
		t.Fatalf("results = %#v", results)
	}
	loaded, manifest, err := store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Version != 1 {
		t.Fatalf("manifest version = %d, want 1", manifest.Version)
	}
	if _, ok := loaded.GetEntity("host:1"); !ok {
		t.Fatal("valid request after bad request was not applied")
	}
}

func TestIngestDurableBatchExpectedVersionCohortPublishesAllInWALOrder(t *testing.T) {
	objects := newIngestBatchCountingStore(NewMemoryStore())
	store := NewTenantStore(objects, "test")
	if _, err := store.InitTenant(context.Background(), "tenant-a"); err != nil {
		t.Fatal(err)
	}
	objects.reset()
	expected := int64(0)
	var stats IngestBatchStats
	results, err := store.IngestDurableBatchWithHooks(context.Background(), "tenant-a", []IngestBatchEntry{
		{Request: IngestRequest{
			Source:          "agent",
			CollectorID:     "collector-a",
			BatchID:         "cas-batch-1",
			ExpectedVersion: &expected,
			Items: []IngestItem{
				{ExternalID: "shared", Entity: &graph.Entity{ID: "host:shared", Kind: "host", Fields: graph.Fields{"name": "first", "sequence": 1}}},
				{ExternalID: "host-1", Entity: &graph.Entity{ID: "host:1", Kind: "host", Fields: graph.Fields{"name": "one"}}},
			},
		}},
		{Request: IngestRequest{
			Source:          "agent",
			CollectorID:     "collector-a",
			BatchID:         "cas-batch-2",
			ExpectedVersion: &expected,
			Items: []IngestItem{
				{ExternalID: "shared", Entity: &graph.Entity{ID: "host:shared", Kind: "host", Fields: graph.Fields{"name": "second", "sequence": 2}}},
				{ExternalID: "host-2", Entity: &graph.Entity{ID: "host:2", Kind: "host", Fields: graph.Fields{"name": "two"}}},
			},
		}},
	}, IngestBatchHooks{
		Stats: func(got IngestBatchStats) { stats = got },
	})
	if err != nil {
		t.Fatalf("batch ingest: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("results = %#v, want two results", results)
	}
	if results[0].Applied != 2 || results[0].Failed != 0 || results[0].Version != 1 || results[0].ErrorCode != "" {
		t.Fatalf("first result = %#v, want version 1 success", results[0])
	}
	if results[1].Applied != 2 || results[1].Failed != 0 || results[1].Version != 2 || results[1].ErrorCode != "" {
		t.Fatalf("second result = %#v, want version 2 success", results[1])
	}
	if stats.LogicalCommits != 2 || stats.CASMerged != 2 || stats.Fallback || stats.Segments != 1 || stats.ManifestPublishes != 1 {
		t.Fatalf("batch stats = %#v, want two merged commits, one segment and one manifest", stats)
	}
	if puts := objects.count(store.manifestKey("tenant-a")); puts != 1 {
		t.Fatalf("manifest PUTs = %d, want 1", puts)
	}
	if puts := objects.countPrefix(store.commitSegmentPrefix("tenant-a")); puts != 1 {
		t.Fatalf("segment PUTs = %d, want 1", puts)
	}
	loaded, manifest, err := store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("load after batch: %v", err)
	}
	if manifest.Version != 2 || loaded.Version != 2 || len(manifest.CommitSegments) != 1 || manifest.CommitSegments[0].Count != 2 {
		t.Fatalf("graph/manifest = %d/%#v, want two-version segment", loaded.Version, manifest)
	}
	for _, id := range []string{"host:shared", "host:1", "host:2"} {
		if _, ok := loaded.GetEntity(id); !ok {
			t.Fatalf("entity %q was not published", id)
		}
	}
	shared, ok := loaded.GetEntity("host:shared")
	if !ok || shared.Fields["name"] != "second" || shared.Fields["sequence"] != float64(2) {
		t.Fatalf("shared entity = %#v, want second WAL value", shared)
	}
}

func TestIngestDurableBatchCASCohortPreconditionFailureUsesCommonBase(t *testing.T) {
	objects := newIngestBatchCountingStore(NewMemoryStore())
	store := NewTenantStore(objects, "test")
	if _, err := store.InitTenant(context.Background(), "tenant-a"); err != nil {
		t.Fatal(err)
	}
	objects.reset()
	expected := int64(0)
	var stats IngestBatchStats
	results, err := store.IngestDurableBatchWithHooks(context.Background(), "tenant-a", []IngestBatchEntry{
		{Request: IngestRequest{
			Source: "agent", CollectorID: "collector-a", BatchID: "cas-precondition-pass-1", ExpectedVersion: &expected,
			Items: []IngestItem{{ExternalID: "shared", Entity: &graph.Entity{ID: "host:shared", Kind: "host", Fields: graph.Fields{"state": "ready"}}}},
		}},
		{Request: IngestRequest{
			Source: "agent", CollectorID: "collector-a", BatchID: "cas-precondition-fail", ExpectedVersion: &expected,
			Preconditions: []IngestPrecondition{{ResourceType: "entity", ID: "host:shared", Field: "state", Op: "eq", Value: "blocked"}},
			Items:         []IngestItem{{ExternalID: "failed", Entity: &graph.Entity{ID: "host:failed", Kind: "host"}}},
		}},
		{Request: IngestRequest{
			Source: "agent", CollectorID: "collector-a", BatchID: "cas-precondition-pass-2", ExpectedVersion: &expected,
			Preconditions: []IngestPrecondition{{ResourceType: "entity", ID: "host:shared", Field: "state", Op: "not_exists"}},
			Items:         []IngestItem{{ExternalID: "third", Entity: &graph.Entity{ID: "host:third", Kind: "host"}}},
		}},
	}, IngestBatchHooks{
		Stats: func(got IngestBatchStats) { stats = got },
	})
	if err != nil {
		t.Fatalf("batch ingest: %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("results = %#v, want three results", results)
	}
	if results[0].Applied != 1 || results[0].Failed != 0 || results[0].Version != 1 {
		t.Fatalf("first result = %#v, want version 1 success", results[0])
	}
	if results[1].Applied != 0 || results[1].Failed != 1 || results[1].Version != 0 || results[1].ErrorCode != IngestErrorPreconditionFailed {
		t.Fatalf("failed precondition result = %#v", results[1])
	}
	if len(results[1].Failures) != 1 || len(results[1].Conflicts) != 1 || !strings.Contains(results[1].Failures[0].Error, "condition 0") {
		t.Fatalf("failed precondition details = %#v", results[1])
	}
	if results[2].Applied != 1 || results[2].Failed != 0 || results[2].Version != 2 {
		t.Fatalf("third result = %#v, want version 2 success from common base", results[2])
	}
	if stats.LogicalCommits != 2 || stats.CASMerged != 2 || stats.Fallback || stats.Segments != 1 || stats.ManifestPublishes != 1 {
		t.Fatalf("batch stats = %#v, want two accepted CAS commits", stats)
	}
	if puts := objects.count(store.manifestKey("tenant-a")); puts != 1 {
		t.Fatalf("manifest PUTs = %d, want 1", puts)
	}
	if puts := objects.countPrefix(store.commitSegmentPrefix("tenant-a")); puts != 1 {
		t.Fatalf("segment PUTs = %d, want 1", puts)
	}
	loaded, manifest, err := store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("load after batch: %v", err)
	}
	if manifest.Version != 2 || loaded.Version != 2 {
		t.Fatalf("graph/manifest version = %d/%d, want 2", loaded.Version, manifest.Version)
	}
	for _, id := range []string{"host:shared", "host:third"} {
		if _, ok := loaded.GetEntity(id); !ok {
			t.Fatalf("entity %q was not published", id)
		}
	}
	if _, ok := loaded.GetEntity("host:failed"); ok {
		t.Fatal("failed precondition request was published")
	}
}

func TestIngestDurableBatchExpiredCASCohortFailsAllWithoutPublication(t *testing.T) {
	objects := newIngestBatchCountingStore(NewMemoryStore())
	store := NewTenantStore(objects, "test")
	if _, err := store.InitTenant(context.Background(), "tenant-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(context.Background(), "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:seed", Kind: "host", Fields: graph.Fields{"state": "seed"}}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	objects.reset()
	expected := int64(0)
	var stats IngestBatchStats
	results, err := store.IngestDurableBatchWithHooks(context.Background(), "tenant-a", []IngestBatchEntry{
		{Request: IngestRequest{
			Source: "agent", CollectorID: "collector-a", BatchID: "cas-expired-1", ExpectedVersion: &expected,
			Items: []IngestItem{{ExternalID: "expired-1", Entity: &graph.Entity{ID: "host:expired-1", Kind: "host"}}},
		}},
		{Request: IngestRequest{
			Source: "agent", CollectorID: "collector-a", BatchID: "cas-expired-2", ExpectedVersion: &expected,
			Items: []IngestItem{{ExternalID: "expired-2", Entity: &graph.Entity{ID: "host:expired-2", Kind: "host"}}},
		}},
	}, IngestBatchHooks{
		Stats: func(got IngestBatchStats) { stats = got },
	})
	if err != nil {
		t.Fatalf("expired cohort ingest: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("results = %#v, want two results", results)
	}
	for index, result := range results {
		if result.Applied != 0 || result.Failed != 1 || result.Version != 0 || result.ErrorCode != IngestErrorVersionConflict {
			t.Fatalf("expired result %d = %#v, want version conflict", index, result)
		}
		if len(result.Failures) != 1 || !strings.Contains(result.Failures[0].Error, "expected version 0, current version 1") {
			t.Fatalf("expired result %d failures = %#v", index, result.Failures)
		}
		if len(result.Conflicts) != 1 || !strings.Contains(result.Conflicts[0].Message, "expected version 0, current version 1") {
			t.Fatalf("expired result %d conflicts = %#v", index, result.Conflicts)
		}
	}
	if stats.LogicalCommits != 0 || stats.CASMerged != 0 || stats.Fallback || stats.Segments != 0 || stats.ManifestPublishes != 0 {
		t.Fatalf("expired cohort stats = %#v, want zero publication", stats)
	}
	if puts := objects.count(store.manifestKey("tenant-a")); puts != 0 {
		t.Fatalf("manifest PUTs after expired cohort = %d, want 0", puts)
	}
	if puts := objects.countPrefix(store.commitSegmentPrefix("tenant-a")); puts != 0 {
		t.Fatalf("segment PUTs after expired cohort = %d, want 0", puts)
	}
	loaded, manifest, err := store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("load after expired cohort: %v", err)
	}
	if manifest.Version != 1 || loaded.Version != 1 {
		t.Fatalf("graph/manifest version = %d/%d, want seed version 1", loaded.Version, manifest.Version)
	}
	for _, id := range []string{"host:expired-1", "host:expired-2"} {
		if _, ok := loaded.GetEntity(id); ok {
			t.Fatalf("expired entity %q was published", id)
		}
	}
}

func TestIngestDurableBatchCASCohortFallbackKeepsPrevalidatedExpectedVersion(t *testing.T) {
	objects := newIngestBatchCountingStore(NewMemoryStore())
	store := NewTenantStore(objects, "test")
	if _, err := store.InitTenant(context.Background(), "tenant-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(context.Background(), "tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:shared", Kind: "host", Source: "agent", ExternalID: "shared", Fields: graph.Fields{"name": "stable"}}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	objects.reset()
	expected := int64(1)
	var stats IngestBatchStats
	results, err := store.IngestDurableBatchWithHooks(context.Background(), "tenant-a", []IngestBatchEntry{
		{Request: IngestRequest{
			Source: "agent", CollectorID: "collector-a", BatchID: "cas-fallback-noop", ExpectedVersion: &expected,
			Items: []IngestItem{{ExternalID: "shared", Entity: &graph.Entity{ID: "host:shared", Kind: "host", Fields: graph.Fields{"name": "stable"}}}},
		}},
		{Request: IngestRequest{
			Source: "agent", CollectorID: "collector-a", BatchID: "cas-fallback-next", ExpectedVersion: &expected,
			Items: []IngestItem{{ExternalID: "next", Entity: &graph.Entity{ID: "host:next", Kind: "host", Fields: graph.Fields{"name": "next"}}}},
		}},
	}, IngestBatchHooks{
		Stats: func(got IngestBatchStats) { stats = got },
	})
	if err != nil {
		t.Fatalf("fallback cohort ingest: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("results = %#v, want two results", results)
	}
	if results[0].Applied != 1 || results[0].Failed != 0 || results[0].Version != 1 || !results[0].Skipped || results[0].SkipReason != IngestSkipReasonLogicalNoop {
		t.Fatalf("logical-noop result = %#v", results[0])
	}
	if results[1].Applied != 1 || results[1].Failed != 0 || results[1].Version != 2 || results[1].ErrorCode != "" {
		t.Fatalf("post-fallback result = %#v, want version 2 success", results[1])
	}
	if stats.LogicalCommits != 1 || stats.CASMerged != 1 || !stats.Fallback || stats.Segments != 1 || stats.ManifestPublishes != 1 {
		t.Fatalf("fallback cohort stats = %#v, want isolated fallback with one commit", stats)
	}
	if puts := objects.count(store.manifestKey("tenant-a")); puts != 1 {
		t.Fatalf("manifest PUTs after fallback = %d, want 1", puts)
	}
	if puts := objects.countPrefix(store.commitSegmentPrefix("tenant-a")); puts != 1 {
		t.Fatalf("segment PUTs after fallback = %d, want 1", puts)
	}
	loaded, manifest, err := store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("load after fallback cohort: %v", err)
	}
	if manifest.Version != 2 || loaded.Version != 2 {
		t.Fatalf("graph/manifest version = %d/%d, want 2", loaded.Version, manifest.Version)
	}
	if _, ok := loaded.GetEntity("host:next"); !ok {
		t.Fatal("post-fallback request was not published")
	}
}

func TestIngestDurableBatchCASCohortPreservesWALGroupsAroundAtomicBarrier(t *testing.T) {
	objects := newIngestBatchCountingStore(NewMemoryStore())
	store := NewTenantStore(objects, "test")
	if _, err := store.InitTenant(context.Background(), "tenant-a"); err != nil {
		t.Fatal(err)
	}
	objects.reset()
	expected := int64(0)
	var stats IngestBatchStats
	results, err := store.IngestDurableBatchWithHooks(context.Background(), "tenant-a", []IngestBatchEntry{
		{Request: IngestRequest{
			Source: "agent", CollectorID: "collector-a", BatchID: "cas-group-1", ExpectedVersion: &expected,
			Items: []IngestItem{{ExternalID: "group-1", Entity: &graph.Entity{ID: "host:group-1", Kind: "host"}}},
		}},
		{Request: IngestRequest{
			Source: "agent", CollectorID: "collector-a", BatchID: "cas-group-2", ExpectedVersion: &expected,
			Items: []IngestItem{{ExternalID: "group-2", Entity: &graph.Entity{ID: "host:group-2", Kind: "host"}}},
		}},
		{Request: IngestRequest{
			Source: "agent", CollectorID: "collector-a", BatchID: "atomic-barrier", FailureMode: IngestFailureModeAtomic,
			Items: []IngestItem{{ExternalID: "atomic", Entity: &graph.Entity{ID: "host:atomic", Kind: "host"}}},
		}},
		{Request: IngestRequest{
			Source: "agent", CollectorID: "collector-a", BatchID: "ordinary-after-barrier",
			Items: []IngestItem{{ExternalID: "ordinary", Entity: &graph.Entity{ID: "host:ordinary", Kind: "host"}}},
		}},
	}, IngestBatchHooks{
		Stats: func(got IngestBatchStats) { stats = got },
	})
	if err != nil {
		t.Fatalf("mixed batch ingest: %v", err)
	}
	if len(results) != 4 {
		t.Fatalf("results = %#v, want four results", results)
	}
	for index, result := range results {
		if result.Applied != 1 || result.Failed != 0 || result.Version != int64(index+1) || result.ErrorCode != "" {
			t.Fatalf("result %d = %#v, want successful version %d", index, result, index+1)
		}
	}
	if stats.LogicalCommits != 4 || stats.CASMerged != 2 || stats.Segments != 1 || stats.ManifestPublishes != 1 {
		t.Fatalf("mixed batch stats = %#v, want cohort plus isolated groups in one publish", stats)
	}
	if puts := objects.count(store.manifestKey("tenant-a")); puts != 1 {
		t.Fatalf("manifest PUTs = %d, want 1", puts)
	}
	if puts := objects.countPrefix(store.commitSegmentPrefix("tenant-a")); puts != 1 {
		t.Fatalf("segment PUTs = %d, want 1", puts)
	}
	loaded, manifest, err := store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("load after mixed batch: %v", err)
	}
	if manifest.Version != 4 || loaded.Version != 4 {
		t.Fatalf("graph/manifest version = %d/%d, want 4", loaded.Version, manifest.Version)
	}
	for _, id := range []string{"host:group-1", "host:group-2", "host:atomic", "host:ordinary"} {
		if _, ok := loaded.GetEntity(id); !ok {
			t.Fatalf("entity %q was not published", id)
		}
	}
}

func BenchmarkIngestCASCohortApply(b *testing.B) {
	for _, test := range []struct {
		name     string
		requests int
	}{
		{name: "N=2", requests: 2},
		{name: "N=8", requests: 8},
	} {
		for _, mode := range []string{"cohort", "sequential"} {
			b.Run(test.name+"/"+mode, func(b *testing.B) {
				ctx := context.Background()
				store := NewTenantStore(NewMemoryStore(), "bench-cas")
				if _, err := store.InitTenant(ctx, "tenant-a"); err != nil {
					b.Fatal(err)
				}

				expected := int64(0)
				warmup := make([]IngestBatchEntry, test.requests)
				for requestIndex := range test.requests {
					request := benchmarkIngestRequest(-1, requestIndex)
					request.ExpectedVersion = &expected
					warmup[requestIndex].Request = request
				}
				if _, err := store.IngestDurableBatch(ctx, "tenant-a", warmup); err != nil {
					b.Fatal(err)
				}
				expected = int64(test.requests)

				b.ReportAllocs()
				b.ReportMetric(float64(test.requests), "requests/op")
				b.ResetTimer()
				for iteration := range b.N {
					if mode == "cohort" {
						entries := make([]IngestBatchEntry, test.requests)
						for requestIndex := range test.requests {
							request := benchmarkIngestRequest(iteration, requestIndex)
							request.ExpectedVersion = &expected
							entries[requestIndex].Request = request
						}
						if _, err := store.IngestDurableBatch(ctx, "tenant-a", entries); err != nil {
							b.Fatal(err)
						}
						expected += int64(test.requests)
						continue
					}

					for requestIndex := range test.requests {
						request := benchmarkIngestRequest(iteration, requestIndex)
						request.ExpectedVersion = &expected
						if _, err := store.IngestDurableBatch(ctx, "tenant-a", []IngestBatchEntry{{Request: request}}); err != nil {
							b.Fatal(err)
						}
						expected++
					}
				}
			})
		}
	}
}

func TestIngestDurableBatchAtomicInvalidRequestDoesNotPublish(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	results, err := store.IngestDurableBatch(context.Background(), "tenant-a", []IngestBatchEntry{{
		Request: IngestRequest{
			Source:      "agent",
			CollectorID: "collector-a",
			BatchID:     "atomic-batch-invalid",
			FailureMode: IngestFailureModeAtomic,
			Items: []IngestItem{
				{ExternalID: "valid", Entity: &graph.Entity{ID: "host:valid", Kind: "host"}},
				{ExternalID: "invalid"},
			},
		},
	}})
	if err != nil {
		t.Fatalf("atomic batch ingest: %v", err)
	}
	if len(results) != 1 || results[0].Applied != 0 || results[0].Failed != 2 || results[0].Version != 0 || results[0].ErrorCode != IngestErrorAtomicValidation {
		t.Fatalf("result = %#v, want whole request rejected", results)
	}
	loaded, manifest, err := store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("load after atomic batch rejection: %v", err)
	}
	if manifest.Version != 0 || loaded.Version != 0 {
		t.Fatalf("graph/manifest version = %d/%d, want 0", loaded.Version, manifest.Version)
	}
	if _, ok := loaded.GetEntity("host:valid"); ok {
		t.Fatal("valid item from rejected atomic batch was published")
	}
}

func TestIngestDurableBatchAtomicSuppressionDoesNotPublish(t *testing.T) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "test")
	if _, err := store.PutSourcePolicy(ctx, "tenant-a", graph.SourcePolicy{
		DefaultPriority: 0,
		Sources: []graph.SourcePolicyItem{
			{Name: "manual", Priority: 1000},
			{Name: "agent", Priority: 100},
		},
	}); err != nil {
		t.Fatalf("put source policy: %v", err)
	}
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{
		ID: "host:1", Kind: "host", Source: "manual", Fields: graph.Fields{"owner": "platform"},
	}}}, CommitOptions{}); err != nil {
		t.Fatalf("seed manual entity: %v", err)
	}

	results, err := store.IngestDurableBatch(ctx, "tenant-a", []IngestBatchEntry{{
		Request: IngestRequest{
			Source:      "agent",
			CollectorID: "collector-a",
			BatchID:     "atomic-batch-suppressed",
			FailureMode: IngestFailureModeAtomic,
			Items: []IngestItem{
				{ExternalID: "host-1", Entity: &graph.Entity{ID: "host:1", Kind: "host", Fields: graph.Fields{"owner": "collector"}}},
				{ExternalID: "host-2", Entity: &graph.Entity{ID: "host:2", Kind: "host", Fields: graph.Fields{"owner": "collector"}}},
			},
		},
	}})
	if err != nil {
		t.Fatalf("atomic suppressed batch ingest: %v", err)
	}
	if len(results) != 1 || results[0].Applied != 0 || results[0].Failed != 2 || results[0].Version != 0 || results[0].ErrorCode != IngestErrorAtomicSuppressed {
		t.Fatalf("result = %#v, want whole request rejected on suppression", results)
	}
	loaded, manifest, err := store.Load(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("load after atomic suppression: %v", err)
	}
	if manifest.Version != 1 || loaded.Version != 1 {
		t.Fatalf("graph/manifest version = %d/%d, want unchanged seed version 1", loaded.Version, manifest.Version)
	}
	entity, ok := loaded.GetEntity("host:1")
	if !ok || entity.Fields["owner"] != "platform" {
		t.Fatalf("seed entity after rejection = %#v, want owner platform", entity)
	}
	if _, ok := loaded.GetEntity("host:2"); ok {
		t.Fatal("independent valid item from rejected atomic request was published")
	}
}

func TestIngestDurableBatchDuplicateContentDoesNotConsumeVersion(t *testing.T) {
	store := NewTenantStore(NewMemoryStore(), "test")
	first := ingestEntityRequest("batch-1", "host:1")
	second := ingestEntityRequest("batch-2", "host:1")
	results, err := store.IngestDurableBatch(context.Background(), "tenant-a", []IngestBatchEntry{
		{Request: first, AcceptedAt: time.Unix(1, 0).UTC()},
		{Request: second, AcceptedAt: time.Unix(2, 0).UTC()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if results[0].Version != 1 || results[1].Version != 1 || !results[1].Skipped || results[1].SkipReason != IngestSkipReasonLogicalNoop {
		t.Fatalf("results = %#v", results)
	}
	manifest, err := store.CurrentManifest(context.Background(), "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Version != 1 || len(manifest.CommitSegments) != 1 || manifest.CommitSegments[0].Count != 1 {
		t.Fatalf("manifest = %#v", manifest)
	}
}

func TestIngestDurableBatchRejectsProjectedCommitTailOverflow(t *testing.T) {
	objects := NewMemoryStore()
	store := NewTenantStore(objects, "test")
	store.Backpressure = NewWritePressure(BackpressureConfig{MaxCommitTail: 1})
	_, err := store.IngestDurableBatch(context.Background(), "tenant-a", []IngestBatchEntry{
		{Request: ingestEntityRequest("batch-1", "host:1")},
		{Request: ingestEntityRequest("batch-2", "host:2")},
	})
	assertBackpressureReason(t, err, "commit_tail_too_long")
	manifest, err := store.CurrentManifest(context.Background(), "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Version != 0 || len(manifest.CommitSegments) != 0 {
		t.Fatalf("manifest after rejected flush = %#v", manifest)
	}
}

func TestPreparedIngestFinalizesAfterTenantDisabled(t *testing.T) {
	ctx := t.Context()
	objects := &failIngestRecordOnceStore{ObjectStore: NewMemoryStore()}
	store := NewTenantStore(objects, "test")
	tenant := "tenant-a"
	request := ingestEntityRequest("prepared", "host:prepared")
	entry := IngestBatchEntry{Request: request, AcceptedAt: time.Now().UTC()}
	objects.failKey = store.ingestBatchKey(tenant, request.Source, request.CollectorID, request.BatchID)
	_, err := store.IngestDurableBatchWithHooks(ctx, tenant, []IngestBatchEntry{entry}, IngestBatchHooks{
		Prepared: func(_ context.Context, plans []*IngestPreparedRequest) error {
			entry.Prepared = plans[0]
			return nil
		},
	})
	if err == nil || entry.Prepared == nil {
		t.Fatalf("expected a durable prepared plan and incomplete metadata, got %v", err)
	}
	if _, err := store.SetTenantStatus(ctx, tenant, TenantStatusDisabled); err != nil {
		t.Fatal(err)
	}
	result, err := store.ResolveIngestFailure(ctx, tenant, entry, failedIngestResult(request, ErrTenantDisabled), time.Now().UTC())
	if err != nil || result.Applied != 1 || result.Failed != 0 || result.Version != 1 {
		t.Fatalf("resolved ingest result = %+v, %v", result, err)
	}
	record, err := store.GetIngestBatch(ctx, tenant, request.Source, request.CollectorID, request.BatchID)
	if err != nil || record.Result.Applied != 1 || record.Result.Failed != 0 || record.Result.Version != 1 {
		t.Fatalf("stored ingest receipt = %+v, %v", record, err)
	}
}

func TestIngestDurableBatchMetadataRetryDoesNotRepublishManifest(t *testing.T) {
	for _, mode := range []string{"standalone", "grouped", "lost response", "partial migration", "derived", "checkpoint exists", "alias", "collectors"} {
		t.Run(mode, func(t *testing.T) { testPreparedMetadataRetry(t, mode) })
	}
}

func testPreparedMetadataRetry(t *testing.T, mode string) {
	base := NewMemoryStore()
	objects := &failIngestRecordOnceStore{ObjectStore: base}
	var store *TenantStore
	var afterPut *afterReceiptPutStore
	switch mode {
	case "standalone":
		store = NewTenantStore(objects, "test")
	case "grouped", "partial migration", "derived", "checkpoint exists", "alias", "collectors":
		store = newS3IngestTestWriter(t, objects)
		store.MaterializeCollectorStatus = mode != "derived"
	case "lost response":
		afterPut = &afterReceiptPutStore{ObjectStore: base, afterPut: func() error { return context.DeadlineExceeded }}
		store = newS3IngestTestWriter(t, afterPut)
	}
	first := ingestEntityRequest("batch-1", "host:1")
	second := ingestEntityRequest("batch-2", "host:2")
	first.Cursor, second.Cursor = "cursor-one", "cursor-two"
	if mode == "alias" || mode == "collectors" {
		first.IdempotencyKey, second.IdempotencyKey = "key-first", "key-second"
	}
	if mode == "collectors" {
		second.CollectorID = "collector-b"
		second.BatchID, second.IdempotencyKey = first.BatchID, first.IdempotencyKey
	}
	if mode == "checkpoint exists" {
		if _, err := store.GetCollectorStatus(t.Context(), "tenant-a", first.Source, first.CollectorID); err != nil {
			t.Fatal(err)
		}
	}
	objects.failKey = store.ingestBatchKey("tenant-a", first.Source, first.CollectorID, first.BatchID)
	if afterPut != nil {
		afterPut.trigger = objects.failKey
	}
	entries := []IngestBatchEntry{{Request: first}, {Request: second}}
	var plans []*IngestPreparedRequest
	results, err := store.IngestDurableBatchWithHooks(
		context.Background(),
		"tenant-a",
		entries,
		IngestBatchHooks{
			Prepared: func(_ context.Context, prepared []*IngestPreparedRequest) error {
				plans = prepared
				return nil
			},
		},
	)
	if err == nil || results[0].Version != 1 || results[1].Version != 2 {
		t.Fatalf("first flush results/err = %#v / %v", results, err)
	}
	if len(plans) != len(entries) || plans[0] == nil || plans[1] == nil {
		t.Fatalf("prepared plans = %#v", plans)
	}
	if mode == "collectors" {
		for _, r := range []IngestRequest{first, second} {
			status, meta, err := store.loadCollectorStatusWithMeta(t.Context(), "tenant-a", r.Source, r.CollectorID)
			if err != nil || (r.CollectorID == first.CollectorID && status.AppliedTotal != 0) ||
				(r.CollectorID == second.CollectorID && (!meta.Exists || status.AppliedTotal != 1 || status.LastVersion != 2)) {
				t.Fatalf("partial publication for %s: %+v %v", r.CollectorID, status, err)
			}
		}
	}
	if mode == "partial migration" || mode == "derived" {
		partial, err := store.GetCollectorStatus(t.Context(), "tenant-a", first.Source, first.CollectorID)
		if err != nil || partial.AppliedTotal != 1 || partial.LastVersion != 2 {
			t.Fatalf("partial checkpoint: %+v %v", partial, err)
		}
	}
	for index := range entries {
		entries[index].Prepared = plans[index]
	}
	results, err = store.IngestDurableBatch(context.Background(), "tenant-a", entries)
	if err != nil {
		t.Fatal(err)
	}
	if results[0].Version != 1 || results[1].Version != 2 {
		t.Fatalf("retry results = %#v", results)
	}
	manifest, err := store.CurrentManifest(context.Background(), "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Version != 2 || len(manifest.CommitSegments) != 1 {
		t.Fatalf("manifest = %#v", manifest)
	}
	for i, entry := range entries {
		r := entry.Request
		record, err := store.GetIngestBatch(t.Context(), "tenant-a", r.Source, r.CollectorID, r.BatchID)
		if err != nil || record.Result.Applied != 1 || record.Result.Version != int64(i+1) {
			t.Fatalf("receipt %d: %+v %v", i, record.Result, err)
		}
		if mode == "alias" || mode == "collectors" {
			key := store.ingestIdempotencyKey("tenant-a", r.Source, r.CollectorID, r.IdempotencyKey)
			alias, _, err := store.loadIngestRecordWithMeta(t.Context(), key)
			if err != nil || !ingestRecordSameResult(alias, record) {
				t.Fatalf("alias %d after repair: %+v %v", i, alias.Result, err)
			}
		}
	}
	check := func(reader *TenantStore) {
		t.Helper()
		if mode == "collectors" {
			for i, r := range []IngestRequest{first, second} {
				status, err := reader.GetCollectorStatus(t.Context(), "tenant-a", r.Source, r.CollectorID)
				if err != nil || status.AppliedTotal != 1 || status.LastCursor != r.Cursor || status.LastVersion != int64(i+1) {
					t.Fatalf("repaired %s: %+v %v", r.CollectorID, status, err)
				}
			}
			return
		}
		status, err := reader.GetCollectorStatus(t.Context(), "tenant-a", first.Source, first.CollectorID)
		if err != nil || status.AppliedTotal != 2 || status.LastVersion != 2 ||
			status.LastBatchID != second.BatchID || status.LastCursor != second.Cursor {
			t.Fatalf("checkpoint after partial retry: %+v %v", status, err)
		}
	}
	check(store)
	if _, err := store.IngestDurableBatch(t.Context(), "tenant-a", entries); err != nil {
		t.Fatal(err)
	}
	check(store)
	cold := NewTenantStore(base, "test")
	cold.MaterializeCollectorStatus = store.MaterializeCollectorStatus
	check(cold)
}

func TestIngestDurableBatchReplaysPreparedPlanAfterManifestFailure(t *testing.T) {
	base := NewMemoryStore()
	objects := &failIngestRecordOnceStore{ObjectStore: base}
	store := NewTenantStore(objects, "test")
	if _, err := store.InitTenant(context.Background(), "tenant-a"); err != nil {
		t.Fatal(err)
	}
	objects.failKey = store.manifestKey("tenant-a")
	entries := []IngestBatchEntry{
		{Request: ingestEntityRequest("batch-1", "host:1")},
		{Request: ingestEntityRequest("batch-2", "host:2")},
	}
	var plans []*IngestPreparedRequest
	results, err := store.IngestDurableBatchWithHooks(
		context.Background(),
		"tenant-a",
		entries,
		IngestBatchHooks{
			Prepared: func(_ context.Context, prepared []*IngestPreparedRequest) error {
				plans = prepared
				return nil
			},
		},
	)
	if err == nil {
		t.Fatalf("first flush unexpectedly succeeded: %#v", results)
	}
	for index := range entries {
		if plans[index] == nil {
			t.Fatalf("prepared plan %d is nil", index)
		}
		entries[index].Prepared = plans[index]
	}
	if plans[0].Result.Version != 1 || plans[1].Result.Version != 2 {
		t.Fatalf("prepared results = %#v", plans)
	}
	results, err = store.IngestDurableBatch(context.Background(), "tenant-a", entries)
	if err != nil {
		t.Fatal(err)
	}
	if results[0].Version != 1 || results[1].Version != 2 {
		t.Fatalf("retry results = %#v", results)
	}
	manifest, err := store.CurrentManifest(context.Background(), "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Version != 2 || len(manifest.CommitSegments) != 1 || manifest.CommitSegments[0].Count != 2 {
		t.Fatalf("manifest = %#v", manifest)
	}
	segments, err := base.List(context.Background(), store.commitSegmentPrefix("tenant-a"))
	if err != nil {
		t.Fatal(err)
	}
	if len(segments) != 1 {
		t.Fatalf("commit segment objects = %#v", segments)
	}
}

func TestIngestFirstBatchRetriesAfterManifestPublicationFailure(t *testing.T) {
	ctx := context.Background()
	objects := &failFirstNonemptyManifestStore{ObjectStore: NewMemoryStore()}
	store := NewTenantStore(objects, "test")
	objects.key = store.manifestKey("tenant-a")
	entries := []IngestBatchEntry{{Request: ingestEntityRequest("first", "host:1")}}
	_, err := store.IngestDurableBatchWithHooks(ctx, "tenant-a", entries, IngestBatchHooks{
		Prepared: func(_ context.Context, plans []*IngestPreparedRequest) error {
			entries[0].Prepared = plans[0]
			return nil
		},
	})
	if err == nil || !objects.failed || entries[0].Prepared == nil {
		t.Fatalf("expected failed publication of a prepared first batch: %v", err)
	}
	// Drop writer caches as a restart would. The segment is already durable;
	// the empty head must keep it distinguishable from a lost published graph.
	cold := NewTenantStore(objects, "test")
	cold.InstanceID = store.InstanceID
	results, err := cold.IngestDurableBatch(ctx, "tenant-a", entries)
	if err != nil || len(results) != 1 || results[0].Version != 1 {
		t.Fatalf("retry first prepared batch: %+v %v", results, err)
	}
	g, manifest, err := cold.Load(ctx, "tenant-a")
	if err != nil || manifest.Version != 1 || g.Entities.Len() != 1 {
		t.Fatalf("retried graph: manifest=%+v err=%v", manifest, err)
	}
}

type failFirstNonemptyManifestStore struct {
	ObjectStore
	key    string
	failed bool
}

func (s *failFirstNonemptyManifestStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	if key == s.key && !s.failed {
		manifest, err := decodeParquetManifest(ctx, data)
		if err != nil {
			return ObjectMeta{}, err
		}
		if manifest.Version > 0 {
			s.failed = true
			return ObjectMeta{}, errors.New("injected first manifest publication failure")
		}
	}
	return s.ObjectStore.PutConditional(ctx, key, data, condition)
}

func TestPreparedAliasRecoveryRetainsResultValidation(t *testing.T) {
	for _, damage := range []string{"none", "applied_count", "non_alias_conflict", "digest", "commit_version"} {
		t.Run(damage, func(t *testing.T) {
			ctx := context.Background()
			objects := &failIngestRecordOnceStore{ObjectStore: NewMemoryStore()}
			store := NewTenantStore(objects, "test")
			if _, err := store.InitTenant(ctx, "tenant-a"); err != nil {
				t.Fatal(err)
			}
			if _, err := store.PutSourcePolicy(ctx, "tenant-a", graph.SourcePolicy{
				FieldAliases: []graph.FieldAliasRule{{Source: "agent", Aliases: map[string]string{"host_name": "hostname"}}},
			}); err != nil {
				t.Fatal(err)
			}
			request := ingestEntityRequest("alias-retry", "host:1")
			request.Items[0].Entity.Fields = graph.Fields{"hostname": "canonical", "host_name": "alias"}
			entries := []IngestBatchEntry{{Request: request}}
			objects.failKey = store.manifestKey("tenant-a")
			var prepared *IngestPreparedRequest
			_, err := store.IngestDurableBatchWithHooks(ctx, "tenant-a", entries, IngestBatchHooks{
				Prepared: func(_ context.Context, plans []*IngestPreparedRequest) error {
					data, err := json.Marshal(plans[0])
					if err != nil {
						return err
					}
					return json.Unmarshal(data, &prepared)
				},
			})
			if err == nil || prepared == nil || prepared.Result.Suppressed != 1 {
				t.Fatalf("missing failed prepared alias plan: %+v %v", prepared, err)
			}
			switch damage {
			case "applied_count":
				prepared.Result.Applied++
			case "non_alias_conflict":
				prepared.Result.Conflicts[0].AliasField = ""
			case "digest":
				prepared.DataHash = "changed"
			case "commit_version":
				prepared.Commit.Version++
			}
			entries[0].Prepared = prepared
			results, err := store.IngestDurableBatch(ctx, "tenant-a", entries)
			if damage != "none" {
				if !errors.Is(err, ErrIngestRepairRequired) {
					t.Fatalf("inconsistent prepared plan accepted: %v", err)
				}
				manifest, err := store.CurrentManifest(ctx, "tenant-a")
				if err != nil || manifest.Version != 0 {
					t.Fatalf("inconsistent plan published: %+v %v", manifest, err)
				}
				return
			}
			if err != nil || len(results) != 1 || results[0].Suppressed != 1 || results[0].Version != 1 {
				t.Fatalf("prepared alias recovery: %+v %v", results, err)
			}
		})
	}
}

func ingestEntityRequest(batchID string, entityID string) IngestRequest {
	return IngestRequest{
		Source:      "agent",
		CollectorID: "collector-a",
		BatchID:     batchID,
		Items: []IngestItem{{
			ExternalID: entityID,
			Entity: &graph.Entity{
				ID: entityID, Kind: "host", Fields: graph.Fields{"name": entityID},
			},
		}},
	}
}

type ingestBatchCountingStore struct {
	ObjectStore
	mu   sync.Mutex
	puts []string
}

func newIngestBatchCountingStore(inner ObjectStore) *ingestBatchCountingStore {
	return &ingestBatchCountingStore{ObjectStore: inner}
}

func (s *ingestBatchCountingStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	s.mu.Lock()
	s.puts = append(s.puts, key)
	s.mu.Unlock()
	return s.ObjectStore.PutConditional(ctx, key, data, condition)
}

func (s *ingestBatchCountingStore) reset() {
	s.mu.Lock()
	s.puts = nil
	s.mu.Unlock()
}

func (s *ingestBatchCountingStore) count(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	for _, current := range s.puts {
		if current == key {
			count++
		}
	}
	return count
}

func (s *ingestBatchCountingStore) countPrefix(prefix string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	for _, key := range s.puts {
		if strings.HasPrefix(key, prefix) {
			count++
		}
	}
	return count
}

func (s *ingestBatchCountingStore) countLooseCommits(commitPrefix string, segmentPrefix string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	for _, key := range s.puts {
		if strings.HasPrefix(key, commitPrefix) && !strings.HasPrefix(key, segmentPrefix) {
			count++
		}
	}
	return count
}

func TestLocalShutdownCancelsPendingIncrementalIndex(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	files := NewMemoryStore()
	store := NewTenantStore(files, "test")
	defer store.ShutdownTasks(context.Background())
	if _, err := store.Commit(ctx, "tenant-a", indexMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	blocked := &blockOncePutStore{ObjectStore: files, substring: "/indexes/parquet/", paused: make(chan struct{}), resume: make(chan struct{})}
	defer close(blocked.resume)
	store.Objects = blocked
	if _, err := store.Ingest(ctx, "tenant-a", ingestEntityRequest("shutdown", "host:new")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-blocked.paused:
	case <-ctx.Done():
		t.Fatal("index worker did not start")
	}
	if err := store.ShutdownTasks(ctx); err != nil {
		t.Fatalf("incremental worker outlived shutdown: %v", err)
	}
	store.indexUpdateMu.Lock()
	active := store.activeIngestIndexUpdates
	store.indexUpdateMu.Unlock()
	if active != 0 {
		t.Fatalf("shutdown left %d incremental workers", active)
	}
	graph, _, err := store.Load(ctx, "tenant-a")
	if err != nil || graph.Entities.At("host:new").ID != "host:new" {
		t.Fatalf("shutdown lost a published write: %v", err)
	}
}

func TestLocalDirectIngestDefersOversizedIndexUpdateWithoutBlockingWriters(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	files := NewMemoryStore()
	store := NewTenantStore(files, "test")
	store.WriteEntityRecords = false
	store.MaxMaintenanceBytes = 256 << 10
	defer store.ShutdownTasks(context.Background())

	seed := indexMutations()
	seed.UpsertEntities[0].Fields["padding"] = strings.Repeat("x", 256<<10)
	if _, err := store.Commit(ctx, "tenant-a", seed, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}

	// Simulate active maintenance (compact/index_rebuild) occupying the full
	// maintenance budget while oversized direct ingests arrive.
	_, releaseMaintenance, err := store.admitMaintenance(ctx, store.MaxMaintenanceBytes)
	if err != nil {
		t.Fatal(err)
	}
	releaseMaintenance = sync.OnceFunc(releaseMaintenance)
	defer releaseMaintenance()

	done := make(chan error, 1)
	go func() {
		for i := 0; i < 2; i++ {
			req := ingestEntityRequest(fmt.Sprintf("direct-oversized-%d", i), fmt.Sprintf("host:direct-%d", i))
			req.Items[0].Entity.Fields["hostname"] = fmt.Sprintf("direct-name-%d", i)
			res, err := store.Ingest(ctx, "tenant-a", req)
			if err != nil {
				done <- err
				return
			}
			if res.Version != int64(2+i) {
				done <- fmt.Errorf("version = %d, want %d", res.Version, 2+i)
				return
			}
		}
		done <- nil
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("oversized direct ingest failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		releaseMaintenance()
		<-done
		t.Fatal("oversized direct ingest blocked synchronously on maintenance budget")
	}

	store.indexUpdateMu.Lock()
	pending := store.pendingIngestIndexes["tenant-a"]
	hasDeferredTail := store.indexDeferredTails["tenant-a"] != nil
	tailDone := store.indexUpdateTails["tenant-a"]
	store.indexUpdateMu.Unlock()
	if !hasDeferredTail || pending == nil || !pending.deferred || pending.before != nil || pending.after != nil {
		t.Fatalf("oversized direct ingest did not coalesce into compact deferred catch-up: tail=%v pending=%+v", hasDeferredTail, pending)
	}

	releaseMaintenance()
	select {
	case <-tailDone:
	case <-ctx.Done():
		t.Fatal("deferred index catch-up did not finish after maintenance released")
	}
	catalog, err := store.GetIndexCatalog(ctx, "tenant-a")
	if err != nil || catalog.Version != 3 {
		t.Fatalf("catalog version = %d, err=%v, want 3", catalog.Version, err)
	}
	lookup := &PersistedIndexLookup{Store: store, TenantID: "tenant-a", Version: 3, Catalog: catalog}
	for i := 0; i < 2; i++ {
		id := fmt.Sprintf("host:direct-%d", i)
		if _, ok, err := lookup.GetEntity(ctx, id, nil); err != nil || !ok {
			t.Fatalf("deferred catch-up missing %s: ok=%v err=%v", id, ok, err)
		}
	}
	store.indexUpdateMu.Lock()
	leaked := len(store.indexDeferredTails) + len(store.indexUnreservedTails) + len(store.indexUpdateTails)
	store.indexUpdateMu.Unlock()
	if leaked != 0 {
		t.Fatalf("index queue leaked %d tail entries", leaked)
	}
}

// A segment is a container for ordered logical commits. Each version can
// be read separately and must obey the same rules as an isolated write.
func TestIngestDurableBatchRequiresValidIntermediateVersions(t *testing.T) {
	ctx := t.Context()
	replay := func(t *testing.T, s *TenantStore, entries []IngestBatchEntry, want []IngestResult) {
		t.Helper()
		got, err := s.IngestDurableBatch(ctx, "tenant-a", entries)
		if err != nil || len(got) != len(want) {
			t.Fatalf("retry: %+v err=%v", got, err)
		}
		for i, r := range got {
			if !r.Skipped || r.SkipReason != IngestSkipReasonIdempotentReplay || r.Version != want[i].Version || r.Failed != want[i].Failed || r.Applied != want[i].Applied || r.ErrorCode != want[i].ErrorCode {
				t.Fatalf("changed receipt on replay: before=%+v after=%+v", want[i], r)
			}
		}
		if v, err := s.CurrentVersion(ctx, "tenant-a"); err != nil || v != 2 {
			t.Fatalf("version after replay: %d, err=%v", v, err)
		}
	}
	t.Run("entity quota", func(t *testing.T) {
		s := NewTenantStore(NewMemoryStore(), "test")
		defer s.ShutdownTasks(ctx)
		s.Backpressure = NewWritePressure(BackpressureConfig{MaxEntitiesPerTenant: 1})
		if _, err := s.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "old", Kind: "host"}}}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
		del := ingestEntityRequest("delete", "old")
		del.Items[0].Entity = nil
		del.Items[0].DeleteEntity = &graph.EntityDeleteRequest{ID: "old"}
		pair := []IngestBatchEntry{{Request: ingestEntityRequest("insert", "new")}, {Request: del}}
		results, err := s.IngestDurableBatch(ctx, "tenant-a", pair)
		if err != nil || len(results) != 2 {
			t.Fatalf("results=%+v err=%v", results, err)
		}
		if results[0].Failed != 1 || results[0].Applied != 0 || results[1].Applied != 1 || results[1].Version != 2 {
			t.Errorf("later delete concealed an over-quota commit: %+v", results)
		}
		g, _, err := s.LoadAtVersion(ctx, "tenant-a", 2)
		if err != nil || g.Entities.Len() != 0 {
			t.Fatalf("version 2 should contain the deletion alone: %v err=%v", g, err)
		}
		replay(t, s, pair, results)
	})
	t.Run("edge quota", func(t *testing.T) {
		s := NewTenantStore(NewMemoryStore(), "test")
		defer s.ShutdownTasks(ctx)
		seedRelationSchemaGraph(t, ctx, s)
		s.Backpressure = NewWritePressure(BackpressureConfig{MaxEdgesPerTenant: 1})
		insert, del := ingestEntityRequest("insert", "e1"), ingestEntityRequest("delete", "e2")
		insert.Items[0].Entity, del.Items[0].Entity = nil, nil
		insert.Items[0].Edge = &graph.Edge{Type: "depends_on", From: "document:b", To: "document:a"}
		del.Items[0].DeleteEdge = &graph.EdgeDeleteRequest{Type: "depends_on", From: "document:a", To: "document:b"}
		pair := []IngestBatchEntry{{Request: insert}, {Request: del}}
		results, err := s.IngestDurableBatch(ctx, "tenant-a", pair)
		if err != nil || len(results) != 2 || results[0].Failed != 1 || results[1].Applied != 1 || results[1].Version != 2 {
			t.Fatalf("later delete concealed an over-quota edge: %+v err=%v", results, err)
		}
		g, _, err := s.LoadAtVersion(ctx, "tenant-a", 2)
		if err != nil || g.Edges.Len() != 0 {
			t.Fatalf("version 2 should have no edges, err=%v", err)
		}
		replay(t, s, pair, results)
	})
	t.Run("required edge field", func(t *testing.T) {
		s := NewTenantStore(NewMemoryStore(), "test")
		defer s.ShutdownTasks(ctx)
		seedRelationSchemaGraph(t, ctx, s)
		_, err := s.PutRelationSchema(ctx, "tenant-a", RelationSchema{RelationType: "depends_on", Fields: map[string]graph.FieldSpec{"status": {Type: "string", Required: true}}})
		if err != nil {
			t.Fatal(err)
		}
		edge := func(batch string, fields graph.Fields) IngestBatchEntry {
			return IngestBatchEntry{Request: IngestRequest{Source: "agent", CollectorID: "collector", BatchID: batch, Items: []IngestItem{{
				ExternalID: "dependency", Edge: &graph.Edge{ID: "dependency", Type: "depends_on", From: "document:b", To: "document:a", Fields: fields},
			}}}}
		}
		pair := []IngestBatchEntry{edge("missing", nil), edge("complete", graph.Fields{"status": "active"})}
		results, err := s.IngestDurableBatch(ctx, "tenant-a", pair)
		if err != nil || len(results) != 2 {
			t.Fatalf("results=%+v err=%v", results, err)
		}
		if results[0].Failed != 1 || results[0].Applied != 0 || results[1].Applied != 1 || results[1].Version != 2 {
			t.Errorf("later write concealed a missing required property: %+v", results)
		}
		g, _, err := s.LoadAtVersion(ctx, "tenant-a", 2)
		if err != nil {
			t.Fatal(err)
		}
		e, ok := g.GetEdge(graph.CanonicalEdgeIDParts("depends_on", "document:b", "document:a"))
		if !ok || e.Fields["status"] != "active" {
			t.Fatalf("invalid intermediate edge in history: %+v", e)
		}
		replay(t, s, pair, results)
	})
}

func TestIngestDurableBatchReservesFreshReceiptsBeforePublication(t *testing.T) {
	ctx := t.Context()
	for _, scenario := range []string{"same batch", "same request", "same idempotency key", "implicit alias", "different collector", "distinct namespaces"} {
		t.Run(scenario, func(t *testing.T) {
			s := NewTenantStore(NewMemoryStore(), "test")
			defer s.ShutdownTasks(ctx)
			a, b := ingestEntityRequest("a", "one"), ingestEntityRequest("b", "two")
			conflict := true
			switch scenario {
			case "same batch":
				b.BatchID = " a "
			case "same request":
				b = a
			case "same idempotency key":
				a.IdempotencyKey, b.IdempotencyKey = "key", "key"
			case "implicit alias":
				a.IdempotencyKey, b.IdempotencyKey = a.BatchID, a.BatchID
			case "different collector":
				b.CollectorID, b.BatchID, conflict = "other", a.BatchID, false
			case "distinct namespaces":
				a.IdempotencyKey, b.IdempotencyKey, conflict = "k", a.BatchID, false
			}
			prepared, published := false, false
			entries := []IngestBatchEntry{{Request: a}, {Request: b}}
			results, err := s.IngestDurableBatchWithHooks(ctx, "tenant-a", entries, IngestBatchHooks{
				Prepared:  func(context.Context, []*IngestPreparedRequest) error { prepared = true; return nil },
				Published: func() { published = true },
			})
			m, readErr := s.CurrentManifest(ctx, "tenant-a")
			if readErr != nil {
				t.Fatal(readErr)
			}
			if !conflict {
				if err != nil || len(results) != 2 || m.Version != 2 || !prepared || !published {
					t.Fatalf("independent receipts: version=%d results=%+v err=%v", m.Version, results, err)
				}
				return
			}
			if !errors.Is(err, ErrIngestIdentityConflict) || m.Version != 0 || prepared || published {
				t.Fatalf("conflicting receipts: version=%d prepared=%v published=%v err=%v", m.Version, prepared, published, err)
			}
			if _, err := s.IngestDurableBatch(ctx, "tenant-a", entries[:1]); err != nil {
				t.Fatal(err)
			}
			replays, err := s.IngestDurableBatch(ctx, "tenant-a", []IngestBatchEntry{entries[0], entries[0]})
			if err != nil || len(replays) != 2 || !replays[0].Skipped || !replays[1].Skipped || replays[0].Version != 1 || replays[1].Version != 1 {
				t.Fatalf("existing receipts should replay: %+v err=%v", replays, err)
			}
		})
	}
}

func TestLastGraphVersionIsUsableOnce(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	mem := NewMemoryStore()
	s := NewTenantStore(mem, "test")
	defer s.StopBackground()
	if _, err := s.InitTenant(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	const base = math.MaxInt64 - 1
	putEmptySnapshots(t, s, tenant, base)
	head := Manifest{LayoutVersion: CurrentObjectLayoutVersion, TenantID: tenant, Version: base, SnapshotVersion: base, SnapshotKey: s.snapshotKey(tenant, base)}
	if err := putManifestFixture(ctx, s, tenant, head); err != nil {
		t.Fatal(err)
	}
	entries := []IngestBatchEntry{{Request: ingestEntityRequest("last", "one")}, {Request: ingestEntityRequest("excess", "two")}}
	for i := range 2 {
		results, err := s.IngestDurableBatch(ctx, tenant, entries)
		if err != nil || len(results) != 2 || results[0].Version != math.MaxInt64 || results[0].Applied != 1 || results[1].Failed != 1 || results[1].Applied != 0 || results[1].Version < 0 {
			t.Fatalf("batch %d: %+v err=%v", i, results, err)
		}
	}
	if _, err := s.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: "three", Kind: "host"}}}, CommitOptions{}); err == nil {
		t.Error("direct commit wrapped")
	}
	r := NewTenantStore(mem, "test")
	defer r.StopBackground()
	g, visible, err := r.Load(ctx, tenant)
	if err != nil || visible.Version != math.MaxInt64 || g.Version != visible.Version || g.Entities.Len() != 1 || !g.Entities.Has("one") {
		t.Fatalf("wrong final head %+v err=%v", visible, err)
	}
	if _, m, err := r.ListCITypesAtLeast(ctx, tenant, math.MaxInt64); err != nil || m.Version != visible.Version {
		t.Errorf("projection of last version=%d err=%v", m.Version, err)
	}
}
