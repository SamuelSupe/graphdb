package storage

import (
	"context"
	"fmt"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage/ingest"
)

func BenchmarkReplicatedFilePublication(b *testing.B) {
	benchmarkReplicatedFilePublication(b, false)
}

func BenchmarkReplicatedDirectoryCreation(b *testing.B) {
	benchmarkReplicatedFilePublication(b, true)
}

func benchmarkReplicatedFilePublication(b *testing.B, newDirectories bool) {
	files, err := OpenFileStore(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = files.Close() })
	if err := files.RequireReplicatedWrites(); err != nil {
		b.Fatal(err)
	}
	keys := make([]string, 16)
	for i := range keys {
		keys[i] = fmt.Sprintf("graphdb/objects/%d/%d", i%4, i)
	}
	data := make([]byte, 1024)
	b.ReportAllocs()
	b.ResetTimer()
	syncsBefore := diskSyncCalls.Load()
	for i := 0; i < b.N; i++ {
		if newDirectories {
			for j := range keys {
				keys[j] = fmt.Sprintf("graphdb/objects/%d/%d/%d", i, j%4, j)
			}
		}
		_, err := files.ApplyReplicated(context.Background(), uint64(i+1), "publication", time.Unix(int64(i+1), 0), func(ctx context.Context) ([]byte, error) {
			for repeat := 0; repeat < 2; repeat++ {
				data[0] = byte(i + repeat)
				for _, key := range keys {
					if err := files.Put(ctx, key, data); err != nil {
						return nil, err
					}
				}
			}
			return nil, nil
		})
		if err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(diskSyncCalls.Load()-syncsBefore)/float64(b.N), "data-directory-syncs/op")
}

func BenchmarkSingleEntityIndexedCommit(b *testing.B) {
	benchmarkSingleEntityIndexedCommit(b, false)
}

func BenchmarkSingleEntityIndexedCommitWithEntityRecords(b *testing.B) {
	benchmarkSingleEntityIndexedCommit(b, true)
}

func benchmarkSingleEntityIndexedCommit(b *testing.B, writeEntityRecords bool) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "bench")
	store.WriteEntityRecords = writeEntityRecords
	seedBenchmarkEntities(b, ctx, store)
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{
			ID:     "host:00000",
			Kind:   "host",
			Fields: graph.Fields{"state": fmt.Sprintf("updated-%d", i)},
		}}}, CommitOptions{})
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSingleEntityIndexedNoopCommit(b *testing.B) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "bench")
	seedBenchmarkEntities(b, ctx, store)
	mutations := graph.Mutations{UpsertEntities: []graph.Entity{{
		ID: "host:00000", Kind: "host", Fields: graph.Fields{"state": "ready"},
	}}}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		result, err := store.CommitWithReport(ctx, "tenant-a", mutations, CommitOptions{})
		if err != nil {
			b.Fatal(err)
		}
		if !result.Skipped {
			b.Fatal("identical entity commit was not skipped")
		}
	}
}

func BenchmarkIngestConflictAssociationLargeBatch(b *testing.B) {
	const itemCount = 10_000
	request := IngestRequest{Items: make([]IngestItem, itemCount)}
	for i := range request.Items {
		id := fmt.Sprintf("host:%05d", i)
		request.Items[i] = IngestItem{ExternalID: id, Entity: &graph.Entity{ID: id, Kind: "host"}}
	}
	conflicts := make([]graph.FieldConflict, itemCount)
	for i := range conflicts {
		conflicts[i] = graph.FieldConflict{ResourceType: "entity", IncomingID: "host:09999", Field: "state"}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = ingest.IngestConflicts(request, conflicts)
	}
}

func BenchmarkSaveIngestBatchDualKeys10K(b *testing.B) {
	const itemCount = 10_000
	request := IngestRequest{
		Source:         "loadtest",
		CollectorID:    "collector-a",
		BatchID:        "batch-a",
		IdempotencyKey: "idempotency-a",
		Items:          make([]IngestItem, itemCount),
	}
	for i := range request.Items {
		id := fmt.Sprintf("host:%05d", i)
		request.Items[i] = IngestItem{
			ExternalID: id,
			Entity: &graph.Entity{
				ID:     id,
				Kind:   "host",
				Fields: graph.Fields{"state": "ready"},
			},
		}
	}
	record := IngestBatchRecord{
		Request: request,
		Result: IngestResult{
			BatchID: request.BatchID,
			Applied: len(request.Items),
		},
	}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		store := NewTenantStore(NewMemoryStore(), "bench")
		if err := store.saveIngestBatch(ctx, "tenant-a", record); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSaveIngestBatchDualKeyLatency(b *testing.B) {
	record := IngestBatchRecord{
		Request: IngestRequest{
			Source:         "loadtest",
			CollectorID:    "collector-a",
			BatchID:        "batch-a",
			IdempotencyKey: "idempotency-a",
		},
		Result: IngestResult{BatchID: "batch-a"},
	}
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		store := NewTenantStore(&delayedIngestPutStore{
			ObjectStore: NewMemoryStore(),
			delay:       5 * time.Millisecond,
		}, "bench")
		if err := store.saveIngestBatch(ctx, "tenant-a", record); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLoadNewIngestRecordDualKeys(b *testing.B) {
	objects := &delayedIngestHeadStore{
		ObjectStore: NewMemoryStore(),
		delay:       5 * time.Millisecond,
	}
	store := NewTenantStore(objects, "bench")
	request := IngestRequest{
		Source:         "loadtest",
		CollectorID:    "collector-a",
		BatchID:        "batch-a",
		IdempotencyKey: "idempotency-a",
	}
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, found, err := store.loadIngestRecord(ctx, "tenant-a", request); err != nil {
			b.Fatal(err)
		} else if found {
			b.Fatal("unexpected ingest record")
		}
	}
}

type delayedIngestHeadStore struct {
	ObjectStore
	delay time.Duration
}

type delayedIngestPutStore struct {
	ObjectStore
	delay time.Duration
}

func (s *delayedIngestPutStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	timer := time.NewTimer(s.delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return s.ObjectStore.PutConditional(ctx, key, data, condition)
	case <-ctx.Done():
		return ObjectMeta{Key: key}, ctx.Err()
	}
}

func (s *delayedIngestHeadStore) Head(ctx context.Context, key string) (ObjectMeta, error) {
	timer := time.NewTimer(s.delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return ObjectMeta{Key: key}, ErrNotFound
	case <-ctx.Done():
		return ObjectMeta{Key: key}, ctx.Err()
	}
}

func seedBenchmarkEntities(
	b *testing.B,
	ctx context.Context,
	store *TenantStore,
) {
	b.Helper()
	entities := make([]graph.Entity, 10_000)
	for i := range entities {
		entities[i] = graph.Entity{
			ID:     fmt.Sprintf("host:%05d", i),
			Kind:   "host",
			Fields: graph.Fields{"state": "ready"},
		}
	}
	seed := graph.Mutations{
		UpsertCITypes: []graph.CIType{{
			Name:   "host",
			Fields: map[string]graph.FieldSpec{"state": {Type: "string", Indexed: true}},
		}},
		UpsertEntities: entities,
	}
	if _, err := store.Commit(ctx, "tenant-a", seed, CommitOptions{}); err != nil {
		b.Fatal(err)
	}
}
