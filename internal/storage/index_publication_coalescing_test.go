package storage

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestLocalIndexUpdatesCoalesceWhileWaitingForBuildResources(t *testing.T) {
	for _, tc := range []struct {
		name         string
		schemaChange bool
		outOfCore    bool
	}{
		{name: "schema_change_false"},
		{name: "schema_change_true", schemaChange: true},
		{name: "cross_out_of_core_threshold", outOfCore: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			files := NewMemoryStore()
			store := NewTenantStore(files, "test")
			if tc.outOfCore {
				// The first update owns a full graph. Subsequent updates only
				// carry a deferred delta once the fourth entity is published.
				store.OutOfCoreWriteThresholdEntities = 4
			}
			defer store.ShutdownTasks(context.Background())
			if _, err := store.Commit(ctx, "tenant-a", indexMutations(), CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
				t.Fatal(err)
			}
			counted := newIngestBatchCountingStore(files)
			store.Objects = counted
			pause := &indexRetryPause{phase: "memory_budget_wait", paused: make(chan struct{}), resume: make(chan struct{})}
			release := sync.OnceFunc(func() { close(pause.resume) })
			defer release()
			store.backpressureObserver = pause
			done := make(chan CommitResult, 4)
			errors := make(chan error, 4)
			commit := func(m graph.Mutations) {
				go func() {
					result, err := store.CommitWithReport(ctx, "tenant-a", m, CommitOptions{})
					done <- result
					errors <- err
				}()
			}
			commit(graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:first", Kind: "host", Fields: graph.Fields{"hostname": "first"}}}})
			select {
			case <-pause.paused:
			case <-ctx.Done():
				t.Fatal("index update did not enter resource admission")
			}
			for i := range 3 {
				m := graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:joined", Kind: "host", Fields: graph.Fields{"hostname": fmt.Sprintf("joined-%d", i), "payload": strings.Repeat("x", (i+1)*16000)}}}}
				if tc.schemaChange && i == 1 {
					m.UpsertCITypes = []graph.CIType{{Name: "host", Fields: map[string]graph.FieldSpec{"hostname": {Type: "string", Indexed: true}, "payload": {Type: "string"}}}}
				}
				commit(m)
				for {
					// enqueue occurs before releasing the tenant's write lock. Use
					// that boundary instead of a timing assumption about goroutines.
					unlock, err := store.lockTenantForeground(ctx, "tenant-a")
					if err != nil {
						t.Fatal(err)
					}
					manifest, err := store.CurrentManifest(ctx, "tenant-a")
					unlock()
					if err != nil {
						t.Fatal(err)
					}
					if manifest.Version == int64(i+3) {
						break
					}
					if ctx.Err() != nil {
						t.Fatal("later commit could not publish while indexes waited")
					}
					time.Sleep(time.Millisecond)
				}
			}
			select {
			case result := <-done:
				t.Fatalf("caller returned before shared index publication: %+v", result)
			default:
			}
			release()
			for range 4 {
				select {
				case err := <-errors:
					if err != nil {
						t.Fatal(err)
					}
					result := <-done
					if len(result.IndexWarnings) != 0 {
						t.Fatalf("coalesced update failed: %v", result.IndexWarnings)
					}
				case <-ctx.Done():
					t.Fatal("coalesced callers did not complete")
				}
			}
			if count := counted.count(store.indexCatalogKey("tenant-a")); !tc.outOfCore && count != 1 {
				t.Fatalf("catalog publications = %d, want one latest publication for four updates", count)
			}
			catalog, err := store.GetIndexCatalog(ctx, "tenant-a")
			if err != nil || catalog.Version != 5 {
				t.Fatalf("catalog did not reach head: %+v %v", catalog, err)
			}
			lookup := &PersistedIndexLookup{Store: store, TenantID: "tenant-a", Version: 5, Catalog: catalog}
			for _, id := range []string{"host:first", "host:joined"} {
				entity, ok, err := lookup.GetEntity(ctx, id, nil)
				if err != nil || !ok || (id == "host:joined" && (entity.Fields["hostname"] != "joined-2" || len(entity.Fields["payload"].(string)) != 48000)) {
					t.Fatalf("lost coalesced update %s: %+v %t %v", id, entity, ok, err)
				}
			}
			store.maintenance.mu.Lock()
			active := store.maintenance.bytes
			store.maintenance.mu.Unlock()
			if active != 0 {
				t.Fatalf("resource admission leaked %d bytes", active)
			}
		})
	}
}

func TestSupersededIndexUpdateSkipsBuildAdmission(t *testing.T) {
	files := NewMemoryStore()
	store := NewTenantStore(files, "test")
	defer store.ShutdownTasks(context.Background())
	ctx := context.Background()
	if _, err := store.Commit(ctx, "tenant-a", indexMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	// Occupy the entire budget. Already published work must not wait for it.
	_, release, err := store.admitMaintenance(ctx, store.backgroundIndexByteLimit())
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	ctx, err = store.acquireAndBindWriterFence(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	work := &commitIndexUpdate{version: 1, baseVersion: 0, before: graph.New(), after: graph.New()}
	store.enqueueCommitIndexUpdate(ctx, "tenant-a", work)
	if err := store.runCommitIndexUpdate(ctx, "tenant-a", work); err != nil {
		t.Fatalf("superseded work waited for build resources: %v", err)
	}
}
