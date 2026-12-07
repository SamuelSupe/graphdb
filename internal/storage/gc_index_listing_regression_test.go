package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

type gcOpaqueIndexStore struct{ ObjectStore }

func (s *gcOpaqueIndexStore) UnwrapObjectStore() ObjectStore { return s.ObjectStore }

// A page-capable wrapper that drops the marker must fail closed, never silently
// return a lexical page to a consumer using numeric continuation positions.
type gcLexicalIndexStore struct{ gcOpaqueIndexStore }

func (s *gcLexicalIndexStore) ListPage(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, string, error) {
	return listObjectPage(context.WithValue(ctx, gcIndexListingKey{}, false), s.ObjectStore, prefix, after, limit)
}

func TestGCIndexListingWrapperCompatibility(t *testing.T) {
	for _, paged := range []bool{false, true} {
		t.Run(fmt.Sprint(paged), func(t *testing.T) {
			files, store, _ := gcIndexScanFixture(t, 101)
			var keys []string
			for _, version := range []int64{2, 9, 10} {
				keys = append(keys, gcIndexScanPage(t, files, store, version, "orphan"))
			}
			wrapper := gcOpaqueIndexStore{ObjectStore: files}
			store.Objects = &wrapper
			if paged {
				store.Objects = &gcLexicalIndexStore{gcOpaqueIndexStore: wrapper}
			}
			options := GCOptions{CleanupIndexOrphans: true, MaxDeletes: 1}
			completed := false
			for range 12 {
				report, err := store.RunGC(context.Background(), "tenant-a", options)
				if paged {
					if !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), "did not forward") {
						t.Fatalf("lexical wrapper accepted ordered cursor: %+v %v", report.Checkpoint, err)
					}
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				if report.Checkpoint.Completed {
					completed = true
					break
				}
				if _, _, encoded := decodeGCIndexCursor(report.Checkpoint.NextCursor); encoded {
					t.Fatal("opaque List-only wrapper received an ordered cursor")
				}
				options.CheckpointCursor = report.Checkpoint.NextCursor
			}
			if !paged && !completed {
				t.Fatal("legacy pagination never completed")
			}
			for _, key := range keys {
				_, err := files.Get(context.Background(), key)
				if (paged && err != nil) || (!paged && !errors.Is(err, ErrNotFound)) {
					t.Fatalf("wrapper cleanup changed safety or lost candidates: %s %v", key, err)
				}
			}
		})
	}
}

func TestGCIndexListingEmptyPageDoesNotMarkAdjacencyHistory(t *testing.T) {
	files, store, _ := gcIndexScanFixture(t, 1)
	defer store.ShutdownTasks(context.Background())
	store.WriteIndexRangePages = true
	store.WriteIndexAdjacencyPages = true
	ctx := context.Background()
	if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{
		UpsertEntities:      []graph.Entity{{ID: "host:a", Kind: "host"}, {ID: "host:b", Kind: "host"}},
		UpsertEdges:         []graph.Edge{{Type: "links", From: "host:a", To: "host:b"}},
		UpsertRelationTypes: []graph.RelationType{{Name: "links", FromKind: "host", ToKind: "host", Cardinality: graph.ManyToMany}},
	}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	catalog, err := store.GetIndexCatalog(ctx, "tenant-a")
	if err != nil || len(catalog.EdgeShards) == 0 || catalog.EdgeShards[0].AdjacencyRoot == nil {
		t.Fatalf("missing adjacency fixture: %+v %v", catalog.EdgeShards, err)
	}
	prefix := store.parquetVersionRootPrefix("tenant-a")
	counted := &gcHistoryReadCounter{ObjectStore: files, historyPrefix: prefix}
	// Wait for the fixture's range compactor before replacing the object store.
	if err := store.ShutdownTasks(ctx); err != nil {
		t.Fatal(err)
	}
	store.Objects = counted
	after := encodeGCIndexCursor(prefix, prefix, false)
	next := encodeGCIndexCursor(prefix, prefix+"v0/empty", true)
	runner := newGCCheckpointRunner(GCOptions{
		CheckpointCursor: after, SkipEntityRecordCleanup: true, orderedIndex: true,
		MaxDeletes: 1024, listings: map[string]gcListing{prefix: {after: after, next: next, limit: 512}},
	})
	if err := store.cleanupIndexOrphansLocked(ctx, "tenant-a", runner, &GCReport{}); !gcPaused(err) {
		t.Fatalf("directory page failed to yield: %v", err)
	}
	if counted.histories.Load() != 0 || runner.result().NextCursor != next {
		t.Fatalf("empty page scanned history or lost continuation: reads=%d checkpoint=%+v", counted.histories.Load(), runner.result())
	}
}

func TestGCIndexListingDirectoryBudgetAndEOFCachedNames(t *testing.T) {
	files, store, _ := gcIndexScanFixture(t, 100)
	ctx := context.Background()
	prefix := store.parquetVersionRootPrefix("tenant-a")
	// Only empty directories: page bounds must not depend on finding files.
	for i := range 100 {
		if err := os.MkdirAll(filepath.Join(files.root, prefix, "v0", fmt.Sprintf("empty-%03d", i)), 0755); err != nil {
			t.Fatal(err)
		}
	}
	scan := &gcIndexListing{prefix: prefix, scope: "test/tenants", beforeVersion: 100, dryRun: true, maxSteps: 16, duration: time.Hour}
	items, next, err := files.ListPage(context.WithValue(ctx, gcIndexListingKey{}, scan), prefix, "", 512)
	if err != nil || len(items) != 0 || next == "" || scan.steps > 16 {
		t.Fatalf("empty-tree work not bounded: items=%d next=%s steps=%d err=%v", len(items), next, scan.steps, err)
	}
	// A listing can reach EOF before its candidates fit a deletion budget.
	// Reusing that page's names must not require a new cold directory scan.
	key := gcIndexScanPage(t, files, store, 1, "first")
	gcIndexScanPage(t, files, store, 1, "second")
	options := GCOptions{CleanupIndexOrphans: true, orderedIndex: true}
	lease := files.gcEnumeration.acquire(store.tenantObjectPrefix("tenant-a"), options, time.Now())
	defer lease.finish("", false, time.Now())
	ctx = context.WithValue(ctx, gcEnumerationKey{}, lease)
	after := encodeGCIndexCursor(prefix, prefix+"v0", true)
	scan = &gcIndexListing{prefix: prefix, scope: "test/tenants", beforeVersion: 100, dryRun: true, duration: time.Hour}
	items, next, err = files.ListPage(context.WithValue(ctx, gcIndexListingKey{}, scan), prefix, after, 512)
	if err != nil || len(items) != 2 || next != "" {
		t.Fatalf("initial EOF page: %d %s %v", len(items), next, err)
	}
	reads := lease.reads
	scan = &gcIndexListing{prefix: prefix, scope: "test/tenants", beforeVersion: 100, dryRun: true, duration: time.Hour}
	items, _, err = files.ListPage(context.WithValue(ctx, gcIndexListingKey{}, scan), prefix, encodeGCIndexFilePosition(key), 512)
	if err != nil || len(items) != 1 || lease.reads != reads || lease.hits == 0 {
		t.Fatalf("partly consumed EOF page lost cached names: items=%d reads=%d->%d hits=%d err=%v", len(items), reads, lease.reads, lease.hits, err)
	}
}

func TestGCIndexListingCatalogFailureDoesNotBlockIndependentRetention(t *testing.T) {
	files, store, _ := gcIndexScanFixture(t, 10)
	ctx := context.Background()
	orphan := gcIndexScanPage(t, files, store, 2, "orphan")
	deadletter := putExpiredDeadLetter(t, ctx, store, "tenant-a", "agent", "expired")
	if err := files.Put(ctx, store.indexCatalogKey("tenant-a"), []byte("corrupt catalog")); err != nil {
		t.Fatal(err)
	}
	report, err := store.RunGC(ctx, "tenant-a", GCOptions{CleanupIndexOrphans: true, DeadLetterMaxAge: time.Hour})
	if err == nil || report.IndexCleanupError == "" || report.Checkpoint.Completed {
		t.Fatalf("catalog failure hidden: %+v %v", report, err)
	}
	if _, err := files.Get(ctx, deadletter); !errors.Is(err, ErrNotFound) {
		t.Fatalf("catalog failure starved independent retention: %v", err)
	}
	if _, err := files.Get(ctx, orphan); err != nil {
		t.Fatalf("index deleted without a valid catalog: %v", err)
	}
}
