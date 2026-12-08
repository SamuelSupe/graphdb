package storage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
)

type gcIndexScanObservingStore struct {
	ObjectStore
	mu      sync.Mutex
	deleted []string
}

func (s *gcIndexScanObservingStore) UnwrapObjectStore() ObjectStore { return s.ObjectStore }

func (s *gcIndexScanObservingStore) ListPage(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, string, error) {
	return listObjectPage(ctx, s.ObjectStore, prefix, after, limit)
}

func (s *gcIndexScanObservingStore) Delete(ctx context.Context, key string) error {
	err := s.ObjectStore.Delete(ctx, key)
	if err == nil {
		s.mu.Lock()
		s.deleted = append(s.deleted, key)
		s.mu.Unlock()
	}
	return err
}

func gcIndexScanFixture(t *testing.T, version int64) (*FileStore, *TenantStore, *gcIndexScanObservingStore) {
	t.Helper()
	files := openEmptyDirectoryTestStore(t, t.TempDir())
	objects := &gcIndexScanObservingStore{ObjectStore: files}
	store := NewTenantStore(objects, "test")
	ctx := context.Background()
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	catalog := IndexCatalog{TenantID: "tenant-a", Version: version}
	if _, err := store.putIndexCatalogWithMeta(ctx, "tenant-a", catalog, ObjectMeta{}); err != nil {
		t.Fatal(err)
	}
	return files, store, objects
}

func gcIndexScanPage(t *testing.T, files *FileStore, store *TenantStore, version int64, shard string) string {
	t.Helper()
	key := store.parquetEntityPageVersionKey("tenant-a", version, shard)
	data, err := marshalParquetEntityPage(context.Background(), EntityPageData{
		TenantID: "tenant-a", Version: version, Shard: shard,
		Entities: []graph.Entity{{ID: "host:" + shard, Kind: "host"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := files.Put(context.Background(), key, data); err != nil {
		t.Fatal(err)
	}
	return key
}

func TestGCIndexScanOldestVersionsResumeAndProtectReferencedFiles(t *testing.T) {
	files, store, objects := gcIndexScanFixture(t, 101)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	protected := gcIndexScanPage(t, files, store, 1, "referenced")
	catalog, meta, err := store.getIndexCatalogWithMeta(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	catalog.EntityPages = append(catalog.EntityPages, EntityPageSpec{Shard: "referenced", Format: IndexFormatParquet,
		Objects: []IndexObject{{Key: protected}}})
	if _, err := store.putIndexCatalogWithMeta(ctx, "tenant-a", catalog, meta); err != nil {
		t.Fatal(err)
	}
	var expected []string
	for _, version := range []int64{2, 9, 10, 100} {
		expected = append(expected, gcIndexScanPage(t, files, store, version, fmt.Sprintf("orphan-%d", version)))
	}
	future := gcIndexScanPage(t, files, store, 102, "future")
	wanted := make(map[string]bool)
	for _, key := range expected {
		wanted[key] = true
	}
	options := GCOptions{CleanupIndexOrphans: true, MaxDeletes: 1}
	turns := 0
	for {
		turns++
		if turns > 30 {
			t.Fatal("GC did not finish numeric-version sweep")
		}
		report, err := store.RunGC(ctx, "tenant-a", options)
		if err != nil {
			t.Fatal(err)
		}
		if report.Checkpoint.Completed {
			break
		}
		if !report.Checkpoint.Paused || report.Checkpoint.NextCursor == "" ||
			!store.gcCursorAdvanced("tenant-a", options.CheckpointCursor, report.Checkpoint.NextCursor) {
			t.Fatalf("GC failed to advance across numeric versions: %+v", report.Checkpoint)
		}
		options.CheckpointCursor = report.Checkpoint.NextCursor
		// Correctness must not depend on retaining a name cache between turns.
		files.gcEnumeration.invalidate(store.tenantObjectPrefix("tenant-a"))
	}
	var actual []string
	for _, key := range objects.deleted {
		if wanted[key] {
			actual = append(actual, key)
		}
	}
	if !reflect.DeepEqual(actual, expected) {
		t.Fatalf("orphan deletion order = %v, want %v", actual, expected)
	}
	if turns < len(expected) {
		t.Fatalf("one-file budget failed to yield: turns=%d", turns)
	}
	for _, key := range []string{protected, future} {
		if _, err := files.Get(ctx, key); err != nil {
			t.Fatalf("GC deleted protected file %q: %v", key, err)
		}
	}
}

func TestGCIndexScanEmptyTreeProgressSurvivesRestart(t *testing.T) {
	files, store, _ := gcIndexScanFixture(t, 2)
	root := files.root
	versionRoot := store.parquetVersionPrefix("tenant-a", 0)
	for i := range 600 {
		historicalDirectory(t, files, fmt.Sprintf("%s/empty-%04d/nested", versionRoot, i))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	options := GCOptions{CleanupIndexOrphans: true, MaxDeletes: 1024, MaxDuration: time.Nanosecond}
	first, err := store.RunGC(ctx, "tenant-a", options)
	if err != nil || !first.Checkpoint.Paused || first.Checkpoint.NextCursor == "" {
		t.Fatalf("empty tree did not yield with a directory checkpoint: %+v %v", first.Checkpoint, err)
	}
	if first.Checkpoint.VisitedObjects != 0 || first.Checkpoint.Deleted != 0 {
		t.Fatalf("expected directory-only progress: %+v %+v", first.Checkpoint, first.FileChanges)
	}
	removed := first.FileChanges.DeletedDirectories
	options.CheckpointCursor = first.Checkpoint.NextCursor
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	files, err = OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store = NewTenantStore(files, "test")
	for turn := 0; ; turn++ {
		// Time-based pages may be much smaller under the race detector or a
		// loaded filesystem. Bound by tree positions, not a throughput guess;
		// every individual continuation is checked for forward progress below.
		if turn > 600*4+10 {
			t.Fatal("directory-only continuation stalled after restart")
		}
		report, err := store.RunGC(ctx, "tenant-a", options)
		if err != nil {
			t.Fatal(err)
		}
		removed += report.FileChanges.DeletedDirectories
		if report.Checkpoint.Completed {
			break
		}
		if !report.Checkpoint.Paused || !store.gcCursorAdvanced("tenant-a", options.CheckpointCursor, report.Checkpoint.NextCursor) {
			t.Fatalf("directory cursor did not advance: before=%q after=%+v", options.CheckpointCursor, report.Checkpoint)
		}
		options.CheckpointCursor = report.Checkpoint.NextCursor
		files.gcEnumeration.invalidate(store.tenantObjectPrefix("tenant-a"))
	}
	if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(versionRoot))); !os.IsNotExist(err) {
		t.Fatalf("historical empty version remains: %v", err)
	}
	if removed == 0 {
		t.Fatal("directory-only sweep never reclaimed an inode")
	}
	if _, err := store.GetIndexCatalog(ctx, "tenant-a"); err != nil {
		t.Fatalf("current index catalog was damaged: %v", err)
	}
}

func TestGCIndexScanDryRunKeepsFilesAndEmptyDirectories(t *testing.T) {
	files, store, _ := gcIndexScanFixture(t, 2)
	empty := historicalDirectory(t, files, store.parquetVersionPrefix("tenant-a", 0)+"/empty/nested")
	orphan := gcIndexScanPage(t, files, store, 0, "orphan")
	report, err := store.RunGC(context.Background(), "tenant-a", GCOptions{CleanupIndexOrphans: true, DryRun: true, MaxDeletes: 1024})
	if err != nil || !report.Checkpoint.Completed || report.Checkpoint.Planned == 0 {
		t.Fatalf("dry run: %+v %v", report.Checkpoint, err)
	}
	if report.FileChanges.DeletedDirectories != 0 || report.Checkpoint.Deleted != 0 {
		t.Fatalf("dry run changed storage: %+v %+v", report.Checkpoint, report.FileChanges)
	}
	if _, err := files.Get(context.Background(), orphan); err != nil {
		t.Fatalf("dry run deleted orphan: %v", err)
	}
	if _, err := os.Stat(empty); err != nil {
		t.Fatalf("dry run removed empty directory: %v", err)
	}
}

func TestGCIndexListingKeepsOrdinaryListReadOnlyAndSkipsProtectedTrees(t *testing.T) {
	files, store, _ := gcIndexScanFixture(t, 101)
	prefix := store.parquetVersionRootPrefix("tenant-a")
	var expected []string
	for _, version := range []int64{2, 9, 10, 100} {
		key := store.parquetVersionPrefix("tenant-a", version) + "/file"
		if err := files.Put(context.Background(), key, []byte("retained")); err != nil {
			t.Fatal(err)
		}
		expected = append(expected, key)
	}
	empty := historicalDirectory(t, files, store.parquetVersionPrefix("tenant-a", 1)+"/empty")
	protectedRoot := store.parquetVersionPrefix("tenant-a", 102)
	for i := range 300 {
		historicalDirectory(t, files, fmt.Sprintf("%s/empty-%04d/nested", protectedRoot, i))
	}
	ordinary, _, err := files.ListPage(context.Background(), prefix, "", 4096)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i < len(ordinary); i++ {
		if ordinary[i-1].Key >= ordinary[i].Key {
			t.Fatal("ordinary listing lost object-key ordering")
		}
	}
	if _, err := os.Stat(empty); err != nil {
		t.Fatal("ordinary listing mutated directory tree", err)
	}
	var actual []string
	cursor, directories := "", 0
	for turn := 0; ; turn++ {
		if turn > 30 {
			t.Fatal("index listing did not finish")
		}
		listing := &gcIndexListing{prefix: prefix, scope: "test/tenants", beforeVersion: 101, dryRun: true}
		ctx := context.WithValue(context.Background(), gcIndexListingKey{}, listing)
		items, next, err := files.ListPage(ctx, prefix, cursor, 1)
		if err != nil {
			t.Fatal(err)
		}
		directories += listing.directories
		for _, item := range items {
			actual = append(actual, item.Key)
		}
		if next == "" {
			break
		}
		if compareGCIndexPositions(cursor, next) >= 0 {
			t.Fatalf("index listing did not advance: %q -> %q", cursor, next)
		}
		cursor = next
	}
	if !reflect.DeepEqual(actual, expected) {
		t.Fatalf("numeric candidate order=%v want=%v", actual, expected)
	}
	if directories >= 100 {
		t.Fatalf("descended into protected versions: directories=%d", directories)
	}
	if _, err := os.Stat(filepath.Join(files.root, filepath.FromSlash(protectedRoot), "empty-0299", "nested")); err != nil {
		t.Fatalf("protected version was pruned: %v", err)
	}
}

func TestGCIndexListingPrunePreservesActiveMutationAndPendingSync(t *testing.T) {
	for _, kind := range []string{"active_mutation", "pending_batch_sync", "pending_mkdir_sync"} {
		t.Run(kind, func(t *testing.T) {
			files, store, _ := gcIndexScanFixture(t, 2)
			prefix := store.parquetVersionRootPrefix("tenant-a")
			key := store.parquetVersionPrefix("tenant-a", 0) + "/protected"
			filename := historicalDirectory(t, files, key)
			other := historicalDirectory(t, files, store.parquetVersionPrefix("tenant-a", 1)+"/unrelated")
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			var release func()
			switch kind {
			case "active_mutation":
				var err error
				release, err = files.beginFileMutation(ctx, key+"/new-file")
				if err != nil {
					t.Fatal(err)
				}
			case "pending_batch_sync":
				files.runtime.mu.Lock()
				files.runtime.pendingDirectories.mark(filename)
				files.runtime.mu.Unlock()
				release = func() {
					files.runtime.mu.Lock()
					clearTestPendingDir(&files.runtime.pendingDirectories, filename)
					files.runtime.mu.Unlock()
				}
			case "pending_mkdir_sync":
				files.pendingDirectorySync.Store(&filename)
				release = func() { files.pendingDirectorySync.Store(nil) }
			}
			release = sync.OnceFunc(release)
			defer release()
			cursor := ""
			for turn := 0; ; turn++ {
				if turn > 20 {
					t.Fatal("busy directory pinned candidate enumeration")
				}
				listing := &gcIndexListing{prefix: prefix, scope: "test/tenants", beforeVersion: 2}
				pageCtx := context.WithValue(ctx, gcIndexListingKey{}, listing)
				items, next, err := files.ListPage(pageCtx, prefix, cursor, 64)
				if err != nil || len(items) != 0 {
					t.Fatalf("empty-tree candidates: %+v %v", items, err)
				}
				if next == "" {
					break
				}
				if compareGCIndexPositions(cursor, next) >= 0 {
					t.Fatalf("busy directory stalled cursor: %q -> %q", cursor, next)
				}
				cursor = next
			}
			if _, err := os.Stat(filename); err != nil {
				t.Fatalf("removed %s protected directory: %v", kind, err)
			}
			if _, err := os.Stat(other); !os.IsNotExist(err) {
				t.Fatalf("unrelated empty directory did not progress: %v", err)
			}
			release()
			if err := files.Put(ctx, key+"/new-file", []byte("committed")); err != nil {
				t.Fatal("foreground write failed after GC", err)
			}
			if data, err := files.Get(ctx, key+"/new-file"); err != nil || string(data) != "committed" {
				t.Fatalf("foreground content changed: %q %v", data, err)
			}
		})
	}
}

func TestGCIndexListingDoesNotPruneFilteredOrExternalFiles(t *testing.T) {
	files, store, _ := gcIndexScanFixture(t, 2)
	prefix := store.parquetVersionRootPrefix("tenant-a")
	key := store.parquetVersionPrefix("tenant-a", 0) + "/filtered/new-file"
	if err := files.Put(context.Background(), key, []byte("published later")); err != nil {
		t.Fatal(err)
	}
	before := time.Now().Add(-time.Hour)
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "secret"), []byte("external"), 0600); err != nil {
		t.Fatal(err)
	}
	link, _ := files.path(store.parquetVersionPrefix("tenant-a", 1))
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	ctx := context.WithValue(context.Background(), fileListBeforeKey{}, before)
	cursor := ""
	for turns := 0; ; turns++ {
		if turns >= 32 {
			t.Fatal("filtered enumeration did not finish")
		}
		listing := &gcIndexListing{prefix: prefix, scope: "test/tenants", beforeVersion: 2, maxSteps: 2}
		pageCtx := context.WithValue(ctx, gcIndexListingKey{}, listing)
		items, next, err := files.ListPage(pageCtx, prefix, cursor, 64)
		if err != nil || len(items) != 0 {
			t.Fatalf("filtered enumeration: %+v %q %v", items, next, err)
		}
		if next == "" {
			break
		}
		if compareGCIndexPositions(cursor, next) >= 0 {
			t.Fatalf("filtered enumeration did not advance: %q -> %q", cursor, next)
		}
		cursor = next
	}
	for _, filename := range []string{filepath.Join(files.root, filepath.FromSlash(key)), filepath.Join(outside, "secret")} {
		if _, err := os.Stat(filename); err != nil {
			t.Fatalf("GC damaged protected content %q: %v", filename, err)
		}
	}
	if _, err := os.Lstat(link); err != nil {
		t.Fatal("GC removed external symlink", err)
	}
}

func TestGCIndexListingDoesNotBlockConcurrentPublication(t *testing.T) {
	files, store, _ := gcIndexScanFixture(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	key := store.parquetVersionPrefix("tenant-a", 1) + "/publishing/object"
	reader := &emptyDirectoryBlockingReader{entered: make(chan struct{}), resume: make(chan struct{}), reader: strings.NewReader("published")}
	resume := sync.OnceFunc(func() { close(reader.resume) })
	defer resume()
	written := make(chan error, 1)
	go func() { written <- files.putReader(ctx, key, reader) }()
	select {
	case <-reader.entered:
	case <-ctx.Done():
		t.Fatal("writer did not reach temporary file creation")
	}
	empty := historicalDirectory(t, files, store.parquetVersionPrefix("tenant-a", 0)+"/unrelated")
	prefix, cursor := store.parquetVersionRootPrefix("tenant-a"), ""
	for turn := 0; ; turn++ {
		if turn > 20 {
			t.Fatal("active publication stalled enumeration")
		}
		listing := &gcIndexListing{prefix: prefix, scope: "test/tenants", beforeVersion: 3}
		pageCtx := context.WithValue(ctx, gcIndexListingKey{}, listing)
		_, next, err := files.ListPage(pageCtx, prefix, cursor, 64)
		if err != nil {
			t.Fatal(err)
		}
		if next == "" {
			break
		}
		cursor = next
	}
	if _, err := os.Stat(empty); !os.IsNotExist(err) {
		t.Fatalf("unrelated empty directory did not progress: %v", err)
	}
	// An unrelated foreground operation remains usable while the first writer
	// is paused and the GC has already inspected its parent directory.
	if err := files.Put(ctx, "foreground/value", []byte("readable")); err != nil {
		t.Fatal(err)
	}
	if data, err := files.Get(ctx, "foreground/value"); err != nil || string(data) != "readable" {
		t.Fatalf("foreground read failed during GC/publication: %q %v", data, err)
	}
	resume()
	if err := <-written; err != nil {
		t.Fatalf("publication failed after GC: %v", err)
	}
	if data, err := files.Get(ctx, key); err != nil || string(data) != "published" {
		t.Fatalf("published object changed: %q %v", data, err)
	}
}

func TestGCIndexListingDirectoryReplacementBetweenPages(t *testing.T) {
	for _, replacement := range []string{"directory", "file", "symlink"} {
		t.Run(replacement, func(t *testing.T) {
			files, store, _ := gcIndexScanFixture(t, 4)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			prefix := store.parquetVersionRootPrefix("tenant-a")
			firstKey := store.parquetVersionPrefix("tenant-a", 1) + "/first"
			oldRoot := store.parquetVersionPrefix("tenant-a", 2)
			lastKey := store.parquetVersionPrefix("tenant-a", 3) + "/last"
			for _, key := range []string{firstKey, oldRoot + "/old", lastKey} {
				if err := files.Put(ctx, key, []byte("retained")); err != nil {
					t.Fatal(err)
				}
			}
			lease := files.gcEnumeration.acquire(store.tenantObjectPrefix("tenant-a"), GCOptions{}, time.Now())
			pageCtx := context.WithValue(ctx, gcEnumerationKey{}, lease)
			listing := &gcIndexListing{prefix: prefix, scope: "test/tenants", beforeVersion: 4, duration: time.Second}
			pageCtx = context.WithValue(pageCtx, gcIndexListingKey{}, listing)
			items, cursor, err := files.ListPage(pageCtx, prefix, "", 1)
			if err != nil || len(items) != 1 || items[0].Key != firstKey || cursor == "" {
				t.Fatalf("first page: %+v %q %v", items, cursor, err)
			}
			lease.finish(cursor, true, time.Now())
			release, err := files.beginDirectoryChange(ctx, oldRoot)
			if err != nil {
				t.Fatal("idle enumeration retained a directory-change lock", err)
			}
			name, _ := files.path(oldRoot)
			if err := os.RemoveAll(name); err != nil {
				release()
				t.Fatal(err)
			}
			protected := name
			switch replacement {
			case "directory":
				if err := os.Mkdir(name, 0755); err != nil {
					t.Fatal(err)
				}
				protected = filepath.Join(name, "new")
				if err := os.WriteFile(protected, []byte("replacement"), 0600); err != nil {
					t.Fatal(err)
				}
			case "file":
				if err := os.WriteFile(name, []byte("replacement"), 0600); err != nil {
					t.Fatal(err)
				}
			case "symlink":
				outside := t.TempDir()
				protected = filepath.Join(outside, "secret")
				if err := os.WriteFile(protected, []byte("replacement"), 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(outside, name); err != nil {
					t.Fatal(err)
				}
			}
			release()
			if lease.session.valid {
				t.Fatal("directory replacement did not invalidate the enumeration cache")
			}
			var seenLast bool
			for turn := 0; ; turn++ {
				if turn > 20 {
					t.Fatal("replacement prevented subsequent-version progress")
				}
				resumed := files.gcEnumeration.acquire(store.tenantObjectPrefix("tenant-a"), GCOptions{CheckpointCursor: cursor}, time.Now())
				pageCtx := context.WithValue(ctx, gcEnumerationKey{}, resumed)
				pageCtx = context.WithValue(pageCtx, gcIndexListingKey{}, &gcIndexListing{prefix: prefix, scope: "test/tenants", beforeVersion: 4})
				items, next, err := files.ListPage(pageCtx, prefix, cursor, 64)
				if err != nil {
					t.Fatal(err)
				}
				for _, item := range items {
					seenLast = seenLast || item.Key == lastKey
					if strings.Contains(item.Key, "secret") || item.Key == oldRoot+"/old" {
						t.Fatalf("visited stale/external file after replacement: %q", item.Key)
					}
				}
				resumed.finish(next, next != "", time.Now())
				if next == "" {
					break
				}
				cursor = next
			}
			if !seenLast {
				t.Fatal("later version was lost after directory replacement")
			}
			if data, err := os.ReadFile(protected); err != nil || string(data) != "replacement" {
				t.Fatalf("replacement content was damaged: %q %v", data, err)
			}
		})
	}
}
