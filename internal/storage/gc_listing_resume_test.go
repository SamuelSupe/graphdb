package storage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

type observedGCEnumeration struct {
	session     *gcEnumerationSession
	before      time.Time
	resumed     bool
	hits, reads int
	keys        []string
}

type observingGCEnumerationStore struct {
	ObjectStore
	prefix string
	mu     sync.Mutex
	pages  []observedGCEnumeration
}

func (s *observingGCEnumerationStore) UnwrapObjectStore() ObjectStore { return s.ObjectStore }

func (s *observingGCEnumerationStore) ListPage(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, string, error) {
	lease, _ := ctx.Value(gcEnumerationKey{}).(*gcEnumerationLease)
	var observed observedGCEnumeration
	if lease != nil && prefix == s.prefix {
		observed = observedGCEnumeration{session: lease.session, before: lease.session.before,
			resumed: lease.resumed, hits: lease.hits, reads: lease.reads}
	}
	items, next, err := listObjectPage(ctx, s.ObjectStore, prefix, after, limit)
	if observed.session != nil {
		observed.hits, observed.reads = lease.hits-observed.hits, lease.reads-observed.reads
		for _, item := range items {
			observed.keys = append(observed.keys, item.Key)
		}
		s.mu.Lock()
		s.pages = append(s.pages, observed)
		s.mu.Unlock()
	}
	return items, next, err
}

func (s *observingGCEnumerationStore) takePages() []observedGCEnumeration {
	s.mu.Lock()
	defer s.mu.Unlock()
	pages := s.pages
	s.pages = nil
	return pages
}

func TestGCEnumerationReusesDirectoriesAcrossBudgetPauses(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	objects := &observingGCEnumerationStore{ObjectStore: files}
	store := NewTenantStore(objects, "test")
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	objects.prefix = store.tenantObjectPrefix("tenant-a") + "ingest/"
	prefix := objects.prefix + "source/batches/collector/"
	for i := range 1300 {
		name, err := files.path(fmt.Sprintf("%s%04d.parquet", prefix, i))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(name), 0755); err != nil {
			t.Fatal(err)
		}
		// Unknown retained results need enumeration, but no expensive decoding.
		if err := os.WriteFile(name, []byte("retained result"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	options := GCOptions{MaxDeletes: 1024, MaxDuration: time.Nanosecond, DeadLetterMaxAge: time.Hour}
	first, err := store.RunGC(ctx, "tenant-a", options)
	if err != nil || !first.Checkpoint.Paused || first.Checkpoint.NextCursor == "" {
		t.Fatalf("first budget pause: %+v %v", first.Checkpoint, err)
	}
	pages := objects.takePages()
	if len(pages) == 0 || pages[0].reads == 0 {
		t.Fatal("first sweep did not read directory entries")
	}
	session, before := pages[0].session, pages[0].before
	seen := make(map[string]bool)
	record := func(pages []observedGCEnumeration) {
		for _, page := range pages {
			for _, key := range page.keys {
				seen[key] = true
			}
		}
	}
	record(pages)
	options.CheckpointCursor = first.Checkpoint.NextCursor
	second, err := store.RunGC(ctx, "tenant-a", options)
	if err != nil || !second.Checkpoint.Paused {
		t.Fatalf("second budget pause: %+v %v", second.Checkpoint, err)
	}
	pages = objects.takePages()
	if len(pages) == 0 {
		t.Fatal("resumed sweep did not enumerate the next candidate page")
	}
	for _, page := range pages {
		if page.session != session || !page.before.Equal(before) || !page.resumed || page.hits == 0 || page.reads != 0 {
			t.Fatalf("resumed directory reread or changed cutoff: %+v", page)
		}
	}
	record(pages)
	// Normal listings see publications immediately. The resumed GC sweep keeps
	// its original cutoff and names, so late files belong to the following pass.
	late := prefix + "9999.parquet"
	if err := files.Put(ctx, late, []byte("new retained result")); err != nil {
		t.Fatal(err)
	}
	current, err := files.List(ctx, prefix)
	if err != nil || len(current) != 1301 {
		t.Fatalf("ordinary listing missed publication: %d %v", len(current), err)
	}
	options.CheckpointCursor = second.Checkpoint.NextCursor
	for attempt := 0; ; attempt++ {
		if attempt > 12 {
			t.Fatal("resumed sweep did not finish")
		}
		report, err := store.RunGC(ctx, "tenant-a", options)
		if err != nil || report.Checkpoint.Deleted != 0 {
			t.Fatalf("retained sweep: %+v %v", report.Checkpoint, err)
		}
		record(objects.takePages())
		if report.Checkpoint.Completed {
			break
		}
		if !report.Checkpoint.Paused || report.Checkpoint.NextCursor == options.CheckpointCursor {
			t.Fatalf("resumed cursor stalled: %+v", report.Checkpoint)
		}
		options.CheckpointCursor = report.Checkpoint.NextCursor
	}
	if len(seen) != 1300 || seen[late] {
		t.Fatalf("snapshot missed old names or mixed later publication: names=%d late=%t", len(seen), seen[late])
	}
	options.CheckpointCursor, options.MaxDuration = "", 0
	completed, err := store.RunGC(ctx, "tenant-a", options)
	if err != nil || !completed.Checkpoint.Completed {
		t.Fatalf("fresh sweep did not complete: %+v %v", completed.Checkpoint, err)
	}
	pages = objects.takePages()
	newSeen := false
	for _, page := range pages {
		if page.session == session || page.resumed || !page.before.After(before) {
			t.Fatal("completed sweep reused its old snapshot")
		}
		for _, key := range page.keys {
			newSeen = newSeen || key == late
		}
	}
	if !newSeen {
		t.Fatal("next sweep never visited the new file")
	}
}

func TestGCEnumerationResumeRevalidatesRootsAndReadViews(t *testing.T) {
	for _, protection := range []string{"published-root", "pinned-read-view"} {
		t.Run(protection, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			files, err := OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			objects := &observingGCEnumerationStore{ObjectStore: files}
			store := NewTenantStore(objects, "test")
			if _, err := store.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:seed", Kind: "host"}}}, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
				t.Fatal(err)
			}
			// Retire seed-time legacy index records before applying the one-file
			// budget to the deliberately unreferenced version objects below.
			if _, err := store.RunGC(ctx, "tenant-a", GCOptions{CleanupIndexOrphans: true}); err != nil {
				t.Fatal(err)
			}
			objects.prefix = store.parquetVersionRootPrefix("tenant-a")
			var keys []string
			shards := make(map[string]string)
			for i := range 70 {
				shard := fmt.Sprintf("unreferenced-%03d", i)
				key := store.parquetEntityPageVersionKey("tenant-a", 0, shard)
				data, err := marshalParquetEntityPage(ctx, EntityPageData{TenantID: "tenant-a", Shard: shard, Version: 0,
					Entities: []graph.Entity{{ID: "host:old", Kind: "host"}}})
				if err != nil {
					t.Fatal(err)
				}
				name, err := files.path(key)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(filepath.Dir(name), 0755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(name, data, 0600); err != nil {
					t.Fatal(err)
				}
				keys = append(keys, key)
				shards[key] = shard
			}
			sort.Strings(keys)
			protected := keys[len(keys)-1]
			options := GCOptions{CleanupIndexOrphans: true, MaxDeletes: 1}
			first, err := store.RunGC(ctx, "tenant-a", options)
			if err != nil || !first.Checkpoint.Paused || first.Checkpoint.Deleted != 1 {
				t.Fatalf("first deletion pause: %+v %v", first.Checkpoint, err)
			}
			pages := objects.takePages()
			if len(pages) == 0 {
				t.Fatalf("index candidates were not enumerated: %+v", first.Checkpoint)
			}
			session := pages[0].session
			if protection == "published-root" {
				catalog, meta, err := store.getIndexCatalogWithMeta(ctx, "tenant-a")
				if err != nil {
					t.Fatal(err)
				}
				catalog.EntityPages = append(catalog.EntityPages, EntityPageSpec{Shard: shards[protected], Format: IndexFormatParquet,
					Objects: []IndexObject{{Key: protected}}})
				if _, err := store.putIndexCatalogWithMeta(ctx, "tenant-a", catalog, meta); err != nil {
					t.Fatal(err)
				}
			} else {
				release, err := store.PinReadView(ctx, "tenant-a")
				if err != nil {
					t.Fatal(err)
				}
				defer release()
			}
			options.CheckpointCursor, options.MaxDeletes = first.Checkpoint.NextCursor, 128
			resumed, err := store.RunGC(ctx, "tenant-a", options)
			if err != nil || !resumed.Checkpoint.Completed {
				t.Fatalf("resumed protected cleanup: %+v %v", resumed.Checkpoint, err)
			}
			pages = objects.takePages()
			hits := 0
			for _, page := range pages {
				if page.session != session || !page.resumed {
					t.Fatal("resume failed to reuse candidate enumeration")
				}
				hits += page.hits
			}
			if hits == 0 {
				t.Fatal("protected objects were not rechecked through reused enumeration")
			}
			if _, err := files.Get(ctx, protected); err != nil {
				t.Fatalf("GC deleted newly protected object: %v", err)
			}
			if protection == "published-root" && resumed.Checkpoint.Deleted != len(keys)-2 {
				t.Fatalf("root revalidation kept unrelated orphans: deleted=%d want=%d", resumed.Checkpoint.Deleted, len(keys)-2)
			}
			if protection == "pinned-read-view" && resumed.Checkpoint.DeferredFiles == 0 {
				t.Fatal("new read view did not defer old candidates")
			}
			cold := NewTenantStore(files, "test")
			g, _, err := cold.Load(ctx, "tenant-a")
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := g.GetEntity("host:seed"); !ok {
				t.Fatal("GC damaged the committed graph")
			}
		})
	}
}

func TestGCEnumerationResumeDoesNotCountDeletedSnapshotAnchors(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	objects := &observingGCEnumerationStore{ObjectStore: files}
	store := NewTenantStore(objects, "test")
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	manifest := Manifest{TenantID: "tenant-a", Version: 4, SnapshotVersion: 4,
		SnapshotKey: store.snapshotKey("tenant-a", 4), SnapshotCatalogKey: store.snapshotCatalogKey("tenant-a", 4)}
	if err := putManifestFixture(ctx, store, "tenant-a", manifest); err != nil {
		t.Fatal(err)
	}
	put := func(key string) {
		t.Helper()
		name, err := files.path(key)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(name), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, []byte("snapshot fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for version := int64(1); version <= 4; version++ {
		put(store.snapshotKey("tenant-a", version))
	}
	put(manifest.SnapshotCatalogKey)
	objects.prefix = store.snapshotPrefix("tenant-a")
	// Unrelated names keep this directory's enumeration paginated while the
	// retention decision still concerns exactly four snapshot anchors.
	for i := range 80 {
		put(objects.prefix + fmt.Sprintf("zz-metadata-%03d", i))
	}
	options := GCOptions{KeepSnapshots: 2, MaxDeletes: 1}
	first, err := store.RunGC(ctx, "tenant-a", options)
	if err != nil || !first.Checkpoint.Paused || first.Checkpoint.NextCursor != store.snapshotKey("tenant-a", 1) {
		t.Fatalf("snapshot retention pause: %+v %v", first.Checkpoint, err)
	}
	pages := objects.takePages()
	if len(pages) == 0 {
		t.Fatal("snapshot anchors were not enumerated")
	}
	session := pages[0].session
	if err := files.Delete(ctx, store.snapshotKey("tenant-a", 3)); err != nil {
		t.Fatal(err)
	}
	options.CheckpointCursor, options.MaxDeletes = first.Checkpoint.NextCursor, 128
	resumed, err := store.RunGC(ctx, "tenant-a", options)
	if err != nil || !resumed.Checkpoint.Completed || resumed.DeletedSnapshots != 0 {
		t.Fatalf("phantom anchor affected retention: %+v %v", resumed, err)
	}
	hits := 0
	for _, page := range objects.takePages() {
		if page.session == session && page.resumed {
			hits += page.hits
		}
	}
	if hits == 0 {
		t.Fatal("snapshot test did not exercise resumed enumeration")
	}
	for _, version := range []int64{2, 4} {
		if _, err := files.Get(ctx, store.snapshotKey("tenant-a", version)); err != nil {
			t.Fatalf("lost retained snapshot v%d: %v", version, err)
		}
	}
}
