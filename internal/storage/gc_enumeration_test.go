package storage

import (
	"errors"
	"io/fs"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

func enumerationNames(names ...string) []os.DirEntry {
	entries := make([]os.DirEntry, len(names))
	for i, name := range names {
		entries[i] = gcEnumerationName{name: name}
	}
	return entries
}

func enumerationNow() time.Time { return time.Date(2026, 11, 14, 0, 0, 0, 0, time.UTC) }

func TestGCEnumerationCacheBoundsActiveSessionsWithoutEvictingBorrowedEntries(t *testing.T) {
	cache := &gcEnumerationCache{maxBytes: 800, directoryMax: 600}
	first := cache.acquire("first/", GCOptions{}, enumerationNow())
	second := cache.acquire("second/", GCOptions{}, enumerationNow())
	first.put("one", enumerationNames("a"))
	second.put("two", enumerationNames("b"))
	if _, ok := first.get("one"); !ok {
		t.Fatal("first directory unexpectedly cold")
	}
	// Both sessions are still checked out: a ListPage may be holding their
	// slices, including an ancestor in the very session trying to add a child.
	first.put("child", enumerationNames("d"))
	second.put("three", enumerationNames("c"))
	for lease, dir := range map[*gcEnumerationLease]string{first: "child", second: "three"} {
		if _, ok := lease.get(dir); ok {
			t.Fatalf("full active cache retained another directory %q", dir)
		}
	}
	for lease, dir := range map[*gcEnumerationLease]string{first: "one", second: "two"} {
		if _, ok := lease.get(dir); !ok {
			t.Fatalf("borrowed directory %q was evicted", dir)
		}
	}
	if cache.bytes <= 0 || cache.bytes > 800 || cache.lru.Len() != 2 {
		t.Fatalf("invalid retained budget: bytes=%d directories=%d", cache.bytes, cache.lru.Len())
	}
	if !first.session.inUse || !second.session.inUse {
		t.Fatal("budget eviction took ownership of an active session")
	}
	// Once the other session becomes idle, it can safely yield its retained
	// snapshot to an active scan. The active ancestor must still stay charged.
	second.finish("two/b", true, enumerationNow())
	first.put("three", enumerationNames("c"))
	if _, ok := first.get("one"); !ok {
		t.Fatal("active ancestor was evicted despite an idle victim")
	}
	if _, ok := first.get("three"); !ok {
		t.Fatal("idle directory did not make room for a bounded insertion")
	}
	second = cache.acquire("second/", GCOptions{CheckpointCursor: "two/b"}, enumerationNow())
	if second == nil || !second.resumed {
		t.Fatal("directory eviction unexpectedly destroyed the continuation cursor")
	}
	if _, ok := second.get("two"); ok {
		t.Fatal("idle victim did not fall back to cold enumeration")
	}
	first.finish("one/a", false, enumerationNow())
	second.finish("two/b", false, enumerationNow())
	if cache.bytes != 0 || cache.lru.Len() != 0 || len(cache.sessions) != 0 {
		t.Fatal("discarded sessions retained directory memory")
	}
}

func TestGCEnumerationCacheEvictsLeastRecentlyUsedIdleDirectory(t *testing.T) {
	cache := &gcEnumerationCache{maxBytes: 800, directoryMax: 600}
	first := cache.acquire("first/", GCOptions{}, enumerationNow())
	first.put("one", enumerationNames("a"))
	first.finish("one/a", true, enumerationNow())
	second := cache.acquire("second/", GCOptions{}, enumerationNow())
	second.put("two", enumerationNames("b"))
	second.finish("two/b", true, enumerationNow())
	first = cache.acquire("first/", GCOptions{CheckpointCursor: "one/a"}, enumerationNow())
	if _, ok := first.get("one"); !ok {
		t.Fatal("missing hot directory")
	}
	first.finish("one/a", true, enumerationNow())
	third := cache.acquire("third/", GCOptions{}, enumerationNow())
	third.put("three", enumerationNames("c"))
	if _, ok := first.get("one"); !ok {
		t.Fatal("cache hit did not protect the recent idle snapshot")
	}
	if _, ok := second.get("two"); ok {
		t.Fatal("least recently used idle directory was not evicted")
	}
	if cache.bytes > 800 || cache.lru.Len() != 2 {
		t.Fatalf("LRU insertion exceeded budget: %d bytes, %d entries", cache.bytes, cache.lru.Len())
	}
}

func TestGCEnumerationCacheRejectsOversizedDirectories(t *testing.T) {
	cache := &gcEnumerationCache{maxBytes: 500, directoryMax: 400}
	lease := cache.acquire("tenant/", GCOptions{}, enumerationNow())
	lease.put("small", enumerationNames("a"))
	retained := cache.bytes
	lease.put("large", enumerationNames(strings.Repeat("a", 100)))
	if _, ok := lease.get("large"); ok || cache.bytes != retained {
		t.Fatal("oversized directory displaced the bounded hot snapshot")
	}
	if _, ok := lease.get("small"); !ok {
		t.Fatal("oversized insertion evicted an existing directory")
	}
	// A miss leaves callers free to enumerate from disk; it does not reserve
	// memory or create a partially populated directory snapshot.
	lease.forget("small")
	if cache.bytes != 0 || cache.lru.Len() != 0 {
		t.Fatal("forget did not release retained bytes")
	}
	lease.put("larger-than-total", enumerationNames(strings.Repeat("b", 1000)))
	if _, ok := lease.get("larger-than-total"); ok || cache.bytes != 0 {
		t.Fatal("directory larger than the global budget entered the cache")
	}
}

func TestGCEnumerationCacheSessionCapacityAndIdleTTL(t *testing.T) {
	now := enumerationNow()
	cache := &gcEnumerationCache{maxSessions: 2, ttl: time.Minute}
	first := cache.acquire("first/", GCOptions{}, now)
	first.finish("first/a", true, now)
	second := cache.acquire("second/", GCOptions{}, now.Add(time.Second))
	second.finish("second/a", true, now.Add(time.Second))
	first = cache.acquire("first/", GCOptions{CheckpointCursor: "first/a"}, now.Add(2*time.Second))
	if first == nil || !first.resumed {
		t.Fatal("matching continuation did not resume")
	}
	first.finish("first/b", true, now.Add(2*time.Second))
	third := cache.acquire("third/", GCOptions{}, now.Add(3*time.Second))
	if third == nil || len(cache.sessions) != 2 || cache.sessions["second/"] != nil {
		t.Fatal("capacity did not evict the oldest idle session")
	}
	// Expired idle state must not be reused, while an active lease survives a
	// long turn and is never stolen to make room for another caller.
	first = cache.acquire("first/", GCOptions{CheckpointCursor: "first/b"}, now.Add(2*time.Minute))
	if first == nil || first.resumed || cache.sessions["third/"] != third.session {
		t.Fatal("idle TTL expired active state or resumed stale state")
	}
	if cache.acquire("fourth/", GCOptions{}, now.Add(3*time.Minute)) != nil {
		t.Fatal("session capacity was exceeded when every slot was active")
	}
}

func TestGCEnumerationCacheRequiresMatchingPolicyAndCursor(t *testing.T) {
	base := GCOptions{KeepSnapshots: 2, DeadLetterMaxAge: time.Hour, TaskMaxAge: 2 * time.Hour,
		IngestReceiptMaxAge: 3 * time.Hour, ReaderMaxAge: 4 * time.Hour, ReaderScanLimit: 100,
		CleanupIndexOrphans: true, MaxDeletes: 8, MaxDuration: time.Second}
	cases := []struct {
		name   string
		change func(*GCOptions)
		resume bool
	}{
		{"same", func(*GCOptions) {}, true},
		{"delete-budget", func(o *GCOptions) { o.MaxDeletes++ }, true},
		{"time-budget", func(o *GCOptions) { o.MaxDuration *= 2 }, true},
		{"snapshots", func(o *GCOptions) { o.KeepSnapshots++ }, false},
		{"deadletters", func(o *GCOptions) { o.DeadLetterMaxAge++ }, false},
		{"tasks", func(o *GCOptions) { o.TaskMaxAge++ }, false},
		{"receipts", func(o *GCOptions) { o.IngestReceiptMaxAge++ }, false},
		{"reader-age", func(o *GCOptions) { o.ReaderMaxAge++ }, false},
		{"reader-limit", func(o *GCOptions) { o.ReaderScanLimit++ }, false},
		{"index-cleanup", func(o *GCOptions) { o.CleanupIndexOrphans = false }, false},
		{"dry-run", func(o *GCOptions) { o.DryRun = true }, false},
		{"entity-records", func(o *GCOptions) { o.SkipEntityRecordCleanup = true }, false},
		{"different-cursor", func(o *GCOptions) { o.CheckpointCursor = "other" }, false},
		{"fresh-sweep", func(o *GCOptions) { o.CheckpointCursor = "" }, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cache := &gcEnumerationCache{}
			previous := cache.acquire("tenant/", base, enumerationNow())
			previous.put("dir", enumerationNames("old"))
			previous.finish("cursor", true, enumerationNow())
			nextOptions := base
			nextOptions.CheckpointCursor = "cursor"
			tc.change(&nextOptions)
			next := cache.acquire("tenant/", nextOptions, enumerationNow().Add(time.Second))
			if next == nil || next.resumed != tc.resume {
				t.Fatalf("resumed=%v, want %v", next != nil && next.resumed, tc.resume)
			}
			_, hit := next.get("dir")
			if hit != tc.resume || (next.session == previous.session) != tc.resume {
				t.Fatal("continuation retained incompatible traversal state")
			}
			wantBefore := enumerationNow().Add(time.Second)
			if tc.resume {
				wantBefore = enumerationNow()
			}
			if !next.session.before.Equal(wantBefore) {
				t.Fatal("sweep cutoff was not preserved for matching continuation")
			}
		})
	}
}

func TestGCEnumerationCacheCheckoutIsExclusive(t *testing.T) {
	cache := &gcEnumerationCache{}
	first := cache.acquire("tenant/", GCOptions{}, enumerationNow())
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			if cache.acquire("tenant/", GCOptions{CheckpointCursor: "cursor"}, enumerationNow()) != nil {
				t.Error("concurrent GC obtained the active session")
			}
		})
	}
	wg.Wait()
	first.finish("cursor", true, enumerationNow())
	next := cache.acquire("tenant/", GCOptions{CheckpointCursor: "cursor"}, enumerationNow())
	if next == nil || !next.resumed {
		t.Fatal("session was not available after exclusive ownership ended")
	}
}

func TestGCEnumerationCacheInvalidatedLeaseCannotDiscardReplacement(t *testing.T) {
	for _, keep := range []bool{false, true} {
		t.Run(map[bool]string{false: "discard", true: "continue"}[keep], func(t *testing.T) {
			cache := &gcEnumerationCache{}
			old := cache.acquire("tenant/", GCOptions{}, enumerationNow())
			old.put("dir", enumerationNames("before-restore"))
			cache.invalidate("tenant/")
			if _, hit := old.get("dir"); hit || cache.bytes != 0 {
				t.Fatal("invalidation retained stale enumeration")
			}
			next := cache.acquire("tenant/", GCOptions{}, enumerationNow())
			next.put("dir", enumerationNames("after-restore"))
			retained := cache.bytes
			old.finish("old-cursor", keep, enumerationNow())
			entries, hit := next.get("dir")
			if !hit || entries[0].Name() != "after-restore" || cache.sessions["tenant/"] != next.session || cache.bytes != retained {
				t.Fatal("finishing a stale lease discarded replacement state")
			}
		})
	}
}

func TestGCEnumerationCacheDiscardDropsCanceledOrFailedTurn(t *testing.T) {
	cache := &gcEnumerationCache{}
	old := cache.acquire("tenant/", GCOptions{}, enumerationNow())
	old.put("dir", enumerationNames("old"))
	// RunGC uses keep=false for cancellation, error and completed sweeps.
	old.finish("cursor", false, enumerationNow())
	next := cache.acquire("tenant/", GCOptions{CheckpointCursor: "cursor"}, enumerationNow())
	if next == nil || next.resumed || cache.bytes != 0 {
		t.Fatal("failed/canceled turn was accepted as a continuation")
	}
	if _, hit := next.get("dir"); hit {
		t.Fatal("failed/canceled turn kept directory entries")
	}
}

type enumerationMutableEntry struct {
	name  string
	isDir bool
	info  fs.FileInfo
}

func (e *enumerationMutableEntry) Name() string      { return e.name }
func (e *enumerationMutableEntry) IsDir() bool       { return e.isDir }
func (e *enumerationMutableEntry) Type() fs.FileMode { return fs.ModeDir }
func (e *enumerationMutableEntry) Info() (fs.FileInfo, error) {
	panic("metadata must not enter enumeration cache")
}

func TestGCEnumerationCacheCopiesNamesWithoutFileMetadata(t *testing.T) {
	cache := &gcEnumerationCache{}
	lease := cache.acquire("tenant/", GCOptions{}, enumerationNow())
	entry := &enumerationMutableEntry{name: "original", isDir: true}
	original := []os.DirEntry{entry}
	lease.put("dir", original)
	entry.name, entry.isDir = "replaced", false
	original[0] = gcEnumerationName{name: "another"}
	got, hit := lease.get("dir")
	if !hit || len(got) != 1 || got[0].Name() != "original" || !got[0].IsDir() || got[0].Type() != fs.ModeDir {
		t.Fatal("cached enumeration aliased the caller's entries")
	}
	if _, ok := got[0].(gcEnumerationName); !ok {
		t.Fatal("retained original DirEntry and its possible FileInfo cache")
	}
	if info, err := got[0].Info(); info != nil || !errors.Is(err, fs.ErrInvalid) {
		t.Fatal("enumeration snapshot exposed stale file metadata")
	}
}

func TestGCEnumerationCacheRestrictsAndForgetsBranches(t *testing.T) {
	cache := &gcEnumerationCache{}
	lease := cache.acquire("tenant/", GCOptions{}, enumerationNow())
	for _, dir := range []string{"/root", "/root/active", "/root/active/child", "/root/other", "/root/active-alias"} {
		lease.put(dir, enumerationNames("a"))
	}
	lease.restrict("/root/active")
	for _, dir := range []string{"/root", "/root/active", "/root/active/child"} {
		if _, hit := lease.get(dir); !hit {
			t.Fatalf("active path %q was discarded", dir)
		}
		lease.forget(dir)
	}
	for _, dir := range []string{"/root/other", "/root/active-alias"} {
		if _, hit := lease.get(dir); hit {
			t.Fatalf("unrelated branch %q was retained", dir)
		}
	}
	if cache.bytes != 0 || cache.lru.Len() != 0 {
		t.Fatal("completed branches retained a directory tree")
	}
}
