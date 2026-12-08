package storage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestGCEnumerationRechecksReplacedAndRemovedCandidates(t *testing.T) {
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	ctx := context.Background()
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		if err := files.Put(ctx, "tenant/"+name, []byte("old")); err != nil {
			t.Fatal(err)
		}
	}
	first := files.gcEnumeration.acquire("tenant/", GCOptions{}, time.Now())
	pageCtx := context.WithValue(ctx, gcEnumerationKey{}, first)
	pageCtx = context.WithValue(pageCtx, fileListBeforeKey{}, first.session.before)
	objects, cursor, err := files.ListPage(pageCtx, "tenant/", "", 1)
	if err != nil || len(objects) != 1 || objects[0].Key != "tenant/a" || cursor != "tenant/a" {
		t.Fatalf("first page: %+v %q %v", objects, cursor, err)
	}
	first.finish(cursor, true, time.Now())
	// The same cached name can now have a different inode, size and mtime.
	if err := files.Put(ctx, "tenant/b", []byte("new content")); err != nil {
		t.Fatal(err)
	}
	pathB, _ := files.path("tenant/b")
	newTime := first.session.before.Add(time.Second)
	if err := os.Chtimes(pathB, newTime, newTime); err != nil {
		t.Fatal(err)
	}
	if err := files.Delete(ctx, "tenant/c"); err != nil {
		t.Fatal(err)
	}
	if err := files.Delete(ctx, "tenant/d"); err != nil {
		t.Fatal(err)
	}
	pathD, _ := files.path("tenant/d")
	if err := os.Mkdir(pathD, 0755); err != nil {
		t.Fatal(err)
	}
	second := files.gcEnumeration.acquire("tenant/", GCOptions{CheckpointCursor: cursor}, time.Now())
	if !second.resumed {
		t.Fatal("lost continuation after ordinary writes")
	}
	pageCtx = context.WithValue(ctx, gcEnumerationKey{}, second)
	pageCtx = context.WithValue(pageCtx, fileListBeforeKey{}, second.session.before)
	objects, next, err := files.ListPage(pageCtx, "tenant/", cursor, 10)
	if err != nil || next != "" || len(objects) != 1 || objects[0].Key != "tenant/e" {
		t.Fatalf("cached names exposed stale metadata: %+v %q %v", objects, next, err)
	}
	if second.hits != 1 || second.reads != 0 {
		t.Fatalf("did not reuse directory: %+v", second)
	}
	second.finish("", false, time.Now())
	if data, err := files.Get(ctx, "tenant/b"); err != nil || string(data) != "new content" {
		t.Fatalf("replacement lost: %q %v", data, err)
	}
}

func TestGCEnumerationDoesNotFollowReplacedDirectory(t *testing.T) {
	for _, replacement := range []string{"file", "symlink", "removed"} {
		t.Run(replacement, func(t *testing.T) {
			files := NewFileStore(t.TempDir())
			ctx := context.Background()
			for _, key := range []string{"tenant/a", "tenant/b/old", "tenant/z"} {
				if err := files.Put(ctx, key, []byte("old")); err != nil {
					t.Fatal(err)
				}
			}
			lease := files.gcEnumeration.acquire("tenant/", GCOptions{}, time.Now())
			pageCtx := context.WithValue(ctx, gcEnumerationKey{}, lease)
			_, cursor, err := files.ListPage(pageCtx, "tenant/", "", 1)
			if err != nil || cursor != "tenant/a" {
				t.Fatalf("first page %q %v", cursor, err)
			}
			lease.finish(cursor, true, time.Now())
			path, _ := files.path("tenant/b")
			if err := os.RemoveAll(path); err != nil {
				t.Fatal(err)
			}
			switch replacement {
			case "file":
				if err := os.WriteFile(path, []byte("new file"), 0600); err != nil {
					t.Fatal(err)
				}
			case "symlink":
				outside := t.TempDir()
				if err := os.WriteFile(filepath.Join(outside, "secret"), []byte("protected"), 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(outside, path); err != nil {
					t.Fatal(err)
				}
			}
			resumed := files.gcEnumeration.acquire("tenant/", GCOptions{CheckpointCursor: cursor}, time.Now())
			pageCtx = context.WithValue(ctx, gcEnumerationKey{}, resumed)
			objects, next, err := files.ListPage(pageCtx, "tenant/", cursor, 10)
			if err != nil || next != "" || len(objects) != 1 || objects[0].Key != "tenant/z" {
				t.Fatalf("traversed stale subtree: %+v %q %v", objects, next, err)
			}
			resumed.finish("", false, time.Now())
		})
	}
}

func TestGCEnumerationDirectoryReplacementInvalidatesIdleAndActiveLeases(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	for _, key := range []string{"tenant/a", "tenant/old", "other/a"} {
		if err := files.Put(ctx, key, []byte("old")); err != nil {
			t.Fatal(err)
		}
	}
	lease := files.gcEnumeration.acquire("tenant/", GCOptions{}, time.Now())
	pageCtx := context.WithValue(ctx, gcEnumerationKey{}, lease)
	_, cursor, err := files.ListPage(pageCtx, "tenant/", "", 1)
	if err != nil || cursor == "" {
		t.Fatalf("first page %q %v", cursor, err)
	}
	lease.finish(cursor, true, time.Now())
	other := files.gcEnumeration.acquire("other/", GCOptions{}, time.Now())
	other.finish("other/a", true, time.Now())
	// An idle lease must retain no directory scan/lifecycle pin that could
	// prevent restore or purge from replacing this tenant.
	resume, err := files.beginDirectoryChange(ctx, "tenant")
	if err != nil {
		t.Fatalf("idle enumeration blocked replacement: %v", err)
	}
	defer resume()
	if lease.session.valid {
		t.Fatal("replacement retained old enumeration")
	}
	if !other.session.valid {
		t.Fatal("replacement invalidated unrelated tenant")
	}
	active := files.gcEnumeration.acquire("tenant/", GCOptions{CheckpointCursor: cursor}, time.Now())
	if active.resumed {
		t.Fatal("resumed pre-replacement session")
	}
	path, _ := files.path("tenant")
	if err := os.Rename(path, path+"-old"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, "restored"), []byte("new"), 0600); err != nil {
		t.Fatal(err)
	}
	resume()
	if active.session.valid {
		t.Fatal("session acquired during replacement remained valid")
	}
	active.finish(cursor, true, time.Now())
	current := files.gcEnumeration.acquire("tenant/", GCOptions{CheckpointCursor: cursor}, time.Now())
	pageCtx = context.WithValue(ctx, gcEnumerationKey{}, current)
	objects, _, err := files.ListPage(pageCtx, "tenant/", cursor, 10)
	if err != nil || len(objects) != 1 || objects[0].Key != "tenant/restored" {
		t.Fatalf("replacement names missing: %+v %v", objects, err)
	}
	current.finish(cursor, true, time.Now())
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	if current.session.valid || files.gcEnumeration.bytes != 0 || len(files.gcEnumeration.sessions) != 0 {
		t.Fatal("closed store retained continuation state")
	}
	reopened, err := OpenFileStore(files.root)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	afterRestart := reopened.gcEnumeration.acquire("tenant/", GCOptions{CheckpointCursor: cursor}, time.Now())
	if afterRestart.resumed {
		t.Fatal("process-local enumeration survived reopen")
	}
	afterRestart.finish("", false, time.Now())
}

func TestGCEnumerationPurgeDropsOnlyTargetTenantState(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	if _, err := store.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateTenant(ctx, "tenant-b", TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	first := files.gcEnumeration.acquire(store.tenantObjectPrefix("tenant-a"), GCOptions{}, time.Now())
	second := files.gcEnumeration.acquire(store.tenantObjectPrefix("tenant-b"), GCOptions{}, time.Now())
	first.finish("cursor-a", true, time.Now())
	second.finish("cursor-b", true, time.Now())
	if _, err := store.PurgeTenant(ctx, "tenant-a", true); err != nil {
		t.Fatal(err)
	}
	if first.session.valid || !second.session.valid {
		t.Fatal("purge did not isolate enumeration invalidation to its tenant")
	}
}

func TestGCEnumerationColdContinuationStillReclaimsCandidates(t *testing.T) {
	for _, fallback := range []string{"oversized", "evicted", "reopened"} {
		t.Run(fallback, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			files, err := OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = files.Close() }()
			store := NewTenantStore(files, "test")
			if _, err := store.InitTenant(ctx, "tenant-a"); err != nil {
				t.Fatal(err)
			}
			for i := range 6 {
				key := store.entityRecordKey("tenant-a", fmt.Sprintf("host:obsolete-%d", i))
				if err := files.Put(ctx, key, []byte("obsolete legacy record")); err != nil {
					t.Fatal(err)
				}
			}
			if fallback == "oversized" {
				files.gcEnumeration.directoryMax = 1
			}
			options := GCOptions{CleanupIndexOrphans: true, MaxDeletes: 1}
			first, err := store.RunGC(ctx, "tenant-a", options)
			if err != nil || !first.Checkpoint.Paused || first.DeletedEntityRecords != 1 {
				t.Fatalf("initial cleanup: %+v %v", first.Checkpoint, err)
			}
			switch fallback {
			case "evicted":
				files.gcEnumeration.invalidate(store.tenantObjectPrefix("tenant-a"))
			case "reopened":
				if err := files.Close(); err != nil {
					t.Fatal(err)
				}
				files, err = OpenFileStore(files.root)
				if err != nil {
					t.Fatal(err)
				}
				store = NewTenantStore(files, "test")
			}
			options.CheckpointCursor, options.MaxDeletes = first.Checkpoint.NextCursor, 32
			report, err := store.RunGC(ctx, "tenant-a", options)
			if err != nil || !report.Checkpoint.Completed || report.DeletedEntityRecords != 5 {
				t.Fatalf("cold continuation lost work: %+v %v", report, err)
			}
			remaining, err := files.List(ctx, store.entityRecordPrefix("tenant-a"))
			if err != nil || len(remaining) != 0 {
				t.Fatalf("remaining candidates: %+v %v", remaining, err)
			}
			if _, _, err := store.Load(ctx, "tenant-a"); err != nil {
				t.Fatalf("cold continuation damaged current graph: %v", err)
			}
		})
	}
}
