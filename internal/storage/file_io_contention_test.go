package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestFileStorePruneDoesNotQueueBehindSlowIO(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	key := "gc/versions/v1/part"
	if err := files.Put(ctx, key, []byte("obsolete")); err != nil {
		t.Fatal(err)
	}
	// A stalled filesystem call in another tenant still owns one shared permit.
	release, err := files.beginOperation(ctx, "usage/slow-stat")
	if err != nil {
		t.Fatal(err)
	}
	release = sync.OnceFunc(release)
	defer release()
	if err := files.Delete(ctx, key); err != nil {
		t.Fatalf("optional parent pruning waited behind slow IO: %v", err)
	}
	if _, _, err := files.GetWithMeta(ctx, "foreground/missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing-object lookup blocked behind pruning: %v", err)
	}
	if err := files.Put(ctx, "foreground/value", []byte("acknowledged")); err != nil {
		t.Fatalf("foreground write blocked behind pruning: %v", err)
	}
	if _, err := os.Stat(filepath.Join(files.root, "gc/versions/v1")); err != nil {
		t.Fatalf("busy pruning did not defer the empty directory: %v", err)
	}
	release()
	// Later GC may have no newly deleted keys; it must still retry deferred work.
	if err := files.pruneEmptyObjectParents(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(files.root, "gc")); !os.IsNotExist(err) {
		t.Fatalf("deferred empty parents were not reclaimed: %v", err)
	}
	if data, err := files.Get(ctx, "foreground/value"); err != nil || string(data) != "acknowledged" {
		t.Fatalf("pruning lost a foreground write: %q %v", data, err)
	}
}

type usageSlowStatStore struct {
	*FileStore
	dir     string
	entries []os.DirEntry
}

func (s *usageSlowStatStore) UnwrapObjectStore() ObjectStore { return s.FileStore }

func (s *usageSlowStatStore) ListPage(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, string, error) {
	if prefix == "test/tenants/usage/" {
		ctx.Value(fileListDirectoriesKey{}).(*fileListDirectories).set(s.dir, s.entries)
	}
	return s.FileStore.ListPage(ctx, prefix, after, limit)
}

func TestTenantUsageSlowStatDoesNotQueueGCBehindForeground(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := NewTenantStore(files, "test")
	defer store.ShutdownTasks(context.Background())
	for _, tenant := range []string{"usage", "gc"} {
		if _, err := store.InitTenant(ctx, tenant); err != nil {
			t.Fatal(err)
		}
	}
	expired := putExpiredDeadLetter(t, ctx, store, "gc", "agent", "expired")
	if err := files.Put(ctx, "test/tenants/usage/historical/one", []byte("value")); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(files.root, "test/tenants/usage/historical")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	entered, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	block := sync.OnceFunc(func() { close(entered); <-resume })
	store.Objects = &usageSlowStatStore{FileStore: files, dir: dir, entries: []os.DirEntry{
		blockedListEntry{DirEntry: entries[0], onStat: block},
	}}
	done := make(chan error, 1)
	go func() { _, err := store.TenantUsage(ctx, "usage"); done <- err }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("usage never reached the slow stat")
	}
	// Run real GC while usage owns an IO permit. Its durable deletes must
	// finish, and optional directory pruning must not queue an exclusive wait.
	foreground, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	if _, err := store.RunGC(foreground, "gc", GCOptions{DeadLetterMaxAge: time.Hour}); err != nil {
		t.Fatalf("GC waited behind usage: %v", err)
	}
	if _, _, err := files.GetWithMeta(foreground, expired); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GC deletion or missing-object lookup failed: %v", err)
	}
	if _, err := store.Commit(foreground, "gc", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:live", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatalf("foreground commit blocked behind usage/GC: %v", err)
	}
	unblock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := store.RunGC(ctx, "gc", GCOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Dir(filepath.Join(files.root, expired))); !os.IsNotExist(err) {
		t.Fatalf("subsequent GC did not retry empty-directory cleanup: %v", err)
	}
}

type blockedListEntry struct {
	os.DirEntry
	onTraverse func()
	onStat     func()
}

func (e blockedListEntry) IsDir() bool {
	if e.onTraverse != nil {
		e.onTraverse()
	}
	return e.DirEntry.IsDir()
}

func (e blockedListEntry) Info() (os.FileInfo, error) {
	if e.onStat != nil {
		e.onStat()
	}
	return e.DirEntry.Info()
}

func blockedFileListing(t *testing.T, files *FileStore) (context.Context, <-chan struct{}, func()) {
	t.Helper()
	dir := filepath.Join(files.root, "scan")
	if err := files.Put(context.Background(), "scan/old", []byte("original")); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	entered, resume := make(chan struct{}), make(chan struct{})
	block := sync.OnceFunc(func() { close(entered); <-resume })
	cache := newFileListDirectories()
	cache.set(dir, []os.DirEntry{blockedListEntry{DirEntry: entries[0], onTraverse: block}})
	return context.WithValue(context.Background(), fileListDirectoriesKey{}, cache), entered, sync.OnceFunc(func() { close(resume) })
}

func TestFileStoreListingYieldsGlobalIOWhileTraversing(t *testing.T) {
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	ctx, entered, resume := blockedFileListing(t, files)
	defer resume()
	done := make(chan error, 1)
	go func() {
		items, _, err := files.ListPage(ctx, "scan/", "", 1)
		if err == nil && (len(items) != 1 || items[0].Key != "scan/old") {
			err = errors.New("listing lost original object")
		}
		done <- err
	}()
	<-entered
	unlock, acquired, err := files.tryLockDirectoryIO(ctx, directoryIOCapacity)
	if err != nil || !acquired {
		t.Fatalf("listing retained a global permit between filesystem calls: acquired=%t err=%v", acquired, err)
	}
	unlock()
	resume()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestFileStoreCanceledListingReleasesReplacementAndClose(t *testing.T) {
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	ctx, entered, resume := blockedFileListing(t, files)
	defer resume()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, _, err := files.ListPage(ctx, "scan/", "", 1); done <- err }()
	<-entered
	cancel()
	resume()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled listing: %v", err)
	}
	changeCtx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	release, err := files.beginDirectoryChange(changeCtx, "scan")
	if err != nil {
		t.Fatalf("canceled listing retained a scan pin: %v", err)
	}
	release()
	closed := make(chan error, 1)
	go func() { closed <- files.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-changeCtx.Done():
		t.Fatal("canceled listing retained directory ownership")
	}
}

func TestFileStoreDeferredPruningBoundsMemoryAndPreservesFiles(t *testing.T) {
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	var keys []string
	for i := 0; i < maxPendingParentPrunes*2; i++ {
		keys = append(keys, fmt.Sprintf("versions/v%d/part", i))
	}
	files.deferParentPrunes(keys)
	files.deferParentPrunes(keys)
	if got := len(files.runtime.pendingPrunes); got != maxPendingParentPrunes {
		t.Fatalf("retry state did not deduplicate and bound parents: %d", got)
	}
	// A parent can be reused before its retry; only rmdir may decide emptiness.
	ctx := context.Background()
	if err := files.Put(ctx, keys[0], []byte("new live object")); err != nil {
		t.Fatal(err)
	}
	for len(files.runtime.pendingPrunes) != 0 {
		if err := files.pruneEmptyObjectParents(ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
	if data, err := files.Get(ctx, keys[0]); err != nil || string(data) != "new live object" {
		t.Fatalf("deferred pruning lost a recreated object: %q %v", data, err)
	}
}

func TestFileStoreDirectoryReplacementWaitsForScanWithoutGlobalIO(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		name := "completed"
		if canceled {
			name = "canceled"
		}
		t.Run(name, func(t *testing.T) {
			files, err := OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			ctx, entered, resume := blockedFileListing(t, files)
			defer resume()
			listed := make(chan error, 1)
			go func() { _, _, err := files.ListPage(ctx, "scan/", "", 1); listed <- err }()
			<-entered
			changeCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			changed := make(chan error, 1)
			go func() {
				release, err := files.beginDirectoryChange(changeCtx, "scan")
				if err == nil {
					// A page's pin is released just before ListPage returns.
					files.runtime.mu.Lock()
					if len(files.runtime.directoryScans) != 0 {
						err = errors.New("replacement bypassed an active scan")
					}
					files.runtime.mu.Unlock()
					release()
				}
				changed <- err
			}()
			deadline := time.Now().Add(5 * time.Second)
			for {
				files.runtime.mu.Lock()
				pending := files.runtime.directoryChanges["scan/"] != nil
				files.runtime.mu.Unlock()
				if pending {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("replacement never reached the scan barrier")
				}
				time.Sleep(time.Millisecond)
			}
			select {
			case err := <-changed:
				t.Fatalf("replacement finished while scan was blocked: %v", err)
			default:
			}
			otherCtx, otherCancel := context.WithTimeout(context.Background(), time.Second)
			defer otherCancel()
			if err := files.Put(otherCtx, "other/value", []byte("live")); err != nil {
				t.Fatalf("replacement waiting on a scan blocked another tenant: %v", err)
			}
			if canceled {
				cancel()
				if err := <-changed; !errors.Is(err, context.Canceled) {
					t.Fatalf("canceled replacement: %v", err)
				}
				if _, err := files.Get(otherCtx, "scan/old"); err != nil {
					t.Fatalf("canceled replacement retained the subtree barrier: %v", err)
				}
			}
			resume()
			if err := <-listed; err != nil {
				t.Fatal(err)
			}
			if !canceled {
				if err := <-changed; err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
