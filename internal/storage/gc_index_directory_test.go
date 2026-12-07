package storage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestGCIndexOversizedDirectoryResumesWithoutRereading(t *testing.T) {
	files, store, _ := gcIndexScanFixture(t, 3)
	ctx := context.Background()
	store.WriteIndexFlatLayout = true
	var want []string
	for i := 0; i < 32; i++ {
		key := store.parquetSecondaryIndexShardVersionKey("tenant-a", 1, "host", fmt.Sprintf("field%02d", i), "s_00")
		if err := files.Put(ctx, key, []byte("payload")); err != nil {
			t.Fatal(err)
		}
		want = append(want, key)
	}
	slices.Sort(want)
	prefix := store.parquetVersionRootPrefix("tenant-a")
	for _, directoryMax := range []int{gcEnumerationDirectoryMax, 1024} {
		files.gcEnumeration.directoryMax = directoryMax
		opts := GCOptions{DryRun: true}
		reads, hits := 0, 0
		var got []string
		for page := 0; ; page++ {
			if page > len(want) {
				t.Fatal("cursor did not finish")
			}
			lease := files.gcEnumeration.acquire(store.tenantObjectPrefix("tenant-a"), opts, time.Now())
			if lease == nil || lease.resumed != (page > 0) {
				t.Fatalf("lease not resumed at page %d", page)
			}
			scan := &gcIndexListing{prefix: prefix, scope: "test/tenants", beforeVersion: 3, dryRun: true, maxSteps: 10000, duration: time.Hour}
			pageCtx := context.WithValue(context.WithValue(ctx, gcEnumerationKey{}, lease), gcIndexListingKey{}, scan)
			items, next, err := files.ListPage(pageCtx, prefix, opts.CheckpointCursor, 4)
			if err != nil {
				t.Fatal(err)
			}
			for _, item := range items {
				got = append(got, item.Key)
			}
			reads += lease.reads
			hits += lease.hits
			lease.finish(next, next != "", time.Now())
			if next == "" {
				break
			}
			if page == 0 && directoryMax == 1024 && files.gcEnumeration.spillFiles != 1 {
				t.Fatalf("expected oversized directory on scratch, got %d", files.gcEnumeration.spillFiles)
			}
			opts.CheckpointCursor = next
		}
		if !slices.Equal(got, want) || reads != 2 || hits == 0 {
			t.Fatalf("budget=%d reads=%d hits=%d keys=%v", directoryMax, reads, hits, got)
		}
		if files.gcEnumeration.spillFiles != 0 || files.gcEnumeration.spillBytes != 0 {
			t.Fatal("scratch allocation survived completed scan")
		}
	}
}

func TestGCIndexScratchInvalidationDuringVisit(t *testing.T) {
	var cache gcEnumerationCache
	cache.directoryMax = 1
	lease := cache.acquire("prefix", GCOptions{}, time.Now())
	names := []os.DirEntry{gcEnumerationName{name: "a"}, gcEnumerationName{name: "b", isDir: true}}
	if err := lease.keepIndexDirectory(context.Background(), "dir", names); err != nil {
		t.Fatal(err)
	}
	directory, release := lease.borrowIndexDirectory("dir")
	if directory == nil || directory.spill == nil {
		t.Fatal("missing scratch file")
	}
	lease.finish("", false, time.Now())
	var got []string
	err := directory.spill.visit(context.Background(), func(os.DirEntry) bool { return true }, func(entry os.DirEntry) error {
		if entry.IsDir() != (entry.Name() == "b") {
			t.Errorf("wrong type for %s", entry.Name())
		}
		got = append(got, entry.Name())
		return nil
	})
	release()
	if err != nil || !slices.Equal(got, []string{"a", "b"}) || cache.spillFiles != 0 || cache.spillBytes != 0 {
		t.Fatalf("names=%v files=%d bytes=%d err=%v", got, cache.spillFiles, cache.spillBytes, err)
	}
}

func TestGCIndexScratchUnavailableUsesColdCursor(t *testing.T) {
	files, store, _ := gcIndexScanFixture(t, 3)
	ctx := context.Background()
	store.WriteIndexFlatLayout = true
	var keys []string
	for i := 0; i < 6; i++ {
		key := store.parquetEntityPageVersionKey("tenant-a", 1, fmt.Sprint(i))
		if err := files.Put(ctx, key, []byte("data")); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
	}
	slices.Sort(keys)
	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "absent"))
	files.gcEnumeration.directoryMax = 1
	prefix := store.parquetVersionRootPrefix("tenant-a")
	lease := files.gcEnumeration.acquire(store.tenantObjectPrefix("tenant-a"), GCOptions{DryRun: true}, time.Now())
	defer lease.finish("", false, time.Now())
	var got []string
	var cursor string
	for page := 0; ; page++ {
		if page > len(keys) {
			t.Fatal("cold cursor did not finish")
		}
		scan := &gcIndexListing{prefix: prefix, scope: "test/tenants", beforeVersion: 3, dryRun: true, maxSteps: 10000, duration: time.Hour}
		pageCtx := context.WithValue(context.WithValue(ctx, gcEnumerationKey{}, lease), gcIndexListingKey{}, scan)
		items, next, err := files.ListPage(pageCtx, prefix, cursor, 2)
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range items {
			got = append(got, item.Key)
		}
		if next == "" {
			break
		}
		cursor = next
	}
	if !slices.Equal(got, keys) || files.gcEnumeration.spillFiles != 0 || lease.reads <= 2 {
		t.Fatalf("keys=%v scratch files=%d reads=%d", got, files.gcEnumeration.spillFiles, lease.reads)
	}
}
