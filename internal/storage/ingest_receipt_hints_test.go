package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestIngestReceiptHintsBoundAllLoadsAndRetainOnlyUntilCutoff(t *testing.T) {
	finished := time.Now().UTC()
	for _, tc := range []struct {
		name                   string
		bytes, entries, tenant int
	}{
		{"entries", 1 << 20, 3, 3}, {"bytes", 1024, 100, 100}, {"tenant", 1 << 20, 10, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &ingestReceiptHintCache{maxBytes: tc.bytes, maxEntries: tc.entries, maxPerTenant: tc.tenant}
			for i := range 20 {
				prefix := fmt.Sprintf("tenant-%d/", i%2)
				lease, hit := c.acquire(prefix, fmt.Sprintf("%srecord-%d", prefix, i), finished.Add(-time.Hour))
				if hit {
					t.Fatal("new key hit")
				}
				// Include unfinished loads in the limit, not just cacheable results.
				if i%2 == 0 {
					c.finish(lease, finished)
				}
				if len(c.entries) > tc.entries || c.bytes > tc.bytes {
					t.Fatalf("unbounded cache: %d entries %d bytes", len(c.entries), c.bytes)
				}
				for _, q := range c.tenants {
					if q.Len() > tc.tenant {
						t.Fatal("tenant exceeded budget")
					}
				}
			}
			c.invalidatePrefix("")
			if c.bytes != 0 || c.lru.Len() != 0 || len(c.entries) != 0 || len(c.tenants) != 0 {
				t.Fatal("clear retained allocations")
			}
		})
	}
	c := &ingestReceiptHintCache{}
	lease, _ := c.acquire("a/", "a/key", finished)
	c.finish(lease, finished)
	if _, hit := c.acquire("a/", "a/key", finished); !hit {
		t.Fatal("exact cutoff must retain")
	}
	for range 3 {
		if _, hit := c.acquire("a/", "a/key", finished.Add(-time.Minute)); !hit {
			t.Fatal("retention window hit lost")
		}
	}
	lease, hit := c.acquire("a/", "a/key", finished.Add(time.Nanosecond))
	if hit {
		t.Fatal("hits renewed completion time or ignored shorter TTL")
	}
	c.finish(lease, time.Time{})
	if len(c.entries) != 0 {
		t.Fatal("unknown result retained a load reservation")
	}
}

func TestIngestReceiptHintsRejectStaleRefill(t *testing.T) {
	finished := time.Now().UTC()
	for _, invalidate := range []string{"key", "prefix", "all", "eviction"} {
		t.Run(invalidate, func(t *testing.T) {
			c := &ingestReceiptHintCache{maxEntries: 1}
			old, _ := c.acquire("a/", "a/key", finished)
			switch invalidate {
			case "key":
				c.invalidate("a/key")
			case "prefix":
				c.invalidatePrefix("a/")
			case "all":
				c.invalidatePrefix("")
			case "eviction":
				c.acquire("b/", "b/key", finished)
			}
			fresh, _ := c.acquire("a/", "a/key", finished)
			c.finish(old, finished.Add(time.Hour))
			if _, hit := c.acquire("a/", "a/key", finished); hit {
				t.Fatal("stale lease filled replacement entry")
			}
			c.finish(fresh, finished)
			if _, hit := c.acquire("a/", "a/key", finished); !hit {
				t.Fatal("fresh lease did not fill")
			}
		})
	}
}

func TestIngestReceiptHintsConcurrentInvalidation(t *testing.T) {
	c := &ingestReceiptHintCache{maxEntries: 32, maxPerTenant: 8}
	finished := time.Now().UTC()
	var workers sync.WaitGroup
	for worker := range 8 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for i := range 200 {
				prefix := fmt.Sprintf("tenant-%d/", worker%2)
				key := fmt.Sprintf("%skey-%d", prefix, i%16)
				lease, _ := c.acquire(prefix, key, finished.Add(-time.Second))
				if i%3 == 0 {
					c.invalidate(key)
				}
				if i%13 == 0 {
					c.invalidatePrefix(prefix)
				}
				c.finish(lease, finished)
			}
		}()
	}
	workers.Wait()
	c.invalidatePrefix("")
	if c.bytes != 0 || c.lru.Len() != 0 {
		t.Fatal("concurrent cleanup leaked cache entries")
	}
}

func TestIngestReceiptHintsFollowLocalLifecycle(t *testing.T) {
	ctx := context.Background()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = files.Close() })
	store := NewTenantStore(files, "test")
	if _, err := store.Ingest(ctx, "tenant-a", ingestEntityRequest("initial", "host:initial")); err != nil {
		t.Fatal(err)
	}
	prefix := store.tenantObjectPrefix("tenant-a")
	key := prefix + "ingest/agent/batches/collector-a/initial.parquet"
	finished := time.Now().UTC()
	fill := func() *ingestReceiptHint {
		lease, _ := files.ingestReceiptHints.acquire(prefix, key, finished)
		files.ingestReceiptHints.finish(lease, finished)
		return lease
	}
	assertAbsent := func(old *ingestReceiptHint) {
		t.Helper()
		files.ingestReceiptHints.finish(old, finished)
		if files.ingestReceiptHints.entries[key] != nil {
			t.Fatal("lifecycle kept stale receipt hint")
		}
	}
	lease := fill()
	if err := files.Put(ctx, key, []byte("replacement")); err != nil {
		t.Fatal(err)
	}
	assertAbsent(lease)
	lease = fill()
	if err := files.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	assertAbsent(lease)
	lease = fill()
	// Ordinary graph publication must not destroy receipt cache reuse.
	files.changed(prefix+"manifest.parquet", "", false)
	if _, hit := files.ingestReceiptHints.acquire(prefix, key, finished); !hit {
		t.Fatal("unrelated publication invalidated receipt")
	}
	resume, err := files.beginDirectoryChange(ctx, prefix)
	if err != nil {
		t.Fatal(err)
	}
	assertAbsent(lease)
	lease = fill() // A load that started while the switch drained old IO.
	resume()
	assertAbsent(lease)
	lease = fill() // No file at this key: purge must clear even absent hints.
	if _, err := store.PurgeTenant(ctx, "tenant-a", true); err != nil {
		t.Fatal(err)
	}
	assertAbsent(lease)
	lease = fill()
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	assertAbsent(lease)
	_, err = store.readIngestReceiptForGC(ctx, "tenant-a", key, finished, GCOptions{UseReceiptHints: true}, newGCCheckpointRunner(GCOptions{}))
	if !errors.Is(err, ErrFileStoreClosed) {
		t.Fatalf("closed cache read: %v", err)
	}
}

func TestIngestReceiptHintHitsRespectLifecycleFailures(t *testing.T) {
	store, files, probe, _ := newGCReceiptReadFixture(t)
	ctx := context.Background()
	finished := time.Now().UTC()
	record := receiptGCFixture("cached-lifecycle", finished)
	key := store.ingestBatchKey("tenant-a", "agent", "collector-a", record.Request.BatchID)
	probe.key = key
	if err := files.Put(ctx, key, retentionReceiptFixture(t, record, "current")); err != nil {
		t.Fatal(err)
	}
	if read, err := readGCReceiptForTest(store, ctx, key, finished.Add(-time.Hour), true); err != nil || !read.retained {
		t.Fatalf("warm: %+v %v", read, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := readGCReceiptForTest(store, canceled, key, finished.Add(-time.Hour), true); !errors.Is(err, context.Canceled) {
		t.Fatalf("hit hid cancellation: %v", err)
	}
	restoreErr := errors.New("restore needs recovery")
	files.runtime.mu.Lock()
	files.runtime.restoreErr = restoreErr
	files.runtime.mu.Unlock()
	if _, err := readGCReceiptForTest(store, ctx, key, finished.Add(-time.Hour), true); !errors.Is(err, restoreErr) {
		t.Fatalf("hit hid restore failure: %v", err)
	}
	files.runtime.mu.Lock()
	files.runtime.restoreErr = nil
	files.runtime.mu.Unlock()
	if probe.opens.Load() != 1 {
		t.Fatal("lifecycle checks performed additional IO")
	}
}

type singleCloseReceiptReader struct {
	fileReader
	closes int
}

func (r *singleCloseReceiptReader) Close() error {
	r.closes++
	if r.closes > 1 {
		return errors.New("reader closed twice")
	}
	return r.fileReader.Close()
}

func TestIngestReceiptReaderClosesSourceOnce(t *testing.T) {
	for _, age := range []time.Duration{time.Minute, 2 * time.Hour} {
		t.Run(age.String(), func(t *testing.T) {
			store, files, probe, _ := newGCReceiptReadFixture(t)
			ctx := context.Background()
			now := time.Now().UTC()
			record := receiptGCFixture("close", now.Add(-age))
			key := store.ingestBatchKey("tenant-a", "agent", "collector-a", "close")
			probe.key = key
			if err := files.Put(ctx, key, retentionReceiptFixture(t, record, "current")); err != nil {
				t.Fatal(err)
			}
			var reader *singleCloseReceiptReader
			probe.wrap = func(source fileReader) fileReader {
				reader = &singleCloseReceiptReader{fileReader: source}
				return reader
			}
			if _, err := readGCReceiptForTest(store, ctx, key, now.Add(-time.Hour), true); err != nil {
				t.Fatal(err)
			}
			if reader == nil || reader.closes != 1 {
				t.Fatalf("source close count: %+v", reader)
			}
		})
	}
}
