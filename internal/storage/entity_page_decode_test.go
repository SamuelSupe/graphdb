package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
)

func entityDecodeFixture(t *testing.T) (*TenantStore, EntityPageSpec, graph.Entity) {
	t.Helper()
	store := NewTenantStore(NewMemoryStore(), "test")
	store.ConfigureIndexObjectCache(IndexObjectCacheConfig{MaxEntries: 16})
	entity := graph.Entity{ID: "host:decode", Kind: "host", Fields: graph.Fields{"nested": map[string]any{"value": "original"}}}
	page := EntityPageData{LayoutVersion: CurrentObjectLayoutVersion, TenantID: "a", Version: 1, Shard: entityShardID(entity.ID), Entities: []graph.Entity{entity}}
	key := store.parquetEntityPageVersionKey("a", 1, page.Shard)
	writeParquetEntityPageForTest(t, context.Background(), store, key, page)
	spec := EntityPageSpec{Shard: page.Shard, Format: IndexFormatParquet, ContentHash: entityPageContentHash(page), SchemaHash: parquetEntityPageSchemaHash(), Objects: []IndexObject{{Role: "page", Key: key}}}
	return store, spec, entity
}

func waitEntityDecodeCalls(t *testing.T, group *entityPageDecodeGroup, calls, waiters int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		group.mu.Lock()
		n, waiting := len(group.calls), 0
		for _, call := range group.calls {
			waiting += call.waiters
		}
		group.mu.Unlock()
		if n == calls && waiting == waiters {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("decode group did not reach calls=%d waiters=%d", calls, waiters)
}

func TestEntityPageDecodeSharedByScansAndPointLookups(t *testing.T) {
	for _, oversized := range []bool{false, true} {
		t.Run(fmt.Sprintf("oversized_%t", oversized), func(t *testing.T) {
			store, spec, entity := entityDecodeFixture(t)
			if oversized {
				store.entityPageCache.maxBytes = 1
			}
			ConfigureParquetDecodeMaxConcurrent(1)
			t.Cleanup(func() { ConfigureParquetDecodeMaxConcurrent(0) })
			release, err := parquetio.AcquireDecode(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			release = sync.OnceFunc(release)
			defer release()
			const readers = 8
			type result struct {
				entity graph.Entity
				stats  *entityPageVisitTraceStats
				err    error
			}
			results := make(chan result, readers)
			read := func(scan bool) {
				stats := &entityPageVisitTraceStats{uniqueObjects: map[string]struct{}{}}
				ctx := withEntityPageVisitTraceStats(context.Background(), stats)
				lookup := &PersistedIndexLookup{Store: store, TenantID: "a", Version: 1, Catalog: IndexCatalog{Version: 1, EntityPages: []EntityPageSpec{spec}}}
				var got graph.Entity
				var ok bool
				var err error
				if scan {
					// Empty kind avoids candidate pruning before the shared full decode.
					session := newEntityPageVisitSession(lookup, "", stats)
					ctx = withEntityPageVisitSession(ctx, session)
					ok, _, err = session.visitPage(ctx, spec, func(page EntityPageData) error { got = trimEntityFields(page.Entities[0], nil); return nil })
				} else {
					got, ok, err = lookup.GetEntity(ctx, entity.ID, nil)
				}
				if err == nil && !ok {
					err = errors.New("page unavailable")
				}
				results <- result{got, stats, err}
			}
			go read(false)
			waitEntityDecodeCalls(t, &store.entityPageDecodes, 1, 0)
			for i := 1; i < readers; i++ {
				go read(i%2 == 1)
			}
			waitEntityDecodeCalls(t, &store.entityPageDecodes, 1, readers-1)
			release()
			decodes, reuses := 0, 0
			for i := 0; i < readers; i++ {
				r := <-results
				if r.err != nil || r.entity.ID != entity.ID {
					t.Fatalf("result: %+v", r)
				}
				decodes += r.stats.parquetDecodes
				reuses += r.stats.decodeReuses
				nested := r.entity.Fields["nested"].(map[string]any)
				if nested["value"] != "original" {
					t.Fatal("shared result was mutated by another caller")
				}
				nested["value"] = "changed"
			}
			if decodes != 1 || reuses != readers-1 {
				t.Fatalf("decodes=%d reuses=%d, want 1/%d", decodes, reuses, readers-1)
			}
			waitEntityDecodeCalls(t, &store.entityPageDecodes, 0, 0)
			stats := &entityPageVisitTraceStats{}
			_, _, ok, err := store.loadValidatedParquetEntityPageObject(withEntityPageVisitTraceStats(context.Background(), stats), "a", 1, spec)
			if err != nil || !ok {
				t.Fatalf("subsequent read: ok=%v err=%v", ok, err)
			}
			if !oversized && stats.parquetDecodes != 0 {
				t.Fatal("warm cache decoded again")
			}
			if oversized && (stats.parquetDecodes != 1 || store.entityPageCache.state().entries != 0) {
				t.Fatal("oversized flight result became a retained cache")
			}
		})
	}
}

func TestEntityPageDecodeWaiterCancellation(t *testing.T) {
	var group entityPageDecodeGroup
	entered, release := make(chan struct{}), make(chan struct{})
	finish := sync.OnceFunc(func() { close(release) })
	defer finish()
	leaderDone := make(chan error, 1)
	go func() {
		_, _, err := group.do(context.Background(), "page", func() (EntityPageData, error) { close(entered); <-release; return EntityPageData{}, nil })
		leaderDone <- err
	}()
	<-entered
	ctx, cancel := context.WithCancel(context.Background())
	waiterDone := make(chan error, 1)
	go func() {
		_, _, err := group.do(ctx, "page", func() (EntityPageData, error) { return EntityPageData{}, errors.New("duplicate decode") })
		waiterDone <- err
	}()
	waitEntityDecodeCalls(t, &group, 1, 1)
	cancel()
	if err := <-waiterDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("waiter: %v", err)
	}
	finish()
	if err := <-leaderDone; err != nil {
		t.Fatalf("leader: %v", err)
	}
	waitEntityDecodeCalls(t, &group, 0, 0)
}

func TestEntityPageDecodeRetriesCanceledLeader(t *testing.T) {
	var group entityPageDecodeGroup
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	leaderDone, waiterDone := make(chan error, 1), make(chan error, 1)
	go func() {
		_, _, err := group.do(ctx, "page", func() (EntityPageData, error) { <-ctx.Done(); return EntityPageData{}, ctx.Err() })
		leaderDone <- err
	}()
	waitEntityDecodeCalls(t, &group, 1, 0)
	go func() {
		page, _, err := group.do(context.Background(), "page", func() (EntityPageData, error) { return EntityPageData{Shard: "retried"}, nil })
		if err == nil && page.Shard != "retried" {
			err = errors.New("canceled result reused")
		}
		waiterDone <- err
	}()
	waitEntityDecodeCalls(t, &group, 1, 1)
	cancel()
	if err := <-leaderDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("leader: %v", err)
	}
	if err := <-waiterDone; err != nil {
		t.Fatalf("waiter: %v", err)
	}
	waitEntityDecodeCalls(t, &group, 0, 0)
}

func TestEntityPageDecodeGroupFailureCleanup(t *testing.T) {
	var group entityPageDecodeGroup
	ctx := context.Background()
	want := errors.New("bad page")
	_, _, err := group.do(ctx, "page", func() (EntityPageData, error) { return EntityPageData{}, want })
	if !errors.Is(err, want) {
		t.Fatal(err)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Error("leader panic was swallowed")
			}
		}()
		group.do(ctx, "page", func() (EntityPageData, error) { panic("test") })
	}()
	waitEntityDecodeCalls(t, &group, 0, 0)
	_, _, err = group.do(ctx, "page", func() (EntityPageData, error) { return EntityPageData{}, nil })
	if err != nil {
		t.Fatal(err)
	}
}

func TestEntityPageDecodeGroupRegistryBound(t *testing.T) {
	group := entityPageDecodeGroup{calls: map[string]*entityPageDecodeCall{}}
	for i := 0; i < maxEntityPageDecodeCalls; i++ {
		group.calls[fmt.Sprint(i)] = &entityPageDecodeCall{}
	}
	page, shared, err := group.do(context.Background(), "overflow", func() (EntityPageData, error) { return EntityPageData{Shard: "direct"}, nil })
	if err != nil || shared || page.Shard != "direct" || len(group.calls) != maxEntityPageDecodeCalls {
		t.Fatal("registry overflow did not use bounded bypass")
	}
}

func TestEntityPageBorrowedLookupDoesNotExposeMutableCache(t *testing.T) {
	store, spec, entity := entityDecodeFixture(t)
	for i := 0; i < 3; i++ {
		lookup := &PersistedIndexLookup{Store: store, TenantID: "a", Version: 1, Catalog: IndexCatalog{Version: 1, EntityPages: []EntityPageSpec{spec}}}
		got, ok, err := lookup.GetEntity(context.Background(), entity.ID, []string{"nested"})
		if err != nil || !ok {
			t.Fatalf("read: ok=%v err=%v", ok, err)
		}
		nested := got.Fields["nested"].(map[string]any)
		if nested["value"] != "original" {
			t.Fatal("projection exposed mutable decoded page")
		}
		nested["value"] = "changed"
		if i > 0 {
			cached, _, hit := store.borrowCachedEntityPage("a", 1, spec.Objects[0].Key, spec.ContentHash, spec.SchemaHash)
			if !hit || &lookup.pageCache[spec.Shard].Entities[0] != &cached.page.Entities[0] {
				t.Fatal("lookup made an unnecessary whole-page copy")
			}
		}
	}
}

func TestEntityPageWarmLookupChecksRoutingAndExpiration(t *testing.T) {
	store, spec, entity := entityDecodeFixture(t)
	ctx := t.Context()
	lookup := &PersistedIndexLookup{Store: store, TenantID: "a", Version: 1, Catalog: IndexCatalog{Version: 1, EntityPages: []EntityPageSpec{spec}}}
	ids, rows := []string{entity.ID}, make([]graph.Entity, 1)
	for range 2 {
		if ok, err := lookup.BorrowEntities(ctx, ids, rows); err != nil || !ok || rows[0].ID != entity.ID {
			t.Fatalf("reading routed page: %t %v", ok, err)
		}
	}
	// The page key and hashes identify the payload, not the catalog entry
	// that referred to it. A different shard must not inherit its validation.
	wrong := spec
	wrong.Shard = "other"
	if _, _, ok, err := store.borrowValidatedParquetEntityPageObject(ctx, "a", 1, wrong); err == nil && ok {
		t.Error("cached entity page accepted for a different shard")
	}
	if err := store.Objects.Delete(ctx, spec.Objects[0].Key); err != nil {
		t.Fatal(err)
	}
	store.entityPageCache.revalidateAfter = 0
	if ok, err := lookup.BorrowEntities(ctx, ids, rows); err != nil || ok {
		t.Fatalf("expired route after object removal: %t %v", ok, err)
	}
}

func TestEntityPageDecodeRecheckRetainsValidationBoundaries(t *testing.T) {
	for _, name := range []string{"expired", "changed_etag", "missing_etag", "older_version", "changed_content", "changed_schema", "other_tenant", "other_shard"} {
		t.Run(name, func(t *testing.T) {
			store, spec, _ := entityDecodeFixture(t)
			ctx := context.Background()
			data, meta, err := store.Objects.GetWithMeta(ctx, spec.Objects[0].Key)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.decodeAndCacheEntityPage(ctx, "a", 1, spec, entityPageBytes{data: data, meta: meta, fill: store.indexFills.observe()}); err != nil {
				t.Fatal(err)
			}
			tenant, version := "a", int64(1)
			switch name {
			case "expired":
				store.entityPageCache.revalidateAfter = 0
			case "changed_etag":
				meta.ETag += "-changed"
			case "missing_etag":
				meta.ETag = ""
			case "older_version":
				version = 0
			case "changed_content":
				spec.ContentHash += "-changed"
			case "changed_schema":
				spec.SchemaHash += "-changed"
			case "other_tenant":
				tenant = "b"
			case "other_shard":
				spec.Shard = "other"
			}
			stats := &entityPageVisitTraceStats{}
			page, err := store.decodeAndCacheEntityPage(withEntityPageVisitTraceStats(ctx, stats), tenant, version, spec, entityPageBytes{data: data, meta: meta, fill: store.indexFills.observe()})
			if stats.parquetDecodes != 1 || stats.decodeReuses != 0 {
				t.Fatalf("validation boundary bypassed: decodes=%d reused=%d", stats.parquetDecodes, stats.decodeReuses)
			}
			if name == "older_version" || name == "changed_content" || name == "other_tenant" || name == "other_shard" {
				if err == nil && entityPageReadable(page, tenant, version, spec) {
					t.Fatal("mismatched page accepted")
				}
				if _, _, ok := store.borrowCachedEntityPage(tenant, version, spec.Objects[0].Key, spec.ContentHash, spec.SchemaHash); ok && name != "other_shard" {
					t.Fatal("mismatched page cached")
				}
			}
		})
	}
}

func TestExpiredEntityLookupCannotResurrectOlderBytes(t *testing.T) {
	for _, mode := range []string{"raw-replaced", "raw-deleted", "block-replaced", "writer-deleted", "block-raw"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			writer, spec, entity := entityDecodeFixture(t)
			defer writer.StopBackground()
			// A separate reader is unaware of external mutation notifications.
			origin := &countingMetaReadStore{ObjectStore: writer.Objects}
			store := NewTenantStore(origin, "test")
			defer store.StopBackground()
			store.ConfigureIndexObjectCache(IndexObjectCacheConfig{MaxEntries: 16})
			store.s3IndexOptimizations = true
			if mode == "block-replaced" || mode == "block-raw" {
				bc, err := NewImmutableBlockCache(ImmutableBlockCacheConfig{MaxMemBytes: 8 << 20})
				if err != nil {
					t.Fatal(err)
				}
				store.Objects = NewImmutableCacheObjectStore(origin, bc)
				if mode == "block-raw" {
					store.ConfigureIndexObjectCache(IndexObjectCacheConfig{MaxEntries: 16, RevalidateTTL: -1})
				} else {
					store.ConfigureIndexObjectCache(IndexObjectCacheConfig{EntityPageCacheEntries: 16})
				}
			}
			if mode == "writer-deleted" {
				store.Objects = NewWriterObjectCache(origin, WriterObjectCacheConfig{MaxKeys: 16})
			}
			lookup := &PersistedIndexLookup{Store: store, TenantID: "a", Version: 1, Catalog: IndexCatalog{Version: 1, EntityPages: []EntityPageSpec{spec}}}
			ids := []string{entity.ID}
			rows := make([]graph.Entity, 1)
			if ok, err := lookup.BorrowEntities(ctx, ids, rows); !ok || err != nil {
				t.Fatalf("warm up: %t %v", ok, err)
			}
			key := spec.Objects[0].Key
			if mode == "raw-deleted" || mode == "writer-deleted" {
				if err := origin.Delete(ctx, key); err != nil {
					t.Fatal(err)
				}
			} else if err := origin.Put(ctx, key, []byte("replaced")); err != nil {
				t.Fatal(err)
			}
			// The decoded and encoded layers have independent TTLs. A HEAD
			// observing a change must also fence the next raw-cache hit.
			store.entityPageCache.revalidateAfter = 0
			if mode == "block-raw" {
				store.entityPageCache = newConfiguredEntityPageCache(16)
			}
			for i := 1; i <= 2; i++ {
				if ok, err := lookup.BorrowEntities(ctx, ids, rows); ok && err == nil {
					t.Fatalf("read %d reused obsolete bytes after revalidation", i)
				}
			}
		})
	}
}

func TestDecodingCachedIndexBytesDoesNotRenewRemoteValidation(t *testing.T) {
	ctx := t.Context()
	writer, spec, entity := entityDecodeFixture(t)
	defer writer.StopBackground()
	store := NewTenantStore(&countingMetaReadStore{ObjectStore: writer.Objects}, "test")
	defer store.StopBackground()
	store.ConfigureIndexObjectCache(IndexObjectCacheConfig{MaxEntries: 16, RevalidateTTL: time.Hour})
	lookup := &PersistedIndexLookup{Store: store, TenantID: "a", Version: 1, Catalog: IndexCatalog{Version: 1, EntityPages: []EntityPageSpec{spec}}}
	read := func() bool {
		ok, err := lookup.BorrowEntities(ctx, []string{entity.ID}, make([]graph.Entity, 1))
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	if !read() {
		t.Fatal("initial read failed")
	}
	// Simulate pressure on the decoded LRU, with the raw observation still
	// within its validation interval. Re-decoding it is not a remote read.
	store.indexCache.mu.Lock()
	for _, entry := range store.indexCache.data {
		entry.value.validatedAt = time.Now().Add(-45 * time.Minute)
	}
	store.indexCache.mu.Unlock()
	key := spec.Objects[0].Key
	if err := writer.Objects.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	store.entityPageCache = newConfiguredEntityPageCache(16)
	if !read() {
		t.Fatal("expected a warm raw-cache hit")
	}
	store.indexCache.revalidateTTL = 30 * time.Minute
	store.entityPageCache = newConfiguredEntityPageCache(16)
	if read() {
		t.Fatal("decoding cached bytes renewed their remote validation time")
	}
}

func TestLateEntityReadCannotUndoObservedRemoval(t *testing.T) {
	for _, mode := range []string{"revalidate", "reset"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			writer, spec, entity := entityDecodeFixture(t)
			defer writer.StopBackground()
			key := spec.Objects[0].Key
			data, err := writer.Objects.Get(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			origin := &pausedCatalogResponse{MemoryStore: NewMemoryStore(), key: key, read: make(chan struct{}), release: make(chan struct{})}
			if err := origin.Put(ctx, key, data); err != nil {
				t.Fatal(err)
			}
			store := NewTenantStore(origin, "test")
			defer store.StopBackground()
			store.s3IndexOptimizations = true
			store.ConfigureIndexObjectCache(IndexObjectCacheConfig{MaxEntries: 16, RevalidateTTL: time.Hour})
			read := func() (bool, error) {
				l := &PersistedIndexLookup{Store: store, TenantID: "a", Version: 1, Catalog: IndexCatalog{Version: 1, EntityPages: []EntityPageSpec{spec}}}
				return l.BorrowEntities(ctx, []string{entity.ID}, make([]graph.Entity, 1))
			}
			origin.armed.Store(true)
			done := make(chan error, 1)
			go func() { _, err := read(); done <- err }()
			select {
			case <-origin.read:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if ok, err := read(); err != nil || !ok {
				t.Fatalf("warm up: %t %v", ok, err)
			}
			if err := origin.Delete(ctx, key); err != nil {
				t.Fatal(err)
			}
			if mode == "reset" {
				store.ResetCaches()
			} else {
				// One independent caller observes a missing object on revalidation.
				store.entityPageCache.mu.Lock()
				for k, v := range store.entityPageCache.data {
					v.validatedAt = time.Time{}
					store.entityPageCache.data[k] = v
				}
				store.entityPageCache.mu.Unlock()
				if ok, err := read(); err != nil || ok {
					t.Fatalf("missing object: %t %v", ok, err)
				}
			}
			close(origin.release)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if ok, err := read(); err != nil || ok {
				t.Fatalf("after stale response: %t %v", ok, err)
			}
			store.entityPageCache.clear()
			if ok, err := read(); err != nil || ok {
				t.Fatalf("encoded cache after stale response: %t %v", ok, err)
			}
		})
	}
}
