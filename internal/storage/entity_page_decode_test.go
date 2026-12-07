package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage/parquetio"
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

func TestEntityPageDecodeRecheckRetainsValidationBoundaries(t *testing.T) {
	for _, name := range []string{"expired", "changed_etag", "missing_etag", "older_version", "changed_content", "changed_schema", "other_tenant", "other_shard"} {
		t.Run(name, func(t *testing.T) {
			store, spec, _ := entityDecodeFixture(t)
			ctx := context.Background()
			data, meta, err := store.Objects.GetWithMeta(ctx, spec.Objects[0].Key)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.decodeAndCacheEntityPage(ctx, "a", 1, spec, data, meta); err != nil {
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
			page, err := store.decodeAndCacheEntityPage(withEntityPageVisitTraceStats(ctx, stats), tenant, version, spec, data, meta)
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
