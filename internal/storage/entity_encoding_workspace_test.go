package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage/codec"
)

func newTestEntityWorkspacePool() *entityEncodingWorkspacePool {
	return &entityEncodingWorkspacePool{maxBytes: entityEncodingWorkspaceMaxBytes, maxBlock: entityEncodingWorkspaceMaxBlock, maxItems: entityEncodingWorkspaceMaxItems}
}

func workspaceTestEntity(i int) graph.Entity {
	at := time.Date(2026, 11, 14, 3, 4, 5, 0, time.UTC)
	return graph.Entity{
		ID: fmt.Sprintf("host:%06d", i), Kind: "host", Source: "catalog", ExternalID: fmt.Sprint(i), Version: 7,
		CreatedAt: at, UpdatedAt: at, Confidence: 0.5, SourceRank: 2, SplitFrom: "host:parent",
		Fields:       graph.Fields{"z": "last", "a": "first", "number": float64(i), "bool": true},
		Identity:     map[string]any{"region": "cn1", "id": fmt.Sprint(i)},
		FieldSources: map[string]graph.FieldSource{"z": {Source: "agent", Priority: 2, Confidence: 0.7, Version: 1, UpdatedAt: at}},
		Sources:      []graph.EntitySource{{Source: "agent", ExternalID: "old", ObservedAt: at, StaleAt: at, Stale: true}},
		MergedFrom:   []string{"host:a", "host:b"}, ExistenceSource: &graph.FieldSource{Source: "kodo", UpdatedAt: at},
	}
}

func workspaceTestPage(n int, packed bool) EntityPageData {
	page := EntityPageData{TenantID: "tenant-a", Shard: "aa", Version: 17, UpdatedAt: time.Date(2026, 11, 14, 3, 4, 5, 0, time.UTC)}
	if packed {
		page.Shard = indexPackPrefix + "workspace"
	}
	for i := 0; i < n; i++ {
		page.Entities = append(page.Entities, workspaceTestEntity(i))
	}
	return page
}

func assertWorkspaceCleared(t *testing.T, w *entityEncodingWorkspace) {
	t.Helper()
	if len(w.rows) != 0 || len(w.keys) != 0 || len(w.order) != 0 || len(w.shardRowEnds) != 0 {
		t.Fatal("workspace lengths were not reset")
	}
	for _, row := range w.rows[:cap(w.rows)] {
		if row != (entityPageRow{}) {
			t.Fatal("workspace retained row strings or time.Location pointers")
		}
	}
	for _, key := range w.keys[:cap(w.keys)] {
		if key != "" {
			t.Fatal("workspace retained a key")
		}
	}
	for _, position := range w.order[:cap(w.order)] {
		if position != (entityRowPosition{}) {
			t.Fatal("workspace retained a shard")
		}
	}
	for _, end := range w.shardRowEnds[:cap(w.shardRowEnds)] {
		if end != 0 {
			t.Fatal("workspace retained a row boundary")
		}
	}
}

func TestEntityEncodingWorkspaceRowsMatchLegacy(t *testing.T) {
	work := &entityEncodingWorkspace{}
	base := workspaceTestEntity(1)
	base.Fields["nested"] = map[string]any{"list": []any{nil, "中文", false}}
	base.Fields["json-number"] = json.Number("12.5")
	base.Identity["nested"] = []string{"a", "b"}
	cases := []graph.Entity{base, {ID: "empty"}, {Fields: graph.Fields{"nil": nil}}, workspaceTestEntity(2)}
	for _, entity := range cases {
		before, _ := json.Marshal(entity)
		want, wantErr := legacyEntityRowsForWorkspaceTest(entity)
		got, err := work.entityRows(entity)
		if !reflect.DeepEqual(got, want) || !reflect.DeepEqual(err, wantErr) {
			t.Fatalf("rows differ: got=%#v err=%v want=%#v err=%v", got, err, want, wantErr)
		}
		after, _ := json.Marshal(entity)
		if !bytes.Equal(before, after) {
			t.Fatal("workspace mutated caller entity")
		}
	}
	first, err := codec.EntityRows(base)
	if err != nil {
		t.Fatal(err)
	}
	want := append([]entityPageRow(nil), first...)
	if _, err := codec.EntityRows(graph.Entity{Fields: graph.Fields{"overwrite": true}}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(first, want) {
		t.Fatal("standalone rows share scratch ownership")
	}
	for _, invalid := range []any{make(chan int), json.Number("bad-number")} {
		entity := graph.Entity{Fields: graph.Fields{"a": "valid", "z": invalid}}
		_, wantErr := legacyEntityRowsForWorkspaceTest(entity)
		_, err := work.entityRows(entity)
		if err == nil || wantErr == nil || err.Error() != wantErr.Error() {
			t.Fatalf("encoding error changed: %v / %v", err, wantErr)
		}
	}
}

func TestEntityEncodingWorkspacePoolClearsHighWaterAndBounds(t *testing.T) {
	p := newTestEntityWorkspacePool()
	w := p.get()
	_, err := w.entityRows(workspaceTestEntity(1))
	if err != nil {
		t.Fatal(err)
	}
	// Place references beyond len as well as time.Location pointers in row fields.
	w.rows = append(w.rows, entityPageRow{Key: "secret", FieldSource: graph.FieldSource{UpdatedAt: time.Now().In(time.FixedZone("private", 19))}})
	w.order = []entityRowPosition{{1, "secret-shard"}, {2, "old-shard"}}
	w.keys = []string{"key", "old-key"}
	w.shardRowEnds = []int64{10, 20}
	w.rows, w.keys, w.order, w.shardRowEnds = w.rows[:1], w.keys[:1], w.order[:1], w.shardRowEnds[:1]
	size := w.capacityBytes()
	p.put(w)
	assertWorkspaceCleared(t, w)
	if bytes, items := p.accounting().snapshot(); bytes != size || items != 1 {
		t.Fatalf("idle accounting: bytes=%d want=%d count=%d", bytes, size, items)
	}
	// Count and total byte limits are independent and exact at the boundary.
	for _, limits := range []struct{ bytes, block, items int }{{size, size, 2}, {2 * size, size, 1}, {size - 1, size, 2}, {2 * size, size - 1, 2}} {
		pool := &entityEncodingWorkspacePool{maxBytes: limits.bytes, maxBlock: limits.block, maxItems: limits.items}
		var held []*entityEncodingWorkspace
		for range 4 {
			x := &entityEncodingWorkspace{rows: make([]entityPageRow, 1, cap(w.rows)), keys: make([]string, 1, cap(w.keys)), order: make([]entityRowPosition, 1, cap(w.order)), shardRowEnds: make([]int64, 1, cap(w.shardRowEnds))}
			held = append(held, x) // Keep discarded entries reachable during accounting assertions.
			pool.put(x)
		}
		bytes, items := pool.accounting().snapshot()
		if bytes > limits.bytes || items > limits.items {
			t.Fatal("pool exceeded its total/count limit")
		}
		if limits.bytes < size || limits.block < size {
			if items != 0 {
				t.Fatal("oversized workspace retained")
			}
		} else if bytes != size || items != 1 {
			t.Fatal("boundary workspace was not retained")
		}
		runtime.KeepAlive(held)
	}
	oversized := &entityEncodingWorkspace{rows: make([]entityPageRow, entityEncodingWorkspaceMaxBlock/int(reflect.TypeFor[entityPageRow]().Size())+1)}
	p.put(oversized)
	if !reflect.DeepEqual(*oversized, entityEncodingWorkspace{}) {
		t.Fatal("oversized workspace retained backing slices")
	}
	runtime.KeepAlive(w)
}

// A miss can occur while other P-local or victim caches still retain entries.
// It must not reset the charged totals or let the next put exceed the budget.
func TestEntityEncodingWorkspaceSyncPoolMissKeepsAccounting(t *testing.T) {
	p := newTestEntityWorkspacePool()
	w := &entityEncodingWorkspace{rows: make([]entityPageRow, 4)}
	p.maxBytes, p.maxItems = w.capacityBytes(), 1
	w.charge = &scratchPoolCharge{budget: p.accounting()}
	if !w.charge.reserve(w.capacityBytes(), p.maxBytes, p.maxItems) {
		t.Fatal("initial admission failed")
	}
	w.cleanup = runtime.AddCleanup(w, releaseScratchPoolCharge, w.charge)
	// Hold this charged object outside the current P's cache to force a miss.
	x := p.get()
	if bytes, items := p.accounting().snapshot(); bytes != w.capacityBytes() || items != 1 {
		t.Fatal("miss reset an existing charge")
	}
	p.put(x)
	if x.charge != nil {
		t.Fatal("miss bypassed the existing capacity reservation")
	}
	w.discard()
	if bytes, items := p.accounting().snapshot(); bytes != 0 || items != 0 {
		t.Fatal("explicit discard did not release admission")
	}
}

func TestEntityEncodingWorkspaceBorrowGrowthAndForeignPool(t *testing.T) {
	p := newTestEntityWorkspacePool()
	w := &entityEncodingWorkspace{rows: make([]entityPageRow, 4)}
	w.charge = &scratchPoolCharge{budget: p.accounting()}
	if !w.charge.reserve(w.capacityBytes(), p.maxBytes, p.maxItems) {
		t.Fatal("initial admission failed")
	}
	w.cleanup = runtime.AddCleanup(w, releaseScratchPoolCharge, w.charge)
	// New gives this known workspace to Get without relying on sync.Pool's
	// nondeterministic retention, including race mode's random Put drops.
	p.idle.New = func() any { return w }
	borrowed := p.get()
	p.idle.New = nil
	if borrowed != w {
		t.Fatal("unexpected workspace")
	}
	if bytes, items := p.accounting().snapshot(); bytes != 0 || items != 0 {
		t.Fatal("borrow did not release idle admission")
	}
	runtime.GC()
	w.rows[0].Key = "still-owned"
	runtime.KeepAlive(w)
	other := newTestEntityWorkspacePool()
	other.put(w)
	if w.charge != nil {
		t.Fatal("foreign pool retained original admission ticket")
	}
	if bytes, items := other.accounting().snapshot(); bytes != 0 || items != 0 {
		t.Fatal("foreign pool charged discarded workspace")
	}
	// Growth while borrowed is ordinary request memory, but an oversized
	// workspace must be detached and discarded at the next return.
	grown := p.get()
	grown.rows = make([]entityPageRow, entityEncodingWorkspaceMaxBlock/int(reflect.TypeFor[entityPageRow]().Size())+1)
	p.put(grown)
	if !reflect.DeepEqual(*grown, entityEncodingWorkspace{}) {
		t.Fatal("oversized return retained backing storage")
	}
}

//go:noinline
func seedEntityWorkspacePool(p *entityEncodingWorkspacePool) {
	w := p.get()
	w.rows = make([]entityPageRow, 16)
	p.put(w)
}

func waitForEntityWorkspaceBudget(t *testing.T, p *entityEncodingWorkspacePool, wantBytes, wantItems int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		runtime.GC() // Primary -> victim -> dropped, then asynchronous cleanup.
		bytes, items := p.accounting().snapshot()
		if bytes == wantBytes && items == wantItems {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("GC did not return pool capacity: bytes=%d items=%d", bytes, items)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestEntityEncodingWorkspaceSyncPoolGCReleasesBudget(t *testing.T) {
	p := newTestEntityWorkspacePool()
	p.maxItems = 1
	for range 3 {
		seedEntityWorkspacePool(p)
		// It is valid for sync.Pool to drop the object even before GC here.
		waitForEntityWorkspaceBudget(t, p, 0, 0)
		w := p.get()
		p.put(w)
		if bytes, items := p.accounting().snapshot(); bytes != w.capacityBytes() || items != 1 {
			t.Fatal("lost entries permanently exhausted capacity")
		}
		runtime.KeepAlive(w)
		// The next iteration must start after this last object becomes dead.
	}
	waitForEntityWorkspaceBudget(t, p, 0, 0)
}

func TestEntityEncodingWorkspaceRechargeGrownCapacity(t *testing.T) {
	p := newTestEntityWorkspacePool()
	w := &entityEncodingWorkspace{rows: make([]entityPageRow, 1)}
	w.charge = &scratchPoolCharge{budget: p.accounting()}
	if !w.charge.reserve(w.capacityBytes(), p.maxBytes, p.maxItems) {
		t.Fatal("initial admission failed")
	}
	w.cleanup = runtime.AddCleanup(w, releaseScratchPoolCharge, w.charge)
	ticket, cleanup := w.charge, w.cleanup
	// Supply one known, exclusively owned item without assuming a prior Put
	// survives sync.Pool's optional discard (including race mode).
	p.idle.New = func() any { return w }
	w = p.get()
	p.idle.New = nil
	w.rows = make([]entityPageRow, 32)
	w.keys = make([]string, 16)
	size := w.capacityBytes()
	p.put(w)
	if w.charge != ticket || w.cleanup != cleanup {
		t.Fatal("return reallocated the ticket or registered another cleanup")
	}
	runtime.GC()
	runtime.GC()
	if bytes, items := p.accounting().snapshot(); bytes != size || items != 1 {
		t.Fatalf("grown/live workspace accounting: bytes=%d want=%d items=%d", bytes, size, items)
	}
	runtime.KeepAlive(w)
	w = nil
	waitForEntityWorkspaceBudget(t, p, 0, 0)
}

func TestEntityEncodingWorkspaceShrinkingEntityClearsReferences(t *testing.T) {
	w := &entityEncodingWorkspace{}
	large := workspaceTestEntity(1)
	for i := range 1024 {
		large.Fields[fmt.Sprintf("field-%04d", i)] = "large-entity-reference"
	}
	if _, err := w.entityRows(large); err != nil {
		t.Fatal(err)
	}
	if _, err := w.entityRows(graph.Entity{}); err != nil {
		t.Fatal(err)
	}
	for _, row := range w.rows[1:cap(w.rows)] {
		if row != (entityPageRow{}) {
			t.Fatal("smaller entity retained old row above length")
		}
	}
	for _, key := range w.keys[:cap(w.keys)] {
		if key != "" {
			t.Fatal("empty entity retained earlier sorted key")
		}
	}
	// Error after a valid row must leave only the live prefix for release to clear.
	_, err := w.entityRows(graph.Entity{Fields: graph.Fields{"a": "valid", "z": make(chan int)}})
	if err == nil {
		t.Fatal("expected value encoding failure")
	}
	w.reset()
	assertWorkspaceCleared(t, w)
}

func TestEntityEncodingWorkspaceMarshalCompatibilityAndOwnership(t *testing.T) {
	ctx := context.Background()
	p := newTestEntityWorkspacePool()
	var used []*entityEncodingWorkspace
	p.idle.New = func() any {
		w := &entityEncodingWorkspace{}
		used = append(used, w)
		return w
	}
	for _, page := range []EntityPageData{workspaceTestPage(0, false), workspaceTestPage(1, false), workspaceTestPage(128, false), workspaceTestPage(2200, true)} {
		want, err := legacyMarshalEntityPageForWorkspaceTest(ctx, page)
		if err != nil {
			t.Fatal(err)
		}
		got, err := marshalParquetEntityPageWithWorkspacePool(ctx, page, p)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("page bytes changed for %d entities packed=%t", len(page.Entities), isIndexPackID(page.Shard))
		}
		for _, w := range used {
			assertWorkspaceCleared(t, w)
			for i := range w.rows[:cap(w.rows)] {
				w.rows[:cap(w.rows)][i] = entityPageRow{Key: "overwrite", Value: parquetValue{StringValue: "other-tenant"}}
			}
		}
		if !bytes.Equal(got, want) {
			t.Fatal("encoded bytes alias returned workspace")
		}
		for _, w := range used {
			w.reset()
		}
		decoded, err := decodeParquetEntityPage(ctx, got, page.TenantID, "", page.Version)
		if err != nil {
			t.Fatal(err)
		}
		decoded.Shard = page.Shard
		if len(page.Entities) > 0 && entityPageContentHash(decoded) != entityPageContentHash(page) {
			t.Fatal("page logical hash changed")
		}
	}
	for _, deleted := range []bool{false, true} {
		entity := workspaceTestEntity(1)
		record := newEntityRecord("tenant-a", entity, "aa", "page-hash", "etag", 17, entity.UpdatedAt)
		record.Deleted = deleted
		if deleted {
			record.Entity = graph.Entity{}
			record.ContentHash = ""
		}
		want, err := legacyMarshalEntityRecordForWorkspaceTest(ctx, record)
		if err != nil {
			t.Fatal(err)
		}
		got, err := marshalParquetEntityRecordWithWorkspacePool(ctx, record, p)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatal("entity record bytes changed")
		}
		decoded, err := decodeParquetEntityRecord(ctx, got, record.TenantID, record.ID)
		if err != nil {
			t.Fatal(err)
		}
		if decoded.Deleted != deleted || decoded.ID != record.ID {
			t.Fatal("entity record changed")
		}
	}
}

type workspaceCancelJSON struct{ cancel context.CancelFunc }

func (v workspaceCancelJSON) MarshalJSON() ([]byte, error) {
	v.cancel()
	return []byte(`"canceled"`), nil
}

func TestEntityEncodingWorkspaceErrorAndCancellationRelease(t *testing.T) {
	for _, recordPath := range []bool{false, true} {
		for _, cancelRequest := range []bool{false, true} {
			p := newTestEntityWorkspacePool()
			var used []*entityEncodingWorkspace
			p.idle.New = func() any {
				w := &entityEncodingWorkspace{}
				used = append(used, w)
				return w
			}
			ctx, cancel := context.WithCancel(context.Background())
			page := workspaceTestPage(257, true)
			if cancelRequest {
				page.Entities[0].Fields["cancel"] = workspaceCancelJSON{cancel}
			} else {
				page.Entities[1].Fields["z-invalid"] = make(chan int)
			}
			var err error
			if recordPath {
				entity := page.Entities[0]
				if !cancelRequest {
					entity = page.Entities[1]
				}
				record := EntityRecord{TenantID: "tenant-a", ID: entity.ID, Entity: entity}
				_, err = marshalParquetEntityRecordWithWorkspacePool(ctx, record, p)
			} else {
				_, err = marshalParquetEntityPageWithWorkspacePool(ctx, page, p)
			}
			cancel()
			if err == nil {
				t.Fatal("expected encoding/cancellation failure")
			}
			if cancelRequest && !errors.Is(err, context.Canceled) {
				t.Fatalf("want canceled, got %v", err)
			}
			if len(used) != 1 {
				t.Fatal("expected one encoder workspace")
			}
			assertWorkspaceCleared(t, used[0])
			if bytes, items := p.accounting().snapshot(); bytes <= 0 || items != 1 {
				t.Fatal("failed encoder did not return workspace")
			}
			runtime.KeepAlive(used)
		}
	}
}

func TestEntityEncodingWorkspaceConcurrentReuse(t *testing.T) {
	p := newTestEntityWorkspacePool()
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range 3 {
				page := workspaceTestPage(3, i%2 == 0)
				page.TenantID = fmt.Sprintf("tenant-%d", worker)
				got, err := marshalParquetEntityPageWithWorkspacePool(context.Background(), page, p)
				if err != nil {
					t.Error(err)
					return
				}
				decoded, err := decodeParquetEntityPage(context.Background(), got, page.TenantID, "", page.Version)
				if err != nil {
					t.Error(err)
					return
				}
				decoded.Shard = page.Shard
				if entityPageContentHash(decoded) != entityPageContentHash(page) {
					t.Error("cross-request page mutation")
					return
				}
				record := newEntityRecord(page.TenantID, page.Entities[0], "aa", "hash", "etag", 17, page.UpdatedAt)
				data, err := marshalParquetEntityRecordWithWorkspacePool(context.Background(), record, p)
				if err != nil {
					t.Error(err)
					return
				}
				decodedRecord, err := decodeParquetEntityRecord(context.Background(), data, page.TenantID, record.ID)
				if err != nil || decodedRecord.ContentHash != record.ContentHash {
					t.Errorf("cross-request record mutation: %v", err)
					return
				}
			}
		}(worker)
	}
	wg.Wait()
	if bytes, items := p.accounting().snapshot(); bytes > p.maxBytes || items > p.maxItems {
		t.Fatal("concurrent pool exceeded bounds")
	}
	for range p.maxItems {
		w := p.get() // A miss is permitted; inspect every visible returned workspace.
		assertWorkspaceCleared(t, w)
		w.discard()
	}
	waitForEntityWorkspaceBudget(t, p, 0, 0)
}

func BenchmarkEntityEncodingWorkspaceRows(b *testing.B) {
	entity := workspaceTestEntity(1)
	for _, pooled := range []bool{false, true} {
		b.Run(fmt.Sprintf("pooled=%t", pooled), func(b *testing.B) {
			p := newTestEntityWorkspacePool()
			b.ReportAllocs()
			for b.Loop() {
				if pooled {
					w := p.get()
					rows, err := w.entityRows(entity)
					if err != nil || len(rows) == 0 {
						b.Fatal(err)
					}
					p.put(w)
				} else {
					rows, err := legacyEntityRowsForWorkspaceTest(entity)
					if err != nil || len(rows) == 0 {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

func BenchmarkEntityEncodingWorkspaceMarshal(b *testing.B) {
	ctx := context.Background()
	page := workspaceTestPage(128, false)
	entity := page.Entities[0]
	record := newEntityRecord(page.TenantID, entity, page.Shard, "hash", "etag", page.Version, page.UpdatedAt)
	for _, path := range []string{"page", "record"} {
		for _, pooled := range []bool{false, true} {
			b.Run(fmt.Sprintf("%s/pooled=%t", path, pooled), func(b *testing.B) {
				p := newTestEntityWorkspacePool()
				b.ReportAllocs()
				for b.Loop() {
					var data []byte
					var err error
					if path == "page" {
						if pooled {
							data, err = marshalParquetEntityPageWithWorkspacePool(ctx, page, p)
						} else {
							data, err = legacyMarshalEntityPageForWorkspaceTest(ctx, page)
						}
					} else {
						if pooled {
							data, err = marshalParquetEntityRecordWithWorkspacePool(ctx, record, p)
						} else {
							data, err = legacyMarshalEntityRecordForWorkspaceTest(ctx, record)
						}
					}
					if err != nil || len(data) == 0 {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
