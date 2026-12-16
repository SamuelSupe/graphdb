package storage

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestS3ReceiptProbesKeepReplayAndLegacyAliasPrecedence(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	base := newCountingObjectStore(NewMemoryStore())
	s := newS3IngestTestWriter(t, base)
	bound, err := s.acquireAndBindWriterFence(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	first := ingestEntityRequest("old", "host:first")
	first.IdempotencyKey = "same"
	req := first
	req.BatchID = "same"
	key := s.legacyIngestIdempotencyKey(tenant, first.Source, first.IdempotencyKey)
	record := IngestBatchRecord{TenantID: tenant, Request: first, Result: IngestResult{BatchID: first.BatchID, Applied: 1, Version: 42}}
	data, err := marshalParquetIngestRecord(ctx, record)
	if err != nil {
		t.Fatal(err)
	}
	if err := base.Put(ctx, key, data); err != nil {
		t.Fatal(err)
	}
	// A current-layout batch must not win over a legacy alias.
	current := record
	current.Request = req
	current.Result.BatchID, current.Result.Version = req.BatchID, 43
	if err := s.saveIngestBatch(bound, tenant, current); err != nil {
		t.Fatal(err)
	}
	got, ok, err := s.loadIngestRecord(bound, tenant, req)
	if err != nil || !ok || got.Result.Version != 42 {
		t.Fatalf("legacy alias: %+v %v %v", got.Result, ok, err)
	}

	// The first window probes exact keys. The second admits this source.
	s.prepareReceiptDirectory(bound, tenant, req)
	base.reset()
	entries := make([]IngestBatchEntry, 4)
	for i := range entries {
		r := ingestEntityRequest(fmt.Sprintf("fresh-%d", i), fmt.Sprintf("host:%d", i))
		r.IdempotencyKey = r.BatchID
		entries[i] = IngestBatchEntry{Request: r, AcceptedGeneration: 1}
	}
	for _, lookup := range s.lookupIngestReceipts(bound, tenant, entries) {
		if lookup.err != nil || lookup.found {
			t.Fatalf("fresh receipt: %+v", lookup)
		}
	}
	if base.headCalls+base.listCalls+base.getCalls+base.getWithMetaCalls != 0 {
		t.Fatalf("unexpected remote probes: HEAD=%d LIST=%d GET=%d", base.headCalls, base.listCalls, base.getCalls+base.getWithMetaCalls)
	}
	results, err := s.IngestDurableBatch(ctx, tenant, entries)
	if err != nil || len(results) != 4 || results[3].Version != 4 {
		t.Fatalf("initial publication: %+v %v", results, err)
	}
	results, err = s.IngestDurableBatch(ctx, tenant, entries)
	if err != nil || len(results) != 4 || results[3].SkipReason != IngestSkipReasonIdempotentReplay || results[3].Version != 4 {
		t.Fatalf("replay: %+v %v", results, err)
	}
	conflict := ingestEntityRequest(entries[0].Request.BatchID, "host:different")
	conflict.IdempotencyKey = conflict.BatchID
	if _, _, err := s.loadIngestRecord(bound, tenant, conflict); !errors.Is(err, ErrIngestIdentityConflict) {
		t.Fatalf("same identity with new content: %v", err)
	}
	status, err := s.GetCollectorStatus(ctx, tenant, "agent", "collector-a")
	// The checkpoint also covers the current-layout receipt seeded above.
	if err != nil || status.AppliedTotal != 5 {
		t.Fatalf("collector after replay: %+v %v", status, err)
	}
}

func TestS3ReceiptDirectoryOnlyListsRepeatedSources(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	base := newCountingObjectStore(NewMemoryStore())
	s := newS3IngestTestWriter(t, base)
	bound, err := s.acquireAndBindWriterFence(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	base.reset()
	check := func(source string, n int) {
		t.Helper()
		r := ingestEntityRequest(fmt.Sprintf("b%d", n), "host:new")
		r.Source, r.IdempotencyKey = source, fmt.Sprintf("alias-%d", n)
		if _, ok, err := s.loadIngestRecord(bound, tenant, r); err != nil || ok {
			t.Fatalf("%s: %t %v", source, ok, err)
		}
	}
	for i := range 2 * maxReceiptDirectories {
		check(fmt.Sprintf("once-%d", i), i)
	}
	if base.listCalls != 0 {
		t.Fatalf("one-shot sources issued %d LISTs", base.listCalls)
	}
	for i := range 10 {
		check("repeat", i)
	}
	if base.listCalls != 1 {
		t.Fatalf("alias and batch cost %d LISTs for one hot source", base.listCalls)
	}
	base.reset()
	for i := range 40 {
		check("repeat", 10+i)
	}
	if calls := base.listCalls + base.headCalls + base.getCalls + base.getWithMetaCalls; calls != 0 {
		t.Fatalf("warm probes made %d remote calls", calls)
	}
}

func TestS3ReceiptDirectoryResumesAcrossFullPages(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	base := newCountingObjectStore(NewMemoryStore())
	s := newS3IngestTestWriter(t, base)
	bound, err := s.acquireAndBindWriterFence(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	req := ingestEntityRequest("recent", "host:recent")
	const pages = 5
	prefix := s.ingestBatchPrefix(tenant, req.Source, req.CollectorID)
	for i := range pages * receiptDirectoryPage {
		if err := base.Put(ctx, fmt.Sprintf("%spast-%05d.parquet", prefix, i), []byte("prior")); err != nil {
			t.Fatal(err)
		}
	}
	for range pages + 2 {
		s.prepareReceiptDirectory(bound, tenant, req)
	}
	base.reset()
	for i := range 32 {
		req.BatchID = fmt.Sprintf("next-%d", i)
		if _, ok, err := s.loadIngestRecord(bound, tenant, req); err != nil || ok {
			t.Fatalf("unexpected hit for %s: %t %v", req.BatchID, ok, err)
		}
	}
	// Allow Bloom collisions without accepting a return to per-key probes.
	if calls := base.headCalls + base.listCalls + base.getCalls + base.getWithMetaCalls; calls >= 16 {
		t.Fatalf("warm negative lookups after restart required %d object calls", calls)
	}
}

func TestS3LongReceiptHistoryKeepsOrderedWritesAndReplaysDistinct(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	base := newCountingObjectStore(NewMemoryStore())
	s := newS3IngestTestWriter(t, base)
	bound, err := s.acquireAndBindWriterFence(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	request := func(i int) IngestRequest {
		r := ingestEntityRequest(fmt.Sprintf("t%06d", i), "host:a")
		r.IdempotencyKey = fmt.Sprintf("s%06d", i)
		return r
	}
	first := request(0)
	prefix := s.ingestBatchPrefix(tenant, first.Source, first.CollectorID)
	for i := range 33000 {
		if err := base.Put(ctx, fmt.Sprintf("%sold%06d.parquet", prefix, i), []byte("prior")); err != nil {
			t.Fatal(err)
		}
	}
	// This key sorts after the next stream. A probe must never exclude
	// the object at its upper boundary or an earlier, out-of-order replay.
	last := request(999999)
	last.IdempotencyKey = ""
	record := func(r IngestRequest, v int64) IngestBatchRecord {
		return IngestBatchRecord{TenantID: tenant, Request: r, Result: IngestResult{BatchID: r.BatchID, Version: v, Applied: 1}}
	}
	if err := s.saveIngestBatch(bound, tenant, record(last, 3)); err != nil {
		t.Fatal(err)
	}
	base.reset()
	probeCount := func() int { return base.getCalls + base.getWithMetaCalls + base.headCalls }
	probes := 0
	for i := range 96 {
		r := request(i)
		before := probeCount()
		if _, found, err := s.loadIngestRecord(bound, tenant, r); err != nil || found {
			t.Fatalf("new receipt %s: %t %v", r.BatchID, found, err)
		}
		probes += probeCount() - before
		if err := s.saveIngestBatch(bound, tenant, record(r, int64(4+i))); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("ordered tail: LIST %d, key probes %d", base.listCalls, probes)
	if base.listCalls > 12 || probes > 90 {
		t.Errorf("ordered tail scanned %d pages and probed %d keys", base.listCalls, probes)
	}
	for _, tc := range []struct {
		r    IngestRequest
		want int64
	}{{last, 3}, {request(15), 19}, {request(63), 67}} {
		for _, alias := range []bool{false, true} {
			r := tc.r
			if alias {
				if r.IdempotencyKey == "" {
					continue
				}
				r.BatchID = "different"
			}
			got, found, err := s.loadIngestRecord(bound, tenant, r)
			if err != nil || !found || got.Result.Version != tc.want {
				t.Fatalf("replay %s by alias %t: %t %+v %v", tc.r.BatchID, alias, found, got.Result, err)
			}
		}
	}
}

func TestS3ReceiptTailDoesNotHideWriteRacingList(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	raw := NewMemoryStore()
	delay := &delayedCacheRead{ObjectStore: raw, entered: make(chan struct{}), release: make(chan struct{})}
	s := newS3IngestTestWriter(t, delay)
	bound, err := s.acquireAndBindWriterFence(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	r := ingestEntityRequest("tail-02", "host:2")
	prefix := s.ingestBatchPrefix(tenant, r.Source, r.CollectorID)
	for i := range 3100 {
		if err := raw.Put(ctx, fmt.Sprintf("%sold-%05d.parquet", prefix, i), []byte("prior")); err != nil {
			t.Fatal(err)
		}
	}
	for range 3 {
		s.prepareReceiptDirectory(bound, tenant, r)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.prepareReceiptDirectory(context.WithValue(bound, delay, true), tenant, r)
	}()
	select {
	case <-delay.entered:
	case <-done:
		t.Fatal("expected a cold tail lookup")
	}
	err = s.saveIngestBatch(bound, tenant, IngestBatchRecord{Request: r, Result: IngestResult{BatchID: r.BatchID, Version: 42, Applied: 1}})
	close(delay.release)
	<-done
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := s.loadIngestRecord(bound, tenant, r)
	if err != nil || !ok || got.Result.Version != 42 {
		t.Fatalf("concurrent receipt lost: %+v %t %v", got.Result, ok, err)
	}
}

func TestS3ReceiptDirectorySkipsUnrelatedPrefixes(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	base := newCountingObjectStore(NewMemoryStore())
	s := newS3IngestTestWriter(t, base)
	bound, err := s.acquireAndBindWriterFence(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	req := ingestEntityRequest("replay", "host:old")
	req.IdempotencyKey = "external"
	prefix := s.receiptSourcePrefix(tenant, req.Source)
	for _, kind := range []string{"attempt-failures", "deadletters"} {
		for i := range 4 * receiptDirectoryPage {
			if err := base.Put(ctx, fmt.Sprintf("%s%s/%06d.parquet", prefix, kind, i), []byte("other")); err != nil {
				t.Fatal(err)
			}
		}
	}
	keys := []string{s.ingestBatchKey(tenant, req.Source, req.CollectorID, req.BatchID), s.legacyIngestIdempotencyKey(tenant, req.Source, req.IdempotencyKey)}
	for i, key := range keys {
		rec := IngestBatchRecord{TenantID: tenant, Request: req, Result: IngestResult{BatchID: req.BatchID, Version: int64(1 + i), Applied: 1}}
		if i == 0 {
			rec.Request.IdempotencyKey = ""
		}
		data, err := marshalParquetIngestRecord(ctx, rec)
		if err != nil {
			t.Fatal(err)
		}
		if err := base.Put(ctx, key, data); err != nil {
			t.Fatal(err)
		}
	}
	base.reset()
	for range 12 {
		s.prepareReceiptDirectory(bound, tenant, req)
	}
	if base.listCalls > 3 {
		t.Fatalf("scanned unrelated pages: %d LISTs", base.listCalls)
	}
	for _, version := range []int64{2, 1} {
		got, found, err := s.loadIngestRecord(bound, tenant, req)
		if err != nil || !found || got.Result.Version != version {
			t.Fatalf("lost version %d: %+v %t %v", version, got.Result, found, err)
		}
		req.IdempotencyKey = ""
	}
	base.reset()
	req.BatchID = "fresh"
	if _, found, err := s.loadIngestRecord(bound, tenant, req); err != nil || found || base.listCalls+base.headCalls+base.getWithMetaCalls+base.getCalls != 0 {
		t.Fatalf("receipt ranges not complete: %t %v", found, err)
	}
}

func TestS3ReceiptLookupRejectsIncompleteListProof(t *testing.T) {
	for _, mode := range []string{"missing pagination", "ignored cursor", "wrong count"} {
		t.Run(mode, func(t *testing.T) {
			fake := newFakeS3Server(t, "incomplete-proof", false)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query()
				if r.Method != http.MethodGet || !strings.Contains(q.Get("prefix"), "/ingest/") {
					fake.serveHTTP(w, r)
					return
				}
				w.Header().Set("Content-Type", "application/xml")
				switch mode {
				case "missing pagination":
					fmt.Fprint(w, "<ListBucketResult><KeyCount>0</KeyCount></ListBucketResult>")
				case "wrong count":
					fmt.Fprint(w, "<ListBucketResult><KeyCount>1</KeyCount><IsTruncated>false</IsTruncated></ListBucketResult>")
				case "ignored cursor":
					fmt.Fprintf(w, "<ListBucketResult><IsTruncated>%t</IsTruncated><Contents><Key>%sold.parquet</Key></Contents></ListBucketResult>", q.Get("start-after") == "", q.Get("prefix"))
				}
			}))
			defer server.Close()
			backend := fake.newStore(t, func(c *S3Config) { c.Endpoint = server.URL })
			ctx := t.Context()
			const tenant = "tenant-a"
			store := newS3IngestTestWriter(t, backend)
			bound, err := store.acquireAndBindWriterFence(ctx, tenant)
			if err != nil {
				t.Fatal(err)
			}
			req := ingestEntityRequest("z-replayed", "host:42")
			rec := IngestBatchRecord{TenantID: tenant, Request: req, Result: IngestResult{BatchID: req.BatchID, Applied: 1, Version: 42}}
			data, err := marshalParquetIngestRecord(ctx, rec)
			if err != nil {
				t.Fatal(err)
			}
			if err := backend.Put(ctx, store.ingestBatchKey(tenant, req.Source, req.CollectorID, req.BatchID), data); err != nil {
				t.Fatal(err)
			}
			store.prepareReceiptDirectory(bound, tenant, req)
			store.prepareReceiptDirectory(bound, tenant, req)
			got, found, err := store.loadIngestRecord(bound, tenant, req)
			if err != nil || !found || got.Result.Version != 42 {
				t.Fatalf("incomplete listing hid stored receipt: %+v %t %v", got.Result, found, err)
			}
		})
	}
}

func TestS3ReceiptTruncationAndInvalidation(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	for _, mode := range []string{"truncated", "takeover", "cleared", "failed write"} {
		t.Run(mode, func(t *testing.T) {
			base := newCountingObjectStore(NewMemoryStore())
			s := newS3IngestTestWriter(t, base)
			bound, err := s.acquireAndBindWriterFence(ctx, tenant)
			if err != nil {
				t.Fatal(err)
			}
			r := ingestEntityRequest("z-last", "host:last")
			key := s.ingestBatchKey(tenant, r.Source, r.CollectorID, r.BatchID)
			cache := FindWriterObjectCache(s.Objects)
			if mode == "truncated" {
				for i := range receiptDirectoryPage + 1 {
					if err := base.Put(ctx, fmt.Sprintf("%s%04d.parquet", s.ingestBatchPrefix(tenant, r.Source, r.CollectorID), i), []byte("prior")); err != nil {
						t.Fatal(err)
					}
				}
			}
			write := func() {
				data, err := marshalParquetIngestRecord(ctx, IngestBatchRecord{TenantID: tenant, Request: r, Result: IngestResult{BatchID: r.BatchID, Version: 72, Applied: 1}})
				if err != nil {
					t.Fatal(err)
				}
				if err := base.Put(ctx, key, data); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "truncated" {
				write()
			}
			s.prepareReceiptDirectory(bound, tenant, r)
			s.prepareReceiptDirectory(bound, tenant, r)
			if mode != "truncated" {
				write()
			}
			switch mode {
			case "cleared":
				cache.ClearPrefix(s.tenantObjectPrefix(tenant))
			case "takeover":
				s.deleteCachedWriterLease(tenant)
				// The stale bound context no longer owns the directory.
			case "failed write":
				if _, err := cache.PutConditional(ctx, key, []byte("different"), PutCondition{IfNoneMatch: true}); !errors.Is(err, ErrConflict) {
					t.Fatal(err)
				}
			}
			if mode == "truncated" {
				// The first incomplete page must not hide a key on the second.
				lookup := s.loadIngestRecordWithProbeLimit(bound, tenant, r, 1)
				if lookup.err != nil || !lookup.found || lookup.record.Result.Version != 72 {
					t.Fatalf("incomplete directory lost last key: %+v %t %v", lookup.record.Result, lookup.found, lookup.err)
				}
				// A write behind the cursor between pages must stay visible.
				late := ingestEntityRequest("0000-first", "host:late")
				if err := s.saveIngestBatch(bound, tenant, IngestBatchRecord{
					Request: late, Result: IngestResult{BatchID: late.BatchID, Version: 73, Applied: 1},
				}); err != nil {
					t.Fatal(err)
				}
				if got, ok, err := s.loadIngestRecord(bound, tenant, late); err != nil || !ok || got.Result.Version != 73 {
					t.Fatalf("late key behind cursor lost: %+v %t %v", got.Result, ok, err)
				}
			}
			got, ok, err := s.loadIngestRecord(bound, tenant, r)
			if err != nil || !ok || got.Result.Version != 72 {
				t.Fatalf("original receipt missing: %+v %t %v", got.Result, ok, err)
			}
		})
	}
}
