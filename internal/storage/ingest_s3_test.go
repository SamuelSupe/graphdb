package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
)

// Exercise the standalone object-store path without the local file change
// notifications or timing dependencies of a real endpoint.
func newS3IngestTestWriter(t *testing.T, objects ObjectStore) *TenantStore {
	t.Helper()
	cache := NewWriterObjectCache(objects, WriterObjectCacheConfig{
		MaxBytes: 16 << 20, MaxKeys: 4096, NegativeTTL: time.Minute,
	})
	store := NewTenantStore(cache, "test")
	store.s3IngestOptimizations = true
	store.s3ReceiptDirectories = true
	store.LeaseTTL = time.Minute
	t.Cleanup(func() { store.ShutdownTasks(context.Background()) })
	if _, err := store.InitTenant(t.Context(), "tenant-a"); err != nil {
		t.Fatal(err)
	}
	return store
}

func TestS3GenerationVerifiedBeforePreparation(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	raw := newCountingObjectStore(NewMemoryStore())
	s := newS3IngestTestWriter(t, raw)
	gen, err := s.CaptureIngestWALGeneration(ctx, tenant)
	if err != nil || gen != 1 {
		t.Fatalf("initial generation: %d %v", gen, err)
	}
	key := s.localIngestGenerationKey(tenant)
	if v, err := raw.Get(ctx, key); err != nil || string(v) != "1" {
		t.Fatalf("persisted generation: %q %v", v, err)
	}
	if err := raw.Put(ctx, key, []byte("2")); err != nil {
		t.Fatal(err)
	}
	called := false
	_, err = s.IngestDurableBatchWithHooks(ctx, tenant, []IngestBatchEntry{{Request: ingestEntityRequest("old", "host:a"), AcceptedGeneration: gen}}, IngestBatchHooks{
		Prepared: func(context.Context, []*IngestPreparedRequest) error { called = true; return nil },
	})
	if !errors.Is(err, errIngestGenerationFenced) || called {
		t.Fatalf("cross-generation plan: called=%v err=%v", called, err)
	}
	if v, err := s.CurrentVersion(ctx, tenant); err != nil || v != 0 {
		t.Fatalf("stale publication: %d %v", v, err)
	}
	if got, err := s.CaptureIngestWALGeneration(ctx, tenant); err != nil || got != 2 {
		t.Fatalf("fenced generation reused: %d %v", got, err)
	}
	if err := s.advanceLocalIngestGeneration(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	if got, err := s.CaptureIngestWALGeneration(ctx, tenant); err != nil || got != 3 {
		t.Fatalf("lifecycle change: %d %v", got, err)
	}
}

func TestS3ScanCursorGenerationIsNotSharedAcrossReplacement(t *testing.T) {
	ctx := t.Context()
	store := newS3IngestTestWriter(t, newCountingObjectStore(NewMemoryStore()))
	const tenant = "tenant-a"
	if _, err := store.IngestDurableBatch(ctx, tenant, []IngestBatchEntry{
		{Request: ingestEntityRequest("one", "host:a")},
		{Request: ingestEntityRequest("two", "host:b")},
	}); err != nil {
		t.Fatal(err)
	}
	page, err := store.ListEntities(ctx, tenant, EntityScanOptions{Limit: 1})
	if err != nil || page.NextCursor == "" {
		t.Fatalf("first page: %+v %v", page, err)
	}
	if _, err := store.ValidateScanCursor(ctx, tenant, page.NextCursor); err != nil {
		t.Fatal(err)
	}
	if err := store.advanceLocalIngestGeneration(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ListEntities(ctx, tenant, EntityScanOptions{Limit: 1, Cursor: page.NextCursor}); err == nil {
		t.Fatal("resumed the previous generation")
	}
	fresh, err := store.ListEntities(ctx, tenant, EntityScanOptions{Limit: 1})
	if err != nil || fresh.NextCursor == "" {
		t.Fatalf("new first page: %+v %v", fresh, err)
	}
	if _, err := store.ListEntities(ctx, tenant, EntityScanOptions{Limit: 1, Cursor: fresh.NextCursor}); err != nil {
		t.Fatal(err)
	}
}

func TestS3OrphanPollChecksKnownLeasesWithoutRelisting(t *testing.T) {
	ctx := t.Context()
	fake := newFakeS3Server(t, "wal-idle", false)
	backend := fake.newStore(t)
	lease := "wal/writers/peer/lease.json"
	service := &IngestService{wal: &IngestWAL{
		objects: backend, config: DefaultIngestWALConfig("own"), s3IngestOptimizations: true,
	}}
	poll := func(background bool) {
		t.Helper()
		if _, err := service.recoverOrphanWriterWALs(ctx, background); err != nil {
			t.Fatal(err)
		}
	}
	poll(true)
	listed := fake.listRequests.Load()
	if listed == 0 {
		t.Fatal("initial discovery did not run")
	}
	poll(true)
	if fake.listRequests.Load() != listed {
		t.Fatal("idle tick repeated an empty discovery")
	}
	if err := backend.Put(ctx, lease, []byte("{\"token\":\"live\"}")); err != nil {
		t.Fatal(err)
	}
	fake.resetCounters()
	poll(false)
	if fake.fullGetRequests.Load() == 0 {
		t.Fatal("explicit recovery failed to inspect new peer")
	}
	fake.resetCounters()
	poll(true)
	if fake.fullGetRequests.Load() == 0 || fake.listRequests.Load() != 0 {
		t.Fatal("known peers should require only lease reads")
	}
	if err := backend.Put(ctx, lease, []byte(`{"fence_epoch":5}`)); err != nil {
		t.Fatal(err)
	}
	fake.resetCounters()
	poll(true)
	if fake.listRequests.Load() == 0 {
		t.Fatal("newly retired peer did not check for outstanding work")
	}
	fake.resetCounters()
	poll(true)
	if fake.listRequests.Load() != 0 || fake.fullGetRequests.Load() == 0 {
		t.Fatal("clean lease repeated discovery or skipped peer")
	}
	if err := backend.Put(ctx, lease, []byte(`{"fence_epoch":6}`)); err != nil {
		t.Fatal(err)
	}
	poll(true)
	if fake.listRequests.Load() == 0 {
		t.Fatal("changed lease reused old clean inventory")
	}
	fake.resetCounters()
	service.orphanPeers.until = time.Now().Add(-time.Second)
	poll(true)
	if fake.listRequests.Load() < 2 {
		t.Fatal("discovery deadline did not refresh both directory and retired peer")
	}
}

func TestS3WALRestartWatermarkAndLiveTail(t *testing.T) {
	ctx := t.Context()
	for _, mode := range []string{"watermark", "higher epoch", "corrupt", "exhausted", "pending", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			srv := newFakeS3Server(t, "wal-startup", false)
			cfg := DefaultIngestWALConfig("writer")
			cfg.Objects = srv.newStore(t, func(c *S3Config) { c.DisableIngestOptimizations = mode == "disabled" })
			cfg.FsyncInterval = 0
			w, err := openIngestWAL(cfg, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			epoch := w.leaseEpoch
			if mode == "higher epoch" {
				epoch += 10
			}
			var frames bytes.Buffer
			watermark := uint64(7)
			if mode == "exhausted" {
				watermark = ^uint64(0)
			}
			if err := encodeIngestWALFrame(&frames, IngestWALCheckpointMeta, watermark, encodeObjectWALCheckpointMeta(epoch)); err != nil {
				t.Fatal(err)
			}
			if mode == "corrupt" {
				frames.Bytes()[frames.Len()-1] ^= 1
			}
			if err := cfg.Objects.Put(ctx, w.checkpointKey, frames.Bytes()); err != nil {
				t.Fatal(err)
			}
			if mode == "pending" {
				var tail bytes.Buffer
				if err := encodeIngestWALFrame(&tail, IngestWALAccepted, 8, []byte("{\"record_id\":\"pending\"}")); err != nil {
					t.Fatal(err)
				}
				key := w.streamPrefix + "/segments/" + formatObjectWALSegmentName(epoch, 1, 8)
				if err := cfg.Objects.Put(ctx, key, tail.Bytes()); err != nil {
					t.Fatal(err)
				}
			}
			srv.resetCounters()
			var replay []uint64
			reopened, err := openIngestWAL(cfg, func(r IngestWALRecord) error { replay = append(replay, r.LSN); return nil }, nil)
			if mode == "corrupt" || mode == "exhausted" {
				if reopened != nil {
					reopened.Close()
				}
				if !errors.Is(err, ErrIngestWALCorrupt) {
					t.Fatalf("corrupt checkpoint accepted: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			if mode == "watermark" && srv.headRequests.Load() != 0 {
				t.Fatalf("known checkpoint size still required HEADs: %d", srv.headRequests.Load())
			}
			if reopened.leaseEpoch <= epoch {
				t.Fatalf("lease epoch %d must exceed %d", reopened.leaseEpoch, epoch)
			}
			next := uint64(8)
			var want []uint64
			if mode == "pending" {
				want = []uint64{8}
				next = 9
			}
			if !reflect.DeepEqual(replay, want) {
				t.Fatalf("replay=%v want %v", replay, want)
			}
			res, err := reopened.Append(ctx, IngestWALAccepted, []byte("{\"record_id\":\"next\"}"))
			if err != nil || !res.Durable || res.LSN != next {
				t.Fatalf("append after restart: %+v %v, want LSN %d", res, err, next)
			}
		})
	}
}

func TestS3WALDiscoveryHandlesContinuationAndIgnoredDelimiter(t *testing.T) {
	const prefix = "wal/writers/"
	for _, mode := range []string{"paged", "ignored", "invalid token"} {
		t.Run(mode, func(t *testing.T) {
			fake := newFakeS3Server(t, "wal-discovery", false)
			var pages, leases atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query()
				if r.Method == http.MethodGet && q.Get("delimiter") == "/" && q.Get("prefix") == prefix {
					pages.Add(1)
					if mode == "ignored" {
						fake.serveHTTP(w, r)
						return
					}
					w.Header().Set("Content-Type", "application/xml")
					if q.Get("continuation-token") == "" {
						token := "<NextContinuationToken>more</NextContinuationToken>"
						if mode == "invalid token" {
							token = ""
						}
						fmt.Fprintf(w, "<ListBucketResult><IsTruncated>true</IsTruncated>%s<CommonPrefixes><Prefix>%sown/</Prefix></CommonPrefixes><CommonPrefixes><Prefix>%sskip/</Prefix></CommonPrefixes></ListBucketResult>", token, prefix, prefix)
					} else if q.Get("continuation-token") == "more" {
						fmt.Fprintf(w, "<ListBucketResult><IsTruncated>false</IsTruncated><CommonPrefixes><Prefix>%sother/</Prefix></CommonPrefixes></ListBucketResult>", prefix)
					} else {
						t.Errorf("unexpected continuation %q", q.Get("continuation-token"))
						w.WriteHeader(400)
					}
					return
				}
				if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/"+ingestWALLeaseObject) {
					leases.Add(1)
					if !strings.HasSuffix(r.URL.Path, "/other/"+ingestWALLeaseObject) {
						t.Errorf("probed own or excluded stream %q", r.URL.Path)
					}
				}
				fake.serveHTTP(w, r)
			}))
			defer server.Close()
			backend := fake.newStore(t, func(c *S3Config) { c.Endpoint = server.URL })
			for _, stream := range []string{"own", "skip", "other"} {
				if err := backend.Put(t.Context(), prefix+stream+"/"+ingestWALLeaseObject, []byte("{\"token\":\"live\"}")); err != nil {
					t.Fatal(err)
				}
			}
			s := &IngestService{
				config: IngestServiceConfig{SkipStreamIDs: map[string]struct{}{"skip": {}}},
				wal:    &IngestWAL{config: DefaultIngestWALConfig("own"), objects: backend, s3IngestOptimizations: true},
			}
			for iteration := range 2 {
				n, err := s.RecoverOrphanWriterWALs(t.Context())
				if mode == "invalid token" {
					if !errors.Is(err, ErrObjectStoreUnavailable) || leases.Load() != 0 {
						t.Fatalf("incomplete scan consumed: %d, %v", n, err)
					}
					return
				}
				if err != nil || n != 0 || leases.Load() != int64(iteration+1) {
					t.Fatalf("observed %d leases, recovered %d: %v", leases.Load(), n, err)
				}
			}
			if (mode == "paged" && pages.Load() != 4) || (mode == "ignored" && pages.Load() != 1) {
				t.Fatalf("unexpected delimiter requests: %d", pages.Load())
			}
		})
	}
}

func TestS3CoordinatedWALDiscoveryUsesLeaseInventory(t *testing.T) {
	ctx := t.Context()
	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = eng.Close() })
	srv := newStrictZeroCASS3Server(t, "wal-inventory")
	_, objects := newCoordinatedTestStore(t, srv, eng, "test", "active", time.Minute, 0)
	cfg := DefaultIngestWALConfig("peer")
	cfg.Prefix, cfg.Objects = "test", objects
	peer, err := openIngestWAL(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	srv.resetCounters()
	var observed []string
	ok, err := scanWALWriterPrefixes(ctx, objects, "test/wal/writers/", func(items []ObjectInfo) error {
		for _, info := range items {
			observed = append(observed, info.Key)
		}
		return nil
	})
	if !ok || err != nil || len(observed) != 1 || observed[0] != peer.leaseKey || srv.listRequests.Load() != 0 {
		t.Fatalf("discovery ok=%t leases=%v S3 lists=%d err=%v", ok, observed, srv.listRequests.Load(), err)
	}
}

func TestS3GCUsesWriterReceiptsOnlyWhileUnexpired(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	s := newS3IngestTestWriter(t, newCountingObjectStore(NewMemoryStore()))
	a, b := ingestEntityRequest("a", "host:a"), ingestEntityRequest("b", "host:b")
	a.IdempotencyKey = "alias-a"
	if _, err := s.IngestDurableBatch(ctx, tenant, []IngestBatchEntry{{Request: a}, {Request: b}}); err != nil {
		t.Fatal(err)
	}
	options := GCOptions{UseReceiptHints: true, IngestReceiptMaxAge: time.Hour}
	report, err := s.RunGC(ctx, tenant, options)
	if err != nil {
		t.Fatal(err)
	}
	hits := 0
	for _, m := range report.Checkpoint.ObjectsByKind {
		hits += m["receipt_hint_hit"]
	}
	if report.DeletedIngestReceipts != 0 || hits == 0 {
		t.Fatalf("unexpected recent receipt sweep: %+v", report.Checkpoint)
	}
	options.IngestReceiptMaxAge = time.Nanosecond
	report, err = s.RunGC(ctx, tenant, options)
	if err != nil || report.DeletedIngestReceipts != 3 {
		t.Fatalf("expired receipts were not revalidated: %+v %v", report.Checkpoint, err)
	}
}
