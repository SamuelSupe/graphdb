package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/buildinfo"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

type httpTestS3Object struct {
	data         []byte
	etag         string
	lastModified time.Time
}

type httpTestS3Server struct {
	server        *httptest.Server
	bucket        string
	mu            sync.RWMutex
	objects       map[string]httpTestS3Object
	manifestReads atomic.Int64
}

func newHTTPTestS3Server(t *testing.T, bucket string) *httpTestS3Server {
	t.Helper()
	s := &httpTestS3Server{
		bucket:  bucket,
		objects: make(map[string]httpTestS3Object),
	}
	s.server = httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	t.Cleanup(s.server.Close)
	return s
}

func (s *httpTestS3Server) newS3Store(t *testing.T) *storage.S3Store {
	t.Helper()
	store, err := storage.NewS3Store(context.Background(), storage.S3Config{
		Bucket:          s.bucket,
		Endpoint:        s.server.URL,
		Region:          "us-east-1",
		AccessKeyID:     "minioadmin",
		SecretAccessKey: "minioadmin",
		PathStyle:       true,
	})
	if err != nil {
		t.Fatalf("NewS3Store: %v", err)
	}
	return store
}

func (s *httpTestS3Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	bucket, key, hasKey := strings.Cut(trimmed, "/")
	if bucket != s.bucket {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if r.Method == http.MethodPost && r.URL.Query().Has("delete") {
		body, _ := io.ReadAll(r.Body)
		var req struct {
			Objects []struct {
				Key string `xml:"Key"`
			} `xml:"Object"`
		}
		_ = xml.Unmarshal(body, &req)
		s.mu.Lock()
		for _, item := range req.Objects {
			delete(s.objects, item.Key)
		}
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></DeleteResult>`)
		return
	}
	if r.Method == http.MethodGet && (!hasKey || key == "") {
		q := r.URL.Query()
		prefix := q.Get("prefix")
		startAfter := q.Get("start-after")
		if tok := q.Get("continuation-token"); tok != "" {
			startAfter = tok
		}
		maxKeys := 1000
		if raw := q.Get("max-keys"); raw != "" {
			if n, err := strconv.Atoi(raw); err == nil && n > 0 {
				maxKeys = min(n, 1000)
			}
		}
		type pair struct {
			key string
			obj httpTestS3Object
		}
		s.mu.RLock()
		var list []pair
		for k, obj := range s.objects {
			if strings.HasPrefix(k, prefix) && (startAfter == "" || k > startAfter) {
				list = append(list, pair{key: k, obj: obj})
			}
		}
		s.mu.RUnlock()
		sort.Slice(list, func(i, j int) bool { return list[i].key < list[j].key })
		truncated := len(list) > maxKeys
		next := ""
		if truncated {
			list = list[:maxKeys]
			next = list[len(list)-1].key
		}
		var buf bytes.Buffer
		buf.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
		fmt.Fprintf(&buf, "<Name>%s</Name><KeyCount>%d</KeyCount><MaxKeys>%d</MaxKeys><IsTruncated>%t</IsTruncated>", s.bucket, len(list), maxKeys, truncated)
		if next != "" {
			buf.WriteString("<NextContinuationToken>")
			_ = xml.EscapeText(&buf, []byte(next))
			buf.WriteString("</NextContinuationToken>")
		}
		for _, item := range list {
			buf.WriteString("<Contents><Key>")
			_ = xml.EscapeText(&buf, []byte(item.key))
			buf.WriteString("</Key><LastModified>")
			buf.WriteString(item.obj.lastModified.UTC().Format(time.RFC3339Nano))
			buf.WriteString("</LastModified><ETag>")
			_ = xml.EscapeText(&buf, []byte(`"`+item.obj.etag+`"`))
			fmt.Fprintf(&buf, "</ETag><Size>%d</Size></Contents>", len(item.obj.data))
		}
		buf.WriteString("</ListBucketResult>")
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(buf.Bytes())
		return
	}

	cleanETag := func(raw string) string {
		return strings.Trim(strings.TrimSpace(raw), `"`)
	}

	switch r.Method {
	case http.MethodPut:
		body, _ := io.ReadAll(r.Body)
		ifNone := strings.TrimSpace(r.Header.Get("If-None-Match"))
		ifMatch := cleanETag(r.Header.Get("If-Match"))
		s.mu.Lock()
		defer s.mu.Unlock()
		cur, exists := s.objects[key]
		if (ifNone == "*" && exists) || (ifMatch != "" && (!exists || cur.etag != ifMatch)) {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>PreconditionFailed</Code></Error>`)
			return
		}
		sum := sha256.Sum256(body)
		etag := hex.EncodeToString(sum[:])
		now := time.Now().UTC()
		s.objects[key] = httpTestS3Object{data: append([]byte(nil), body...), etag: etag, lastModified: now}
		w.Header().Set("ETag", `"`+etag+`"`)
		w.Header().Set("Last-Modified", now.Format(http.TimeFormat))
		w.WriteHeader(http.StatusOK)
	case http.MethodHead:
		s.mu.RLock()
		obj, exists := s.objects[key]
		s.mu.RUnlock()
		if !exists {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("ETag", `"`+obj.etag+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
		w.Header().Set("Last-Modified", obj.lastModified.Format(http.TimeFormat))
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		if strings.HasSuffix(key, "/manifest.parquet") {
			s.manifestReads.Add(1)
		}
		s.mu.RLock()
		obj, exists := s.objects[key]
		s.mu.RUnlock()
		if !exists {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code></Error>`)
			return
		}
		if ifMatch := cleanETag(r.Header.Get("If-Match")); ifMatch != "" && obj.etag != ifMatch {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>PreconditionFailed</Code></Error>`)
			return
		}
		w.Header().Set("ETag", `"`+obj.etag+`"`)
		w.Header().Set("Last-Modified", obj.lastModified.Format(http.TimeFormat))
		if tag := cleanETag(r.Header.Get("If-None-Match")); tag != "" && tag == obj.etag {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		if rng := strings.TrimSpace(r.Header.Get("Range")); strings.HasPrefix(rng, "bytes=") {
			startStr, endStr, _ := strings.Cut(strings.TrimPrefix(rng, "bytes="), "-")
			start, _ := strconv.Atoi(startStr)
			end, _ := strconv.Atoi(endStr)
			if end >= len(obj.data) {
				end = len(obj.data) - 1
			}
			part := obj.data[start : end+1]
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(obj.data)))
			w.Header().Set("Content-Length", strconv.Itoa(len(part)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(part)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(obj.data)
	case http.MethodDelete:
		ifMatch := cleanETag(r.Header.Get("If-Match"))
		s.mu.Lock()
		defer s.mu.Unlock()
		if ifMatch != "" {
			cur, exists := s.objects[key]
			if !exists {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if cur.etag != ifMatch {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
		}
		delete(s.objects, key)
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func TestS3ReaderSharesManifestWithinHTTPRead(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	s3 := newHTTPTestS3Server(t, "reader-manifest")
	objects := s3.newS3Store(t)
	writer := storage.NewTenantStore(objects, "prod")
	defer writer.StopBackground()
	m, err := writer.Commit(ctx, tenant, graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:one", Kind: "host"}},
	}, storage.CommitOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.RebuildIndexes(ctx, tenant); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		path   string
		status int
	}{
		{"/v1/entities/host:one", http.StatusOK},
		{"/v1/entities/unknown", http.StatusNotFound},
		{"/v1/entities/host:one?min_version=99", http.StatusServiceUnavailable},
		{"/v1/relation-types", http.StatusOK},
		{"/v1/export/snapshot", http.StatusOK},
		{"/v1/export/snapshot/stream", http.StatusOK},
		{"/v1/export/snapshot/stream?inline=true", http.StatusOK},
	} {
		t.Run(tc.path, func(t *testing.T) {
			reader := storage.NewTenantStoreWithOptions(objects, "prod", storage.TenantStoreOptions{ReadOnly: true})
			cache := storage.NewReaderCache(reader, time.Minute)
			defer cache.Close()
			handler := (&Server{Store: reader, Cache: cache, Mode: "reader", StorageBackend: "s3", ReaderCatchupTimeout: time.Second}).Handler()
			for i := 0; i < 2; i++ {
				s3.manifestReads.Store(0)
				res := serveJSON(handler, http.MethodGet, tc.path, tenant, nil)
				if res.Code != tc.status {
					t.Fatalf("GET %d: status %d (%s)", i, res.Code, res.Body.String())
				}
				if tc.status == http.StatusOK {
					var head struct{ Version int64 }
					if err := json.NewDecoder(res.Body).Decode(&head); err != nil || head.Version != m.Version {
						t.Fatalf("GET %d: version %d, want %d, err=%v", i, head.Version, m.Version, err)
					}
				}
				if n := s3.manifestReads.Load(); n != 1 {
					t.Errorf("GET %d: %d manifest reads, want a single fresh observation", i, n)
				}
			}
		})
	}
}

func TestCloudNative30WriterAndStatelessReaderOverSharedS3(t *testing.T) {
	ctx := context.Background()
	s3Srv := newHTTPTestS3Server(t, "graphdb-30-e2e")

	// 1. Setup stateless Writer node (Mode="writer", StorageBackend="s3", Object-Storage Group-Commit WAL).
	writerObjects := s3Srv.newS3Store(t)
	writerStore := storage.NewTenantStoreWithOptions(writerObjects, "prod", storage.TenantStoreOptions{
		InstanceID:    "writer-node-1",
		LeaseTTL:      5 * time.Second,
		GCGracePeriod: 350 * time.Millisecond,
	})
	writerStore.StartLeaseRenewal(ctx)
	defer func() {
		writerStore.StopBackground()
		writerStore.ReleaseHeldWriterLeases(ctx)
	}()

	walCfg := storage.DefaultIngestServiceConfig("writer-node-1")
	walCfg.OwnerID = "writer-node-1"
	walCfg.WAL.Objects = writerObjects
	walCfg.WAL.Prefix = "prod"
	walCfg.WAL.OwnerID = "writer-node-1"
	walCfg.WAL.FsyncInterval = 2 * time.Millisecond
	walCfg.FlushInterval = 10 * time.Millisecond
	ingestSvc, err := storage.OpenIngestService(writerStore, walCfg)
	if err != nil {
		t.Fatalf("OpenIngestService: %v", err)
	}
	defer func() { _ = ingestSvc.Close(ctx) }()

	writerHandler := (&Server{
		Store:          writerStore,
		Mode:           "writer",
		StorageBackend: "s3",
		IngestService:  ingestSvc,
	}).Handler()

	// 2. Setup stateless Reader node (Mode="reader", StorageBackend="s3", zero local disk).
	readerObjects := s3Srv.newS3Store(t)
	readerStore := storage.NewTenantStoreWithOptions(readerObjects, "prod", storage.TenantStoreOptions{
		InstanceID: "reader-node-1",
		ReaderID:   "reader-node-1",
	})
	readerCache := storage.NewReaderCache(readerStore, 25*time.Millisecond)
	defer readerCache.Close()

	readerHandler := (&Server{
		Store:                readerStore,
		Cache:                readerCache,
		Mode:                 "reader",
		StorageBackend:       "s3",
		ReaderCatchupTimeout: 3 * time.Second,
	}).Handler()

	// 3. Verify /v1/diagnostics on both nodes report the cloud-native object-storage contract.
	for role, handler := range map[string]http.Handler{"writer": writerHandler, "reader": readerHandler} {
		resp := serveJSON(handler, http.MethodGet, "/v1/diagnostics", "", nil)
		if resp.Code != http.StatusOK {
			t.Fatalf("%s /v1/diagnostics code = %d body=%s", role, resp.Code, resp.Body.String())
		}
		var diag struct {
			Status         string `json:"status"`
			Deployment     string `json:"deployment"`
			StorageBackend string `json:"storage_backend"`
			Mode           string `json:"mode"`
			Build          struct {
				Version string `json:"version"`
			} `json:"build"`
			ObjectStore struct {
				Available bool `json:"available"`
			} `json:"object_store"`
		}
		if err := json.Unmarshal(resp.Body.Bytes(), &diag); err != nil {
			t.Fatalf("decode %s diagnostics: %v", role, err)
		}
		if diag.Status != "ok" || diag.Deployment != "cloud-native-object-storage" || diag.StorageBackend != "s3" || diag.Mode != role || diag.Build.Version != buildinfo.Version || !diag.ObjectStore.Available {
			t.Fatalf("%s diagnostics = %+v", role, diag)
		}
	}

	// 4. Reader node strictly rejects mutations with 405 Method Not Allowed.
	rejectCommit := serveJSON(readerHandler, http.MethodPost, "/v1/commits", "tenant-a", CommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:illegal", Kind: "host"}}},
	})
	if rejectCommit.Code != http.StatusMethodNotAllowed {
		t.Fatalf("reader POST /v1/commits code = %d, want 405", rejectCommit.Code)
	}
	rejectIngest := serveJSON(readerHandler, http.MethodPost, "/v1/ingest/batches", "tenant-a", storage.IngestRequest{
		Source: "agent", CollectorID: "c1", BatchID: "b1",
		Items: []storage.IngestItem{{Entity: &graph.Entity{ID: "host:illegal", Kind: "host"}}},
	})
	if rejectIngest.Code != http.StatusMethodNotAllowed {
		t.Fatalf("reader POST /v1/ingest/batches code = %d, want 405", rejectIngest.Code)
	}

	// 5. Writer ingests a topology batch via Object-Storage WAL with Prefer: wait=committed.
	ingestPayload, err := json.Marshal(storage.IngestRequest{
		Source:      "cloud-collector",
		CollectorID: "collector-1",
		BatchID:     "batch-topology-1",
		Items: []storage.IngestItem{
			{Entity: &graph.Entity{ID: "service:payments", Kind: "service", Fields: graph.Fields{"tier": "critical"}}},
			{Entity: &graph.Entity{ID: "host:app-01", Kind: "host", Fields: graph.Fields{"region": "ap-east-1"}}},
			{Edge: &graph.Edge{ID: "edge:payments-app-01", Type: "runs_on", From: "service:payments", To: "host:app-01"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ingestReq := httptest.NewRequest(http.MethodPost, "/v1/ingest/batches", bytes.NewReader(ingestPayload))
	ingestReq.Header.Set("Content-Type", "application/json")
	ingestReq.Header.Set("X-Tenant-ID", "tenant-a")
	ingestReq.Header.Set("Prefer", "wait=committed")
	ingestRec := httptest.NewRecorder()
	writerHandler.ServeHTTP(ingestRec, ingestReq)
	if ingestRec.Code != http.StatusOK {
		t.Fatalf("writer WAL ingest Prefer:wait=committed code = %d body=%s", ingestRec.Code, ingestRec.Body.String())
	}
	var ingestRes storage.IngestResult
	if err := json.Unmarshal(ingestRec.Body.Bytes(), &ingestRes); err != nil || ingestRes.Version != 1 || ingestRes.Applied != 3 {
		t.Fatalf("ingest result = %+v, err=%v", ingestRes, err)
	}

	// 6. Stateless Reader catches up on min_version=1 from shared S3 and serves JSON DSL + GraphQL queries.
	queryResp := serveJSON(readerHandler, http.MethodPost, "/v1/query", "tenant-a", map[string]any{
		"op":          "neighbors",
		"id":          "service:payments",
		"direction":   "out",
		"min_version": 1,
	})
	if queryResp.Code != http.StatusOK {
		t.Fatalf("reader /v1/query code = %d body=%s", queryResp.Code, queryResp.Body.String())
	}
	if !strings.Contains(queryResp.Body.String(), "host:app-01") {
		t.Fatalf("reader /v1/query did not return neighbor host:app-01: %s", queryResp.Body.String())
	}

	gqlResp := serveJSON(readerHandler, http.MethodPost, "/v1/query/graphql", "tenant-a", map[string]any{
		"query": `query Find($request: QueryRequest!) { graph(request: $request) { version results } }`,
		"variables": map[string]any{
			"request": map[string]any{"op": "match", "kind": "service", "limit": 10},
		},
	})
	if gqlResp.Code != http.StatusOK || !strings.Contains(gqlResp.Body.String(), `"service:payments"`) {
		t.Fatalf("reader /v1/query/graphql code=%d body=%s", gqlResp.Code, gqlResp.Body.String())
	}

	// Trigger reader freshness check on stateless reader so it persists its heartbeat into shared S3.
	freshResp := serveJSON(readerHandler, http.MethodGet, "/v1/control/reader-freshness", "tenant-a", nil)
	if freshResp.Code != http.StatusOK {
		t.Fatalf("reader /v1/control/reader-freshness code=%d body=%s", freshResp.Code, freshResp.Body.String())
	}
	heartbeats, err := writerStore.ListReaderHeartbeats(ctx, "tenant-a")
	if err != nil || len(heartbeats) == 0 || heartbeats[0].ReaderID != "reader-node-1" {
		t.Fatalf("persisted reader heartbeats on S3 = %+v, err=%v", heartbeats, err)
	}

	// 7. Compact on Writer and verify GCGracePeriod protects newly retired commit segment on S3
	// until the grace window expires.
	beforeCompact, err := writerStore.CurrentManifest(ctx, "tenant-a")
	if err != nil || len(beforeCompact.CommitSegments) == 0 {
		t.Fatalf("manifest before compact = %+v, err=%v", beforeCompact, err)
	}
	retiredCommitKey := beforeCompact.CommitSegments[0].Key

	if _, err := writerStore.Compact(ctx, "tenant-a"); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	earlyGC, err := writerStore.RunGC(ctx, "tenant-a", storage.GCOptions{KeepSnapshots: 1})
	if err != nil {
		t.Fatalf("early RunGC: %v", err)
	}
	if exists, err := writerObjects.Exists(ctx, retiredCommitKey); err != nil || !exists {
		t.Fatalf("GCGracePeriod failed to protect newly retired S3 commit segment: exists=%v err=%v report=%+v", exists, err, earlyGC)
	}

	time.Sleep(420 * time.Millisecond)
	lateGC, err := writerStore.RunGC(ctx, "tenant-a", storage.GCOptions{KeepSnapshots: 1})
	if err != nil {
		t.Fatalf("post-grace RunGC: %v", err)
	}
	if exists, err := writerObjects.Exists(ctx, retiredCommitKey); err != nil || exists {
		t.Fatalf("retired S3 commit segment was not reclaimed after GCGracePeriod: exists=%v err=%v report=%+v", exists, err, lateGC)
	}
}
