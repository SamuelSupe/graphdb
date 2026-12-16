package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/backend"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
)

type fakeS3Object struct {
	data         []byte
	etag         string
	lastModified time.Time
}

type fakeS3Server struct {
	server              *httptest.Server
	bucket              string
	ignoreDeleteIfMatch bool

	mu      sync.RWMutex
	objects map[string]fakeS3Object

	putCalls                    atomic.Int64
	putConditionalCalls         atomic.Int64
	fullGetRequests             atomic.Int64
	rangeRequests               atomic.Int64
	rangeBytesTransferred       atomic.Int64
	headRequests                atomic.Int64
	deleteRequests              atomic.Int64
	deleteBatchRequests         atomic.Int64
	listRequests                atomic.Int64
	failPutPrefix               atomic.Value // string
	rangeGetDelayNanos          atomic.Int64
	rejectDeleteBatch           atomic.Bool
	rejectConditionalHeaders    atomic.Bool
	conditionalHeaderViolations atomic.Int64
}

func newFakeS3Server(t testing.TB, bucket string, ignoreDeleteIfMatch bool) *fakeS3Server {
	t.Helper()
	s := &fakeS3Server{
		bucket:              bucket,
		ignoreDeleteIfMatch: ignoreDeleteIfMatch,
		objects:             make(map[string]fakeS3Object),
	}
	s.server = httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	t.Cleanup(s.server.Close)
	return s
}

func (s *fakeS3Server) newStore(t testing.TB, opts ...func(*S3Config)) *S3Store {
	t.Helper()
	cfg := S3Config{
		Bucket:          s.bucket,
		Endpoint:        s.server.URL,
		Region:          "us-east-1",
		AccessKeyID:     "test-access-key",
		SecretAccessKey: "test-secret-key",
		PathStyle:       true,
	}
	for _, fn := range opts {
		fn(&cfg)
	}
	store, err := NewS3Store(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewS3Store: %v", err)
	}
	return store
}

func (s *fakeS3Server) resetCounters() {
	s.putCalls.Store(0)
	s.putConditionalCalls.Store(0)
	s.fullGetRequests.Store(0)
	s.rangeRequests.Store(0)
	s.rangeBytesTransferred.Store(0)
	s.headRequests.Store(0)
	s.deleteRequests.Store(0)
	s.deleteBatchRequests.Store(0)
	s.listRequests.Store(0)
}

func fakeS3ETag(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func writeFakeS3Error(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>%s</Message></Error>`, code, message)
}

func (s *fakeS3Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if s.rejectConditionalHeaders.Load() {
		if strings.TrimSpace(r.Header.Get("If-Match")) != "" || strings.TrimSpace(r.Header.Get("If-None-Match")) != "" {
			s.conditionalHeaderViolations.Add(1)
			writeFakeS3Error(w, http.StatusNotImplemented, "NotImplemented", "conditional S3 headers are forbidden in zero-CAS test mode")
			return
		}
	}
	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	bucket, key, hasKey := strings.Cut(trimmed, "/")
	if bucket != s.bucket {
		writeFakeS3Error(w, http.StatusNotFound, "NoSuchBucket", "bucket does not exist")
		return
	}

	if r.Method == http.MethodPost && r.URL.Query().Has("delete") {
		s.handleDeleteBatch(w, r)
		return
	}
	if r.Method == http.MethodGet && (!hasKey || key == "") {
		s.handleListObjectsV2(w, r)
		return
	}
	if !hasKey || key == "" {
		writeFakeS3Error(w, http.StatusBadRequest, "InvalidRequest", "object key required")
		return
	}

	switch r.Method {
	case http.MethodPut:
		s.handlePutObject(w, r, key)
	case http.MethodHead:
		s.handleHeadObject(w, key)
	case http.MethodGet:
		s.handleGetObject(w, r, key)
	case http.MethodDelete:
		s.handleDeleteObject(w, r, key)
	default:
		writeFakeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", r.Method)
	}
}

func (s *fakeS3Server) handlePutObject(w http.ResponseWriter, r *http.Request, key string) {
	if failPrefix, _ := s.failPutPrefix.Load().(string); failPrefix != "" && strings.HasPrefix(key, failPrefix) {
		writeFakeS3Error(w, http.StatusInternalServerError, "InternalError", "injected S3 PutObject failure")
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeFakeS3Error(w, http.StatusBadRequest, "IncompleteBody", err.Error())
		return
	}
	ifNoneMatch := strings.TrimSpace(r.Header.Get("If-None-Match"))
	ifMatch := cleanS3ETag(r.Header.Get("If-Match"))
	s.putCalls.Add(1)
	if ifNoneMatch != "" || ifMatch != "" {
		s.putConditionalCalls.Add(1)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	existing, exists := s.objects[key]
	if ifNoneMatch == "*" && exists {
		writeFakeS3Error(w, http.StatusPreconditionFailed, "PreconditionFailed", "key already exists")
		return
	}
	if ifMatch != "" {
		if !exists || existing.etag != ifMatch {
			writeFakeS3Error(w, http.StatusPreconditionFailed, "PreconditionFailed", "etag mismatch")
			return
		}
	}
	etag := fakeS3ETag(body)
	now := time.Now().UTC()
	s.objects[key] = fakeS3Object{
		data:         append([]byte(nil), body...),
		etag:         etag,
		lastModified: now,
	}
	w.Header().Set("ETag", `"`+etag+`"`)
	w.Header().Set("Last-Modified", now.Format(http.TimeFormat))
	w.WriteHeader(http.StatusOK)
}

func (s *fakeS3Server) handleHeadObject(w http.ResponseWriter, key string) {
	s.headRequests.Add(1)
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
}

func (s *fakeS3Server) handleGetObject(w http.ResponseWriter, r *http.Request, key string) {
	s.mu.RLock()
	obj, exists := s.objects[key]
	s.mu.RUnlock()
	if !exists {
		writeFakeS3Error(w, http.StatusNotFound, "NoSuchKey", "not found")
		return
	}
	if ifMatch := cleanS3ETag(r.Header.Get("If-Match")); ifMatch != "" && obj.etag != ifMatch {
		writeFakeS3Error(w, http.StatusPreconditionFailed, "PreconditionFailed", "etag mismatch")
		return
	}
	rangeHdr := strings.TrimSpace(r.Header.Get("Range"))
	w.Header().Set("ETag", `"`+obj.etag+`"`)
	w.Header().Set("Last-Modified", obj.lastModified.Format(http.TimeFormat))
	if tag := cleanS3ETag(r.Header.Get("If-None-Match")); tag != "" && tag == obj.etag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	if rangeHdr == "" {
		s.fullGetRequests.Add(1)
		w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(obj.data)
		return
	}
	s.rangeRequests.Add(1)
	if delay := time.Duration(s.rangeGetDelayNanos.Load()); delay > 0 {
		time.Sleep(delay)
	}
	spec := strings.TrimPrefix(rangeHdr, "bytes=")
	startStr, endStr, ok := strings.Cut(spec, "-")
	if !ok {
		writeFakeS3Error(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", rangeHdr)
		return
	}
	start, err1 := strconv.Atoi(startStr)
	end, err2 := strconv.Atoi(endStr)
	if err1 != nil || err2 != nil || start < 0 || start > end || start >= len(obj.data) {
		writeFakeS3Error(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", rangeHdr)
		return
	}
	if end >= len(obj.data) {
		end = len(obj.data) - 1
	}
	chunk := obj.data[start : end+1]
	s.rangeBytesTransferred.Add(int64(len(chunk)))
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(obj.data)))
	w.Header().Set("Content-Length", strconv.Itoa(len(chunk)))
	w.WriteHeader(http.StatusPartialContent)
	_, _ = w.Write(chunk)
}

func (s *fakeS3Server) handleDeleteObject(w http.ResponseWriter, r *http.Request, key string) {
	s.deleteRequests.Add(1)
	ifMatch := cleanS3ETag(r.Header.Get("If-Match"))
	s.mu.Lock()
	defer s.mu.Unlock()
	if ifMatch != "" && !s.ignoreDeleteIfMatch {
		existing, exists := s.objects[key]
		if !exists {
			writeFakeS3Error(w, http.StatusNotFound, "NoSuchKey", "not found")
			return
		}
		if existing.etag != ifMatch {
			writeFakeS3Error(w, http.StatusPreconditionFailed, "PreconditionFailed", "etag mismatch")
			return
		}
	}
	delete(s.objects, key)
	w.WriteHeader(http.StatusNoContent)
}

func (s *fakeS3Server) handleDeleteBatch(w http.ResponseWriter, r *http.Request) {
	s.deleteBatchRequests.Add(1)
	if s.rejectDeleteBatch.Load() {
		writeFakeS3Error(w, http.StatusNotImplemented, "NotImplemented", "DeleteObjects not supported")
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeFakeS3Error(w, http.StatusBadRequest, "MalformedXML", err.Error())
		return
	}
	var req struct {
		Objects []struct {
			Key string `xml:"Key"`
		} `xml:"Object"`
	}
	if err := xml.Unmarshal(body, &req); err != nil {
		writeFakeS3Error(w, http.StatusBadRequest, "MalformedXML", err.Error())
		return
	}
	s.mu.Lock()
	for _, item := range req.Objects {
		delete(s.objects, item.Key)
	}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></DeleteResult>`)
}

func (s *fakeS3Server) handleListObjectsV2(w http.ResponseWriter, r *http.Request) {
	s.listRequests.Add(1)
	q := r.URL.Query()
	prefix := q.Get("prefix")
	startAfter := q.Get("start-after")
	if token := q.Get("continuation-token"); token != "" {
		startAfter = token
	}
	maxKeys := 1000
	if rawMax := q.Get("max-keys"); rawMax != "" {
		if parsed, err := strconv.Atoi(rawMax); err == nil && parsed > 0 {
			maxKeys = min(parsed, 1000)
		}
	}

	type item struct {
		key string
		obj fakeS3Object
	}
	s.mu.RLock()
	matched := make([]item, 0, len(s.objects))
	for k, obj := range s.objects {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		if startAfter != "" && k <= startAfter {
			continue
		}
		matched = append(matched, item{key: k, obj: obj})
	}
	s.mu.RUnlock()
	sort.Slice(matched, func(i, j int) bool { return matched[i].key < matched[j].key })

	truncated := len(matched) > maxKeys
	nextToken := ""
	if truncated {
		matched = matched[:maxKeys]
		nextToken = matched[len(matched)-1].key
	}

	var buf bytes.Buffer
	buf.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
	buf.WriteString("<Name>")
	_ = xml.EscapeText(&buf, []byte(s.bucket))
	buf.WriteString("</Name><Prefix>")
	_ = xml.EscapeText(&buf, []byte(prefix))
	buf.WriteString("</Prefix>")
	fmt.Fprintf(&buf, "<KeyCount>%d</KeyCount><MaxKeys>%d</MaxKeys><IsTruncated>%t</IsTruncated>", len(matched), maxKeys, truncated)
	if nextToken != "" {
		buf.WriteString("<NextContinuationToken>")
		_ = xml.EscapeText(&buf, []byte(nextToken))
		buf.WriteString("</NextContinuationToken>")
	}
	for _, entry := range matched {
		buf.WriteString("<Contents><Key>")
		_ = xml.EscapeText(&buf, []byte(entry.key))
		buf.WriteString("</Key><LastModified>")
		buf.WriteString(entry.obj.lastModified.UTC().Format(time.RFC3339Nano))
		buf.WriteString("</LastModified><ETag>")
		_ = xml.EscapeText(&buf, []byte(`"`+entry.obj.etag+`"`))
		fmt.Fprintf(&buf, "</ETag><Size>%d</Size></Contents>", len(entry.obj.data))
	}
	buf.WriteString("</ListBucketResult>")

	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(buf.Bytes())
}

func TestS3ProbeChecksLiveBucketWithoutListing(t *testing.T) {
	for _, compatible := range []bool{true, false} {
		t.Run(fmt.Sprintf("bucket_head_%t", compatible), func(t *testing.T) {
			fake := newFakeS3Server(t, "bucket-probe", false)
			var heads atomic.Int64
			var available atomic.Bool
			available.Store(true)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !available.Load() {
					writeFakeS3Error(w, http.StatusForbidden, "AccessDenied", "unavailable")
					return
				}
				if r.Method == http.MethodHead {
					heads.Add(1)
					if compatible {
						w.WriteHeader(http.StatusOK)
					} else {
						w.WriteHeader(http.StatusMethodNotAllowed)
					}
					return
				}
				fake.serveHTTP(w, r)
			}))
			defer server.Close()
			backend := fake.newStore(t, func(c *S3Config) { c.Endpoint = server.URL })
			for range 2 {
				if err := backend.Probe(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if compatible && (heads.Load() != 2 || fake.listRequests.Load() != 0) ||
				!compatible && (heads.Load() != 1 || fake.listRequests.Load() != 2) {
				t.Fatalf("HEAD=%d LIST=%d", heads.Load(), fake.listRequests.Load())
			}
			available.Store(false)
			if err := backend.Probe(t.Context()); err == nil {
				t.Fatal("probe reused stale health")
			}
		})
	}
}

func TestS3ConfigValidation(t *testing.T) {
	invalid := []S3Config{
		{},
		{Bucket: "bad/bucket"},
		{Bucket: "bad..bucket"},
		{Bucket: "valid", AccessKeyID: "only-id"},
		{Bucket: "valid", SessionToken: "tok"},
		{Bucket: "valid", Endpoint: "ftp://localhost:9000"},
		{Bucket: "valid", Endpoint: "http://user:pass@localhost:9000"},
	}
	for i, cfg := range invalid {
		if err := cfg.Validate(); err == nil {
			t.Fatalf("case %d (%+v): expected validation error", i, cfg)
		}
	}
	valid := S3Config{
		Bucket:          "graphdb-30",
		Endpoint:        "http://127.0.0.1:9000",
		Region:          "us-east-1",
		AccessKeyID:     "minioadmin",
		SecretAccessKey: "minioadmin",
		PathStyle:       true,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid S3Config rejected: %v", err)
	}
}

func TestS3StorePutConditionalAndCASConflict(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server(t, "graphdb-cas", false)
	store := srv.newStore(t)

	if err := store.Probe(ctx); err != nil {
		t.Fatalf("Probe: %v", err)
	}

	const key = "prod/tenants/tenant-a/manifest.parquet"
	exists, err := store.Exists(ctx, key)
	if err != nil || exists {
		t.Fatalf("Exists before create = %v, %v", exists, err)
	}

	firstMeta, err := store.PutConditional(ctx, key, []byte("manifest-v1"), PutCondition{IfNoneMatch: true})
	if err != nil || firstMeta.ETag == "" || !firstMeta.Exists {
		t.Fatalf("PutConditional create = %+v, %v", firstMeta, err)
	}

	if _, err := store.PutConditional(ctx, key, []byte("manifest-dup"), PutCondition{IfNoneMatch: true}); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate IfNoneMatch err = %v, want ErrConflict", err)
	}

	secondMeta, err := store.PutConditional(ctx, key, []byte("manifest-v2"), PutCondition{IfMatch: firstMeta.ETag})
	if err != nil || secondMeta.ETag == "" || secondMeta.ETag == firstMeta.ETag {
		t.Fatalf("PutConditional IfMatch = %+v, %v", secondMeta, err)
	}

	if _, err := store.PutConditional(ctx, key, []byte("manifest-stale"), PutCondition{IfMatch: firstMeta.ETag}); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale IfMatch err = %v, want ErrConflict", err)
	}

	got, meta, err := store.GetWithMeta(ctx, key)
	if err != nil || string(got) != "manifest-v2" || meta.ETag != secondMeta.ETag {
		t.Fatalf("GetWithMeta = %q, %+v, %v", got, meta, err)
	}
}

func TestS3StoreConditionalDeleteProbeEnforcedAndUnsupported(t *testing.T) {
	ctx := context.Background()

	t.Run("enforced_if_match_delete", func(t *testing.T) {
		srv := newFakeS3Server(t, "graphdb-del-ok", false)
		store := srv.newStore(t)

		v1, err := store.PutConditional(ctx, "prefix/item.parquet", []byte("one"), PutCondition{IfNoneMatch: true})
		if err != nil {
			t.Fatal(err)
		}
		v2, err := store.PutConditional(ctx, "prefix/item.parquet", []byte("two"), PutCondition{IfMatch: v1.ETag})
		if err != nil {
			t.Fatal(err)
		}
		if err := store.DeleteConditional(ctx, "prefix/item.parquet", PutCondition{IfMatch: v1.ETag}); !errors.Is(err, ErrConflict) {
			t.Fatalf("stale DeleteConditional err = %v, want ErrConflict", err)
		}
		if exists, err := store.Exists(ctx, "prefix/item.parquet"); err != nil || !exists {
			t.Fatalf("object lost on stale DeleteConditional: exists=%v err=%v", exists, err)
		}
		if err := store.DeleteConditional(ctx, "prefix/item.parquet", PutCondition{IfMatch: v2.ETag}); err != nil {
			t.Fatalf("matching DeleteConditional: %v", err)
		}
		if exists, err := store.Exists(ctx, "prefix/item.parquet"); err != nil || exists {
			t.Fatalf("object survived matching DeleteConditional: exists=%v err=%v", exists, err)
		}
	})

	t.Run("minio_style_silent_if_match_ignore_fails_closed", func(t *testing.T) {
		srv := newFakeS3Server(t, "graphdb-del-unsupported", true)
		store := srv.newStore(t)

		v1, err := store.PutConditional(ctx, "prefix/protected.parquet", []byte("live"), PutCondition{IfNoneMatch: true})
		if err != nil {
			t.Fatal(err)
		}
		err = store.DeleteConditional(ctx, "prefix/protected.parquet", PutCondition{IfMatch: v1.ETag})
		if !errors.Is(err, ErrConditionalDeleteUnsupported) {
			t.Fatalf("DeleteConditional on silent-ignore server err = %v, want ErrConditionalDeleteUnsupported", err)
		}
		data, err := store.Get(ctx, "prefix/protected.parquet")
		if err != nil || string(data) != "live" {
			t.Fatalf("target object harmed by capability probe: %q, %v", data, err)
		}
	})
}

func TestS3StoreDeleteBatchAndListPagePagination(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server(t, "graphdb-batch", false)
	store := srv.newStore(t)

	const total = 1205
	keys := make([]string, 0, total)
	for i := range total {
		key := fmt.Sprintf("prod/tenants/t1/commits/seg-%05d.parquet", i)
		keys = append(keys, key)
		if err := store.Put(ctx, key, []byte("segment")); err != nil {
			t.Fatalf("put %s: %v", key, err)
		}
	}

	var paged []string
	cursor := ""
	pages := 0
	for {
		page, next, err := store.ListPage(ctx, "prod/tenants/t1/commits/", cursor, 250)
		if err != nil {
			t.Fatalf("ListPage: %v", err)
		}
		pages++
		for _, item := range page {
			paged = append(paged, item.Key)
		}
		if next == "" {
			break
		}
		cursor = next
	}
	if len(paged) != total || pages != 5 {
		t.Fatalf("ListPage collected %d items across %d pages, want %d across 5 pages", len(paged), pages, total)
	}

	srv.resetCounters()
	if err := store.DeleteBatch(ctx, keys); err != nil {
		t.Fatalf("DeleteBatch: %v", err)
	}
	if got := srv.deleteBatchRequests.Load(); got != 2 {
		t.Fatalf("DeleteObjects batch POST calls = %d, want 2 (1000 + 205)", got)
	}
	remaining, err := store.List(ctx, "prod/tenants/t1/commits/")
	if err != nil || len(remaining) != 0 {
		t.Fatalf("remaining objects after DeleteBatch = %d, err = %v", len(remaining), err)
	}
}

func TestS3RangeReaderParquetPartialReadAndETagPinning(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server(t, "graphdb-parquet-range", false)
	store := srv.newStore(t, func(cfg *S3Config) {
		cfg.MaxInlineObjectBytes = 16 << 10 // force s3RangeReader for objects > 16 KiB
		cfg.RangeBlockBytes = 32 << 10      // 32 KiB Range blocks
	})

	entities := make([]graph.Entity, 0, 240)
	rng := uint64(0x9e3779b97f4a7c15)
	for i := range 240 {
		var sb strings.Builder
		sb.Grow(2048)
		for range 128 {
			rng = rng*6364136223846793005 + 1442695040888963407
			fmt.Fprintf(&sb, "%016x", rng)
		}
		entities = append(entities, graph.Entity{
			ID:   fmt.Sprintf("host:node-%04d", i),
			Kind: "host",
			Fields: graph.Fields{
				"hostname": fmt.Sprintf("node-%04d.internal", i),
				"blob":     sb.String(),
			},
		})
	}
	parquetBytes, err := marshalParquetEntityPage(ctx, EntityPageData{
		TenantID: "tenant-a",
		Shard:    "00",
		Version:  1,
		Entities: entities,
	})
	if err != nil {
		t.Fatalf("marshalParquetEntityPage: %v", err)
	}
	if len(parquetBytes) < 256<<10 {
		t.Fatalf("expected multi-hundred-KiB parquet fixture, got %d bytes", len(parquetBytes))
	}

	const key = "prod/tenants/tenant-a/indexes/parquet/versions/v1/entities/pages/00.parquet"
	if err := store.Put(ctx, key, parquetBytes); err != nil {
		t.Fatalf("Put parquet page: %v", err)
	}

	srv.resetCounters()
	reader, err := store.OpenReader(ctx, key)
	if err != nil {
		t.Fatalf("OpenReader: %v", err)
	}
	defer reader.Close()

	pqReader, err := pqfile.NewParquetReader(reader)
	if err != nil {
		t.Fatalf("NewParquetReader over S3 HTTP Range: %v", err)
	}
	defer pqReader.Close()

	if pqReader.NumRows() != 2*int64(len(entities)) {
		t.Fatalf("Parquet NumRows = %d, want %d", pqReader.NumRows(), 2*int64(len(entities)))
	}
	if fullGets := srv.fullGetRequests.Load(); fullGets != 0 {
		t.Fatalf("full GET requests = %d, want 0 (must use HTTP 206 Range)", fullGets)
	}
	transferred := srv.rangeBytesTransferred.Load()
	if transferred <= 0 || transferred >= int64(len(parquetBytes))/2 {
		t.Fatalf("Range bytes transferred for footer inspection = %d of %d total bytes, want <50%% partial transfer", transferred, len(parquetBytes))
	}

	// Replace the S3 object while s3RangeReader is open: uncached block reads
	// must fail closed via If-Match ETag pinning rather than mixing object versions.
	if err := store.Put(ctx, key, append([]byte(nil), parquetBytes...)); err == nil {
		// Overwrite with different content so ETag changes.
		if err := store.Put(ctx, key, []byte("replaced-object-version")); err != nil {
			t.Fatal(err)
		}
	}
	buf := make([]byte, 64)
	if _, err := reader.ReadAt(buf, 64<<10); !errors.Is(err, ErrNotFound) {
		t.Fatalf("uncached ReadAt after ETag change err = %v, want ErrNotFound", err)
	}
}

func TestS3RangeReaderSingleflightDirectLargeReadAndDeleteBatchGuards(t *testing.T) {
	ctx := context.Background()
	srv := newFakeS3Server(t, "graphdb-range-opt", false)
	store := srv.newStore(t, func(cfg *S3Config) {
		cfg.MaxInlineObjectBytes = 16 << 10
		cfg.RangeBlockBytes = 32 << 10
	})

	// 1. Inline OpenReader must populate ObjectETag() to match object metadata.
	inlineKey := "prod/tenants/t1/inline.bin"
	inlinePayload := bytes.Repeat([]byte("inline-data-"), 512) // 6 KiB <= 16 KiB
	if err := store.Put(ctx, inlineKey, inlinePayload); err != nil {
		t.Fatalf("Put inline object: %v", err)
	}
	_, inlineMeta, err := store.GetWithMeta(ctx, inlineKey)
	if err != nil {
		t.Fatalf("GetWithMeta inline object: %v", err)
	}
	inlineReader, err := store.OpenReader(ctx, inlineKey)
	if err != nil {
		t.Fatalf("OpenReader inline object: %v", err)
	}
	defer inlineReader.Close()
	etagger, ok := inlineReader.(interface{ ObjectETag() string })
	if !ok {
		t.Fatalf("inline OpenReader (%T) does not implement ObjectETag() string", inlineReader)
	}
	if gotETag := etagger.ObjectETag(); gotETag != inlineMeta.ETag || gotETag == "" {
		t.Fatalf("inline OpenReader ObjectETag() = %q, want %q", gotETag, inlineMeta.ETag)
	}

	// 2. Concurrent ReadAt calls on the same tail window and same Range block must
	// coalesce via singleflight into a single HTTP 206 Range GET each.
	largeKey := "prod/tenants/t1/large.bin"
	largePayload := make([]byte, 256<<10)
	for i := range largePayload {
		largePayload[i] = byte((i*31 + 17) & 0xff)
	}
	if err := store.Put(ctx, largeKey, largePayload); err != nil {
		t.Fatalf("Put large object: %v", err)
	}

	srv.resetCounters()
	srv.rangeGetDelayNanos.Store(int64(15 * time.Millisecond))
	reader, err := store.OpenReader(ctx, largeKey)
	if err != nil {
		t.Fatalf("OpenReader large object: %v", err)
	}
	defer reader.Close()

	const workers = 16
	runConcurrentReads := func(off int64, size int) {
		t.Helper()
		start := make(chan struct{})
		errCh := make(chan error, workers)
		var wg sync.WaitGroup
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				buf := make([]byte, size)
				n, readErr := reader.ReadAt(buf, off)
				if readErr != nil {
					errCh <- readErr
					return
				}
				if n != size || !bytes.Equal(buf, largePayload[off:off+int64(size)]) {
					errCh <- fmt.Errorf("ReadAt(%d, %d) payload mismatch (n=%d)", off, size, n)
				}
			}()
		}
		close(start)
		wg.Wait()
		close(errCh)
		for readErr := range errCh {
			t.Fatalf("concurrent ReadAt failed: %v", readErr)
		}
	}

	// Tail window concurrent reads: 16 goroutines -> 1 Range GET.
	runConcurrentReads(int64(len(largePayload))-1024, 512)
	if got := srv.rangeRequests.Load(); got != 1 {
		t.Fatalf("concurrent tail ReadAt fired %d Range GETs, want 1", got)
	}

	// Block 0 concurrent reads: 16 goroutines -> +1 Range GET (total 2).
	runConcurrentReads(4096, 1024)
	if got := srv.rangeRequests.Load(); got != 2 {
		t.Fatalf("concurrent block ReadAt fired %d total Range GETs, want 2", got)
	}

	// Large direct read (>= RangeBlockBytes) via fetchRangeInto: +1 Range GET, exact bytes, 0 full GETs.
	srv.rangeGetDelayNanos.Store(0)
	largeBuf := make([]byte, 48<<10)
	largeOff := int64(64 << 10)
	n, err := reader.ReadAt(largeBuf, largeOff)
	if err != nil || n != len(largeBuf) || !bytes.Equal(largeBuf, largePayload[largeOff:largeOff+int64(len(largeBuf))]) {
		t.Fatalf("large direct ReadAt n=%d err=%v payload_match=%v", n, err, bytes.Equal(largeBuf, largePayload[largeOff:largeOff+int64(len(largeBuf))]))
	}
	if got := srv.rangeRequests.Load(); got != 3 {
		t.Fatalf("Range GET count after large direct read = %d, want 3", got)
	}
	if fullGets := srv.fullGetRequests.Load(); fullGets != 0 {
		t.Fatalf("full GET requests = %d, want 0", fullGets)
	}

	// 3. DeleteBatch must enforce backend.WithDeleteGuard before issuing any HTTP request.
	srv.resetCounters()
	guardErr := errors.New("delete blocked by lease fence")
	guardedCtx := backend.WithDeleteGuard(ctx, func(key string) error {
		if key == inlineKey {
			return guardErr
		}
		return nil
	})
	if err := store.DeleteBatch(guardedCtx, []string{largeKey, inlineKey}); !errors.Is(err, guardErr) {
		t.Fatalf("DeleteBatch with delete guard err = %v, want %v", err, guardErr)
	}
	if srv.deleteBatchRequests.Load() != 0 || srv.deleteRequests.Load() != 0 {
		t.Fatalf("DeleteBatch issued HTTP requests despite guard failure: batch=%d single=%d",
			srv.deleteBatchRequests.Load(), srv.deleteRequests.Load())
	}

	// 4. When provider returns 501 NotImplemented for DeleteObjects, S3Store must
	// remember deleteBatchUnsupported and fall back directly on subsequent calls.
	srv.rejectDeleteBatch.Store(true)
	if err := store.DeleteBatch(ctx, []string{inlineKey}); err != nil {
		t.Fatalf("DeleteBatch fallback #1: %v", err)
	}
	if err := store.DeleteBatch(ctx, []string{largeKey}); err != nil {
		t.Fatalf("DeleteBatch fallback #2: %v", err)
	}
	if got := srv.deleteBatchRequests.Load(); got != 1 {
		t.Fatalf("DeleteObjects POST probes after 501 = %d, want 1 (cached fallback)", got)
	}
	if got := srv.deleteRequests.Load(); got != 2 {
		t.Fatalf("individual DELETE fallback calls = %d, want 2", got)
	}
}

func TestS3SnapshotAnchorScanSkipsShardedBodiesAndRejectsPartialInventory(t *testing.T) {
	const prefix = "test/tenants/tenant-a/snapshots/"
	for _, mode := range []string{"shallow", "truncated", "ignored", "wrong-count", "unknown-child"} {
		t.Run(mode, func(t *testing.T) {
			fake := newFakeS3Server(t, "shallow-snapshots", false)
			var lists atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query()
				if r.Method == http.MethodGet && q.Get("prefix") == prefix {
					lists.Add(1)
					if q.Get("delimiter") == "/" && mode != "ignored" {
						w.Header().Set("Content-Type", "application/xml")
						count := 18
						if mode != "shallow" {
							count = 3
						}
						dir := prefix + "sharded/"
						if mode == "unknown-child" {
							dir = prefix + "legacy/"
						}
						reported := count + 1
						if mode == "wrong-count" {
							reported++
						}
						fmt.Fprintf(w, "<ListBucketResult><IsTruncated>%t</IsTruncated><KeyCount>%d</KeyCount>", mode == "truncated", reported)
						if mode == "truncated" {
							fmt.Fprint(w, "<NextContinuationToken>more</NextContinuationToken>")
						}
						for n := 1; n <= count; n++ {
							fmt.Fprintf(w, "<Contents><Key>%s%020d.parquet</Key></Contents>", prefix, n)
						}
						fmt.Fprintf(w, "<CommonPrefixes><Prefix>%s</Prefix></CommonPrefixes></ListBucketResult>", dir)
						return
					}
				}
				fake.serveHTTP(w, r)
			}))
			defer srv.Close()
			ctx := t.Context()
			objects := fake.newStore(t, func(c *S3Config) { c.Endpoint = srv.URL })
			store := NewTenantStore(objects, "test")
			for n := int64(1); n <= 18; n++ {
				if err := objects.Put(ctx, store.snapshotKey("tenant-a", n), []byte("flat")); err != nil {
					t.Fatal(err)
				}
			}
			if err := objects.Put(ctx, prefix+"sharded/v1/data", []byte("body")); err != nil {
				t.Fatal(err)
			}
			cp := newGCCheckpointRunner(GCOptions{remoteCandidates: true, deferListings: true, listings: map[string]gcListing{}, MaxDeletes: 1024})
			cp.readers = func() (gcReaderWatermark, error) { return gcReaderWatermark{active: true, version: 17}, nil }
			_, anchor, err := store.resolveProtectedShardedSnapshotStateLocked(ctx, "tenant-a", Manifest{Version: 18}, 2, cp)
			if err != nil || anchor != 17 || len(cp.options.listings[prefix].items) != 18 {
				t.Fatalf("incomplete anchors: base=%d count=%d err=%v", anchor, len(cp.options.listings[prefix].items), err)
			}
			if (mode == "shallow") != (lists.Load() == 1) {
				t.Fatalf("unexpected list count %d", lists.Load())
			}
		})
	}
}

func TestS3ReaderSchemaAdvancesOnlyVerifiedPrefix(t *testing.T) {
	const tenant = "tenant-a"
	ctx := t.Context()
	fake := newFakeS3Server(t, "graphdb", false)
	var reads atomic.Int64
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/commits/") {
			reads.Add(1)
		}
		fake.serveHTTP(w, r)
	}))
	defer proxy.Close()
	objects := fake.newStore(t, func(c *S3Config) { c.Endpoint = proxy.URL })
	writer := NewTenantStore(objects, "test")
	defer writer.StopBackground()
	for _, kind := range []string{"host", "app", "zone", "rack"} {
		if _, err := writer.Commit(ctx, tenant, graph.Mutations{UpsertCITypes: []graph.CIType{{Name: kind}}}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := writer.IngestDurableBatch(ctx, tenant, []IngestBatchEntry{{Request: ingestEntityRequest("batch-"+kind, "host:"+kind)}}); err != nil {
			t.Fatal(err)
		}
	}
	m, err := writer.CurrentManifest(ctx, tenant)
	if err != nil || len(m.CommitSegments) != 4 {
		t.Fatalf("manifest %+v %v", m, err)
	}
	reader := NewTenantStoreWithOptions(objects, "test", TenantStoreOptions{ReadOnly: true})
	defer reader.StopBackground()
	check := func(target, wantReads int64, wantKind string) {
		t.Helper()
		reads.Store(0)
		g, ok, err := reader.readDeltaSchema(ctx, tenant, m, target)
		if err != nil || !ok || g.Version != target || g.CITypes[wantKind].Name != wantKind || g.CITypes["host"].Name != "host" || len(g.CITypes) != int(target/2) {
			t.Fatalf("v%d wrong schema: %+v %v", target, g, err)
		}
		if n := reads.Load(); n != wantReads {
			t.Errorf("v%d read %d segments, want %d", target, n, wantReads)
		}
		delete(g.CITypes, "host")
	}
	check(4, 2, "app")
	check(4, 0, "app")
	check(6, 1, "zone")
	// A changed history cannot borrow a schema solely by version.
	altered := m
	altered.CommitSegments = slices.Clone(m.CommitSegments)
	altered.CommitSegments[0].ContentHash = "wrong"
	if _, ok, err := reader.readDeltaSchema(ctx, tenant, altered, 6); ok || err == nil {
		t.Fatalf("changed prefix accepted: %v %v", ok, err)
	}
	reader.InvalidateTenantCaches(tenant)
	check(6, 3, "zone")
}

func TestS3ReaderDeltaUsesOneManifestProbe(t *testing.T) {
	for _, scenario := range []string{"eligible", "oversized", "unique", "external"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			fake := newFakeS3Server(t, "graphdb", false)
			var reads, conditional, reverse, segments atomic.Int64
			var unavailable atomic.Bool
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/manifest.parquet") {
					reads.Add(1)
					if r.Header.Get("If-None-Match") != "" {
						conditional.Add(1)
					}
				}
				if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/reverse-index/catalog.json") {
					reverse.Add(1)
				}
				if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/commits/") {
					segments.Add(1)
					if unavailable.Load() {
						writeFakeS3Error(w, http.StatusNotFound, "NoSuchKey", "commit temporarily unavailable")
						return
					}
				}
				fake.serveHTTP(w, r)
			}))
			defer proxy.Close()
			objects := fake.newStore(t, func(c *S3Config) { c.Endpoint = proxy.URL })
			writer := NewTenantStore(objects, "test")
			defer writer.StopBackground()
			const tenant = "tenant-a"
			initial := indexMutations()
			if scenario == "unique" {
				initial.UpsertCITypes[0].Fields["env"] = graph.FieldSpec{Type: "string", Unique: true}
			}
			if _, err := writer.Commit(ctx, tenant, initial, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := writer.Compact(ctx, tenant); err != nil {
				t.Fatal(err)
			}
			if _, err := writer.RebuildIndexes(ctx, tenant); err != nil {
				t.Fatal(err)
			}
			key := writer.indexCatalogKey(tenant)
			base, err := objects.Get(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			baseHead, err := objects.Get(ctx, writer.manifestKey(tenant))
			if err != nil {
				t.Fatal(err)
			}
			n := 1
			if scenario == "oversized" {
				n = defaultIndexDeltaOverlayMaxMutations + 1
			}
			batch := graph.Mutations{}
			for i := range n {
				batch.UpsertEntities = append(batch.UpsertEntities, graph.Entity{ID: fmt.Sprintf("host:%05d", i), Kind: "host", Fields: graph.Fields{"env": "prod"}})
			}
			if scenario == "external" {
				batch.UpsertEntities[0].Source = "agent"
				batch.UpsertEntities[0].ExternalID = "different"
			}
			if _, err := writer.Commit(ctx, tenant, batch, CommitOptions{}); err != nil {
				t.Fatal(err)
			}
			if err := writer.ShutdownTasks(ctx); err != nil {
				t.Fatal(err)
			}
			if err := objects.Put(ctx, key, base); err != nil {
				t.Fatal(err)
			}
			reverse.Store(0)
			reader := NewTenantStoreWithOptions(objects, "test", TenantStoreOptions{ReadOnly: true})
			defer reader.StopBackground()
			for _, tc := range []struct {
				phase                  string
				gets, probes, segments int64
			}{
				{"cold", 1, 0, 1}, {"warm", 1, 1, 0}, {"missing", 2, 1, 1}, {"recovered", 2, 1, 1},
			} {
				unavailable.Store(tc.phase == "missing")
				if unavailable.Load() {
					reader.invalidateDeltaOverlayTenant(tenant)
				}
				segments.Store(0)
				reads.Store(0)
				conditional.Store(0)
				request := WithQueryReadMemo(ctx)
				m, err := reader.QueryManifest(request, tenant)
				if err != nil || m.Version != 2 {
					t.Fatalf("probe: %+v %v", m, err)
				}
				options, version, ok := reader.QueryOptions(request, tenant, m.Version, false)
				if tc.phase == "missing" || scenario != "eligible" {
					if ok && version == 2 {
						t.Fatalf("%s: unavailable or unsupported tail served as indexed", tc.phase)
					}
				} else {
					lookup, overlay := options.IndexLookup.(*DeltaOverlayLookup)
					if !ok || !overlay || version != 2 {
						t.Fatalf("%s: version %d, ok=%v, type %T", tc.phase, version, ok, options.IndexLookup)
					}
					e, found, err := lookup.GetEntity(request, "host:00000", nil)
					if err != nil || !found || e.Fields["env"] != "prod" {
						t.Fatalf("%s: wrong entity %+v, %v", tc.phase, e, err)
					}
				}
				if got := segments.Load(); got != tc.segments {
					t.Errorf("%s: commit GETs %d, want %d", tc.phase, got, tc.segments)
				}
				if reads.Load() != tc.gets || conditional.Load() != tc.probes {
					t.Errorf("%s: manifest GETs %d, conditional %d, want %d and %d", tc.phase, reads.Load(), conditional.Load(), tc.gets, tc.probes)
				}
			}
			if n := reverse.Load(); n != 0 {
				t.Errorf("forward-only warm and cold reads fetched %d reverse catalogs", n)
			}
			g, m, err := reader.Load(ctx, tenant)
			if err != nil || m.Version != 2 || !g.Entities.Has("host:00000") {
				t.Fatalf("fallback graph version %d: %v", m.Version, err)
			}
			if scenario == "eligible" {
				// A restore can invalidate the reader between its manifest
				// probe and opening the index. Never replay the old tail.
				fresh := NewTenantStoreWithOptions(objects, "test", TenantStoreOptions{ReadOnly: true})
				defer fresh.StopBackground()
				beforeRestore := WithQueryReadMemo(ctx)
				head, err := fresh.QueryManifest(beforeRestore, tenant)
				if err != nil || head.Version != 2 {
					t.Fatalf("before restore: version %d: %v", head.Version, err)
				}
				if err := objects.Put(ctx, writer.manifestKey(tenant), baseHead); err != nil {
					t.Fatal(err)
				}
				fresh.InvalidateTenantCaches(tenant)
				if _, version, ok := fresh.QueryOptions(beforeRestore, tenant, head.Version, false); ok && version == 2 {
					t.Error("replayed a commit tail invalidated by restore")
				}
				restored, err := fresh.QueryManifest(beforeRestore, tenant)
				if err != nil || restored.Version != 1 {
					t.Fatalf("after restore: version %d: %v", restored.Version, err)
				}
			}
		})
	}
}

func TestS3IndexPageThrottleRequiresCurrentOwner(t *testing.T) {
	for _, tc := range []struct {
		mode     string
		attempts int64
		stored   bool
	}{
		{"slowdown", 2, true}, {"lost_response", 2, true}, {"lost_lease", 1, false}, {"sustained", 2, false},
		{"long_retry", 1, false}, {"disabled", 1, false}, {"unbound", 1, false},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			ctx := t.Context()
			const tenant = "tenant-a"
			const key = "test/tenants/tenant-a/indexes/entities/one.parquet"
			fake := newFakeS3Server(t, "page-throttle", false)
			var attempts, rechecks atomic.Int64
			var leaseKey string
			var body []byte
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if attempts.Load() > 0 && (r.Method == http.MethodHead || r.Method == http.MethodGet) && strings.HasSuffix(r.URL.Path, "/"+leaseKey) {
					rechecks.Add(1)
					if tc.mode == "lost_lease" {
						writeFakeS3Error(w, http.StatusNotFound, "NoSuchKey", "lease removed")
						return
					}
				}
				if r.Method != http.MethodPut || !strings.HasSuffix(r.URL.Path, "/"+key) {
					fake.serveHTTP(w, r)
					return
				}
				data, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					return
				}
				r.Body = io.NopCloser(bytes.NewReader(data))
				if r.Header.Get("If-None-Match") != "*" || len(data) == 0 {
					t.Error("expected a conditional create with a nonempty body")
				}
				if attempts.Load() == 0 {
					body = data
				}
				n := attempts.Add(1)
				if n > 1 {
					if !bytes.Equal(data, body) || rechecks.Load() == 0 {
						t.Error("retried with different content or without rechecking ownership")
					}
					if tc.mode != "sustained" {
						fake.serveHTTP(w, r)
						return
					}
				}
				if tc.mode == "lost_response" {
					recorded := httptest.NewRecorder()
					fake.serveHTTP(recorded, r)
					if recorded.Code != http.StatusOK {
						t.Errorf("stage successful page: %d", recorded.Code)
					}
				}
				if tc.mode == "long_retry" {
					w.Header().Set("Retry-After", "30")
				}
				writeFakeS3Error(w, http.StatusServiceUnavailable, "SlowDown", "busy")
			}))
			defer proxy.Close()
			objects := fake.newStore(t, func(c *S3Config) { c.Endpoint = proxy.URL; c.DisableIndexOptimizations = tc.mode == "disabled" })
			store := NewTenantStore(objects, "test")
			defer store.StopBackground()
			leaseKey = store.writerLeaseKey(tenant)
			bound, err := store.acquireAndBindWriterFence(ctx, tenant)
			if err != nil {
				t.Fatal(err)
			}
			if tc.mode == "unbound" {
				bound = ctx
			}
			page := workspaceTestPage(4, false)
			meta, err := store.putParquetEntityPageObject(bound, key, tenant, page, false)
			if attempts.Load() != tc.attempts || (err == nil) != tc.stored || (tc.stored && (!meta.Exists || meta.ETag == "")) {
				t.Fatalf("attempts=%d, ownership checks=%d, meta=%+v, err=%v", attempts.Load(), rechecks.Load(), meta, err)
			}
			if tc.mode == "lost_lease" && !errors.Is(err, ErrLeaseHeld) {
				t.Fatalf("lease loss: %v", err)
			}
		})
	}
}

func TestS3ReaderCatalogAfterManifestHintEviction(t *testing.T) {
	const tenant = "tenant-a"
	ctx := t.Context()
	fake := newFakeS3Server(t, "graphdb", false)
	objects := fake.newStore(t)
	reader := NewTenantStoreWithOptions(objects, "test", TenantStoreOptions{ReadOnly: true})
	defer reader.StopBackground()
	reader.LifecycleCacheTTL = time.Hour
	check := func(id string, count int) {
		t.Helper()
		data, err := marshalParquetManifest(ctx, Manifest{TenantID: tenant, Version: 1, HeadCommitID: id, WriterFence: "writer", WriterFenceEpoch: 2})
		if err != nil {
			t.Fatal(err)
		}
		if err := objects.Put(ctx, reader.manifestKey(tenant), data); err != nil {
			t.Fatal(err)
		}
		c := IndexCatalog{TenantID: tenant, Version: 1}
		if count > 0 {
			c.Indexes = []IndexSpec{{Name: "host.name", Kind: "host", Field: "name", Type: "string", Status: "ready"}}
		}
		putIndexCatalogCacheFixture(t, ctx, reader, objects, c)
		request := WithQueryReadMemo(ctx)
		m, err := reader.QueryManifest(request, tenant)
		if err != nil || m.Version != 1 {
			t.Fatalf("read head %q: %+v %v", id, m, err)
		}
		got, err := reader.QueryCatalog(request, tenant, m.Version)
		if err != nil || got.Version != 1 || len(got.Indexes) != count {
			t.Fatalf("read head %q with catalog %+v, %v", id, got, err)
		}
	}
	check("prior", 0)
	// Simulate bounded hint eviction by another tenant. The graph was
	// never opened, so only the stale catalog survives an offline restore.
	for i := range reader.manifestVersions.slots {
		reader.manifestVersions.slots[i].Store(nil)
	}
	check("replacement", 1)
}

func TestS3ReaderReusesAbsentCatalogsUntilRevalidation(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	fake := newFakeS3Server(t, "graphdb", false)
	var indexes, snapshots atomic.Int64
	var failSnapshot atomic.Bool
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/catalog.parquet") {
			if strings.Contains(r.URL.Path, "/indexes/") {
				indexes.Add(1)
			} else if strings.Contains(r.URL.Path, "/snapshots/") {
				snapshots.Add(1)
				if failSnapshot.Swap(false) {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
			}
		}
		fake.serveHTTP(w, r)
	}))
	defer proxy.Close()
	objects := fake.newStore(t, func(c *S3Config) { c.Endpoint = proxy.URL })
	writer := NewTenantStore(objects, "test")
	defer writer.StopBackground()
	reader := NewTenantStoreWithOptions(objects, "test", TenantStoreOptions{ReadOnly: true})
	reader.LifecycleCacheTTL = time.Minute
	defer reader.StopBackground()
	commit := func(id string) int64 {
		t.Helper()
		m, err := writer.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: id, Kind: "host"}}}, CommitOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return m.Version
	}
	check := func(version int64, want bool) {
		t.Helper()
		r := WithQueryReadMemo(ctx)
		m, err := reader.QueryManifest(r, tenant)
		if err != nil || m.Version != version {
			t.Fatalf("version=%d, want %d, err=%v", m.Version, version, err)
		}
		_, v, ok := reader.QueryOptions(r, tenant, version, false)
		if ok != want || ok && v != version {
			t.Fatalf("query options version=%d ok=%v, want v%d ok=%v", v, ok, version, want)
		}
	}
	v := commit("host:one")
	indexes.Store(0)
	snapshots.Store(0)
	for range 4 {
		check(v, false)
	}
	if i, s := indexes.Load(), snapshots.Load(); i != 1 || s != 1 {
		t.Errorf("unindexed v%d: index GETs=%d, snapshot GETs=%d, want one each", v, i, s)
	}
	v = commit("host:two")
	snapshots.Store(0)
	for range 2 {
		check(v, false)
	}
	if s := snapshots.Load(); s != 1 {
		t.Errorf("new version: %d snapshot GETs, want one", s)
	}
	v = commit("host:three")
	snapshots.Store(0)
	failSnapshot.Store(true)
	for range 3 {
		check(v, false)
	}
	if s := snapshots.Load(); s != 2 {
		t.Errorf("failed snapshot read must not hide the next probe: got %d GETs, want 2", s)
	}
	if _, err := writer.RebuildIndexes(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	reader.InvalidateTenantCaches(tenant)
	check(v, true)
}

func TestS3ReaderGraphUsesQueryHead(t *testing.T) {
	ctx := t.Context()
	const tenant = "tenant-a"
	fake := newFakeS3Server(t, "graphdb", false)
	var reads atomic.Int64
	var delayNext atomic.Bool
	observed, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/manifest.parquet") {
			reads.Add(1)
			if delayNext.Swap(false) {
				saved := httptest.NewRecorder()
				fake.serveHTTP(saved, r)
				if saved.Code != http.StatusNotModified {
					t.Errorf("delayed probe expected 304, got %d", saved.Code)
				}
				close(observed)
				select {
				case <-resume:
					w.WriteHeader(saved.Code)
				case <-r.Context().Done():
				}
				return
			}
		}
		fake.serveHTTP(w, r)
	}))
	defer proxy.Close()
	objects := fake.newStore(t, func(c *S3Config) { c.Endpoint = proxy.URL })
	writer := NewTenantStore(objects, "test")
	defer writer.StopBackground()
	commit := func(value string) {
		t.Helper()
		if _, err := writer.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host", Fields: graph.Fields{"value": value}}}}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	commit("one")
	key := writer.manifestKey(tenant)
	reader := NewTenantStoreWithOptions(objects, "test", TenantStoreOptions{ReadOnly: true})
	defer reader.StopBackground()
	cache := NewReaderCache(reader, time.Minute)
	defer cache.Close()
	check := func(phase, want string, expected, wantReads int64) {
		t.Helper()
		reads.Store(0)
		r := WithQueryReadMemo(ctx)
		m, err := reader.QueryManifest(r, tenant)
		if err != nil || m.Version != expected {
			t.Fatalf("%s: version %d, %v", phase, m.Version, err)
		}
		g, h, err := cache.LoadAtLeast(r, tenant, expected)
		if err != nil {
			t.Fatalf("%s: load: %v", phase, err)
		}
		if value := g.Entities.At("host:1").Fields["value"]; h.Version != expected || value != want {
			t.Fatalf("%s: got value %v v%d, want %q v%d", phase, value, h.Version, want, expected)
		}
		if n := reads.Load(); n != wantReads {
			t.Errorf("%s: manifest GETs %d, want %d", phase, n, wantReads)
		}
	}
	check("cold", "one", 1, 1)
	cache.expirePublishedView(tenant)
	check("revalidate", "one", 1, 1)
	cache.Invalidate(tenant)
	check("evicted", "one", 1, 2)

	// A 304 has no commit references. The full read for the snapshot
	// fallback should also supply the graph, even if the caller modifies
	// its copy of the returned manifest.
	cache.Invalidate(tenant)
	reads.Store(0)
	view := WithQueryReadMemo(ctx)
	if _, err := reader.QueryManifest(view, tenant); err != nil {
		t.Fatal(err)
	}
	_, body, err := reader.CurrentShardedSnapshotCatalog(view, tenant)
	if !errors.Is(err, ErrNotFound) || body.Version != 1 {
		t.Fatalf("snapshot lookup v%d: %v", body.Version, err)
	}
	clear(body.CommitKeys)
	clear(body.CommitSegments)
	resolved, _, err := cache.LoadAtLeast(view, tenant, 1)
	if err != nil || resolved.Entities.At("host:1").Fields["value"] != "one" {
		t.Fatalf("load after snapshot lookup: %v", err)
	}
	if n := reads.Load(); n != 2 {
		t.Errorf("304 and snapshot fallback: %d manifest GETs, want 2", n)
	}

	// Delay the old validator response until another request has loaded
	// the next graph. Normal publication must not evict that graph as
	// though the head had been restored to an older version.
	defer release()
	delayNext.Store(true)
	late := make(chan error, 1)
	go func() {
		_, err := reader.CurrentVersion(ctx, tenant)
		late <- err
	}()
	select {
	case <-observed:
	case err := <-late:
		t.Fatalf("earlier probe did not reach the store: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("waiting for earlier manifest response")
	}
	commit("two")
	check("advanced", "two", 2, 1)
	release()
	if err := <-late; err != nil {
		t.Fatal(err)
	}
	check("after delayed confirmation", "two", 2, 1)

	// A query observation must not outlive a local invalidation.
	original, err := objects.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	old := WithQueryReadMemo(ctx)
	if _, err := reader.QueryManifest(old, tenant); err != nil {
		t.Fatal(err)
	}
	commit("three")
	previous, err := objects.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	cache.Invalidate(tenant)
	g, m, err := cache.LoadAtLeast(old, tenant, 2)
	if err != nil || m.Version != 3 || g.Entities.At("host:1").Fields["value"] != "three" {
		t.Fatalf("invalidated read: %+v, %v", m, err)
	}
	check("published", "three", 3, 1)
	// Simulate an offline restore followed by a different commit that
	// reaches the very same version while the reader still has a hot graph.
	if err := objects.Put(ctx, key, original); err != nil {
		t.Fatal(err)
	}
	writer.deleteWriteCache(tenant)
	commit("replacement")
	check("replaced", "replacement", 3, 2)
	check("stable", "replacement", 3, 1)

	// A graph loaded outside QueryManifest can have a different lineage
	// from the remembered ETag even when the validator returns 304.
	replacement, err := objects.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := objects.Put(ctx, key, previous); err != nil {
		t.Fatal(err)
	}
	cache.Invalidate(tenant)
	g, _, err = cache.LoadAtLeast(ctx, tenant, 3)
	if err != nil || g.Entities.At("host:1").Fields["value"] != "three" {
		t.Fatalf("alternate read: %v", err)
	}
	if err := objects.Put(ctx, key, replacement); err != nil {
		t.Fatal(err)
	}
	check("conditional after alternate read", "replacement", 3, 2)
	if err := objects.Put(ctx, key, original); err != nil {
		t.Fatal(err)
	}
	check("regressed", "two", 2, 2)
}

func TestS3ReaderRevalidatesManifestVersion(t *testing.T) {
	for _, mode := range []string{"supported", "unsupported", "ignored", "disabled", "forbidden", "mismatched"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			fake := newFakeS3Server(t, "graphdb", false)
			var probes atomic.Int64
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet && r.Header.Get("If-None-Match") != "" {
					probes.Add(1)
					switch mode {
					case "unsupported":
						writeFakeS3Error(w, http.StatusNotImplemented, "NotImplemented", "conditional GET")
						return
					case "ignored":
						r.Header.Del("If-None-Match")
					case "mismatched":
						w.Header().Set("ETag", "\"different\"")
						w.WriteHeader(http.StatusNotModified)
						return
					case "forbidden":
						writeFakeS3Error(w, http.StatusForbidden, "AccessDenied", "read denied")
						return
					}
				}
				fake.serveHTTP(w, r)
			}))
			defer proxy.Close()
			objects := fake.newStore(t, func(c *S3Config) { c.Endpoint = proxy.URL; c.DisableIndexOptimizations = mode == "disabled" })
			observer := &tracingOperationObserver{}
			metered := NewMeteredObjectStore(objects, nil, observer)
			reader := NewTenantStoreWithOptions(NewReadProtectedObjectStore(metered, ReadProtectionConfig{Singleflight: true}), "test", TenantStoreOptions{ReadOnly: true})
			defer reader.StopBackground()
			key := reader.manifestKey("tenant-a")
			write := func(tenant string, v int64) {
				t.Helper()
				data, err := marshalParquetManifest(ctx, Manifest{TenantID: tenant, Version: v, WriterFence: "writer", WriterFenceEpoch: 2})
				if err != nil {
					t.Fatal(err)
				}
				if err := objects.Put(ctx, key, data); err != nil {
					t.Fatal(err)
				}
			}
			check := func(want int64) {
				t.Helper()
				if v, err := reader.CurrentVersion(ctx, "tenant-a"); err != nil || v != want {
					t.Fatalf("version %d, want %d, err %v", v, want, err)
				}
			}
			write("tenant-a", 1)
			fake.resetCounters()
			check(1)
			if mode == "forbidden" {
				if _, err := reader.CurrentVersion(ctx, "tenant-a"); err == nil || fake.fullGetRequests.Load() != 1 {
					t.Fatalf("failed revalidation served cached data: %v", err)
				}
				return
			}
			check(1)
			check(1)
			if !slices.Equal(observer.statuses, []string{"ok", "ok", "ok"}) {
				t.Errorf("version validation recorded failures: %v", observer.statuses)
			}
			wantBody, wantProbe := int64(3), int64(2)
			switch mode {
			case "supported":
				wantBody = 1
			case "unsupported":
				wantProbe = 1
			case "disabled":
				wantProbe = 0
			}
			if fake.fullGetRequests.Load() != wantBody || probes.Load() != wantProbe || fake.headRequests.Load() != 0 {
				t.Errorf("full=%d conditional=%d head=%d, want %d/%d/0", fake.fullGetRequests.Load(), probes.Load(), fake.headRequests.Load(), wantBody, wantProbe)
			}
			write("tenant-a", 2)
			check(2)
			check(2)
			if m, err := reader.CurrentManifest(ctx, "tenant-a"); err != nil || m.WriterFence != "writer" || m.Version != 2 {
				t.Fatalf("full manifest %+v %v", m, err)
			}
			write("tenant-b", 3)
			if _, err := reader.CurrentVersion(ctx, "tenant-a"); err == nil {
				t.Fatal("used another tenant's manifest")
			}
			if err := objects.Delete(ctx, key); err != nil {
				t.Fatal(err)
			}
			check(0)
			write("tenant-a", 1)
			check(1)
		})
	}
}
