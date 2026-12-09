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
