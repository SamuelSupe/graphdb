package backupstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestManifestCannotRedirectRestore(t *testing.T) {
	requests := 0
	hash := sha256.Sum256([]byte("snapshot"))
	m := Manifest{Format: Format, TenantID: "tenant-a", BackupID: "backup-a", Version: 1, CreatedAt: time.Now().UTC(), Bytes: 8, SHA256: hex.EncodeToString(hash[:]), SnapshotKey: "private/another-tenant.parquet"}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { requests++; json.NewEncoder(w).Encode(m) }))
	defer server.Close()
	repo, err := New(context.Background(), Config{Bucket: "test-bucket", Prefix: "backups", Endpoint: server.URL, PathStyle: true, AccessKeyID: "test", SecretAccessKey: "test"})
	if err != nil {
		t.Fatal(err)
	}
	uri, _ := repo.URI("tenant-a", "backup-a")
	if _, err := repo.ReadManifest(context.Background(), uri); err == nil {
		t.Fatal("accepted a manifest that points outside its snapshot")
	}
	before := requests
	for _, key := range []string{
		"s3://other-bucket/backups/tenant-a/backup-a/manifest.json",
		"s3://test-bucket/other-prefix/tenant-a/backup-a/manifest.json",
		"s3://test-bucket/backups/tenant-a/../manifest.json",
		uri + "?endpoint=http://example.com", strings.Replace(uri, "tenant-a", "%74enant-a", 1),
	} {
		if _, err := repo.ReadManifest(context.Background(), key); err == nil {
			t.Fatalf("accepted %q", key)
		}
	}
	if requests != before {
		t.Fatal("invalid backup URI triggered network access")
	}
}

func TestBackupListContinuesPastInvalidManifest(t *testing.T) {
	const prefix = "backups/tenant-a/"
	var failGet atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("list-type") == "2" {
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, "<ListBucketResult><IsTruncated>false</IsTruncated>")
			for _, id := range []string{"a", "b", "c"} {
				key := prefix + id + "/manifest.json"
				if key > r.URL.Query().Get("start-after") {
					fmt.Fprintf(w, "<Contents><Key>%s</Key></Contents>", key)
				}
			}
			fmt.Fprint(w, "</ListBucketResult>")
			return
		}
		if failGet.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/test-bucket/"+prefix), "/manifest.json")
		if id == "b" {
			fmt.Fprint(w, "{incomplete")
			return
		}
		hash := fmt.Sprintf("%x", sha256.Sum256([]byte("snapshot")))
		json.NewEncoder(w).Encode(Manifest{Format: Format, BackupID: id, TenantID: "tenant-a",
			Version: 1, CreatedAt: time.Unix(100, 0).UTC(), Bytes: 8, SHA256: hash,
			SnapshotKey: prefix + id + "/" + hash + ".parquet"})
	}))
	t.Cleanup(server.Close)
	repo, err := New(t.Context(), Config{Bucket: "test-bucket", Prefix: "backups", Endpoint: server.URL,
		PathStyle: true, AccessKeyID: "test", SecretAccessKey: "test"})
	if err != nil {
		t.Fatal(err)
	}
	opts := repo.client.Options()
	opts.RetryMaxAttempts = 1
	repo.client = s3.New(opts)
	page, err := repo.List(t.Context(), "tenant-a", "", 1)
	if err != nil || len(page.Backups) != 1 || page.Backups[0].BackupID != "a" ||
		page.InvalidManifests != 1 || page.NextCursor == "" {
		t.Fatalf("first page: %+v (%v)", page, err)
	}
	next, err := repo.List(t.Context(), "tenant-a", page.NextCursor, 1)
	if err != nil || len(next.Backups) != 1 || next.Backups[0].BackupID != "c" || next.InvalidManifests != 0 || next.NextCursor != "" {
		t.Fatalf("next page: %+v (%v)", next, err)
	}
	broken, _ := repo.URI("tenant-a", "b")
	if _, err := repo.ReadManifest(t.Context(), broken); !errors.Is(err, errInvalidManifest) {
		t.Fatalf("direct restore read accepted a damaged manifest: %v", err)
	}
	failGet.Store(true)
	if _, err := repo.List(t.Context(), "tenant-a", "", 1); err == nil || errors.Is(err, errInvalidManifest) {
		t.Fatalf("remote failure misreported as invalid manifest: %v", err)
	}
}

func TestObjectBackupMultipartAndPublication(t *testing.T) {
	endpoint := os.Getenv("GRAPHDB_TEST_BACKUP_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("set GRAPHDB_TEST_BACKUP_S3_ENDPOINT for S3 integration")
	}
	ctx := context.Background()
	repo, err := New(ctx, Config{
		Bucket: os.Getenv("GRAPHDB_TEST_BACKUP_S3_BUCKET"), Endpoint: endpoint,
		Prefix: fmt.Sprintf("transfer-%d", time.Now().UnixNano()), PathStyle: true,
		AccessKeyID: os.Getenv("GRAPHDB_TEST_BACKUP_S3_ACCESS_KEY_ID"), SecretAccessKey: os.Getenv("GRAPHDB_TEST_BACKUP_S3_SECRET_ACCESS_KEY"),
	})
	if err != nil {
		t.Fatal(err)
	}
	var rejectManifest atomic.Bool
	var multipart atomic.Int32
	var cancelUpload atomic.Bool
	uploadCtx, stopUpload := context.WithCancel(ctx)
	defer stopUpload()
	rejectManifest.Store(true)
	options := repo.client.Options()
	base := options.HTTPClient
	options.RetryMaxAttempts = 1
	options.HTTPClient = testHTTPClient(func(request *http.Request) (*http.Response, error) {
		if request.Method == "PUT" && request.URL.Query().Get("partNumber") != "" {
			multipart.Add(1)
			if cancelUpload.Load() {
				stopUpload()
			}
		}
		if request.Method == "PUT" && strings.HasSuffix(request.URL.Path, "/manifest.json") && rejectManifest.Load() {
			return nil, errors.New("injected manifest publication failure")
		}
		return base.Do(request)
	})
	repo.client = s3.New(options)
	data := bytes.Repeat([]byte("0123456789abcdef"), (20<<20)/16)
	reader := func() *io.SectionReader { return io.NewSectionReader(bytes.NewReader(data), 0, int64(len(data))) }
	m := Manifest{TenantID: "tenant-a", BackupID: "backup-a", Version: 7, CreatedAt: time.Now().UTC()}
	if _, err := repo.Publish(ctx, m, reader()); err == nil {
		t.Fatal("manifest failure was ignored")
	}
	page, err := repo.List(ctx, "tenant-a", "", 1)
	if err != nil || len(page.Backups) != 0 {
		t.Fatalf("partial upload became visible: %+v %v", page, err)
	}
	if multipart.Load() < 2 {
		t.Fatalf("upload did not use multipart: %d", multipart.Load())
	}
	rejectManifest.Store(false)
	entry, err := repo.Publish(ctx, m, reader())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Publish(ctx, m, reader()); err != nil {
		t.Fatalf("idempotent publication: %v", err)
	}
	m.Version++
	if _, err := repo.Publish(ctx, m, reader()); err == nil {
		t.Fatal("replaced a published backup")
	}
	var downloaded bytes.Buffer
	if err := repo.Download(ctx, entry.Manifest, &downloaded); err != nil || !bytes.Equal(data, downloaded.Bytes()) {
		t.Fatalf("download differs: %v", err)
	}
	m.BackupID = "backup-b"
	if _, err := repo.Publish(ctx, m, reader()); err != nil {
		t.Fatal(err)
	}
	page, err = repo.List(ctx, "tenant-a", "", 1)
	if err != nil || len(page.Backups) != 1 || page.NextCursor == "" {
		t.Fatalf("first page: %+v %v", page, err)
	}
	next, err := repo.List(ctx, "tenant-a", page.NextCursor, 1)
	if err != nil || len(next.Backups) != 1 || next.Backups[0].BackupID == page.Backups[0].BackupID || next.NextCursor != "" {
		t.Fatalf("next page: %+v %v", next, err)
	}
	if _, err := repo.List(ctx, "tenant-b", page.NextCursor, 1); err == nil {
		t.Fatal("accepted another tenant's cursor")
	}
	_, err = repo.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(repo.bucket), Key: aws.String(repo.manifestKey("tenant-a", "backup-aa")),
		Body: strings.NewReader("{invalid"),
	})
	if err != nil {
		t.Fatal(err)
	}
	page, err = repo.List(ctx, "tenant-a", "", 1)
	if err != nil || len(page.Backups) != 1 || page.Backups[0].BackupID != "backup-a" || page.InvalidManifests != 1 || page.NextCursor == "" {
		t.Fatalf("first page with an invalid manifest: %+v %v", page, err)
	}
	next, err = repo.List(ctx, "tenant-a", page.NextCursor, 1)
	if err != nil || len(next.Backups) != 1 || next.Backups[0].BackupID != "backup-b" || next.InvalidManifests != 0 {
		t.Fatalf("next page after an invalid manifest: %+v %v", next, err)
	}
	cancelUpload.Store(true)
	m.BackupID = "canceled-upload"
	if _, err := repo.Publish(uploadCtx, m, reader()); err == nil {
		t.Fatal("canceled upload succeeded")
	}
	cancelUpload.Store(false)
	canceledURI, _ := repo.URI(m.TenantID, m.BackupID)
	if _, err := repo.ReadManifest(ctx, canceledURI); !errors.Is(err, ErrNotFound) {
		t.Fatalf("canceled backup published: %v", err)
	}
	uploads, err := repo.client.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: aws.String(repo.bucket), Prefix: aws.String(repo.prefix + "/")})
	if err != nil || len(uploads.Uploads) != 0 {
		t.Fatalf("multipart upload leaked: %+v %v", uploads, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := repo.Download(canceled, entry.Manifest, io.Discard); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled download: %v", err)
	}
	// A length-preserving change must fail before a consumer can apply data.
	data[0] ^= 0xff
	_, err = repo.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(repo.bucket), Key: aws.String(entry.SnapshotKey), Body: bytes.NewReader(data)})
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.Download(ctx, entry.Manifest, io.Discard); err == nil {
		t.Fatal("accepted corrupted snapshot")
	}
}

type testHTTPClient func(*http.Request) (*http.Response, error)

func (f testHTTPClient) Do(r *http.Request) (*http.Response, error) { return f(r) }

func TestObjectBackupRetentionProtectsReadersAndResumesDeletion(t *testing.T) {
	endpoint := os.Getenv("GRAPHDB_TEST_BACKUP_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("set GRAPHDB_TEST_BACKUP_S3_ENDPOINT for S3 integration")
	}
	ctx := context.Background()
	repo, err := New(ctx, Config{Bucket: os.Getenv("GRAPHDB_TEST_BACKUP_S3_BUCKET"), Endpoint: endpoint,
		Prefix: fmt.Sprintf("retention-%d", time.Now().UnixNano()), PathStyle: true,
		AccessKeyID: os.Getenv("GRAPHDB_TEST_BACKUP_S3_ACCESS_KEY_ID"), SecretAccessKey: os.Getenv("GRAPHDB_TEST_BACKUP_S3_SECRET_ACCESS_KEY")})
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("retained snapshot")
	publish := func(id string, automatic bool) Entry {
		t.Helper()
		entry, err := repo.Publish(ctx, Manifest{TenantID: "tenant-a", BackupID: id, Version: 1, CreatedAt: time.Now().UTC(), Automatic: automatic}, io.NewSectionReader(bytes.NewReader(data), 0, int64(len(data))))
		if err != nil {
			t.Fatal(err)
		}
		return entry
	}
	manual := publish("manual", false)
	if err := repo.DeleteAutomatic(ctx, manual); err == nil {
		t.Fatal("manual backup deleted")
	}
	entry := publish("automatic", true)
	release, err := repo.Pin(entry.BackupKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.DeleteAutomatic(ctx, entry); !errors.Is(err, ErrBackupInUse) {
		t.Fatalf("active reader lost backup: %v", err)
	}
	if _, err := repo.Verify(ctx, entry.BackupKey); err != nil {
		t.Fatal(err)
	}
	release()
	options := repo.client.Options()
	base := options.HTTPClient
	options.RetryMaxAttempts = 1
	options.HTTPClient = testHTTPClient(func(request *http.Request) (*http.Response, error) {
		if request.Method == "DELETE" && strings.HasSuffix(request.URL.Path, ".parquet") {
			return nil, errors.New("interrupted snapshot deletion")
		}
		return base.Do(request)
	})
	repo.client = s3.New(options)
	if err := repo.DeleteAutomatic(ctx, entry); err == nil {
		t.Fatal("partial deletion did not report failure")
	}
	if _, err := repo.ReadManifest(ctx, entry.BackupKey); !errors.Is(err, ErrNotFound) {
		t.Fatalf("manifest still visible: %v", err)
	}
	options.HTTPClient = base
	repo.client = s3.New(options)
	if err := repo.DeleteAutomatic(ctx, entry); err != nil {
		t.Fatalf("resume with checkpoint: %v", err)
	}
	if err := repo.Download(ctx, entry.Manifest, io.Discard); err == nil {
		t.Fatal("payload retained after resumed deletion")
	}
	if _, err := repo.Verify(ctx, manual.BackupKey); err != nil {
		t.Fatalf("manual backup damaged: %v", err)
	}
}

func TestDownloadChunkedSnapshotStillChecksLengthAndHash(t *testing.T) {
	data := []byte("snapshot")
	hash := sha256.Sum256(data)
	digest := hex.EncodeToString(hash[:])
	var corrupt atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		if corrupt.Load() {
			_, _ = w.Write([]byte("snapshot-extra"))
		} else {
			_, _ = w.Write(data)
		}
	}))
	defer server.Close()
	repo, err := New(context.Background(), Config{Bucket: "test-bucket", Prefix: "backups", Endpoint: server.URL, PathStyle: true, AccessKeyID: "test", SecretAccessKey: "test"})
	if err != nil {
		t.Fatal(err)
	}
	manifest := Manifest{Format: Format, TenantID: "tenant-a", BackupID: "backup-a", Version: 1, CreatedAt: time.Now().UTC(), SnapshotKey: "backups/tenant-a/backup-a/" + digest + ".parquet", Bytes: int64(len(data)), SHA256: digest}
	var out bytes.Buffer
	if err = repo.Download(context.Background(), manifest, &out); err != nil || !bytes.Equal(data, out.Bytes()) {
		t.Fatalf("chunked download: %q %v", out.Bytes(), err)
	}
	corrupt.Store(true)
	if err = repo.Download(context.Background(), manifest, io.Discard); err == nil {
		t.Fatal("oversized chunked response accepted")
	}
}

func TestDownloadAndNamespaceRejectInvalidIdentityAndEmptyBucket(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	repo, err := New(context.Background(), Config{
		Bucket: "test-bucket", Prefix: "backups", Endpoint: server.URL,
		PathStyle: true, AccessKeyID: "test", SecretAccessKey: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256([]byte("snapshot"))
	digest := hex.EncodeToString(hash[:])
	badManifests := []Manifest{
		{
			Format: Format, TenantID: "../other", BackupID: "backup-a", Version: 1,
			CreatedAt: time.Now().UTC(), Bytes: 8, SHA256: digest,
			SnapshotKey: "other/backup-a/" + digest + ".parquet",
		},
		{
			Format: Format, TenantID: "tenant-a", BackupID: "../other", Version: 1,
			CreatedAt: time.Now().UTC(), Bytes: 8, SHA256: digest,
			SnapshotKey: "backups/other/" + digest + ".parquet",
		},
		{
			Format: Format, TenantID: "tenant/a", BackupID: "backup-a", Version: 1,
			CreatedAt: time.Now().UTC(), Bytes: 8, SHA256: digest,
			SnapshotKey: "backups/tenant/a/backup-a/" + digest + ".parquet",
		},
	}
	for _, m := range badManifests {
		if err := repo.Download(context.Background(), m, io.Discard); !errors.Is(err, errInvalidManifest) {
			t.Fatalf("Download(%q, %q) err = %v, want errInvalidManifest", m.TenantID, m.BackupID, err)
		}
	}
	if requests.Load() != 0 {
		t.Fatalf("invalid manifest Download triggered %d HTTP requests", requests.Load())
	}

	var empty Namespace
	if _, err := empty.URI("tenant-a", "backup-a"); err == nil {
		t.Fatal("empty Namespace accepted URI")
	}
	if _, _, err := empty.ParseURI("s3:///tenant-a/backup-a/manifest.json"); err == nil {
		t.Fatal("empty Namespace accepted empty-bucket URI")
	}
}
