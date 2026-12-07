package backupstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestPublishSeeksSectionReaderToStart(t *testing.T) {
	var mu sync.Mutex
	objects := map[string][]byte{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/test-bucket/")
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodGet:
			data, ok := objects[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				fmt.Fprint(w, `<Error><Code>NoSuchKey</Code></Error>`)
				return
			}
			_, _ = w.Write(data)
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			objects[key] = body
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer server.Close()

	repo, err := New(context.Background(), Config{
		Bucket: "test-bucket", Prefix: "backups", Endpoint: server.URL,
		PathStyle: true, AccessKeyID: "test", SecretAccessKey: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	opts := repo.client.Options()
	opts.RetryMaxAttempts = 1
	repo.client = s3.New(opts)

	payload := []byte("parquet-backup-payload")
	reader := io.NewSectionReader(bytes.NewReader(payload), 0, int64(len(payload)))
	// Advance reader to EOF before Publish.
	if _, err := io.ReadAll(reader); err != nil {
		t.Fatal(err)
	}
	entry, err := repo.Publish(context.Background(), Manifest{
		TenantID: "tenant-a", BackupID: "backup-seek", Version: 1, CreatedAt: time.Now().UTC(),
	}, reader)
	if err != nil {
		t.Fatalf("Publish with non-zero reader offset failed: %v", err)
	}
	wantHash := sha256.Sum256(payload)
	if entry.Bytes != int64(len(payload)) || entry.SHA256 != hex.EncodeToString(wantHash[:]) {
		t.Fatalf("unexpected published manifest: %+v", entry)
	}
}

func TestPublishCleansUpLoserSnapshotOnManifestRace(t *testing.T) {
	winnerPayload := []byte("winner-snapshot-bytes")
	winnerHash := sha256.Sum256(winnerPayload)
	winnerHashHex := hex.EncodeToString(winnerHash[:])
	winnerManifest := Manifest{
		Format:      Format,
		TenantID:    "tenant-a",
		BackupID:    "backup-race",
		Version:     2,
		CreatedAt:   time.Unix(1700000000, 0).UTC(),
		SnapshotKey: "backups/tenant-a/backup-race/" + winnerHashHex + ".parquet",
		Bytes:       int64(len(winnerPayload)),
		SHA256:      winnerHashHex,
	}
	winnerJSON, _ := json.Marshal(winnerManifest)

	var mu sync.Mutex
	manifestReads := 0
	var deletedKeys []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/test-bucket/")
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodGet:
			if strings.HasSuffix(key, "/manifest.json") {
				manifestReads++
				if manifestReads == 1 {
					w.WriteHeader(http.StatusNotFound)
					fmt.Fprint(w, `<Error><Code>NoSuchKey</Code></Error>`)
					return
				}
				_, _ = w.Write(winnerJSON)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		case http.MethodPut:
			if strings.HasSuffix(key, "/manifest.json") {
				w.WriteHeader(http.StatusPreconditionFailed)
				fmt.Fprint(w, `<Error><Code>PreconditionFailed</Code></Error>`)
				return
			}
			w.WriteHeader(http.StatusOK)
		case http.MethodDelete:
			deletedKeys = append(deletedKeys, key)
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer server.Close()

	repo, err := New(context.Background(), Config{
		Bucket: "test-bucket", Prefix: "backups", Endpoint: server.URL,
		PathStyle: true, AccessKeyID: "test", SecretAccessKey: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	opts := repo.client.Options()
	opts.RetryMaxAttempts = 1
	repo.client = s3.New(opts)

	loserPayload := []byte("loser-snapshot-bytes")
	loserHash := sha256.Sum256(loserPayload)
	loserKey := "backups/tenant-a/backup-race/" + hex.EncodeToString(loserHash[:]) + ".parquet"
	reader := io.NewSectionReader(bytes.NewReader(loserPayload), 0, int64(len(loserPayload)))
	if _, err := repo.Publish(context.Background(), Manifest{
		TenantID: "tenant-a", BackupID: "backup-race", Version: 2, CreatedAt: time.Now().UTC(),
	}, reader); err == nil {
		t.Fatal("expected Publish to fail on manifest race")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(deletedKeys) != 1 || deletedKeys[0] != loserKey {
		t.Fatalf("expected loser snapshot %q to be deleted, got %v", loserKey, deletedKeys)
	}
}

func TestListOmitsStartAfterWhenContinuationTokenSet(t *testing.T) {
	const prefix = "backups/tenant-a/"
	var mu sync.Mutex
	var listQueries []string
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte("snapshot")))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("list-type") == "2" {
			q := r.URL.Query()
			mu.Lock()
			listQueries = append(listQueries, r.URL.RawQuery)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			if q.Get("continuation-token") == "" {
				fmt.Fprintf(w, "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>tok-2</NextContinuationToken><Contents><Key>%snot-a-manifest.parquet</Key></Contents></ListBucketResult>", prefix)
				return
			}
			if q.Get("start-after") != "" {
				w.WriteHeader(http.StatusBadRequest)
				fmt.Fprint(w, "<Error><Code>InvalidArgument</Code></Error>")
				return
			}
			fmt.Fprintf(w, "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>%sb2/manifest.json</Key></Contents></ListBucketResult>", prefix)
			return
		}
		json.NewEncoder(w).Encode(Manifest{
			Format: Format, BackupID: "b2", TenantID: "tenant-a",
			Version: 1, CreatedAt: time.Unix(100, 0).UTC(), Bytes: 8, SHA256: hash,
			SnapshotKey: prefix + "b2/" + hash + ".parquet",
		})
	}))
	defer server.Close()

	repo, err := New(context.Background(), Config{
		Bucket: "test-bucket", Prefix: "backups", Endpoint: server.URL,
		PathStyle: true, AccessKeyID: "test", SecretAccessKey: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	opts := repo.client.Options()
	opts.RetryMaxAttempts = 1
	repo.client = s3.New(opts)

	cursor, err := repo.URI("tenant-a", "b1")
	if err != nil {
		t.Fatal(err)
	}
	page, err := repo.List(context.Background(), "tenant-a", cursor, 10)
	if err != nil {
		t.Fatalf("List across continuation page failed: %v", err)
	}
	if len(page.Backups) != 1 || page.Backups[0].BackupID != "b2" {
		t.Fatalf("unexpected backups page: %+v", page)
	}
	if len(listQueries) != 2 {
		t.Fatalf("expected 2 ListObjectsV2 requests, got %d (%v)", len(listQueries), listQueries)
	}
}
