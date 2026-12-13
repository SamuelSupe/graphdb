package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestRound5RangeCompactionPreservesSecondaryIndexCatalogKeys(t *testing.T) {
	// This test installs its own page pair and drives compactRangeSlice.
	// Keep automatic sweeps from replacing the fixture's catalog mid-build.
	select {
	case rangeCompactionSlot <- struct{}{}:
		defer func() { <-rangeCompactionSlot }()
	case <-time.After(10 * time.Second):
		t.Fatal("background compaction did not release its slot")
	}
	ctx := context.Background()
	fs := NewMemoryStore()
	store := NewTenantStore(fs, "graphdb")
	defer store.ShutdownTasks(ctx)
	store.WriteIndexRangePages = true
	store.WriteIndexAdjacencyPages = true

	tenant := "r5-range-compact"
	if _, err := store.CreateTenant(ctx, tenant, TenantCreateOptions{}); err != nil {
		t.Fatal(err)
	}
	var entities []graph.Entity
	for i := 0; len(entities) < 400; i++ {
		id := fmt.Sprintf("host:r5-%07d", i)
		if entityShardID(id) == "00" {
			entities = append(entities, graph.Entity{
				ID:     id,
				Kind:   "host",
				Fields: graph.Fields{"env": fmt.Sprintf("env-%02d", len(entities)%5)},
			})
		}
	}
	if _, err := store.Commit(ctx, tenant, graph.Mutations{UpsertEntities: entities}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	// CreateIndex already launches a rebuild. Let that job index the
	// seeded graph instead of racing it with a second catalog publisher.
	created, err := store.CreateIndex(ctx, tenant, IndexDefinition{Kind: "host", Field: "env"})
	if err != nil {
		t.Fatal(err)
	}
	waitForTask(t, ctx, store, tenant, created.Task.ID)
	catalog, err := store.GetIndexCatalog(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	pages := []EntityPageData{
		{Shard: "00", Version: catalog.Version, Entities: entities[:200], pageRole: rangeRole("")},
		{Shard: "00", Version: catalog.Version, Entities: entities[200:], pageRole: rangeRole(entities[200].ID)},
	}
	pages, err = prepareBoundedEntityPages(ctx, tenant, pages)
	if err != nil {
		t.Fatal(err)
	}
	mini := IndexCatalog{Version: catalog.Version, EntityPages: entityPageSpecs(pages)}
	store.decorateIndexCatalog(&mini, tenant)
	catalog.EntityPages = mini.EntityPages
	if err := store.writeParquetEntityPages(ctx, tenant, pages, catalog.Version); err != nil {
		t.Fatal(err)
	}
	_, meta, err := store.getIndexCatalogWithMeta(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.putIndexCatalogWithMeta(ctx, tenant, catalog, meta); err != nil {
		t.Fatal(err)
	}

	changed, _, _, err := store.compactRangeSlice(ctx, tenant, map[string]bool{})
	if err != nil {
		t.Fatalf("compactRangeSlice failed: %v", err)
	}
	if !changed {
		t.Fatalf("expected compactRangeSlice to merge the range pair")
	}
	catalog, err = store.GetIndexCatalog(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	if len(catalog.Indexes) == 0 {
		t.Fatalf("expected secondary index in catalog")
	}
	for _, idx := range catalog.Indexes {
		for _, obj := range idx.Objects {
			if strings.Contains(obj.Key, "%2F") || strings.Contains(obj.Key, ".parquet.parquet") {
				t.Fatalf("secondary index key corrupted by range compaction: %q", obj.Key)
			}
			if _, err := fs.Get(ctx, obj.Key); err != nil {
				t.Fatalf("secondary index object %q unreadable after compaction: %v", obj.Key, err)
			}
		}
	}
}

func newRound5FakeS3Server(t *testing.T) *httptest.Server {
	t.Helper()
	var mu sync.Mutex
	objects := map[string][]byte{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		path := strings.TrimPrefix(r.URL.Path, "/")
		_, key, _ := strings.Cut(path, "/")
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			objects[key] = body
			sum := sha256.Sum256(body)
			w.Header().Set("ETag", `"`+hex.EncodeToString(sum[:16])+`"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			if r.URL.Query().Get("list-type") == "2" {
				prefix := r.URL.Query().Get("prefix")
				type item struct {
					Key  string `xml:"Key"`
					Size int    `xml:"Size"`
					ETag string `xml:"ETag"`
				}
				type listResp struct {
					XMLName     xml.Name `xml:"ListBucketResult"`
					IsTruncated bool     `xml:"IsTruncated"`
					Contents    []item   `xml:"Contents"`
				}
				var keys []string
				for k := range objects {
					if strings.HasPrefix(k, prefix) {
						keys = append(keys, k)
					}
				}
				sort.Strings(keys)
				resp := listResp{}
				for _, k := range keys {
					sum := sha256.Sum256(objects[k])
					resp.Contents = append(resp.Contents, item{Key: k, Size: len(objects[k]), ETag: `"` + hex.EncodeToString(sum[:16]) + `"`})
				}
				w.Header().Set("Content-Type", "application/xml")
				_ = xml.NewEncoder(w).Encode(resp)
				return
			}
			data, ok := objects[key]
			if !ok {
				http.Error(w, "<Error><Code>NoSuchKey</Code></Error>", http.StatusNotFound)
				return
			}
			sum := sha256.Sum256(data)
			w.Header().Set("ETag", `"`+hex.EncodeToString(sum[:16])+`"`)
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
			_, _ = w.Write(data)
		case http.MethodHead:
			data, ok := objects[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			sum := sha256.Sum256(data)
			w.Header().Set("ETag", `"`+hex.EncodeToString(sum[:16])+`"`)
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
			w.WriteHeader(http.StatusOK)
		case http.MethodDelete:
			delete(objects, key)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestRound5SharedStoreTaskHeartbeatPreventsStaleReclaim(t *testing.T) {
	ctx := context.Background()
	shared := NewMemoryStore()
	nodeA := NewTenantStoreWithOptions(shared, "graphdb", TenantStoreOptions{InstanceID: "node-a"})
	defer nodeA.ShutdownTasks(ctx)
	nodeB := NewTenantStoreWithOptions(shared, "graphdb", TenantStoreOptions{InstanceID: "node-b"})
	defer nodeB.ShutdownTasks(ctx)

	prevInterval := sharedStoreTaskHeartbeatInterval
	sharedStoreTaskHeartbeatInterval = 20 * time.Millisecond
	defer func() { sharedStoreTaskHeartbeatInterval = prevInterval }()

	initialUpdatedAt := time.Now().UTC().Add(-4 * time.Minute)
	task := Task{
		ID:        "hb-task",
		TenantID:  "t1",
		Type:      TaskTypeCompact,
		Status:    TaskStatusRunning,
		OwnerID:   "node-a",
		StartedAt: initialUpdatedAt,
		UpdatedAt: initialUpdatedAt,
	}
	if err := nodeA.saveTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	stop := nodeA.startTaskHeartbeat(ctx, task)
	defer stop()

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		current, err := nodeB.GetTask(ctx, "t1", "hb-task")
		if err != nil {
			t.Fatal(err)
		}
		if current.Status != TaskStatusRunning {
			t.Fatalf("remote node killed heartbeating task: status=%q err=%q", current.Status, current.Error)
		}
		if current.UpdatedAt.After(initialUpdatedAt) {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatal("task heartbeat did not refresh UpdatedAt")
}
