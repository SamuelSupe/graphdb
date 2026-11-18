package ha

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/replication"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestRaftIndexLayoutFollowsLoggedLeaderPolicy(t *testing.T) {
	// Configure different defaults before starting each node. No replica knows
	// at startup which of these policies will be proposed by the elected leader.
	index := 0
	group := newTestCluster(t, false, func(app *Application, handler http.Handler) http.Handler {
		app.Store.WriteIndexFlatLayout = index == 0
		app.Store.WriteIndexIncrementalPacking = index != 1
		index++
		return handler
	})
	leader := group.leader(-1)
	group.mustRequest(leader, http.MethodPost, "/v1/tenants", `{"tenant_id":"tenant-a"}`, http.StatusOK)
	commit := func(m graph.Mutations) {
		t.Helper()
		body, err := json.Marshal(map[string]graph.Mutations{"mutations": m})
		if err != nil {
			t.Fatal(err)
		}
		group.mustRequest(leader, http.MethodPost, "/v1/commits", string(body), http.StatusOK, 30*time.Second)
	}
	commit(graph.Mutations{
		UpsertCITypes:  []graph.CIType{{Name: "host", Fields: map[string]graph.FieldSpec{"hostname": {Type: "string", Indexed: true}}}},
		UpsertEntities: []graph.Entity{{ID: "host:seed", Kind: "host", Fields: graph.Fields{"hostname": "seed-host"}}},
	})
	group.mustRequest(leader, http.MethodPost, "/v1/indexes/rebuild", "{}", http.StatusOK, 30*time.Second)
	var entities []graph.Entity
	for i := 0; i < 10; i++ {
		entities = append(entities, graph.Entity{ID: fmt.Sprintf("host:%02d", i), Kind: "host", Fields: graph.Fields{"hostname": fmt.Sprintf("%02d-host", i)}})
	}
	commit(graph.Mutations{UpsertEntities: entities})
	primary := group.nodes[leader]
	checkpoint, err := primary.files.ReplicationCheckpoint()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	catalog, err := primary.store.GetIndexCatalog(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	files := map[string]bool{}
	for _, spec := range catalog.Indexes {
		if spec.Kind == "host" && spec.Field == "hostname" {
			for _, obj := range spec.Objects {
				if strings.Contains(obj.Key, "/flat1_") != primary.store.WriteIndexFlatLayout {
					t.Fatalf("unexpected layout for %q", obj.Key)
				}
				files[obj.Key] = true
			}
		}
	}
	wantFiles := 11
	if primary.store.WriteIndexIncrementalPacking {
		wantFiles = 2
	}
	if len(files) != wantFiles {
		t.Fatalf("physical hostname files=%d want=%d", len(files), wantFiles)
	}
	first, err := primary.store.ListEntities(ctx, "tenant-a", storage.EntityScanOptions{Kind: "host", Limit: 1})
	if err != nil || !first.IndexedRead || first.NextCursor == "" {
		t.Fatalf("first page=%+v err=%v", first, err)
	}
	continuation := storage.EntityScanOptions{Kind: "host", Limit: 1, Cursor: first.NextCursor}
	expected, err := primary.store.ListEntities(ctx, "tenant-a", continuation)
	if err != nil || len(expected.Entities) != 1 || expected.Entities[0].ID == first.Entities[0].ID {
		t.Fatalf("leader continuation=%+v err=%v", expected, err)
	}
	for i, replica := range group.nodes {
		group.waitApplied(i, checkpoint.Index)
		got, err := replica.store.GetIndexCatalog(ctx, "tenant-a")
		if err != nil || !reflect.DeepEqual(catalog, got) {
			t.Fatalf("replica %d catalog differs: %v", i, err)
		}
		next, err := replica.store.ListEntities(ctx, "tenant-a", continuation)
		if err != nil || !next.IndexedRead || len(next.Entities) != 1 || next.Entities[0].ID != expected.Entities[0].ID || next.NextCursor != expected.NextCursor {
			t.Fatalf("replica %d cursor page=%+v err=%v", i, next, err)
		}
	}
}

func TestRaftBatchReplaysEachIndexLayout(t *testing.T) {
	ctx := context.Background()
	files, err := storage.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := storage.NewTenantStoreWithOptions(files, "test", storage.TenantStoreOptions{WriteIndexFlatLayout: true})
	defer store.ShutdownTasks(ctx)
	app := &Application{Files: files, Store: store}
	app.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tenant := r.Header.Get("X-Tenant-ID")
		_, err := store.Commit(r.Context(), tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}}}, storage.CommitOptions{})
		if err == nil {
			_, err = store.RebuildIndexes(r.Context(), tenant)
		}
		if err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	policies := []struct {
		tenant   string
		layout   *storage.IndexWriteLayout
		wantFlat bool
	}{
		{"nested", &storage.IndexWriteLayout{}, false},
		{"flat", &storage.IndexWriteLayout{WriteIndexFlatLayout: true}, true},
		{"legacy", nil, true},
	}
	var entries []replication.ApplyEntry
	for i, tc := range policies {
		cmd, err := newCommand("http")
		if err != nil {
			t.Fatal(err)
		}
		cmd.Method, cmd.URI, cmd.Tenant, cmd.IndexLayout = http.MethodPost, "/v1/commits", tc.tenant, tc.layout
		cmd.Header = http.Header{"X-Tenant-Id": {tc.tenant}}
		data, err := json.Marshal(cmd)
		if err != nil {
			t.Fatal(err)
		}
		entries = append(entries, replication.ApplyEntry{Index: uint64(i + 1), Data: data})
	}
	outputs, err := app.ApplyBatch(ctx, entries)
	if err != nil || len(outputs) != len(entries) {
		t.Fatalf("responses=%d err=%v", len(outputs), err)
	}
	for _, tc := range policies {
		catalog, err := store.GetIndexCatalog(ctx, tc.tenant)
		if err != nil || len(catalog.EntityPages) != 1 || len(catalog.EntityPages[0].Objects) != 1 {
			t.Fatalf("replayed %s catalog: %+v %v", tc.tenant, catalog, err)
		}
		key := catalog.EntityPages[0].Objects[0].Key
		if strings.Contains(key, "/flat1_") != tc.wantFlat {
			t.Errorf("%s key=%s", tc.tenant, key)
		}
	}
}
