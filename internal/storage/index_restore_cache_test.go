package storage

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/query"
)

// Pause after opening and reading the file so the response contains the catalog
// that was on disk before the tenant directory switch.
type pausedCatalogResponse struct {
	*FileStore
	key     string
	armed   atomic.Bool
	read    chan struct{}
	release chan struct{}
}

func (p *pausedCatalogResponse) UnwrapObjectStore() ObjectStore { return p.FileStore }

func (p *pausedCatalogResponse) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	data, meta, err := p.FileStore.GetWithMeta(ctx, key)
	if key == p.key && p.armed.CompareAndSwap(true, false) {
		close(p.read)
		select {
		case <-p.release:
		case <-ctx.Done():
			return nil, ObjectMeta{}, ctx.Err()
		}
	}
	return data, meta, err
}

func TestInvalidatedCatalogLoadDoesNotHideRemoval(t *testing.T) {
	const tenant = "tenant-a"
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	pause := &pausedCatalogResponse{FileStore: files, read: make(chan struct{}), release: make(chan struct{})}
	store := NewTenantStore(pause, "test")
	defer store.ShutdownTasks(context.Background())
	pause.key = store.indexCatalogKey(tenant)
	putIndexCatalogCacheFixture(t, ctx, store, files, IndexCatalog{TenantID: tenant, Version: 4})
	pause.armed.Store(true)
	resume := sync.OnceFunc(func() { close(pause.release) })
	defer resume()
	oldRead := make(chan error, 1)
	go func() {
		_, err := store.GetIndexCatalogAtVersion(ctx, tenant, 4)
		oldRead <- err
	}()
	select {
	case <-pause.read:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := files.Delete(ctx, pause.key); err != nil {
		t.Fatal(err)
	}
	store.deleteCachedIndexCatalog(tenant)
	// A caller after invalidation must observe the missing catalog immediately,
	// without waiting for the already-read, detached positive response.
	if _, err := store.GetIndexCatalogAtVersion(ctx, tenant, 4); !errors.Is(err, ErrNotFound) {
		t.Fatalf("post-invalidation read = %v, want ErrNotFound", err)
	}
	resume()
	if err := <-oldRead; !errors.Is(err, ErrNotFound) {
		t.Fatalf("detached read = %v, want ErrNotFound", err)
	}
	if version, err := store.getIndexCatalogVersionForWrite(ctx, tenant); !errors.Is(err, ErrNotFound) {
		t.Fatalf("writer observed obsolete catalog v%d, error = %v", version, err)
	}
}

func TestRestoredTenantWALQueriesIgnorePreRestoreCatalogRead(t *testing.T) {
	const tenant = "tenant-a"
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	pause := &pausedCatalogResponse{FileStore: files, read: make(chan struct{}), release: make(chan struct{})}
	store := NewTenantStore(pause, "test")
	defer store.ShutdownTasks(context.Background())
	store.LifecycleCacheTTL = time.Hour // exercise a cache hit regardless of test scheduling
	pause.key = store.indexCatalogKey(tenant)
	if _, err := store.Commit(ctx, tenant, indexMutations(), CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	runTask := func(kind string, params map[string]any) Task {
		t.Helper()
		task, err := store.StartTask(ctx, tenant, kind, params)
		if err != nil {
			t.Fatal(err)
		}
		task = waitForLocalRestoreTask(t, store, tenant, task.ID)
		if task.Status != TaskStatusSucceeded {
			t.Fatalf("%s failed: %+v", kind, task)
		}
		return task
	}
	backup := runTask(TaskTypeTenantBackup, nil)
	if _, err := store.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:old", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}

	pause.armed.Store(true)
	resumeRead := sync.OnceFunc(func() { close(pause.release) })
	defer resumeRead()
	healthDone := make(chan error, 1)
	go func() {
		_, err := store.IndexHealthWithOptions(ctx, tenant, IndexHealthOptions{})
		healthDone <- err
	}()
	select {
	case <-pause.read:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	runTask(TaskTypeTenantRestore, map[string]any{
		"backup_key": backup.Result["backup_manifest_key"], "overwrite": true, "required_source_tenant": tenant,
	})
	if restored, err := store.RebuildIndexes(ctx, tenant); err != nil || restored.Version != 1 {
		t.Fatalf("restored catalog version = %d, error = %v", restored.Version, err)
	}
	resumeRead()
	if err := <-healthDone; err != nil {
		t.Fatal(err)
	}

	config := testIngestServiceConfig(t)
	config.FlushMaxRequests = 1
	service, err := OpenIngestService(store, config)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIngestService(t, service)
	resumeWAL := sync.OnceFunc(store.beginLocalIndexMaintenance(ctx, tenant))
	defer resumeWAL()
	request := ingestEntityRequest("post-restore", "host:app-01")
	request.Items = append(request.Items, ingestEntityRequest("post-restore", "host:new").Items[0])
	for _, item := range request.Items {
		item.Entity.Fields["hostname"] = "restored"
	}
	accepted, err := service.Accept(ctx, tenant, request)
	if err != nil {
		t.Fatal(err)
	}
	result, err := service.Wait(ctx, accepted)
	if err != nil || result.Version != 2 {
		t.Fatalf("post-restore WAL result = %+v, error = %v", result, err)
	}
	store.indexUpdateMu.Lock()
	work := store.pendingIngestIndexes[tenant]
	store.indexUpdateMu.Unlock()
	if work == nil || !work.deferred {
		t.Fatal("expected deferred WAL index update")
	}
	resumeWAL()
	select {
	case <-work.done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if work.err != nil {
		t.Fatal(work.err)
	}

	for hostname, wantIDs := range map[string][]string{"app-01": nil, "restored": {"host:app-01", "host:new"}} {
		match := query.Request{Op: "match", Kind: "host", Filters: graph.Fields{"hostname": hostname}}
		options, version, ok := store.SelectQueryRead(ctx, tenant, match, result.Version, result.Version, false)
		if !ok || version != result.Version {
			t.Fatalf("field index unavailable for %q at v%d", hostname, result.Version)
		}
		g := graph.New()
		g.Version = version
		response, err := query.ExecuteContextWithOptions(ctx, g, match, options)
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, row := range response.Results {
			ids = append(ids, row.Entity.ID)
			if got := row.Entity.Fields["hostname"]; got != hostname {
				t.Errorf("entity %s hostname = %v, want %q", row.Entity.ID, got, hostname)
			}
		}
		slices.Sort(ids)
		if !slices.Equal(ids, wantIDs) {
			t.Errorf("hostname %q returned %v, want %v", hostname, ids, wantIDs)
		}
	}
	if disk, _, err := store.getIndexCatalogWithMeta(ctx, tenant); err != nil || disk.Version != result.Version {
		t.Fatalf("on-disk index version = %d, want %d, error = %v", disk.Version, result.Version, err)
	}
}
