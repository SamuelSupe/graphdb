package httpapi

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

type indexAdmissionGate struct {
	started, resume chan struct{}
	once            sync.Once
}

func (*indexAdmissionGate) RecordManifestCASConflict(string)      {}
func (*indexAdmissionGate) RecordCommitTail(string, int)          {}
func (*indexAdmissionGate) RecordMaintenanceMemory(string, int64) {}
func (g *indexAdmissionGate) RecordMaintenancePhase(phase string, _ time.Duration) {
	if phase == "memory_budget_wait" {
		g.once.Do(func() { close(g.started); <-g.resume })
	}
}

func TestHTTPCommitReleasesPublicationSlotButWaitsForCoalescedIndexes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	files, err := storage.OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	store := storage.NewTenantStore(files, "test")
	defer store.ShutdownTasks(context.Background())
	mutation := func(id string) graph.Mutations {
		return graph.Mutations{UpsertEntities: []graph.Entity{{ID: id, Kind: "host"}}}
	}
	if _, err := store.Commit(ctx, "tenant-a", mutation("seed"), storage.CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RebuildIndexes(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	gate := &indexAdmissionGate{started: make(chan struct{}), resume: make(chan struct{})}
	release := sync.OnceFunc(func() { close(gate.resume) })
	defer release()
	store.SetObservers(gate, nil)
	admission := NewWriteAdmission(2, 1, time.Second)
	handler := (&Server{Store: store, Mode: "all", WriteAdmission: admission, WriteExecutionTimeout: 8 * time.Second}).Handler()
	firstDone, secondDone := make(chan *httptest.ResponseRecorder, 1), make(chan *httptest.ResponseRecorder, 1)
	firstRequest := CommitRequest{IdempotencyKey: "first", Mutations: mutation("first")}
	go func() { firstDone <- serveJSON(handler, "POST", "/v1/commits", "tenant-a", firstRequest) }()
	select {
	case <-gate.started:
	case <-ctx.Done():
		t.Fatal("first commit did not wait for index admission")
	}
	go func() {
		secondDone <- serveJSON(handler, "POST", "/v1/commits", "tenant-a", CommitRequest{Mutations: mutation("second")})
	}()
	for {
		manifest, err := store.CurrentManifest(ctx, "tenant-a")
		if err != nil {
			t.Fatal(err)
		}
		if manifest.Version == 3 {
			break
		}
		select {
		case response := <-secondDone:
			t.Fatalf("second commit could not pass published predecessor: %d %s", response.Code, response.Body)
		case <-ctx.Done():
			t.Fatal("index wait retained the tenant publication slot")
		case <-time.After(time.Millisecond):
		}
	}
	select {
	case <-firstDone:
		t.Fatal("first HTTP response returned before index completion")
	case <-secondDone:
		t.Fatal("coalesced HTTP response returned before index completion")
	default:
	}
	if admission.active.Load() != 2 {
		t.Fatal("waiting commits released their global resource bound")
	}
	probe, stop := context.WithTimeout(ctx, 20*time.Millisecond)
	_, _, err = admission.Acquire(probe, "other-tenant")
	stop()
	if err == nil {
		t.Fatalf("index wait bypassed global limit: %v", err)
	}
	release()
	for _, done := range []chan *httptest.ResponseRecorder{firstDone, secondDone} {
		select {
		case response := <-done:
			if response.Code != 200 {
				t.Fatalf("commit failed: %d %s", response.Code, response.Body)
			}
		case <-ctx.Done():
			t.Fatal("index publication did not release waiting requests")
		}
	}
	catalog, err := store.GetIndexCatalog(ctx, "tenant-a")
	if err != nil || catalog.Version != 3 {
		t.Fatalf("ordered indexes lost a commit: %+v %v", catalog, err)
	}
	g, _, err := store.Load(ctx, "tenant-a")
	if err != nil || g.Entities.Len() != 3 {
		t.Fatalf("publication lost committed data: %v", err)
	}
	replay := serveJSON(handler, "POST", "/v1/commits", "tenant-a", firstRequest)
	var result storage.CommitResult
	if err := json.Unmarshal(replay.Body.Bytes(), &result); err != nil || replay.Code != 200 || result.Version != 2 {
		t.Fatalf("idempotent replay changed after concurrent publication: %d %s %v", replay.Code, replay.Body, err)
	}
	if admission.active.Load() != 0 || len(admission.tenants) != 0 {
		t.Fatal("commit leaked admission resources")
	}
}

func TestWritePublicationFinishingCohortIsBounded(t *testing.T) {
	admission := NewWriteAdmission(8, 1, time.Second)
	ctx := context.Background()
	first, _, err := admission.acquireLease(ctx, "hot", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer first.release()
	first.releaseTenant()
	first.releaseTenant()
	second, _, err := admission.acquireLease(ctx, "hot", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer second.release()
	second.releaseTenant() // The sole finishing slot is already occupied.
	probe, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	_, _, err = admission.acquireLease(probe, "hot", time.Second)
	cancel()
	if err == nil {
		t.Fatalf("hot tenant retained unbounded index waiters: %v", err)
	}
	first.release()
	second.releaseTenant()
	third, _, err := admission.acquireLease(ctx, "hot", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	third.release()
	second.release()
	if admission.active.Load() != 0 || len(admission.tenants) != 0 {
		t.Fatal("publication/response release leaked a tenant or global slot")
	}
}
