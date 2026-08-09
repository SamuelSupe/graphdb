package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/observability"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"

	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

func TestHTTPAsyncCommitNoopSkipsBusinessLogic(t *testing.T) {
	recorder := installSpanRecorder(t)
	server := &Server{
		Mode: "reader",
		AsyncCommitConfig: AsyncCommitConfig{
			Noop: true,
		},
	}
	request := httptest.NewRequest(http.MethodPost, "/v1/async_commits", strings.NewReader("{not-json"))
	response := httptest.NewRecorder()

	server.Handler().ServeHTTP(response, request)

	if response.Code != http.StatusAccepted {
		t.Fatalf("no-op async commit = %d body=%s", response.Code, response.Body.String())
	}
	var result AsyncCommitResult
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode no-op response: %v", err)
	}
	if !result.Accepted || !result.Noop ||
		result.BufferedRequests != 0 ||
		result.BufferedMutations != 0 ||
		result.BufferedBytes != 0 ||
		result.FlushTriggered {
		t.Fatalf("no-op result = %#v", result)
	}
	if server.asyncCommits != nil {
		t.Fatal("no-op request initialized async commit runtime")
	}

	spans := recorder.Ended()
	top := requireRecordedSpan(t, spans, "graphdb.async_commit.http")
	assertSpanAttribute(t, top, "graphdb.async_commit.noop", true)
	assertSpanAttribute(t, top, "graphdb.async_commit.result", "noop")
	for _, span := range spans {
		switch span.Name() {
		case "graphdb.async_commit.tenant_lifecycle_gate",
			"graphdb.async_commit.measure_payload",
			"graphdb.async_commit.validate_relation_references",
			"graphdb.async_commit.enqueue":
			t.Fatalf("no-op request unexpectedly emitted business span %q", span.Name())
		}
	}
}

func TestHTTPAsyncCommitLifecycleCheckModes(t *testing.T) {
	tests := []struct {
		name       string
		mode       string
		wantStatus int
		wantGate   bool
	}{
		{name: "intake", mode: asyncCommitLifecycleCheckIntake, wantStatus: http.StatusForbidden, wantGate: true},
		{name: "cached", mode: asyncCommitLifecycleCheckCached, wantStatus: http.StatusForbidden, wantGate: true},
		{name: "flush", mode: asyncCommitLifecycleCheckFlush, wantStatus: http.StatusAccepted, wantGate: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
			if _, err := store.CreateTenant(t.Context(), "tenant-a", storage.TenantCreateOptions{}); err != nil {
				t.Fatalf("create tenant: %v", err)
			}
			if _, err := store.SetTenantStatus(t.Context(), "tenant-a", storage.TenantStatusDisabled); err != nil {
				t.Fatalf("disable tenant: %v", err)
			}
			recorder := installSpanRecorder(t)
			server := &Server{
				Store: store,
				Mode:  "all",
				AsyncCommitConfig: AsyncCommitConfig{
					LifecycleCheck: test.mode,
					MaxDelay:       time.Hour,
					MaxRequests:    100,
					MaxMutations:   100,
					MaxBytes:       1 << 20,
				},
			}
			response := serveJSON(server.Handler(), http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
				Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:mode", Kind: "host"}}},
			})
			if response.Code != test.wantStatus {
				t.Fatalf("%s async commit = %d body=%s", test.mode, response.Code, response.Body.String())
			}
			if response.Code == http.StatusAccepted {
				batch := server.asyncCommitRuntime().takePendingForCommit("tenant-a")
				server.asyncCommitRuntime().releaseBytes(batch.Bytes)
			}
			shutdownAsyncServer(t, server)

			spans := recorder.Ended()
			top := requireRecordedSpan(t, spans, "graphdb.async_commit.http")
			assertSpanAttribute(t, top, "graphdb.async_commit.lifecycle_check.mode", test.mode)
			var gate sdktrace.ReadOnlySpan
			for _, span := range spans {
				if span.Name() == "graphdb.async_commit.tenant_lifecycle_gate" {
					gate = span
					break
				}
			}
			if test.wantGate && gate == nil {
				t.Fatalf("%s mode did not emit lifecycle gate span", test.mode)
			}
			if !test.wantGate && gate != nil {
				t.Fatalf("%s mode unexpectedly emitted lifecycle gate span", test.mode)
			}
			if gate != nil {
				assertSpanAttribute(t, gate, "graphdb.tenant_gate.mode", test.mode)
				if test.mode == asyncCommitLifecycleCheckCached {
					assertSpanAttribute(t, gate, "graphdb.tenant_gate.cache_hit", true)
				}
			}
		})
	}
}

func TestHTTPAsyncCommitCachedLifecycleMissAllowsIntake(t *testing.T) {
	recorder := installSpanRecorder(t)
	server := &Server{
		Store: storage.NewTenantStore(storage.NewMemoryStore(), "test"),
		Mode:  "all",
		AsyncCommitConfig: AsyncCommitConfig{
			LifecycleCheck: asyncCommitLifecycleCheckCached,
			MaxDelay:       time.Hour,
			MaxRequests:    100,
			MaxMutations:   100,
			MaxBytes:       1 << 20,
		},
	}
	response := serveJSON(server.Handler(), http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:cache-miss", Kind: "host"}}},
	})
	if response.Code != http.StatusAccepted {
		t.Fatalf("cached lifecycle miss = %d body=%s", response.Code, response.Body.String())
	}
	batch := server.asyncCommitRuntime().takePendingForCommit("tenant-a")
	server.asyncCommitRuntime().releaseBytes(batch.Bytes)
	shutdownAsyncServer(t, server)

	gate := requireRecordedSpan(t, recorder.Ended(), "graphdb.async_commit.tenant_lifecycle_gate")
	assertSpanAttribute(t, gate, "graphdb.tenant_gate.mode", asyncCommitLifecycleCheckCached)
	assertSpanAttribute(t, gate, "graphdb.tenant_gate.cache_hit", false)
	assertSpanAttribute(t, gate, "graphdb.tenant_gate.result", "allowed_cache_miss")
}

func TestHTTPAsyncCommitFlushLifecycleCheckRejectsAtPersistence(t *testing.T) {
	recorder := installSpanRecorder(t)
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	if _, err := store.CreateTenant(t.Context(), "tenant-a", storage.TenantCreateOptions{}); err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	if _, err := store.SetTenantStatus(t.Context(), "tenant-a", storage.TenantStatusDisabled); err != nil {
		t.Fatalf("disable tenant: %v", err)
	}
	server := &Server{
		Store: store,
		Mode:  "all",
		AsyncCommitConfig: AsyncCommitConfig{
			LifecycleCheck: asyncCommitLifecycleCheckFlush,
			MaxDelay:       time.Hour,
			MaxRequests:    1,
			MaxMutations:   100,
			MaxBytes:       1 << 20,
			MaxRetries:     0,
		},
	}
	response := serveJSON(server.Handler(), http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:flush-check", Kind: "host"}}},
	})
	if response.Code != http.StatusAccepted {
		t.Fatalf("flush lifecycle intake = %d body=%s", response.Code, response.Body.String())
	}
	shutdownAsyncServer(t, server)

	flush := requireRecordedSpan(t, recorder.Ended(), asyncCommitFlushSpanName)
	assertSpanAttribute(t, flush, "graphdb.async_commit.lifecycle_check.mode", asyncCommitLifecycleCheckFlush)
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.result", asyncCommitFlushResultDropped)
	if flush.Status().Code != codes.Error {
		t.Fatalf("flush lifecycle status = %v, want error", flush.Status().Code)
	}
}

func TestHTTPCommitDoesNotMergePendingAsyncBufferWhenDisabled(t *testing.T) {
	objects := storage.NewMemoryStore()
	store := storage.NewTenantStore(objects, "test")
	server := &Server{
		Store: store,
		Mode:  "all",
		AsyncCommitConfig: AsyncCommitConfig{
			MaxDelay:      time.Hour,
			MaxRequests:   100,
			MaxMutations:  100,
			MaxBytes:      1 << 20,
			MergeOnCommit: false,
		},
	}
	handler := server.Handler()
	if response := serveJSON(handler, http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:async", Kind: "host"}}},
	}); response.Code != http.StatusAccepted {
		t.Fatalf("async commit = %d body=%s", response.Code, response.Body.String())
	}
	direct := serveJSON(handler, http.MethodPost, "/v1/commits", "tenant-a", CommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:direct", Kind: "host"}}},
	})
	if direct.Code != http.StatusOK {
		t.Fatalf("direct commit = %d body=%s", direct.Code, direct.Body.String())
	}
	var result storage.CommitResult
	if err := json.Unmarshal(direct.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode direct result: %v", err)
	}
	if result.Version != 1 {
		t.Fatalf("direct version = %d, want 1", result.Version)
	}
	graphValue, manifest, err := store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("load before async flush: %v", err)
	}
	if manifest.Version != 1 {
		t.Fatalf("version before async flush = %d, want 1", manifest.Version)
	}
	if _, ok := graphValue.GetEntity("host:direct"); !ok {
		t.Fatal("direct entity missing")
	}
	if _, ok := graphValue.GetEntity("host:async"); ok {
		t.Fatal("pending async entity was unexpectedly merged")
	}
	shutdownAsyncServer(t, server)
	_, manifest, err = store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("load after shutdown flush: %v", err)
	}
	if manifest.Version != 2 {
		t.Fatalf("version after shutdown flush = %d, want 2", manifest.Version)
	}
}

func TestAsyncConditionalEntityMutationFlushesAtomically(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	server := &Server{
		Store: store,
		Mode:  "all",
		AsyncCommitConfig: AsyncCommitConfig{
			MaxDelay:     time.Hour,
			MaxRequests:  100,
			MaxMutations: 1,
			MaxBytes:     1 << 20,
		},
	}
	handler := server.Handler()
	seed := serveJSON(handler, http.MethodPost, "/v1/commits", "tenant-a", CommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{
			ID: "service:api", Kind: "service",
			Fields: graph.Fields{"entity_status": "online", "last_report_at": 100},
		}}},
	})
	if seed.Code != http.StatusOK {
		t.Fatalf("seed commit = %d body=%s", seed.Code, seed.Body.String())
	}
	response := serveJSON(handler, http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{ConditionalEntities: []graph.ConditionalEntityMutation{{
			ID: "service:api",
			Condition: &graph.EntityCondition{Op: "and", Children: []graph.EntityCondition{
				{Field: "entity_status", Op: "eq", Value: "online"},
				{Field: "last_report_at", Op: "lte", Value: 100},
			}},
			SetFields: graph.Fields{"entity_status": "offline", "delete_at": 200},
			Source:    "kodo",
		}}},
	})
	if response.Code != http.StatusAccepted {
		t.Fatalf("async conditional commit = %d body=%s", response.Code, response.Body.String())
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		entityGraph, manifest, err := store.Load(context.Background(), "tenant-a")
		if err == nil && manifest.Version == 2 {
			entity := entityGraph.Entities["service:api"]
			if entity.Fields["entity_status"] != "offline" || entity.Fields["delete_at"] != float64(200) {
				t.Fatalf("conditional entity fields = %#v", entity.Fields)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("conditional mutation was not flushed: version=%d err=%v", manifest.Version, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	shutdownAsyncServer(t, server)
}

func TestAsyncConditionalEntityMutationRejectsInvalidCondition(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	server := &Server{Store: store, Mode: "all"}
	response := serveJSON(server.Handler(), http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{ConditionalEntities: []graph.ConditionalEntityMutation{{
			ID:        "service:api",
			Condition: &graph.EntityCondition{Field: "entity_status", Op: "invalid", Value: "online"},
			SetFields: graph.Fields{"entity_status": "offline"},
		}}},
	})
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "unsupported operator") {
		t.Fatalf("invalid conditional commit = %d body=%s", response.Code, response.Body.String())
	}
	shutdownAsyncServer(t, server)
}

func TestHTTPAsyncCommitRejectsMissingRelationTypeByDefault(t *testing.T) {
	recorder := installSpanRecorder(t)
	server := &Server{
		Store: storage.NewTenantStore(storage.NewMemoryStore(), "test"),
		Mode:  "all",
	}
	response := serveJSON(server.Handler(), http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEdges: []graph.Edge{{
			ID: "edge:missing", Type: "missing", From: "host:a", To: "host:b",
		}}},
	})
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "missing relation type") {
		t.Fatalf("missing relation response = %d body=%s", response.Code, response.Body.String())
	}
	shutdownAsyncServer(t, server)

	spans := recorder.Ended()
	top := requireRecordedSpan(t, spans, "graphdb.async_commit.http")
	assertSpanAttribute(t, top, "graphdb.async_commit.relation_validation.enabled", true)
	assertSpanAttribute(t, top, "graphdb.async_commit.relation_validation.required", true)
	requireRecordedSpan(t, spans, "graphdb.async_commit.validate_relation_references")
	requireRecordedSpan(t, spans, "graphdb.storage.load_relation_type_catalog")
}

func TestHTTPAsyncCommitCanDisableRelationValidation(t *testing.T) {
	server := &Server{
		Store: storage.NewTenantStore(storage.NewMemoryStore(), "test"),
		Mode:  "all",
		AsyncCommitConfig: AsyncCommitConfig{
			MaxDelay:                  time.Hour,
			MaxRequests:               100,
			MaxMutations:              100,
			MaxBytes:                  1 << 20,
			DisableRelationValidation: true,
		},
	}
	response := serveJSON(server.Handler(), http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEdges: []graph.Edge{{
			ID: "edge:missing", Type: "missing", From: "host:a", To: "host:b",
		}}},
	})
	if response.Code != http.StatusAccepted {
		t.Fatalf("disabled relation validation response = %d body=%s", response.Code, response.Body.String())
	}

	runtime := server.asyncCommitRuntime()
	discarded := runtime.takePendingForCommit("tenant-a")
	runtime.releaseBytes(discarded.Bytes)
	shutdownAsyncServer(t, server)
}

func TestHTTPCommitMergesPendingAsyncBufferIntoOneVersionWhenEnabled(t *testing.T) {
	objects := storage.NewMemoryStore()
	store := storage.NewTenantStore(objects, "test")
	server := &Server{
		Store: store,
		Mode:  "all",
		AsyncCommitConfig: AsyncCommitConfig{
			MaxDelay:      time.Hour,
			MaxRequests:   100,
			MaxMutations:  100,
			MaxBytes:      1 << 20,
			MergeOnCommit: true,
		},
	}
	handler := server.Handler()
	if response := serveJSON(handler, http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{
			{ID: "host:async", Kind: "host"},
			{ID: "host:shared", Kind: "host", Fields: graph.Fields{"state": "async"}},
		}},
	}); response.Code != http.StatusAccepted {
		t.Fatalf("async commit = %d body=%s", response.Code, response.Body.String())
	}
	direct := serveJSON(handler, http.MethodPost, "/v1/commits", "tenant-a", CommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{
			{ID: "host:direct", Kind: "host"},
			{ID: "host:shared", Kind: "host", Fields: graph.Fields{"state": "direct"}},
		}},
	})
	if direct.Code != http.StatusOK {
		t.Fatalf("direct commit = %d body=%s", direct.Code, direct.Body.String())
	}
	var result storage.CommitResult
	if err := json.Unmarshal(direct.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode direct result: %v", err)
	}
	if result.Version != 1 {
		t.Fatalf("merged version = %d, want 1", result.Version)
	}
	graphValue, manifest, err := store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("load merged graph: %v", err)
	}
	if manifest.Version != 1 {
		t.Fatalf("merged manifest version = %d, want 1", manifest.Version)
	}
	for _, id := range []string{"host:async", "host:direct", "host:shared"} {
		if _, ok := graphValue.GetEntity(id); !ok {
			t.Fatalf("entity %q missing from merged commit", id)
		}
	}
	shared, _ := graphValue.GetEntity("host:shared")
	if shared.Fields["state"] != "direct" {
		t.Fatalf("shared state = %v, want direct request to win within upserts", shared.Fields["state"])
	}
	commits, err := objects.List(context.Background(), "test/tenants/tenant-a/commits/")
	if err != nil {
		t.Fatalf("list commits: %v", err)
	}
	if len(commits) != 1 {
		t.Fatalf("commit objects = %#v, want one", commits)
	}
	server.asyncCommitRuntime().mu.Lock()
	totalBytes := server.asyncCommitRuntime().totalBytes
	server.asyncCommitRuntime().mu.Unlock()
	if totalBytes != 0 {
		t.Fatalf("global async buffer bytes after sync merge = %d, want 0", totalBytes)
	}
	shutdownAsyncServer(t, server)
	commits, err = objects.List(context.Background(), "test/tenants/tenant-a/commits/")
	if err != nil {
		t.Fatalf("list commits after shutdown: %v", err)
	}
	if len(commits) != 1 {
		t.Fatalf("commit objects after shutdown = %#v, want one", commits)
	}
}

func TestHTTPCommitMergeFailureRestoresPendingAsyncBuffer(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	server := &Server{
		Store: store,
		Mode:  "all",
		AsyncCommitConfig: AsyncCommitConfig{
			MaxDelay:      time.Hour,
			MaxRequests:   100,
			MaxMutations:  100,
			MaxBytes:      1 << 20,
			MergeOnCommit: true,
		},
	}
	handler := server.Handler()
	if response := serveJSON(handler, http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:async", Kind: "host"}}},
	}); response.Code != http.StatusAccepted {
		t.Fatalf("async commit = %d body=%s", response.Code, response.Body.String())
	}
	direct := serveJSON(handler, http.MethodPost, "/v1/commits", "tenant-a", CommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{Kind: "host"}}},
	})
	if direct.Code != http.StatusBadRequest {
		t.Fatalf("invalid direct commit = %d body=%s", direct.Code, direct.Body.String())
	}
	shutdownAsyncServer(t, server)
	waitForAsyncEntity(t, store, "tenant-a", "host:async")
	_, manifest, err := store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("load restored async commit: %v", err)
	}
	if manifest.Version != 1 {
		t.Fatalf("restored async version = %d, want 1", manifest.Version)
	}
}

func TestHTTPCommitMergeDoesNotRestoreBatchAfterPublishedCommitError(t *testing.T) {
	objects := &failFinalAsyncMergeIdempotencyStore{ObjectStore: storage.NewMemoryStore()}
	store := storage.NewTenantStore(objects, "test")
	server := &Server{
		Store: store,
		Mode:  "all",
		AsyncCommitConfig: AsyncCommitConfig{
			MaxDelay:      time.Hour,
			MaxRequests:   100,
			MaxMutations:  100,
			MaxBytes:      1 << 20,
			MergeOnCommit: true,
		},
	}
	handler := server.Handler()
	if response := serveJSON(handler, http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:async", Kind: "host"}}},
	}); response.Code != http.StatusAccepted {
		t.Fatalf("async commit = %d body=%s", response.Code, response.Body.String())
	}
	direct := serveJSON(handler, http.MethodPost, "/v1/commits", "tenant-a", CommitRequest{
		IdempotencyKey: "direct-finalization-failure",
		Mutations:      graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:direct", Kind: "host"}}},
	})
	if direct.Code != http.StatusInternalServerError {
		t.Fatalf("direct commit = %d body=%s, want published-commit error", direct.Code, direct.Body.String())
	}
	graphValue, manifest, err := store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("load published commit: %v", err)
	}
	if manifest.Version != 1 {
		t.Fatalf("published version = %d, want 1", manifest.Version)
	}
	for _, id := range []string{"host:async", "host:direct"} {
		if _, ok := graphValue.GetEntity(id); !ok {
			t.Fatalf("entity %q missing from published commit", id)
		}
	}
	shutdownAsyncServer(t, server)
	_, manifest, err = store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("load after shutdown: %v", err)
	}
	if manifest.Version != 1 {
		t.Fatalf("version after shutdown = %d, want no duplicate async commit", manifest.Version)
	}
}

func TestHTTPCommitIdempotentReplayDoesNotConsumeNewPendingAsyncBuffer(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	server := &Server{
		Store: store,
		Mode:  "all",
		AsyncCommitConfig: AsyncCommitConfig{
			MaxDelay:      time.Hour,
			MaxRequests:   100,
			MaxMutations:  100,
			MaxBytes:      1 << 20,
			MergeOnCommit: true,
		},
	}
	handler := server.Handler()
	if response := serveJSON(handler, http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:first-async", Kind: "host"}}},
	}); response.Code != http.StatusAccepted {
		t.Fatalf("first async commit = %d body=%s", response.Code, response.Body.String())
	}
	directRequest := CommitRequest{
		IdempotencyKey: "direct-1",
		Mutations:      graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:direct", Kind: "host"}}},
	}
	first := serveJSON(handler, http.MethodPost, "/v1/commits", "tenant-a", directRequest)
	if first.Code != http.StatusOK {
		t.Fatalf("first direct commit = %d body=%s", first.Code, first.Body.String())
	}
	if response := serveJSON(handler, http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:second-async", Kind: "host"}}},
	}); response.Code != http.StatusAccepted {
		t.Fatalf("second async commit = %d body=%s", response.Code, response.Body.String())
	}
	replay := serveJSON(handler, http.MethodPost, "/v1/commits", "tenant-a", directRequest)
	if replay.Code != http.StatusOK {
		t.Fatalf("replayed direct commit = %d body=%s", replay.Code, replay.Body.String())
	}
	var replayResult storage.CommitResult
	if err := json.Unmarshal(replay.Body.Bytes(), &replayResult); err != nil {
		t.Fatalf("decode replay: %v", err)
	}
	if !replayResult.IdempotentReplay || replayResult.Version != 1 {
		t.Fatalf("replay result = %#v, want version 1 idempotent replay", replayResult)
	}
	graphValue, manifest, err := store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("load before shutdown: %v", err)
	}
	if manifest.Version != 1 {
		t.Fatalf("version before shutdown = %d, want 1", manifest.Version)
	}
	if _, ok := graphValue.GetEntity("host:second-async"); ok {
		t.Fatal("idempotent replay unexpectedly consumed new pending async data")
	}
	shutdownAsyncServer(t, server)
	waitForAsyncEntity(t, store, "tenant-a", "host:second-async")
	_, manifest, err = store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("load after shutdown: %v", err)
	}
	if manifest.Version != 2 {
		t.Fatalf("version after shutdown = %d, want 2", manifest.Version)
	}
}

func TestHTTPAsyncCommitFlushesAtRequestThreshold(t *testing.T) {
	objects := storage.NewMemoryStore()
	store := storage.NewTenantStore(objects, "test")
	server := &Server{
		Store: store,
		Mode:  "all",
		AsyncCommitConfig: AsyncCommitConfig{
			MaxDelay:     time.Hour,
			MaxRequests:  2,
			MaxMutations: 100,
			MaxBytes:     1 << 20,
		},
	}
	handler := server.Handler()
	first := serveJSON(handler, http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}},
	})
	if first.Code != http.StatusAccepted || !strings.Contains(first.Body.String(), `"flush_triggered":false`) {
		t.Fatalf("first async commit = %d body=%s", first.Code, first.Body.String())
	}
	second := serveJSON(handler, http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}}},
	})
	if second.Code != http.StatusAccepted || !strings.Contains(second.Body.String(), `"flush_triggered":true`) {
		t.Fatalf("second async commit = %d body=%s", second.Code, second.Body.String())
	}

	waitForAsyncEntity(t, store, "tenant-a", "host:b")
	commits, err := objects.List(context.Background(), "test/tenants/tenant-a/commits/")
	if err != nil {
		t.Fatalf("list commits: %v", err)
	}
	if len(commits) != 1 {
		t.Fatalf("commit objects = %#v, want one merged commit", commits)
	}
	graphValue, manifest, err := store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("load tenant: %v", err)
	}
	if manifest.Version != 1 {
		t.Fatalf("manifest version = %d, want 1", manifest.Version)
	}
	for _, id := range []string{"host:a", "host:b"} {
		if _, ok := graphValue.GetEntity(id); !ok {
			t.Fatalf("entity %q missing after async flush", id)
		}
	}
	shutdownAsyncServer(t, server)
}

func TestHTTPAsyncCommitFlushesAtTimeThreshold(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	server := &Server{
		Store: store,
		Mode:  "all",
		AsyncCommitConfig: AsyncCommitConfig{
			MaxDelay:     20 * time.Millisecond,
			MaxRequests:  100,
			MaxMutations: 100,
			MaxBytes:     1 << 20,
		},
	}
	handler := server.Handler()
	response := serveJSON(handler, http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:timer", Kind: "host"}}},
	})
	if response.Code != http.StatusAccepted {
		t.Fatalf("async commit = %d body=%s", response.Code, response.Body.String())
	}
	waitForAsyncEntity(t, store, "tenant-a", "host:timer")
	shutdownAsyncServer(t, server)
}

func TestHTTPAsyncCommitBuffersAreTenantIsolated(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	server := &Server{
		Store: store,
		Mode:  "all",
		AsyncCommitConfig: AsyncCommitConfig{
			MaxDelay:     time.Hour,
			MaxRequests:  2,
			MaxMutations: 100,
			MaxBytes:     1 << 20,
		},
	}
	handler := server.Handler()
	for _, tenantID := range []string{"tenant-a", "tenant-b"} {
		response := serveJSON(handler, http.MethodPost, "/v1/async_commits", tenantID, AsyncCommitRequest{
			Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:first", Kind: "host"}}},
		})
		if response.Code != http.StatusAccepted {
			t.Fatalf("%s async commit = %d body=%s", tenantID, response.Code, response.Body.String())
		}
	}
	response := serveJSON(handler, http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:second", Kind: "host"}}},
	})
	if response.Code != http.StatusAccepted {
		t.Fatalf("tenant-a threshold commit = %d body=%s", response.Code, response.Body.String())
	}
	waitForAsyncEntity(t, store, "tenant-a", "host:second")
	if _, manifest, err := store.Load(context.Background(), "tenant-b"); err != nil || manifest.Version != 0 {
		t.Fatalf("tenant-b version before shutdown = %d err=%v, want 0", manifest.Version, err)
	}
	shutdownAsyncServer(t, server)
	waitForAsyncEntity(t, store, "tenant-b", "host:first")
}

func TestHTTPAsyncCommitShutdownFlushesPendingRequests(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	server := &Server{
		Store: store,
		Mode:  "all",
		AsyncCommitConfig: AsyncCommitConfig{
			MaxDelay:     time.Hour,
			MaxRequests:  100,
			MaxMutations: 100,
			MaxBytes:     1 << 20,
		},
	}
	handler := server.Handler()
	response := serveJSON(handler, http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:shutdown", Kind: "host"}}},
	})
	if response.Code != http.StatusAccepted {
		t.Fatalf("async commit = %d body=%s", response.Code, response.Body.String())
	}
	shutdownAsyncServer(t, server)
	waitForAsyncEntity(t, store, "tenant-a", "host:shutdown")
}

func TestHTTPAsyncCommitRecordsIntakeAndFlushMetrics(t *testing.T) {
	obs := observability.New(nil, 0)
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	server := &Server{
		Store:         store,
		Mode:          "all",
		Observability: obs,
		AsyncCommitConfig: AsyncCommitConfig{
			MaxDelay:     time.Hour,
			MaxRequests:  1,
			MaxMutations: 100,
			MaxBytes:     1 << 20,
		},
	}
	response := serveJSON(server.Handler(), http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{
			{ID: "host:a", Kind: "host"},
			{ID: "host:b", Kind: "host"},
		}},
	})
	if response.Code != http.StatusAccepted {
		t.Fatalf("async commit = %d body=%s", response.Code, response.Body.String())
	}
	waitForAsyncEntity(t, store, "tenant-a", "host:b")
	for _, want := range []string{
		`graphdb_write_requests_total{tenant="tenant-a",operation="async_commit",status="ok"} 1`,
		`graphdb_write_mutations_total{tenant="tenant-a",operation="async_commit"} 2`,
		`graphdb_write_requests_total{tenant="tenant-a",operation="async_commit_flush",status="ok"} 1`,
		`graphdb_write_mutations_total{tenant="tenant-a",operation="async_commit_flush"} 2`,
		`graphdb_write_batch_size_sum{tenant="tenant-a",operation="async_commit_flush"} 1`,
	} {
		waitForAsyncMetric(t, obs, want)
	}
	shutdownAsyncServer(t, server)
}

func TestHTTPAsyncCommitFlushTraceLinksIntakeAndStorage(t *testing.T) {
	recorder := installSpanRecorder(t)
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	server := &Server{
		Store: store,
		Mode:  "all",
		AsyncCommitConfig: AsyncCommitConfig{
			MaxDelay:     time.Hour,
			MaxRequests:  1,
			MaxMutations: 100,
			MaxBytes:     1 << 20,
		},
	}
	response := serveJSON(server.Handler(), http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{
			{ID: "host:a", Kind: "host"},
			{ID: "host:b", Kind: "host"},
		}},
	})
	if response.Code != http.StatusAccepted {
		t.Fatalf("async commit = %d body=%s", response.Code, response.Body.String())
	}
	waitForAsyncEntity(t, store, "tenant-a", "host:b")
	shutdownAsyncServer(t, server)

	spans := recorder.Ended()
	intake := requireRecordedSpan(t, spans, "graphdb.async_commit.http")
	assertSpanAttribute(t, intake, "graphdb.async_commit.relation_validation.enabled", true)
	assertSpanAttribute(t, intake, "graphdb.async_commit.relation_validation.required", false)
	assertSpanAttribute(t, intake, "graphdb.async_commit.relation_validation.skip_reason", "no_relation_mutations")
	requireRecordedSpan(t, spans, "graphdb.async_commit.measure_payload")
	requireRecordedSpan(t, spans, "graphdb.async_commit.enqueue")
	flush := requireRecordedSpan(t, spans, asyncCommitFlushSpanName)
	if flush.SpanKind() != trace.SpanKindConsumer {
		t.Fatalf("flush span kind = %v, want consumer", flush.SpanKind())
	}
	if flush.Parent().IsValid() {
		t.Fatalf("background flush parent = %s, want root span with request links", flush.Parent().SpanID())
	}
	if len(flush.Links()) != 1 || flush.Links()[0].SpanContext.SpanID() != intake.SpanContext().SpanID() {
		t.Fatalf("flush links = %#v, want intake span %s", flush.Links(), intake.SpanContext().SpanID())
	}
	assertSpanAttribute(t, flush, "graphdb.tenant", "tenant-a")
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.trigger", asyncCommitFlushTriggerMaxRequests)
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.attempt", int64(1))
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.requests", int64(1))
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.mutations", int64(2))
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.effective_requests", int64(1))
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.effective_mutations", int64(2))
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.duplicate_mutations", int64(0))
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.trace_links", int64(1))
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.result", asyncCommitFlushResultOK)
	assertSpanAttribute(t, flush, "graphdb.commit.version", int64(1))

	admission := requireRecordedSpan(t, spans, asyncCommitFlushSpanName+".write_admission.acquire")
	if admission.Parent().SpanID() != flush.SpanContext().SpanID() {
		t.Fatalf("admission parent = %s, want flush span %s", admission.Parent().SpanID(), flush.SpanContext().SpanID())
	}
	assertSpanAttribute(t, admission, "graphdb.write_admission.result", "accepted")
	storageCommit := requireRecordedSpan(t, spans, "graphdb.storage.commit")
	if storageCommit.Parent().SpanID() != flush.SpanContext().SpanID() {
		t.Fatalf("storage commit parent = %s, want flush span %s", storageCommit.Parent().SpanID(), flush.SpanContext().SpanID())
	}
}

func TestHTTPAsyncCommitFlushTraceReportsCoalescedMutations(t *testing.T) {
	recorder := installSpanRecorder(t)
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	server := &Server{
		Store: store,
		Mode:  "all",
		AsyncCommitConfig: AsyncCommitConfig{
			MaxDelay:     time.Hour,
			MaxRequests:  2,
			MaxMutations: 100,
			MaxBytes:     1 << 20,
		},
	}
	handler := server.Handler()
	entityA := AsyncCommitRequest{Mutations: graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
	}}
	for index := 0; index < 2; index++ {
		response := serveJSON(handler, http.MethodPost, "/v1/async_commits", "tenant-a", entityA)
		if response.Code != http.StatusAccepted {
			t.Fatalf("async commit %d = %d body=%s", index, response.Code, response.Body.String())
		}
		if index == 1 {
			var result AsyncCommitResult
			if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
				t.Fatalf("decode duplicate response: %v", err)
			}
			if result.FlushTriggered || result.BufferedEffectiveRequests != 1 ||
				result.BufferedEffectiveMutations != 1 || result.BufferedDuplicateMutations != 1 {
				t.Fatalf("duplicate response = %#v", result)
			}
		}
	}
	response := serveJSON(handler, http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}}},
	})
	if response.Code != http.StatusAccepted {
		t.Fatalf("second effective async commit = %d body=%s", response.Code, response.Body.String())
	}
	waitForAsyncEntity(t, store, "tenant-a", "host:b")
	shutdownAsyncServer(t, server)

	flush := requireRecordedSpan(t, recorder.Ended(), asyncCommitFlushSpanName)
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.requests", int64(3))
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.mutations", int64(3))
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.effective_requests", int64(2))
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.effective_mutations", int64(2))
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.duplicate_mutations", int64(1))
}

func TestHTTPAsyncCommitCompactsLongCommitTailBeforeDroppingBatch(t *testing.T) {
	recorder := installSpanRecorder(t)
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	for _, id := range []string{"host:a", "host:b"} {
		if _, err := store.Commit(context.Background(), "tenant-a", graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: id, Kind: "host"}},
		}, storage.CommitOptions{}); err != nil {
			t.Fatalf("seed %s: %v", id, err)
		}
	}
	store.Backpressure = storage.NewWritePressure(storage.BackpressureConfig{MaxCommitTail: 1})
	server := &Server{
		Store: store,
		Mode:  "all",
		AsyncCommitConfig: AsyncCommitConfig{
			MaxDelay:     time.Hour,
			MaxRequests:  1,
			MaxMutations: 100,
			MaxBytes:     1 << 20,
			MaxRetries:   0,
		},
	}
	response := serveJSON(server.Handler(), http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:c", Kind: "host"}}},
	})
	if response.Code != http.StatusAccepted {
		t.Fatalf("async commit = %d body=%s", response.Code, response.Body.String())
	}
	waitForAsyncEntity(t, store, "tenant-a", "host:c")
	shutdownAsyncServer(t, server)

	manifest, err := store.CurrentManifest(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("current manifest: %v", err)
	}
	if manifest.Version != 3 || manifest.SnapshotVersion != 2 || storage.ManifestCommitTailLength(manifest) != 1 {
		t.Fatalf("manifest after tail recovery = %#v", manifest)
	}
	flush := requireRecordedSpan(t, recorder.Ended(), asyncCommitFlushSpanName)
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.result", asyncCommitFlushResultOK)
	recovery := requireRecordedSpan(t, recorder.Ended(), asyncCommitFlushSpanName+".compact_commit_tail")
	assertSpanAttribute(t, recovery, "graphdb.async_commit.commit_tail.recovery", "compacted")
	assertSpanAttribute(t, recovery, "graphdb.async_commit.commit_tail.after", int64(0))
}

func TestHTTPCommitMergedAsyncFlushTraceLinksBothWritePaths(t *testing.T) {
	recorder := installSpanRecorder(t)
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	server := &Server{
		Store: store,
		Mode:  "all",
		AsyncCommitConfig: AsyncCommitConfig{
			MaxDelay:      time.Hour,
			MaxRequests:   100,
			MaxMutations:  100,
			MaxBytes:      1 << 20,
			MergeOnCommit: true,
		},
	}
	handler := server.Handler()
	asyncResponse := serveJSON(handler, http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:async", Kind: "host"}}},
	})
	if asyncResponse.Code != http.StatusAccepted {
		t.Fatalf("async commit = %d body=%s", asyncResponse.Code, asyncResponse.Body.String())
	}
	directResponse := serveJSON(handler, http.MethodPost, "/v1/commits", "tenant-a", CommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:direct", Kind: "host"}}},
	})
	if directResponse.Code != http.StatusOK {
		t.Fatalf("direct commit = %d body=%s", directResponse.Code, directResponse.Body.String())
	}
	shutdownAsyncServer(t, server)

	spans := recorder.Ended()
	intake := requireRecordedSpan(t, spans, "graphdb.async_commit.http")
	flush := requireRecordedSpan(t, spans, asyncCommitFlushSpanName)
	storeCommit := requireRecordedSpan(t, spans, "graphdb.commit.store_commit")
	if flush.Parent().SpanID() != storeCommit.SpanContext().SpanID() {
		t.Fatalf("merged flush parent = %s, want direct store span %s", flush.Parent().SpanID(), storeCommit.SpanContext().SpanID())
	}
	if len(flush.Links()) != 1 || flush.Links()[0].SpanContext.SpanID() != intake.SpanContext().SpanID() {
		t.Fatalf("merged flush links = %#v, want intake span %s", flush.Links(), intake.SpanContext().SpanID())
	}
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.trigger", asyncCommitFlushTriggerSyncCommit)
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.result", asyncCommitFlushResultOK)
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.requests", int64(1))
	assertSpanAttribute(t, flush, "graphdb.commit.version", int64(1))
}

func TestHTTPAsyncCommitRetryEmitsAttemptSpans(t *testing.T) {
	recorder := installSpanRecorder(t)
	objects := &failFirstAsyncCommitWriteStore{ObjectStore: storage.NewMemoryStore()}
	store := storage.NewTenantStore(objects, "test")
	store.MaxRetries = 1
	server := &Server{
		Store: store,
		Mode:  "all",
		AsyncCommitConfig: AsyncCommitConfig{
			MaxDelay:     time.Hour,
			MaxRequests:  1,
			MaxMutations: 100,
			MaxBytes:     1 << 20,
			MaxRetries:   1,
			RetryDelay:   10 * time.Millisecond,
		},
	}
	response := serveJSON(server.Handler(), http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:retry-trace", Kind: "host"}}},
	})
	if response.Code != http.StatusAccepted {
		t.Fatalf("async commit = %d body=%s", response.Code, response.Body.String())
	}
	waitForAsyncEntity(t, store, "tenant-a", "host:retry-trace")
	shutdownAsyncServer(t, server)

	attempts := map[int64]sdktrace.ReadOnlySpan{}
	for _, span := range recorder.Ended() {
		if span.Name() != asyncCommitFlushSpanName {
			continue
		}
		attempt, ok := recordedInt64SpanAttribute(span, "graphdb.async_commit.flush.attempt")
		if ok {
			attempts[attempt] = span
		}
	}
	if len(attempts) != 2 {
		t.Fatalf("flush attempts = %v, want attempts 1 and 2", attempts)
	}
	first := attempts[1]
	assertSpanAttribute(t, first, "graphdb.async_commit.flush.trigger", asyncCommitFlushTriggerMaxRequests)
	assertSpanAttribute(t, first, "graphdb.async_commit.flush.result", asyncCommitFlushResultError)
	assertSpanAttribute(t, first, "graphdb.async_commit.flush.retry_count", int64(0))
	assertSpanAttribute(t, first, "graphdb.async_commit.flush.max_retries", int64(1))
	assertSpanAttribute(t, first, "graphdb.async_commit.flush.final_attempt", false)
	if first.Status().Code != codes.Error {
		t.Fatalf("first flush status = %v, want error", first.Status().Code)
	}
	second := attempts[2]
	assertSpanAttribute(t, second, "graphdb.async_commit.flush.trigger", asyncCommitFlushTriggerRetry)
	assertSpanAttribute(t, second, "graphdb.async_commit.flush.result", asyncCommitFlushResultOK)
	assertSpanAttribute(t, second, "graphdb.async_commit.flush.retry_count", int64(1))
	assertSpanAttribute(t, second, "graphdb.async_commit.flush.final_attempt", true)
	assertSpanAttribute(t, second, "graphdb.commit.version", int64(1))
	if len(first.Links()) != 1 || len(second.Links()) != 1 ||
		first.Links()[0].SpanContext.SpanID() != second.Links()[0].SpanContext.SpanID() {
		t.Fatalf("retry links differ: first=%#v second=%#v", first.Links(), second.Links())
	}
}

func TestHTTPAsyncCommitZeroRetriesMarksDroppedSpan(t *testing.T) {
	recorder := installSpanRecorder(t)
	objects := &failFirstAsyncCommitWriteStore{ObjectStore: storage.NewMemoryStore()}
	store := storage.NewTenantStore(objects, "test")
	store.MaxRetries = 1
	server := &Server{
		Store: store,
		Mode:  "all",
		AsyncCommitConfig: AsyncCommitConfig{
			MaxDelay:     time.Hour,
			MaxRequests:  1,
			MaxMutations: 100,
			MaxBytes:     1 << 20,
			MaxRetries:   0,
		},
	}
	response := serveJSON(server.Handler(), http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:dropped", Kind: "host"}}},
	})
	if response.Code != http.StatusAccepted {
		t.Fatalf("async commit = %d body=%s", response.Code, response.Body.String())
	}
	shutdownAsyncServer(t, server)

	flush := requireRecordedSpan(t, recorder.Ended(), asyncCommitFlushSpanName)
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.attempt", int64(1))
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.retry_count", int64(0))
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.max_retries", int64(0))
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.final_attempt", true)
	assertSpanAttribute(t, flush, "graphdb.async_commit.flush.result", asyncCommitFlushResultDropped)
	if flush.Status().Code != codes.Error {
		t.Fatalf("dropped flush status = %v, want error", flush.Status().Code)
	}
	graphValue, manifest, err := store.Load(context.Background(), "tenant-a")
	if err != nil {
		t.Fatalf("load after dropped flush: %v", err)
	}
	if manifest.Version != 0 {
		t.Fatalf("version after dropped flush = %d, want 0", manifest.Version)
	}
	if _, ok := graphValue.GetEntity("host:dropped"); ok {
		t.Fatal("dropped async mutation was unexpectedly persisted")
	}
}

func TestHTTPAsyncCommitDisabledInReaderMode(t *testing.T) {
	server := &Server{Store: storage.NewTenantStore(storage.NewMemoryStore(), "test"), Mode: "reader"}
	response := serveJSON(server.Handler(), http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{})
	if response.Code != http.StatusMethodNotAllowed {
		t.Fatalf("reader async commit = %d body=%s", response.Code, response.Body.String())
	}
	shutdownAsyncServer(t, server)
}

func TestHTTPAsyncCommitRejectsRequestThatCannotFitGlobalBuffer(t *testing.T) {
	server := &Server{
		Store: storage.NewTenantStore(storage.NewMemoryStore(), "test"),
		Mode:  "all",
		AsyncCommitConfig: AsyncCommitConfig{
			MaxDelay:      time.Hour,
			MaxRequests:   100,
			MaxMutations:  100,
			MaxBytes:      1 << 20,
			TotalMaxBytes: 1,
		},
	}
	response := serveJSON(server.Handler(), http.MethodPost, "/v1/async_commits", "tenant-a", AsyncCommitRequest{
		Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:too-large", Kind: "host"}}},
	})
	if response.Code != http.StatusServiceUnavailable || !strings.Contains(response.Body.String(), errAsyncCommitBufferCapacity.Error()) {
		t.Fatalf("oversized async commit = %d body=%s", response.Code, response.Body.String())
	}
	shutdownAsyncServer(t, server)
}

func TestAsyncCommitBufferEvictsOldestTenantPendingBatch(t *testing.T) {
	persisted := make(chan asyncCommitBatch, 1)
	evicted := make(chan asyncCommitEviction, 1)
	buffer := newAsyncCommitBuffer(AsyncCommitConfig{
		MaxDelay:      time.Hour,
		MaxRequests:   100,
		MaxMutations:  100,
		MaxBytes:      1 << 20,
		TotalMaxBytes: 150,
	}, func(_ context.Context, _ string, batch asyncCommitBatch) error {
		persisted <- batch
		return nil
	})
	buffer.evict = func(_ context.Context, tenantID string, batch asyncCommitBatch) {
		evicted <- asyncCommitEviction{tenantID: tenantID, batch: batch}
	}
	if _, err := buffer.Enqueue("tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:oldest", Kind: "host"}},
	}, 1, 100); err != nil {
		t.Fatalf("enqueue oldest: %v", err)
	}
	time.Sleep(time.Millisecond)
	if _, err := buffer.Enqueue("tenant-b", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:newest", Kind: "host"}},
	}, 1, 80); err != nil {
		t.Fatalf("enqueue newest: %v", err)
	}
	select {
	case eviction := <-evicted:
		if eviction.tenantID != "tenant-a" || eviction.batch.Requests != 1 || eviction.batch.Bytes != 100 {
			t.Fatalf("eviction = %#v, want oldest tenant-a batch", eviction)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for global buffer eviction")
	}
	buffer.mu.Lock()
	if buffer.totalBytes != 80 {
		t.Fatalf("total bytes = %d, want 80", buffer.totalBytes)
	}
	if _, ok := buffer.tenants["tenant-a"]; ok {
		t.Fatal("evicted tenant-a buffer is still present")
	}
	buffer.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := buffer.Close(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}
	select {
	case batch := <-persisted:
		if batch.Requests != 1 || batch.Bytes != 80 || batch.Mutations.UpsertEntities[0].ID != "host:newest" {
			t.Fatalf("persisted batch = %#v, want tenant-b batch", batch)
		}
	default:
		t.Fatal("remaining tenant batch was not flushed on close")
	}
	buffer.mu.Lock()
	totalBytes := buffer.totalBytes
	buffer.mu.Unlock()
	if totalBytes != 0 {
		t.Fatalf("total bytes after close = %d, want 0", totalBytes)
	}
}

func TestAsyncCommitBufferRejectsWhenCapacityIsHeldByInFlightBatch(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	buffer := newAsyncCommitBuffer(AsyncCommitConfig{
		MaxDelay:      time.Hour,
		MaxRequests:   1,
		MaxMutations:  100,
		MaxBytes:      1 << 20,
		TotalMaxBytes: 100,
		FlushTimeout:  time.Second,
	}, func(_ context.Context, _ string, _ asyncCommitBatch) error {
		close(started)
		<-release
		return nil
	})
	if _, err := buffer.Enqueue("tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:in-flight", Kind: "host"}},
	}, 1, 80); err != nil {
		t.Fatalf("enqueue in-flight: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for in-flight flush")
	}
	if _, err := buffer.Enqueue("tenant-b", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:rejected", Kind: "host"}},
	}, 1, 30); !errors.Is(err, errAsyncCommitBufferCapacity) {
		t.Fatalf("enqueue while capacity is in-flight err = %v, want capacity error", err)
	}
	close(release)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := buffer.Close(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestAsyncCommitBufferCountsDetachedSyncMergeBatchUntilConsumed(t *testing.T) {
	buffer := newAsyncCommitBuffer(AsyncCommitConfig{
		MaxDelay:      time.Hour,
		MaxRequests:   100,
		MaxMutations:  100,
		MaxBytes:      1 << 20,
		TotalMaxBytes: 100,
	}, func(_ context.Context, _ string, _ asyncCommitBatch) error {
		return nil
	})
	if _, err := buffer.Enqueue("tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:detached", Kind: "host"}},
	}, 1, 80); err != nil {
		t.Fatalf("enqueue detached batch: %v", err)
	}
	detached := buffer.takePendingForCommit("tenant-a")
	if detached.Requests != 1 {
		t.Fatalf("detached batch = %#v", detached)
	}
	if _, err := buffer.Enqueue("tenant-b", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:blocked", Kind: "host"}},
	}, 1, 30); !errors.Is(err, errAsyncCommitBufferCapacity) {
		t.Fatalf("enqueue while sync merge owns capacity err = %v, want capacity error", err)
	}
	buffer.consumeDetachedBatch(detached)
	if _, err := buffer.Enqueue("tenant-b", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:accepted", Kind: "host"}},
	}, 1, 30); err != nil {
		t.Fatalf("enqueue after consuming detached batch: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := buffer.Close(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestAsyncCommitBufferRetriesFailedFlushWithoutDroppingBatch(t *testing.T) {
	var mu sync.Mutex
	attempts := 0
	persisted := make(chan asyncCommitBatch, 1)
	buffer := newAsyncCommitBuffer(AsyncCommitConfig{
		MaxDelay:     time.Hour,
		MaxRequests:  1,
		MaxMutations: 100,
		MaxBytes:     1 << 20,
		MaxRetries:   1,
		RetryDelay:   10 * time.Millisecond,
		FlushTimeout: time.Second,
	}, func(_ context.Context, _ string, batch asyncCommitBatch) error {
		mu.Lock()
		defer mu.Unlock()
		attempts++
		if attempts == 1 {
			return errors.New("temporary failure")
		}
		persisted <- batch
		return nil
	})
	mutations := graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:retry", Kind: "host"}}}
	if _, err := buffer.Enqueue("tenant-a", mutations, 1, 100); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	select {
	case batch := <-persisted:
		if batch.Requests != 1 || batch.MutationsCount != 1 || len(batch.Mutations.UpsertEntities) != 1 {
			t.Fatalf("persisted batch = %#v", batch)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for async retry")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := buffer.Close(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestAsyncCommitBufferDropsAfterConfiguredRetries(t *testing.T) {
	for _, maxRetries := range []int{0, 2} {
		t.Run(fmt.Sprintf("max-retries-%d", maxRetries), func(t *testing.T) {
			var mu sync.Mutex
			attempts := 0
			dropped := make(chan asyncCommitBatch, 1)
			buffer := newAsyncCommitBuffer(AsyncCommitConfig{
				MaxDelay:     time.Hour,
				MaxRequests:  1,
				MaxMutations: 100,
				MaxBytes:     1 << 20,
				MaxRetries:   maxRetries,
				RetryDelay:   5 * time.Millisecond,
				FlushTimeout: time.Second,
			}, func(_ context.Context, _ string, _ asyncCommitBatch) error {
				mu.Lock()
				attempts++
				mu.Unlock()
				return errors.New("permanent failure")
			})
			buffer.drop = func(_ context.Context, _ string, batch asyncCommitBatch, _ error) {
				dropped <- batch
			}
			if _, err := buffer.Enqueue("tenant-a", graph.Mutations{
				UpsertEntities: []graph.Entity{{ID: "host:drop", Kind: "host"}},
			}, 1, 100); err != nil {
				t.Fatalf("enqueue: %v", err)
			}
			var droppedBatch asyncCommitBatch
			select {
			case droppedBatch = <-dropped:
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for retry exhaustion")
			}
			if droppedBatch.FlushAttempt != maxRetries+1 || droppedBatch.MaxRetries != maxRetries || !droppedBatch.DropOnFailure {
				t.Fatalf("dropped batch = %#v", droppedBatch)
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := buffer.Close(ctx); err != nil {
				t.Fatalf("close: %v", err)
			}
			mu.Lock()
			gotAttempts := attempts
			mu.Unlock()
			if gotAttempts != maxRetries+1 {
				t.Fatalf("attempts = %d, want %d", gotAttempts, maxRetries+1)
			}
		})
	}
}

func TestAsyncCommitBufferDropDoesNotDiscardNewerPendingRequests(t *testing.T) {
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	dropped := make(chan asyncCommitBatch, 1)
	persisted := make(chan asyncCommitBatch, 1)
	var mu sync.Mutex
	attempts := 0
	buffer := newAsyncCommitBuffer(AsyncCommitConfig{
		MaxDelay:     time.Hour,
		MaxRequests:  1,
		MaxMutations: 100,
		MaxBytes:     1 << 20,
		MaxRetries:   0,
		FlushTimeout: time.Second,
	}, func(_ context.Context, _ string, batch asyncCommitBatch) error {
		mu.Lock()
		attempts++
		attempt := attempts
		mu.Unlock()
		if attempt == 1 {
			close(firstStarted)
			<-releaseFirst
			return errors.New("first batch failed")
		}
		persisted <- batch
		return nil
	})
	buffer.drop = func(_ context.Context, _ string, batch asyncCommitBatch, _ error) {
		dropped <- batch
	}
	if _, err := buffer.Enqueue("tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:first", Kind: "host"}},
	}, 1, 100); err != nil {
		t.Fatalf("enqueue first: %v", err)
	}
	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first flush")
	}
	if _, err := buffer.Enqueue("tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:second", Kind: "host"}},
	}, 1, 100); err != nil {
		t.Fatalf("enqueue second: %v", err)
	}
	close(releaseFirst)

	select {
	case batch := <-dropped:
		if len(batch.Mutations.UpsertEntities) != 1 || batch.Mutations.UpsertEntities[0].ID != "host:first" {
			t.Fatalf("dropped batch = %#v, want only first request", batch)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first batch drop")
	}
	select {
	case batch := <-persisted:
		if len(batch.Mutations.UpsertEntities) != 1 || batch.Mutations.UpsertEntities[0].ID != "host:second" {
			t.Fatalf("persisted batch = %#v, want only newer request", batch)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for newer pending batch")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := buffer.Close(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestAsyncCommitBufferCloseStopsAfterRetryLimitAndReportsDrop(t *testing.T) {
	var mu sync.Mutex
	attempts := 0
	dropped := make(chan asyncCommitBatch, 1)
	buffer := newAsyncCommitBuffer(AsyncCommitConfig{
		MaxDelay:     time.Hour,
		MaxRequests:  100,
		MaxMutations: 100,
		MaxBytes:     1 << 20,
		MaxRetries:   1,
		RetryDelay:   time.Millisecond,
		FlushTimeout: time.Second,
	}, func(_ context.Context, _ string, _ asyncCommitBatch) error {
		mu.Lock()
		attempts++
		mu.Unlock()
		return errors.New("shutdown flush failure")
	})
	buffer.drop = func(_ context.Context, _ string, batch asyncCommitBatch, _ error) {
		dropped <- batch
	}
	if _, err := buffer.Enqueue("tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:shutdown-drop", Kind: "host"}},
	}, 1, 100); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := buffer.Close(ctx)
	if err == nil || !strings.Contains(err.Error(), `flush tenant "tenant-a"`) {
		t.Fatalf("close err = %v, want dropped flush error", err)
	}
	select {
	case batch := <-dropped:
		if batch.FlushAttempt != 2 || batch.MaxRetries != 1 || !batch.DropOnFailure {
			t.Fatalf("dropped shutdown batch = %#v", batch)
		}
	default:
		t.Fatal("shutdown drop callback was not called")
	}
	mu.Lock()
	gotAttempts := attempts
	mu.Unlock()
	if gotAttempts != 2 {
		t.Fatalf("shutdown attempts = %d, want 2", gotAttempts)
	}
}

func TestAsyncCommitBufferFlushesAtMutationAndByteThresholds(t *testing.T) {
	tests := []struct {
		name          string
		config        AsyncCommitConfig
		mutationCount int
		payloadBytes  int64
	}{
		{
			name: "mutations",
			config: AsyncCommitConfig{
				MaxDelay: time.Hour, MaxRequests: 100, MaxMutations: 2, MaxBytes: 1 << 20,
			},
			mutationCount: 2,
			payloadBytes:  100,
		},
		{
			name: "bytes",
			config: AsyncCommitConfig{
				MaxDelay: time.Hour, MaxRequests: 100, MaxMutations: 100, MaxBytes: 10,
			},
			mutationCount: 1,
			payloadBytes:  11,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			persisted := make(chan asyncCommitBatch, 1)
			buffer := newAsyncCommitBuffer(test.config, func(_ context.Context, _ string, batch asyncCommitBatch) error {
				persisted <- batch
				return nil
			})
			result, err := buffer.Enqueue("tenant-a", graph.Mutations{
				UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}},
			}, test.mutationCount, test.payloadBytes)
			if err != nil {
				t.Fatalf("enqueue: %v", err)
			}
			if !result.FlushTriggered {
				t.Fatalf("result = %#v, want threshold-triggered flush", result)
			}
			select {
			case <-persisted:
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for threshold flush")
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := buffer.Close(ctx); err != nil {
				t.Fatalf("close: %v", err)
			}
		})
	}
}

func TestAsyncCommitBufferCoalescesExactUpserts(t *testing.T) {
	buffer := newAsyncCommitBuffer(AsyncCommitConfig{
		MaxDelay:     time.Hour,
		MaxRequests:  100,
		MaxMutations: 100,
		MaxBytes:     1 << 20,
	}, func(_ context.Context, _ string, _ asyncCommitBatch) error {
		return nil
	})
	mutations := graph.Mutations{
		UpsertCITypes: []graph.CIType{{Name: "host", DisplayName: "Host"}},
		UpsertRelationTypes: []graph.RelationType{{
			Name: "runs_on", FromKind: "service", ToKind: "host", Directed: true,
		}},
		UpsertEntities: []graph.Entity{{
			ID: "host:a", Kind: "host", Fields: graph.Fields{"name": "a"},
		}},
		UpsertEdges: []graph.Edge{{
			ID: "edge:a", Type: "runs_on", From: "service:a", To: "host:a",
		}},
	}
	first, err := buffer.Enqueue("tenant-a", mutations, 4, 400)
	if err != nil {
		t.Fatalf("enqueue first: %v", err)
	}
	second, err := buffer.Enqueue("tenant-a", mutations, 4, 400)
	if err != nil {
		t.Fatalf("enqueue duplicate: %v", err)
	}
	if first.BufferedEffectiveMutations != 4 || first.BufferedDuplicateMutations != 0 {
		t.Fatalf("first result = %#v", first)
	}
	if second.BufferedRequests != 2 || second.BufferedMutations != 8 ||
		second.BufferedEffectiveRequests != 1 || second.BufferedEffectiveMutations != 4 ||
		second.BufferedDuplicateMutations != 4 || second.BufferedBytes != 400 {
		t.Fatalf("duplicate result = %#v", second)
	}

	batch := buffer.takePendingForCommit("tenant-a")
	buffer.consumeDetachedBatch(batch)
	if batch.Requests != 2 || batch.MutationsCount != 8 || batch.EffectiveRequests != 1 ||
		batch.EffectiveMutations != 4 || batch.DuplicateMutations != 4 {
		t.Fatalf("coalesced batch counters = %#v", batch)
	}
	if len(batch.Mutations.UpsertCITypes) != 1 || len(batch.Mutations.UpsertRelationTypes) != 1 ||
		len(batch.Mutations.UpsertEntities) != 1 || len(batch.Mutations.UpsertEdges) != 1 {
		t.Fatalf("coalesced mutations = %#v", batch.Mutations)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := buffer.Close(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestAsyncCommitBufferPreservesChangedUpdatesToSameEntity(t *testing.T) {
	buffer := newAsyncCommitBuffer(AsyncCommitConfig{
		MaxDelay:     time.Hour,
		MaxRequests:  100,
		MaxMutations: 100,
		MaxBytes:     1 << 20,
	}, func(_ context.Context, _ string, _ asyncCommitBatch) error {
		return nil
	})
	for _, name := range []string{"first", "second", "first"} {
		_, err := buffer.Enqueue("tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{
			ID: "host:a", Kind: "host", Fields: graph.Fields{"name": name},
		}}}, 1, 100)
		if err != nil {
			t.Fatalf("enqueue %q: %v", name, err)
		}
	}
	batch := buffer.takePendingForCommit("tenant-a")
	buffer.consumeDetachedBatch(batch)
	if len(batch.Mutations.UpsertEntities) != 3 || batch.EffectiveMutations != 3 || batch.DuplicateMutations != 0 {
		t.Fatalf("changed updates were coalesced: %#v", batch)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := buffer.Close(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestAsyncCommitBufferThresholdsUseEffectiveWork(t *testing.T) {
	persisted := make(chan asyncCommitBatch, 1)
	buffer := newAsyncCommitBuffer(AsyncCommitConfig{
		MaxDelay:     time.Hour,
		MaxRequests:  2,
		MaxMutations: 2,
		MaxBytes:     1 << 20,
	}, func(_ context.Context, _ string, batch asyncCommitBatch) error {
		persisted <- batch
		return nil
	})
	entityA := graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}
	if result, err := buffer.Enqueue("tenant-a", entityA, 1, 100); err != nil || result.FlushTriggered {
		t.Fatalf("enqueue first = result:%#v err:%v", result, err)
	}
	if result, err := buffer.Enqueue("tenant-a", entityA, 1, 100); err != nil || result.FlushTriggered {
		t.Fatalf("enqueue duplicate = result:%#v err:%v", result, err)
	}
	select {
	case batch := <-persisted:
		t.Fatalf("duplicate request triggered flush: %#v", batch)
	default:
	}
	result, err := buffer.Enqueue("tenant-a", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:b", Kind: "host"}},
	}, 1, 100)
	if err != nil || !result.FlushTriggered {
		t.Fatalf("enqueue second effective mutation = result:%#v err:%v", result, err)
	}
	select {
	case batch := <-persisted:
		if batch.Requests != 3 || batch.MutationsCount != 3 || batch.EffectiveRequests != 2 ||
			batch.EffectiveMutations != 2 || batch.DuplicateMutations != 1 || batch.Bytes != 200 ||
			len(batch.Mutations.UpsertEntities) != 2 {
			t.Fatalf("persisted coalesced batch = %#v", batch)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for effective threshold flush")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := buffer.Close(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestAsyncCommitBufferRetryCoalescesPendingDuplicates(t *testing.T) {
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	persisted := make(chan asyncCommitBatch, 1)
	var mu sync.Mutex
	attempts := 0
	buffer := newAsyncCommitBuffer(AsyncCommitConfig{
		MaxDelay:     time.Hour,
		MaxRequests:  1,
		MaxMutations: 100,
		MaxBytes:     1 << 20,
		MaxRetries:   1,
		RetryDelay:   time.Millisecond,
		FlushTimeout: time.Second,
	}, func(_ context.Context, _ string, batch asyncCommitBatch) error {
		mu.Lock()
		attempts++
		attempt := attempts
		mu.Unlock()
		if attempt == 1 {
			close(firstStarted)
			<-releaseFirst
			return errors.New("temporary failure")
		}
		persisted <- batch
		return nil
	})
	mutations := graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}}
	if _, err := buffer.Enqueue("tenant-a", mutations, 1, 100); err != nil {
		t.Fatalf("enqueue first: %v", err)
	}
	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first flush")
	}
	if _, err := buffer.Enqueue("tenant-a", mutations, 1, 100); err != nil {
		t.Fatalf("enqueue pending duplicate: %v", err)
	}
	close(releaseFirst)
	select {
	case batch := <-persisted:
		if batch.Requests != 2 || batch.MutationsCount != 2 || batch.EffectiveRequests != 1 ||
			batch.EffectiveMutations != 1 || batch.DuplicateMutations != 1 ||
			len(batch.Mutations.UpsertEntities) != 1 {
			t.Fatalf("retried batch = %#v", batch)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for coalesced retry")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := buffer.Close(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestAsyncCommitBufferConcurrentEnqueueDoesNotLoseMutations(t *testing.T) {
	const requestCount = 100
	persisted := make(chan asyncCommitBatch, 1)
	buffer := newAsyncCommitBuffer(AsyncCommitConfig{
		MaxDelay:     time.Hour,
		MaxRequests:  requestCount,
		MaxMutations: requestCount + 1,
		MaxBytes:     1 << 20,
	}, func(_ context.Context, _ string, batch asyncCommitBatch) error {
		persisted <- batch
		return nil
	})
	var group sync.WaitGroup
	for i := 0; i < requestCount; i++ {
		group.Add(1)
		go func(index int) {
			defer group.Done()
			mutations := graph.Mutations{UpsertEntities: []graph.Entity{{
				ID: fmt.Sprintf("host:%03d", index), Kind: "host",
			}}}
			if _, err := buffer.Enqueue("tenant-a", mutations, 1, 100); err != nil {
				t.Errorf("enqueue %d: %v", index, err)
			}
		}(i)
	}
	group.Wait()
	select {
	case batch := <-persisted:
		if batch.Requests != requestCount || batch.MutationsCount != requestCount || len(batch.Mutations.UpsertEntities) != requestCount {
			t.Fatalf("persisted batch = requests:%d mutations:%d entities:%d", batch.Requests, batch.MutationsCount, len(batch.Mutations.UpsertEntities))
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for concurrent flush")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := buffer.Close(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func waitForAsyncEntity(t *testing.T, store *storage.TenantStore, tenantID string, entityID string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		graphValue, _, err := store.Load(context.Background(), tenantID)
		if err == nil {
			if _, ok := graphValue.GetEntity(entityID); ok {
				return
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("entity %q was not persisted for tenant %q", entityID, tenantID)
}

func waitForAsyncMetric(t *testing.T, obs *observability.Observability, wanted string) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(string(obs.Metrics.SnapshotPrometheus()), wanted) {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("metrics missing %q in:\n%s", wanted, obs.Metrics.SnapshotPrometheus())
}

type failFinalAsyncMergeIdempotencyStore struct {
	storage.ObjectStore
	mu    sync.Mutex
	count int
}

func (s *failFinalAsyncMergeIdempotencyStore) PutConditional(ctx context.Context, key string, data []byte, condition storage.PutCondition) (storage.ObjectMeta, error) {
	if strings.Contains(key, "/idempotency/commits/") {
		s.mu.Lock()
		s.count++
		fail := s.count == 3
		s.mu.Unlock()
		if fail {
			return storage.ObjectMeta{Key: key}, errors.New("injected idempotency finalization failure")
		}
	}
	return s.ObjectStore.PutConditional(ctx, key, data, condition)
}

type failFirstAsyncCommitWriteStore struct {
	storage.ObjectStore
	mu     sync.Mutex
	failed bool
}

func (s *failFirstAsyncCommitWriteStore) PutConditional(ctx context.Context, key string, data []byte, condition storage.PutCondition) (storage.ObjectMeta, error) {
	if strings.Contains(key, "/commits/") && !strings.Contains(key, "/commits/segments/") {
		s.mu.Lock()
		fail := !s.failed
		s.failed = true
		s.mu.Unlock()
		if fail {
			return storage.ObjectMeta{Key: key}, errors.New("injected async commit write failure")
		}
	}
	return s.ObjectStore.PutConditional(ctx, key, data, condition)
}

func recordedInt64SpanAttribute(span sdktrace.ReadOnlySpan, key string) (int64, bool) {
	for _, item := range span.Attributes() {
		if string(item.Key) == key {
			return item.Value.AsInt64(), true
		}
	}
	return 0, false
}

func shutdownAsyncServer(t *testing.T, server *Server) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown async commits: %v", err)
	}
}
