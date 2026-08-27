package graphdb

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestCommitSetsTenantHeaderAndParsesResult(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/commits" || r.Method != http.MethodPost {
			t.Fatalf("request = %s %s", r.Method, r.URL.Path)
		}
		if got := r.Header.Get("X-Tenant-ID"); got != "tenant-a" {
			t.Fatalf("tenant header = %q", got)
		}
		if got := r.URL.Query().Get("write_queue_timeout_ms"); got != "250" {
			t.Fatalf("write queue timeout = %q", got)
		}
		if got := r.URL.Query().Get("write_execution_timeout_ms"); got != "500" {
			t.Fatalf("write execution timeout = %q", got)
		}
		if got := r.Header.Get("User-Agent"); got != "graphdb-go-sdk/1.2.0" {
			t.Fatalf("user agent = %q", got)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer test-token" {
			t.Fatalf("authorization = %q", got)
		}
		var request CommitRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		if request.IdempotencyKey != "idem-1" || len(request.Mutations.UpsertEntities) != 1 {
			t.Fatalf("commit request = %#v", request)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"tenant_id": "tenant-a", "version": 3, "readable_version": 3})
	}))
	defer server.Close()

	client, err := NewClient(server.URL, WithTenant("tenant-a"), WithBearerToken("test-token"))
	if err != nil {
		t.Fatal(err)
	}
	writeQueueTimeoutMS := int64(250)
	writeExecutionTimeoutMS := int64(500)
	result, err := client.Commit(context.Background(), Mutations{
		UpsertEntities: []Entity{{ID: "host:1", Kind: "host"}},
	}, &CommitOptions{
		IdempotencyKey:          "idem-1",
		WriteQueueTimeoutMS:     &writeQueueTimeoutMS,
		WriteExecutionTimeoutMS: &writeExecutionTimeoutMS,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Version != 3 || result.ReadableVersion != 3 {
		t.Fatalf("result = %#v", result)
	}
}

func TestIngestSupportsCommittedAndAsynchronousWALCalls(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/ingest/batches" && r.Header.Get("Prefer") == "wait=committed":
			_ = json.NewEncoder(w).Encode(IngestResult{BatchID: "batch-1", Version: 7, Applied: 1})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/ingest/batches":
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(IngestAccepted{BatchID: "batch-2", State: "accepted", Durability: "durable", StatusURL: "/v1/ingest/batches/agent/collector-a/batch-2"})
		case r.Method == http.MethodGet && r.URL.EscapedPath() == "/v1/ingest/batches/agent/collector-a/batch-2":
			_ = json.NewEncoder(w).Encode(IngestBatchStatus{BatchID: "batch-2", State: "committed", Result: &IngestResult{BatchID: "batch-2", Version: 8, Applied: 1}})
		default:
			t.Fatalf("request = %s %s", r.Method, r.URL.EscapedPath())
		}
	}))
	defer server.Close()

	client, err := NewClient(server.URL, WithTenant("tenant-a"))
	if err != nil {
		t.Fatal(err)
	}
	request := IngestRequest{Source: "agent", CollectorID: "collector-a", BatchID: "batch-1"}
	committed, err := client.Ingest(context.Background(), request)
	if err != nil || committed.Version != 7 {
		t.Fatalf("committed = %#v err=%v", committed, err)
	}
	request.BatchID = "batch-2"
	accepted, err := client.AcceptIngest(context.Background(), request)
	if err != nil || accepted.State != "accepted" || accepted.StatusURL == "" {
		t.Fatalf("accepted = %#v err=%v", accepted, err)
	}
	status, err := client.GetIngestBatchStatus(context.Background(), "agent", "collector-a", "batch-2")
	if err != nil || status.State != "committed" || status.Result == nil || status.Result.Version != 8 {
		t.Fatalf("status = %#v err=%v", status, err)
	}
}

func TestListTenantsDetailsOption(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.URL.Path != "/v1/tenants" || r.Method != http.MethodGet {
			t.Fatalf("request = %s %s", r.Method, r.URL.Path)
		}
		if requests == 1 {
			if got := r.URL.Query().Get("details"); got != "" {
				t.Fatalf("default details = %q, want empty", got)
			}
		} else if got := r.URL.Query().Get("details"); got != "true" {
			t.Fatalf("explicit details = %q, want true", got)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"tenants": []map[string]any{{"tenant_id": "tenant-a"}}})
	}))
	defer server.Close()

	client, err := NewClient(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.ListTenants(context.Background(), false); err != nil {
		t.Fatalf("list tenant metadata: %v", err)
	}
	if _, err := client.ListTenantsWithDetails(context.Background(), false); err != nil {
		t.Fatalf("list tenant details: %v", err)
	}
}

func TestCommitParsesNoopResult(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"skipped": true, "noop": true})
	}))
	defer server.Close()

	client, err := NewClient(server.URL, WithTenant("tenant-a"))
	if err != nil {
		t.Fatal(err)
	}
	result, err := client.Commit(context.Background(), Mutations{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Skipped || !result.Noop || result.Version != 0 {
		t.Fatalf("result = %#v", result)
	}
}

func TestAsyncCommitSetsTenantHeaderAndParsesAcceptedResult(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/async_commits" || r.Method != http.MethodPost {
			t.Fatalf("request = %s %s", r.Method, r.URL.Path)
		}
		if got := r.Header.Get("X-Tenant-ID"); got != "tenant-a" {
			t.Fatalf("tenant header = %q", got)
		}
		var request AsyncCommitRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		if len(request.Mutations.UpsertEntities) != 1 {
			t.Fatalf("async commit request = %#v", request)
		}
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(AsyncCommitResult{
			Accepted:          true,
			BufferedRequests:  1,
			BufferedMutations: 1,
		})
	}))
	defer server.Close()

	client, err := NewClient(server.URL, WithTenant("tenant-a"))
	if err != nil {
		t.Fatal(err)
	}
	result, err := client.AsyncCommit(context.Background(), Mutations{
		UpsertEntities: []Entity{{ID: "host:1", Kind: "host"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Accepted || result.BufferedRequests != 1 || result.BufferedMutations != 1 {
		t.Fatalf("result = %#v", result)
	}
}

func TestGetEntityEscapesPathSegmentExactlyOnce(t *testing.T) {
	ids := []string{
		"urn:host:default:我来添加一个主机看看",
		"urn:kubernetes:default:namespace/name 100%",
	}
	for _, id := range ids {
		t.Run(id, func(t *testing.T) {
			expectedPath := "/proxy%20root/v1/entities/" + url.PathEscape(id)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if got := r.URL.EscapedPath(); got != expectedPath {
					t.Errorf("escaped path = %q, want %q", got, expectedPath)
				}
				if got := r.URL.Path; got != "/proxy root/v1/entities/"+id {
					t.Errorf("decoded path = %q, want %q", got, "/proxy root/v1/entities/"+id)
				}
				if got := r.URL.Query().Get("min_version"); got != "42" {
					t.Errorf("min_version = %q, want 42", got)
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"entity": Entity{ID: id, Kind: "host"}})
			}))
			defer server.Close()

			client, err := NewClient(server.URL+"/proxy%20root/", WithTenant("tenant-a"))
			if err != nil {
				t.Fatal(err)
			}
			entity, err := client.GetEntity(context.Background(), id, &ReadOptions{MinVersion: 42})
			if err != nil {
				t.Fatal(err)
			}
			if entity.ID != id {
				t.Fatalf("entity ID = %q, want %q", entity.ID, id)
			}
		})
	}
}

func TestAPIErrorParsesEnvelopeAndRetryAfter(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "2")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"code":"write_backpressure","message":"slow down","retryable":true}`))
	}))
	defer server.Close()

	client, err := NewClient(server.URL, WithTenant("tenant-a"))
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Query(context.Background(), QueryRequest{Op: "match", Kind: "host"})
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("err = %T %v, want APIError", err, err)
	}
	if apiErr.Code != "write_backpressure" || !apiErr.Retryable || apiErr.RetryAfter != 2*time.Second {
		t.Fatalf("api error = %#v", apiErr)
	}
}

func TestGQLUsesTextPlain(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Content-Type"); got != "text/plain" {
			t.Fatalf("content type = %q", got)
		}
		var body struct {
			Query string `json:"query"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err == nil {
			t.Fatalf("body was JSON: %#v", body)
		}
		_ = json.NewEncoder(w).Encode(QueryResponse{Version: 9})
	}))
	defer server.Close()

	client, err := NewClient(server.URL, WithTenant("tenant-a"))
	if err != nil {
		t.Fatal(err)
	}
	result, err := client.GQL(context.Background(), `FIND host LIMIT 1`)
	if err != nil {
		t.Fatal(err)
	}
	if result.Version != 9 {
		t.Fatalf("result = %#v", result)
	}
}

func TestGraphQLUsesStandardTransport(t *testing.T) {
	var got GraphQLRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/query/graphql" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		_, _ = io.WriteString(w, `{"data":{"graph":{"version":3}}}`)
	}))
	defer server.Close()

	client, err := NewClient(server.URL, WithTenant("tenant-a"))
	if err != nil {
		t.Fatal(err)
	}
	response, err := client.GraphQL(context.Background(), GraphQLRequest{
		Query:         `query Version($request: QueryRequest!) { graph(request: $request) { version } }`,
		OperationName: "Version",
		Variables:     map[string]any{"request": map[string]any{"op": "match"}},
	})
	if err != nil {
		t.Fatalf("GraphQL: %v", err)
	}
	if got.OperationName != "Version" || response.Data["graph"] == nil {
		t.Fatalf("request=%#v response=%#v", got, response)
	}
}

func TestVersion11SchemaAndImportAPIs(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/imports":
			data, _ := io.ReadAll(r.Body)
			if r.Header.Get("Content-Type") != "application/x-ndjson" || string(data) != "{\"entity\":{}}\n" {
				t.Fatalf("import content-type=%q body=%q", r.Header.Get("Content-Type"), data)
			}
			if r.URL.Query().Get("format") != "jsonl" || r.URL.Query().Get("batch_size") != "25" {
				t.Fatalf("import query = %v", r.URL.Query())
			}
			_ = json.NewEncoder(w).Encode(Task{ID: "task-import", Type: "bulk_import"})
		case r.Method == http.MethodPut && r.URL.Path == "/v1/relation-schemas/cites":
			_ = json.NewEncoder(w).Encode(RelationSchemaCatalog{Revision: 2, RelationSchemas: []RelationSchema{{RelationType: "cites"}}})
		default:
			t.Fatalf("request = %s %s", r.Method, r.URL.Path)
		}
	}))
	defer server.Close()
	client, err := NewClient(server.URL, WithTenant("tenant-a"))
	if err != nil {
		t.Fatal(err)
	}
	task, err := client.StartImport(context.Background(), strings.NewReader("{\"entity\":{}}\n"), ImportOptions{Format: "jsonl", BatchSize: 25})
	if err != nil || task.ID != "task-import" {
		t.Fatalf("task=%#v err=%v", task, err)
	}
	catalog, err := client.PutRelationSchema(context.Background(), RelationSchema{RelationType: "cites", Strict: true})
	if err != nil || catalog.Revision != 2 {
		t.Fatalf("catalog=%#v err=%v", catalog, err)
	}
}

func TestStreamDecodesNDJSON(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = w.Write([]byte("{\"stream\":true}\n{\"done\":true}\n"))
	}))
	defer server.Close()

	client, err := NewClient(server.URL, WithTenant("tenant-a"))
	if err != nil {
		t.Fatal(err)
	}
	stream, err := client.GQLStream(context.Background(), `FIND host LIMIT 1`)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	count := 0
	for {
		var item map[string]any
		if !stream.Next(&item) {
			break
		}
		count++
	}
	if err := stream.Err(); err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Fatalf("stream item count = %d", count)
	}
}
