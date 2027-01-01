package graphdb

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestRejectsEmptyAndDotPathSegmentsWithoutSendingRequest(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{}`)
	}))
	defer srv.Close()

	client, err := NewClient(srv.URL, WithTenant("t1"))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, bad := range []string{"", ".", ".."} {
		if _, err := client.GetEntity(ctx, bad, nil); err == nil {
			t.Errorf("GetEntity(%q) succeeded, want error", bad)
		}
		if _, err := client.GetTenant(ctx, bad); err == nil {
			t.Errorf("GetTenant(%q) succeeded, want error", bad)
		}
		if _, err := client.UpdateTenant(ctx, bad, TenantCreateRequest{}); err == nil {
			t.Errorf("UpdateTenant(%q) succeeded, want error", bad)
		}
		if _, err := client.DeleteTenant(ctx, bad); err == nil {
			t.Errorf("DeleteTenant(%q) succeeded, want error", bad)
		}
		if _, err := client.PurgeTenant(ctx, bad, true); err == nil {
			t.Errorf("PurgeTenant(%q) succeeded, want error", bad)
		}
		if _, err := client.DisableTenant(ctx, bad); err == nil {
			t.Errorf("DisableTenant(%q) succeeded, want error", bad)
		}
		if _, err := client.EnableTenant(ctx, bad); err == nil {
			t.Errorf("EnableTenant(%q) succeeded, want error", bad)
		}
		if _, err := client.CloneTenant(ctx, bad, TenantCloneRequest{TargetTenantID: "t2"}); err == nil {
			t.Errorf("CloneTenant(%q) succeeded, want error", bad)
		}
		if _, err := client.BackupTenant(ctx, bad); err == nil {
			t.Errorf("BackupTenant(%q) succeeded, want error", bad)
		}
		if _, err := client.BackupTenantToObjectStorage(ctx, bad); err == nil {
			t.Errorf("BackupTenantToObjectStorage(%q) succeeded, want error", bad)
		}
		if _, err := client.ListObjectBackups(ctx, bad, "", 10); err == nil {
			t.Errorf("ListObjectBackups(%q) succeeded, want error", bad)
		}
		if _, err := client.RestoreTenant(ctx, bad, "k", false, true); err == nil {
			t.Errorf("RestoreTenant(%q) succeeded, want error", bad)
		}
		if _, err := client.RestoreTenantFromSource(ctx, bad, "src", "k", false, true); err == nil {
			t.Errorf("RestoreTenantFromSource(%q) succeeded, want error", bad)
		}
		if _, err := client.RestoreDrillTenant(ctx, bad, nil); err == nil {
			t.Errorf("RestoreDrillTenant(%q) succeeded, want error", bad)
		}
		if _, err := client.GetTask(ctx, bad); err == nil {
			t.Errorf("GetTask(%q) succeeded, want error", bad)
		}
		if _, err := client.CancelTask(ctx, bad); err == nil {
			t.Errorf("CancelTask(%q) succeeded, want error", bad)
		}
		if _, err := client.RetryTask(ctx, bad); err == nil {
			t.Errorf("RetryTask(%q) succeeded, want error", bad)
		}
		if _, err := client.DropIndex(ctx, bad); err == nil {
			t.Errorf("DropIndex(%q) succeeded, want error", bad)
		}
		if _, err := client.PutRelationSchema(ctx, RelationSchema{RelationType: bad}); err == nil {
			t.Errorf("PutRelationSchema(%q) succeeded, want error", bad)
		}
		if _, err := client.DeleteRelationSchema(ctx, bad); err == nil {
			t.Errorf("DeleteRelationSchema(%q) succeeded, want error", bad)
		}
		if _, err := client.RunSavedQuery(ctx, bad); err == nil {
			t.Errorf("RunSavedQuery(%q) succeeded, want error", bad)
		}
		if err := client.KillRunningQuery(ctx, bad); err == nil {
			t.Errorf("KillRunningQuery(%q) succeeded, want error", bad)
		}
	}
	if got := hits.Load(); got != 0 {
		t.Fatalf("server received %d requests for invalid path segments, want 0", got)
	}
}

func TestNewClientValidatesBaseURLAndNilOptionAndZeroClientGuard(t *testing.T) {
	for _, badURL := range []string{
		"http://:8080",
		"http://127.0.0.1:0",
		"http://127.0.0.1:70000",
		"http://127.0.0.1:8080?foo=bar",
		"http://127.0.0.1:8080?",
		"http://127.0.0.1:8080#frag",
		"http://127.0.0.1:8080#",
	} {
		if _, err := NewClient(badURL); err == nil {
			t.Errorf("NewClient(%q) succeeded, want error", badURL)
		}
	}

	if _, err := NewClient("http://127.0.0.1:8080", nil); err != nil {
		t.Fatalf("NewClient with nil Option failed: %v", err)
	}

	var zero Client
	if _, err := zero.Health(context.Background()); err == nil {
		t.Fatal("zero-value Client.Health succeeded, want error")
	}
}

func TestHealthAndCapabilitiesStripTenantHeader(t *testing.T) {
	var seenTenant string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenTenant = r.Header.Get("X-Tenant-ID")
		switch r.URL.Path {
		case "/v1/health":
			_, _ = io.WriteString(w, `{"status":"ok"}`)
		case "/v1/capabilities":
			_, _ = io.WriteString(w, `{"version":"3.4.0","schema_preset":"cmdb-v1"}`)
		case "/v1/query/graphql/schema":
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			_, _ = io.WriteString(w, "type Query { entities: [Entity!]! }\n")
		}
	}))
	defer srv.Close()

	client, err := NewClient(srv.URL, WithTenant("t1"), WithHeader("X-Tenant-ID", "t-hdr"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Health(context.Background()); err != nil {
		t.Fatal(err)
	}
	if seenTenant != "" {
		t.Fatalf("Health leaked X-Tenant-ID = %q", seenTenant)
	}
	caps, err := client.Capabilities(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if seenTenant != "" {
		t.Fatalf("Capabilities leaked X-Tenant-ID = %q", seenTenant)
	}
	if caps["schema_preset"] != "cmdb-v1" {
		t.Fatalf("unexpected capabilities: %#v", caps)
	}
	sdl, err := client.GraphQLSchema(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sdl, "type Query") {
		t.Fatalf("unexpected SDL: %q", sdl)
	}
}

type countingReader struct {
	remaining int64
	readBytes int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, io.EOF
	}
	n := int64(len(p))
	if n > r.remaining {
		n = r.remaining
	}
	for i := int64(0); i < n; i++ {
		p[i] = 'a'
	}
	r.remaining -= n
	r.readBytes += n
	return int(n), nil
}

func (r *countingReader) Close() error { return nil }

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestNilOutResponseDrainIsBounded(t *testing.T) {
	body := &countingReader{remaining: 1 << 20} // 1 MiB body
	client, err := NewClient("http://127.0.0.1:8080", WithHTTPClient(&http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{},
				Body:       body,
				Request:    req,
			}, nil
		}),
	}))
	if err != nil {
		t.Fatal(err)
	}
	if err := client.KillRunningQuery(context.Background(), "q-1"); err != nil {
		t.Fatalf("KillRunningQuery: %v", err)
	}
	if body.readBytes > 4096 {
		t.Fatalf("drained %d bytes for nil-output call, want <= 4096", body.readBytes)
	}
}

func TestStreamRejectsNonObjectAndCodeOnlyTerminalError(t *testing.T) {
	s1 := newStream(io.NopCloser(strings.NewReader("null\n{\"done\":true}\n")))
	defer s1.Close()
	var item map[string]any
	if s1.Next(&item) {
		t.Fatal("expected non-object stream frame to fail")
	}
	if s1.Err() == nil || !strings.Contains(s1.Err().Error(), "JSON object") {
		t.Fatalf("err = %v, want JSON object error", s1.Err())
	}

	s2 := newStream(io.NopCloser(strings.NewReader(`{"done":true,"code":"internal_error","message":"boom"}` + "\n")))
	defer s2.Close()
	if s2.Next(&item) {
		t.Fatal("expected terminal code-only error frame to stop stream")
	}
	var apiErr *APIError
	if !errors.As(s2.Err(), &apiErr) || apiErr.Code != "internal_error" || apiErr.Message != "boom" {
		t.Fatalf("err = %v, want APIError(internal_error, boom)", s2.Err())
	}
}
