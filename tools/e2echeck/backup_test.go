package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestBackupAndTaskPathsEscapeSegments(t *testing.T) {
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.EscapedPath())
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.EscapedPath() == "/v1/tasks/task%2F1%20a":
			_, _ = w.Write([]byte(`{"id":"task/1 a","status":"succeeded"}`))
		case r.URL.EscapedPath() == "/v1/indexes/tasks/idx%2F1":
			_, _ = w.Write([]byte(`{"id":"idx/1","status":"succeeded"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	r := &runner{
		cfg:    config{tenant: "tenant/1"},
		writer: newClient(srv.URL, "tenant/1"),
	}
	if _, err := r.waitTask(context.Background(), "task/1 a"); err != nil {
		t.Fatalf("waitTask failed: %v", err)
	}
	if err := r.waitIndexTask(context.Background(), "idx/1"); err != nil {
		t.Fatalf("waitIndexTask failed: %v", err)
	}
	if len(paths) != 2 || paths[0] != "/v1/tasks/task%2F1%20a" || paths[1] != "/v1/indexes/tasks/idx%2F1" {
		t.Fatalf("paths = %v", paths)
	}
}
