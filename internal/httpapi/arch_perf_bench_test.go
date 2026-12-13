package httpapi

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

func BenchmarkArch_WriterForwardMiddlewareOwnedWrite1MiB(b *testing.B) {
	ctx := context.Background()
	store := storage.NewTenantStoreWithOptions(storage.NewMemoryStore(), "graphdb", storage.TenantStoreOptions{
		InstanceID:        "writer-a",
		AdvertiseEndpoint: "http://writer-a:8080",
		LeaseTTL:          time.Minute,
	})
	if _, err := store.Commit(ctx, "t-fwd-bench", graph.Mutations{
		UpsertCITypes:  []graph.CIType{{Name: "host"}},
		UpsertEntities: []graph.Entity{{ID: "h:1", Kind: "host"}},
	}, storage.CommitOptions{}); err != nil {
		b.Fatal(err)
	}
	srv := &Server{
		Store:                  store,
		Mode:                   "writer",
		AdvertiseURL:           "http://writer-a:8080",
		WriterForwarding:       true,
		WriterForwardAllowlist: []string{"http://writer-b:8080"},
	}
	nopHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mw := srv.writerForwardMiddleware(true, nopHandler)
	payload := bytes.Repeat([]byte("x"), 1<<20)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/v1/commits", bytes.NewReader(payload))
		req.Header.Set("X-Tenant-ID", "t-fwd-bench")
		rec := httptest.NewRecorder()
		mw.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("status=%d", rec.Code)
		}
	}
}
