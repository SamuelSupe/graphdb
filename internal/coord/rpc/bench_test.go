package rpc

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
)

func BenchmarkRPCCAS(b *testing.B) {
	ctx := context.Background()
	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory})
	if err != nil {
		b.Fatal(err)
	}
	defer eng.Close()

	srv, err := NewServer(ServerConfig{Store: eng})
	if err != nil {
		b.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	client, err := NewClient(ClientConfig{Endpoints: []string{ts.URL}})
	if err != nil {
		b.Fatal(err)
	}
	defer client.Close()

	val := make([]byte, 1024)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := client.CompareAndSwap(ctx, "/kv/hot", val, 0, coord.CASCondition{}); err != nil {
			b.Fatal(err)
		}
	}
}
