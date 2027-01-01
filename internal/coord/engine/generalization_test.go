package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

func TestEngineConfigurableWatchRingAndSnapshotLimit(t *testing.T) {
	eng, err := Open(Config{
		Storage:                      StorageMemory,
		DisableBackgroundLoop:        true,
		WatchRingSize:                4,
		WatchChannelBuffer:           8,
		MaxSnapshotDecompressedBytes: 256,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer eng.Close()

	ctx := context.Background()
	for i := 0; i < 6; i++ {
		if _, err := eng.CompareAndSwap(ctx, fmt.Sprintf("/kv/k%d", i), []byte("val"), 0, coord.CASCondition{}); err != nil {
			t.Fatalf("CAS %d: %v", i, err)
		}
	}
	// Ring size is 4, so revision 1 should have been compacted out of the watch ring.
	if _, err := eng.Watch(ctx, "/kv/", 1); !errors.Is(err, coord.ErrWatchCompacted) {
		t.Fatalf("expected ErrWatchCompacted with WatchRingSize=4 after 6 writes, got %v", err)
	}
	// Snapshot should enforce MaxSnapshotDecompressedBytes=256.
	if _, err := eng.CompareAndSwap(ctx, "/kv/big", make([]byte, 300), 0, coord.CASCondition{}); err != nil {
		t.Fatalf("CAS big: %v", err)
	}
	if _, _, err := eng.Snapshot(ctx); !errors.Is(err, errSnapshotTooLarge) {
		t.Fatalf("expected errSnapshotTooLarge with MaxSnapshotDecompressedBytes=256, got %v", err)
	}
}
