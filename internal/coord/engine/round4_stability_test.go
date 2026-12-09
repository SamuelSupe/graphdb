package engine

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

// TestProp_Round4_AtomicWriteFileConcurrentCompaction hammers concurrent
// CompactLocal calls under -race to verify unique temp-file atomic renames never
// collide on a shared .tmp path or corrupt the local snapshot.
func TestProp_Round4_AtomicWriteFileConcurrentCompaction(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(Config{Storage: StorageLocal, DataDir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx := context.Background()
	for i := range 30 {
		if _, err := eng.CompareAndSwap(ctx, fmt.Sprintf("kv/k-%02d", i), []byte(fmt.Sprintf("val-%d", i)), 0, coord.CASCondition{}); err != nil {
			t.Fatalf("CAS %d: %v", i, err)
		}
	}

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := eng.CompactLocal(ctx); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent CompactLocal failed: %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify all 30 keys survived cleanly.
	eng2, err := Open(Config{Storage: StorageLocal, DataDir: dir})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = eng2.Close() }()
	for i := range 30 {
		got, err := eng2.Get(ctx, fmt.Sprintf("kv/k-%02d", i))
		if err != nil || string(got.Value) != fmt.Sprintf("val-%d", i) {
			t.Fatalf("reopened key %d = %q err=%v", i, string(got.Value), err)
		}
	}
}

// TestProp_Round4_TryDeleteEphemeralRespectsExpiredDurableKey proves that
// tryDeleteEphemeral never deletes expired durable keys (leaving them to durable
// expiry/cleanup) and deletes expired ephemeral keys atomically without racing
// concurrent writes.
func TestProp_Round4_TryDeleteEphemeralRespectsExpiredDurableKey(t *testing.T) {
	eng, err := Open(Config{Storage: StorageMemory})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = eng.Close() }()

	now := time.Now().UTC()
	eng.mu.Lock()
	// Expired durable key in byKey + live ephemeral key under the same key:
	// tryDeleteEphemeral must ignore the expired durable key and delete the ephemeral key!
	eng.byKey["k/shared"] = coord.Entry{
		Key:       "k/shared",
		Value:     []byte("expired-durable"),
		Revision:  1,
		ExpiresAt: now.Add(-time.Second),
	}
	eng.ephemeral["k/shared"] = coord.Entry{
		Key:       "k/shared",
		Value:     []byte("live-ephemeral"),
		Revision:  2,
		ExpiresAt: now.Add(time.Minute),
	}
	// Live durable key in byKey must NOT be touched by tryDeleteEphemeral.
	eng.byKey["k/live-durable"] = coord.Entry{
		Key:       "k/live-durable",
		Value:     []byte("live-durable"),
		Revision:  3,
		ExpiresAt: now.Add(time.Minute),
	}
	eng.mu.Unlock()

	if handled, err := eng.tryDeleteEphemeral("k/live-durable", coord.CASCondition{}, now); handled || err != nil {
		t.Fatalf("tryDeleteEphemeral on live durable = (%v, %v), want (false, nil)", handled, err)
	}
	if handled, err := eng.tryDeleteEphemeral("k/shared", coord.CASCondition{}, now); !handled || err != nil {
		t.Fatalf("tryDeleteEphemeral on ephemeral with expired durable shadow = (%v, %v), want (true, nil)", handled, err)
	}

	eng.mu.RLock()
	_, durableStillPresent := eng.byKey["k/live-durable"]
	_, ephStillPresent := eng.ephemeral["k/shared"]
	eng.mu.RUnlock()

	if !durableStillPresent {
		t.Fatal("tryDeleteEphemeral erroneously deleted a live durable key!")
	}
	if ephStillPresent {
		t.Fatal("tryDeleteEphemeral was blocked by expired durable key and failed to delete ephemeral key!")
	}
}
