package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

type memBackupStore struct {
	mu      sync.RWMutex
	objects map[string][]byte
}

func newMemBackupStore() *memBackupStore {
	return &memBackupStore{objects: make(map[string][]byte)}
}

func (m *memBackupStore) Put(_ context.Context, key string, data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[key] = append([]byte(nil), data...)
	return nil
}

func (m *memBackupStore) Get(_ context.Context, key string) ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	data, ok := m.objects[key]
	if !ok {
		return nil, os.ErrNotExist
	}
	return append([]byte(nil), data...), nil
}

func (m *memBackupStore) List(_ context.Context, prefix string) ([]BlobBackupInfo, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []BlobBackupInfo
	for k, v := range m.objects {
		if len(prefix) == 0 || (len(k) >= len(prefix) && k[:len(prefix)] == prefix) {
			out = append(out, BlobBackupInfo{Key: k, Size: int64(len(v)), LastModified: time.Now().UTC()})
		}
	}
	return out, nil
}

func TestEngineCASPrefixTTLAndConcurrency(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	eng, err := Open(Config{
		Storage:       StorageLocal,
		DataDir:       dir,
		FsyncInterval: 1 * time.Millisecond,
		SweepInterval: 30 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer eng.Close()

	// MustNotExist create & conflict.
	e1, err := eng.CompareAndSwap(ctx, "/tenants/a/head", []byte("v1"), 0, coord.CASCondition{MustNotExist: true})
	if err != nil || e1.Revision == 0 {
		t.Fatalf("initial create: entry=%+v err=%v", e1, err)
	}
	if _, err := eng.CompareAndSwap(ctx, "/tenants/a/head", []byte("dup"), 0, coord.CASCondition{MustNotExist: true}); !errors.Is(err, coord.ErrKeyExists) {
		t.Fatalf("duplicate create err = %v, want ErrKeyExists", err)
	}

	// ExpectedRevision CAS success and stale revision conflict.
	e2, err := eng.CompareAndSwap(ctx, "/tenants/a/head", []byte("v2"), 0, coord.CASCondition{MustExist: true, ExpectedRevision: e1.Revision})
	if err != nil || e2.Revision <= e1.Revision || !bytes.Equal(e2.Value, []byte("v2")) {
		t.Fatalf("CAS update: entry=%+v err=%v", e2, err)
	}
	if _, err := eng.CompareAndSwap(ctx, "/tenants/a/head", []byte("stale"), 0, coord.CASCondition{ExpectedRevision: e1.Revision}); !errors.Is(err, coord.ErrCASConflict) {
		t.Fatalf("stale CAS err = %v, want ErrCASConflict", err)
	}

	// TTL expiration.
	if _, err := eng.CompareAndSwap(ctx, "/ephemeral/k1", []byte("tmp"), 60*time.Millisecond, coord.CASCondition{MustNotExist: true}); err != nil {
		t.Fatalf("TTL put: %v", err)
	}
	time.Sleep(90 * time.Millisecond)
	if _, err := eng.Get(ctx, "/ephemeral/k1"); !errors.Is(err, coord.ErrNotFound) {
		t.Fatalf("expired Get err = %v, want ErrNotFound", err)
	}

	// Concurrent group-commit writes across 32 distinct keys + ordered cursor pagination.
	const totalKeys = 32
	var wg sync.WaitGroup
	errCh := make(chan error, totalKeys)
	for i := range totalKeys {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			key := fmt.Sprintf("/batch/k-%02d", idx)
			_, casErr := eng.CompareAndSwap(ctx, key, []byte(fmt.Sprintf("val-%02d", idx)), 0, coord.CASCondition{MustNotExist: true})
			if casErr != nil {
				errCh <- casErr
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for casErr := range errCh {
		t.Fatalf("concurrent CAS failed: %v", casErr)
	}

	// Verify cursor pagination returns all 32 keys in strict lexicographical order.
	var collected []string
	after := ""
	for {
		items, next, err := eng.ListPrefix(ctx, "/batch/", after, 7)
		if err != nil {
			t.Fatalf("ListPrefix: %v", err)
		}
		for _, item := range items {
			collected = append(collected, item.Key)
		}
		if next == "" {
			break
		}
		after = next
	}
	if len(collected) != totalKeys {
		t.Fatalf("paginated count = %d, want %d", len(collected), totalKeys)
	}
	for i := range totalKeys {
		want := fmt.Sprintf("/batch/k-%02d", i)
		if collected[i] != want {
			t.Fatalf("collected[%d] = %q, want %q", i, collected[i], want)
		}
	}
}

func TestEngineLeaseLifecycleMonotonicEpochAndRequireFence(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	eng, err := Open(Config{
		Storage:              StorageLocal,
		DataDir:              dir,
		DisableFsyncInterval: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Owner A acquires epoch 1.
	lA, err := eng.AcquireLease(ctx, "tenant:a", "writer-a", 150*time.Millisecond)
	if err != nil || lA.FenceEpoch != 1 || lA.OwnerID != "writer-a" {
		t.Fatalf("AcquireLease A = %+v, err=%v", lA, err)
	}

	// Owner B contended while active.
	if _, err := eng.AcquireLease(ctx, "tenant:a", "writer-b", 150*time.Millisecond); !errors.Is(err, coord.ErrLeaseHeld) {
		t.Fatalf("contended AcquireLease B err = %v, want ErrLeaseHeld", err)
	}

	// Valid RequireFence CAS succeeds.
	fenceA := &coord.FenceCheck{
		Namespace:  "tenant:a",
		OwnerID:    lA.OwnerID,
		FenceToken: lA.FenceToken,
		FenceEpoch: lA.FenceEpoch,
	}
	e1, err := eng.CompareAndSwap(ctx, "/tenants/a/head", []byte("v1"), 0, coord.CASCondition{
		MustNotExist: true,
		RequireFence: fenceA,
	})
	if err != nil {
		t.Fatalf("fenced CAS A: %v", err)
	}

	// Renew preserves token & epoch.
	lARenewed, err := eng.RenewLease(ctx, "tenant:a", lA.OwnerID, lA.FenceToken, lA.FenceEpoch, 200*time.Millisecond)
	if err != nil || lARenewed.FenceEpoch != 1 || lARenewed.FenceToken != lA.FenceToken {
		t.Fatalf("RenewLease A = %+v, err=%v", lARenewed, err)
	}

	// Graceful Release allows immediate takeover by Writer B at epoch 2.
	if err := eng.ReleaseLease(ctx, "tenant:a", lA.OwnerID, lA.FenceToken, lA.FenceEpoch); err != nil {
		t.Fatalf("ReleaseLease A: %v", err)
	}
	lB, err := eng.AcquireLease(ctx, "tenant:a", "writer-b", 200*time.Millisecond)
	if err != nil || lB.FenceEpoch != 2 || lB.OwnerID != "writer-b" {
		t.Fatalf("AcquireLease B after release = %+v, err=%v", lB, err)
	}

	// Stale Writer A fence is rejected atomically on both CompareAndSwap and DeleteIf.
	if _, err := eng.CompareAndSwap(ctx, "/tenants/a/head", []byte("zombie"), 0, coord.CASCondition{
		ExpectedRevision: e1.Revision,
		RequireFence:     fenceA,
	}); !errors.Is(err, coord.ErrLeaseFenced) {
		t.Fatalf("zombie CAS err = %v, want ErrLeaseFenced", err)
	}
	if err := eng.DeleteIf(ctx, "/tenants/a/head", coord.CASCondition{
		ExpectedRevision: e1.Revision,
		RequireFence:     fenceA,
	}); !errors.Is(err, coord.ErrLeaseFenced) {
		t.Fatalf("zombie DeleteIf err = %v, want ErrLeaseFenced", err)
	}

	// EnsureMinEpoch raises watermark persistently across restart.
	if err := eng.EnsureMinEpoch(ctx, "tenant:a", 1005); err != nil {
		t.Fatalf("EnsureMinEpoch: %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(Config{
		Storage:              StorageLocal,
		DataDir:              dir,
		DisableFsyncInterval: true,
	})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer reopened.Close()

	lC, err := reopened.AcquireLease(ctx, "tenant:a", "writer-c", 200*time.Millisecond)
	if err != nil || lC.FenceEpoch != 1006 {
		t.Fatalf("post-restart AcquireLease C = %+v, err=%v, want epoch=1006", lC, err)
	}
}

func TestEngineLocalDirLockPreventsDualOpen(t *testing.T) {
	dir := t.TempDir()
	eng1, err := Open(Config{Storage: StorageLocal, DataDir: dir})
	if err != nil {
		t.Fatalf("Open 1: %v", err)
	}
	if _, err := Open(Config{Storage: StorageLocal, DataDir: dir}); err == nil {
		t.Fatal("expected second Open on same DataDir to fail directory lock")
	}
	if err := eng1.Close(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}
	eng2, err := Open(Config{Storage: StorageLocal, DataDir: dir})
	if err != nil {
		t.Fatalf("Open 2 after close: %v", err)
	}
	_ = eng2.Close()
}

func TestEngineWALCrashTruncationAndBitFlipCorruption(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	eng, err := Open(Config{
		Storage:              StorageLocal,
		DataDir:              dir,
		DisableFsyncInterval: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	for i := range 20 {
		if _, err := eng.CompareAndSwap(ctx, fmt.Sprintf("/k/%02d", i), []byte(fmt.Sprintf("v-%02d", i)), 0, coord.CASCondition{MustNotExist: true}); err != nil {
			t.Fatalf("CAS %d: %v", i, err)
		}
	}
	if _, err := eng.AcquireLease(ctx, "tenant:x", "w1", time.Minute); err != nil {
		t.Fatalf("AcquireLease: %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	walPath := filepath.Join(dir, "wal.00000000000000000001.log")

	// Case A: Append a torn trailing frame (valid header + partial payload) simulating power loss.
	fullFrame, err := appendWALFrame(nil, walRecord{
		Type:     walOpPut,
		Revision: 999,
		Entry:    coord.Entry{Key: "/uncommitted", Value: []byte("partial-unacked-payload-bytes")},
	})
	if err != nil {
		t.Fatalf("encodeWALFrame: %v", err)
	}
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open WAL for torn tail: %v", err)
	}
	if _, err := f.Write(fullFrame[:len(fullFrame)-11]); err != nil {
		t.Fatalf("write torn tail: %v", err)
	}
	_ = f.Close()

	// Reopening must safely discard the torn unacknowledged tail and recover 100% of committed state.
	eng2, err := Open(Config{
		Storage:              StorageLocal,
		DataDir:              dir,
		DisableFsyncInterval: true,
	})
	if err != nil {
		t.Fatalf("Reopen after torn tail: %v", err)
	}
	for i := range 20 {
		got, err := eng2.Get(ctx, fmt.Sprintf("/k/%02d", i))
		if err != nil || string(got.Value) != fmt.Sprintf("v-%02d", i) {
			t.Fatalf("recovered key %d = %q, err=%v", i, string(got.Value), err)
		}
	}
	if _, err := eng2.Get(ctx, "/uncommitted"); !errors.Is(err, coord.ErrNotFound) {
		t.Fatalf("torn tail record should not be visible: err=%v", err)
	}
	if l, err := eng2.GetLease(ctx, "tenant:x"); err != nil || l.FenceEpoch != 1 {
		t.Fatalf("recovered lease = %+v, err=%v", l, err)
	}
	_ = eng2.Close()

	// Case B: Flip a bit inside a committed WAL frame -> MUST report ErrWALCorrupt!
	rawWAL, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("read WAL: %v", err)
	}
	rawWAL[walHeaderBytes+5] ^= 0x55
	if err := os.WriteFile(walPath, rawWAL, 0o600); err != nil {
		t.Fatalf("corrupt WAL: %v", err)
	}
	if _, err := Open(Config{Storage: StorageLocal, DataDir: dir}); !errors.Is(err, ErrWALCorrupt) {
		t.Fatalf("corrupted WAL Open err = %v, want ErrWALCorrupt", err)
	}
}

func TestEngineLocalCompactionS3BackupAndMemoryRestore(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	backup := newMemBackupStore()

	eng, err := Open(Config{
		Storage:              StorageLocal,
		DataDir:              dir,
		DisableFsyncInterval: true,
		BackupStore:          backup,
		BackupPrefix:         "prod",
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	for i := range 10 {
		if _, err := eng.CompareAndSwap(ctx, fmt.Sprintf("/kv/k-%d", i), []byte(fmt.Sprintf("v-%d", i)), 0, coord.CASCondition{MustNotExist: true}); err != nil {
			t.Fatalf("CAS %d: %v", i, err)
		}
	}
	if _, err := eng.AcquireLease(ctx, "tenant:t1", "w1", time.Minute); err != nil {
		t.Fatalf("AcquireLease: %v", err)
	}
	if err := eng.CompactLocal(ctx); err != nil {
		t.Fatalf("CompactLocal: %v", err)
	}
	if err := eng.BackupSnapshotToS3(ctx); err != nil {
		t.Fatalf("BackupSnapshotToS3: %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Open a zero-local-disk memory engine pointing at the same S3 backup store.
	memEng, err := Open(Config{
		Storage:      StorageMemory,
		BackupStore:  backup,
		BackupPrefix: "prod",
	})
	if err != nil {
		t.Fatalf("Open memory restore: %v", err)
	}
	defer memEng.Close()

	for i := range 10 {
		got, err := memEng.Get(ctx, fmt.Sprintf("/kv/k-%d", i))
		if err != nil || string(got.Value) != fmt.Sprintf("v-%d", i) {
			t.Fatalf("memory restored key %d = %q, err=%v", i, string(got.Value), err)
		}
	}
	if l, err := memEng.GetLease(ctx, "tenant:t1"); err != nil || l.FenceEpoch != 1+snapshotRestoreEpochSafetyMargin || l.OwnerID != "" {
		t.Fatalf("memory restored lease = %+v, err=%v (want retired epoch=%d)", l, err, 1+snapshotRestoreEpochSafetyMargin)
	}
	// Pre-crash writer w1 (epoch=1) must be fenced, and fresh acquire must start at epoch 1002.
	if _, err := memEng.RenewLease(ctx, "tenant:t1", "w1", "old-tok", 1, time.Minute); !errors.Is(err, coord.ErrLeaseFenced) {
		t.Fatalf("stale pre-crash RenewLease err=%v, want ErrLeaseFenced", err)
	}
	l2, err := memEng.AcquireLease(ctx, "tenant:t1", "w2", time.Minute)
	if err != nil || l2.FenceEpoch != 1+snapshotRestoreEpochSafetyMargin+1 {
		t.Fatalf("post-restore AcquireLease = %+v, err=%v, want epoch=%d", l2, err, 1+snapshotRestoreEpochSafetyMargin+1)
	}
}

func TestSnapshotRejectsUnrestorableSize(t *testing.T) {
	// Share the compressible fixture so testing the restore limit costs only 1 MiB.
	value := make([]byte, 1<<20)
	entries := make([]coord.Entry, maxSnapshotDecompressedBytes/len(value))
	for i := range entries {
		entries[i] = coord.Entry{Key: fmt.Sprint(i), Value: value, Revision: uint64(i + 1)}
	}
	if _, err := BuildSnapshotBytes(uint64(len(entries)), entries, nil, nil, time.Now()); !errors.Is(err, errSnapshotTooLarge) {
		t.Fatalf("expected snapshot size error, got %v", err)
	}
}

func TestEngineWatchLiveAndSinceRevisionReplay(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	eng, err := Open(Config{Storage: StorageMemory})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer eng.Close()

	e1, err := eng.CompareAndSwap(ctx, "/tenants/a/manifest", []byte("m1"), 0, coord.CASCondition{MustNotExist: true})
	if err != nil {
		t.Fatalf("put m1: %v", err)
	}
	live, err := eng.Watch(ctx, "/tenants/a/", 0)
	if err != nil {
		t.Fatalf("live Watch: %v", err)
	}
	e2, err := eng.CompareAndSwap(ctx, "/tenants/a/manifest", []byte("m2"), 0, coord.CASCondition{ExpectedRevision: e1.Revision})
	if err != nil {
		t.Fatalf("put m2: %v", err)
	}
	select {
	case ev := <-live:
		if string(ev.Entry.Value) != "m2" || ev.Revision != e2.Revision {
			t.Fatalf("live event = %+v, want m2 rev=%d", ev, e2.Revision)
		}
		// Subscribers may reuse their own event bytes without changing replay or storage.
		ev.Entry.Value[0] = 'X'
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for live put event")
	}

	// Subscribe since e1.Revision -> should immediately receive replayed e2, then live DELETE.
	ch, err := eng.Watch(ctx, "/tenants/a/", e1.Revision)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	select {
	case ev := <-ch:
		if ev.Type != coord.WatchEventPut || ev.Revision != e2.Revision || string(ev.Entry.Value) != "m2" {
			t.Fatalf("replayed event = %+v, want PUT rev=%d", ev, e2.Revision)
		}
		ev.Entry.Value[0] = 'Y'
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for replayed watch event")
	}
	if got, err := eng.Get(ctx, e2.Key); err != nil || string(got.Value) != "m2" || got.Revision != e2.Revision {
		t.Fatalf("after mutating watch events, Get = %+v, err=%v", got, err)
	}

	if err := eng.DeleteIf(ctx, "/tenants/a/manifest", coord.CASCondition{ExpectedRevision: e2.Revision}); err != nil {
		t.Fatalf("DeleteIf: %v", err)
	}
	select {
	case ev := <-ch:
		if ev.Type != coord.WatchEventDelete || ev.Entry.Key != "/tenants/a/manifest" {
			t.Fatalf("live delete event = %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for live delete watch event")
	}
}
