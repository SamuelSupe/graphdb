package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

type deletableBackupStore struct {
	*memBackupStore
}

func newDeletableBackupStore() *deletableBackupStore {
	return &deletableBackupStore{memBackupStore: newMemBackupStore()}
}

func (m *deletableBackupStore) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, key)
	return nil
}

func TestEngineS3SnapshotRetentionPrunesOldSnapshots(t *testing.T) {
	ctx := context.Background()
	backup := newDeletableBackupStore()
	eng, err := Open(Config{
		Storage:                StorageMemory,
		BackupStore:            backup,
		BackupPrefix:           "prod",
		SnapshotRetentionCount: 3,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer eng.Close()

	for i := 1; i <= 8; i++ {
		if _, err := eng.CompareAndSwap(ctx, fmt.Sprintf("/kv/k-%d", i), []byte("v"), 0, coord.CASCondition{MustNotExist: true}); err != nil {
			t.Fatalf("CAS %d: %v", i, err)
		}
		if err := eng.BackupSnapshotToS3(ctx); err != nil {
			t.Fatalf("BackupSnapshotToS3 %d: %v", i, err)
		}
	}

	items, err := backup.List(ctx, S3SnapshotPrefix("prod"))
	if err != nil {
		t.Fatalf("List snapshots: %v", err)
	}
	if len(items) != 3 {
		t.Fatalf("retained snapshot count = %d, want 3 (items=%+v)", len(items), items)
	}
	// Latest revision 8 must still be restorable from the retained snapshots.
	restored, err := Open(Config{Storage: StorageMemory, BackupStore: backup, BackupPrefix: "prod"})
	if err != nil {
		t.Fatalf("Restore: %v", err)
	}
	defer restored.Close()
	if _, err := restored.Get(ctx, "/kv/k-8"); err != nil {
		t.Fatalf("expected latest key k-8 after retention pruning, got %v", err)
	}
}

func TestEngineMemoryRestoreBumpsEpochsAndFencesPreCrashWriters(t *testing.T) {
	ctx := context.Background()
	backup := newDeletableBackupStore()

	src, err := Open(Config{Storage: StorageMemory, BackupStore: backup, BackupPrefix: "cluster"})
	if err != nil {
		t.Fatalf("Open src: %v", err)
	}
	lA, err := src.AcquireLease(ctx, "tenant:a", "writer-a", time.Minute)
	if err != nil {
		t.Fatalf("AcquireLease a: %v", err)
	}
	if err := src.EnsureMinEpoch(ctx, "tenant:b", 42); err != nil {
		t.Fatalf("EnsureMinEpoch b: %v", err)
	}
	if err := src.BackupSnapshotToS3(ctx); err != nil {
		t.Fatalf("BackupSnapshotToS3: %v", err)
	}
	_ = src.Close()

	// Restore into a brand-new memory coordinator (simulating crash recovery).
	dst, err := Open(Config{Storage: StorageMemory, BackupStore: backup, BackupPrefix: "cluster"})
	if err != nil {
		t.Fatalf("Open dst: %v", err)
	}
	defer dst.Close()

	// Pre-crash active lease for tenant:a MUST be retired and bumped by +1000.
	gotA, err := dst.GetLease(ctx, "tenant:a")
	if err != nil {
		t.Fatalf("GetLease a: %v", err)
	}
	if gotA.OwnerID != "" || gotA.FenceEpoch != lA.FenceEpoch+snapshotRestoreEpochSafetyMargin {
		t.Fatalf("restored lease a = %+v, want OwnerID=\"\" FenceEpoch=%d", gotA, lA.FenceEpoch+snapshotRestoreEpochSafetyMargin)
	}
	// Zombie writer-a MUST be rejected on both RenewLease and fenced CAS.
	if _, err := dst.RenewLease(ctx, "tenant:a", lA.OwnerID, lA.FenceToken, lA.FenceEpoch, time.Minute); !errors.Is(err, coord.ErrLeaseFenced) {
		t.Fatalf("zombie RenewLease err=%v, want ErrLeaseFenced", err)
	}
	if _, err := dst.CompareAndSwap(ctx, "/kv/m", []byte("stale"), 0, coord.CASCondition{
		RequireFence: &coord.FenceCheck{Namespace: "tenant:a", OwnerID: lA.OwnerID, FenceToken: lA.FenceToken, FenceEpoch: lA.FenceEpoch},
	}); !errors.Is(err, coord.ErrLeaseFenced) {
		t.Fatalf("zombie fenced CAS err=%v, want ErrLeaseFenced", err)
	}
	// Fresh writer can immediately take over at epoch >= old+1001.
	lNewA, err := dst.AcquireLease(ctx, "tenant:a", "writer-new", time.Minute)
	if err != nil || lNewA.FenceEpoch != lA.FenceEpoch+snapshotRestoreEpochSafetyMargin+1 {
		t.Fatalf("new AcquireLease a = %+v, err=%v", lNewA, err)
	}
	// Even namespaces only present in maxEpochs (no active lease) must be bumped by +1000.
	lNewB, err := dst.AcquireLease(ctx, "tenant:b", "writer-b", time.Minute)
	if err != nil || lNewB.FenceEpoch != 42+snapshotRestoreEpochSafetyMargin+1 {
		t.Fatalf("new AcquireLease b = %+v, err=%v, want epoch=%d", lNewB, err, 42+snapshotRestoreEpochSafetyMargin+1)
	}
}

func TestEngineEphemeralKeysSkipWALAndWatchRingAndExpire(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var nowMu sync.Mutex
	cur := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return cur
	}

	dir := t.TempDir()
	eng, err := Open(Config{
		Storage:       StorageLocal,
		DataDir:       dir,
		SweepInterval: time.Hour,
		Clock:         clock,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer eng.Close()

	// Write durable keys before and after a storm of ephemeral writes.
	d1, err := eng.CompareAndSwap(ctx, "/kv/tenants/t1/manifest.parquet", []byte("m1"), 0, coord.CASCondition{MustNotExist: true})
	if err != nil {
		t.Fatalf("durable CAS 1: %v", err)
	}
	watchCh, err := eng.Watch(ctx, "/kv/tenants/", 0)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	stBefore, err := eng.Stats(ctx)
	if err != nil {
		t.Fatalf("Stats before: %v", err)
	}

	// Burst 5,000 ephemeral heartbeats (> watchRingSize=4096) across readers.
	const burst = watchRingSize + 904
	var lastEph coord.Entry
	for i := range burst {
		k := fmt.Sprintf("/kv/tenants/t1/control/readers/r-%02d.parquet", i%20)
		e, err := eng.CompareAndSwap(ctx, k, []byte(fmt.Sprintf("hb-%d", i)), 10*time.Second, coord.CASCondition{Ephemeral: true})
		if err != nil {
			t.Fatalf("ephemeral CAS %d: %v", i, err)
		}
		lastEph = e
	}

	stAfter, err := eng.Stats(ctx)
	if err != nil {
		t.Fatalf("Stats after: %v", err)
	}
	// ZERO WAL fsyncs and ZERO durable revision bumps!
	if stAfter.FsyncTotal != stBefore.FsyncTotal {
		t.Fatalf("ephemeral writes caused WAL fsyncs! before=%d after=%d", stBefore.FsyncTotal, stAfter.FsyncTotal)
	}
	if stAfter.Revision != stBefore.Revision {
		t.Fatalf("ephemeral writes bumped durable revision! before=%d after=%d", stBefore.Revision, stAfter.Revision)
	}
	// Live watcher MUST have received ZERO events from the 5,000 ephemeral writes.
	select {
	case ev := <-watchCh:
		t.Fatalf("unexpected Watch event from ephemeral write: %+v", ev)
	default:
	}

	// Durable event d1 MUST STILL be present in watchRing (not evicted by 5,000 ephemeral writes!).
	d2, err := eng.CompareAndSwap(ctx, "/kv/tenants/t1/manifest.parquet", []byte("m2"), 0, coord.CASCondition{ExpectedRevision: d1.Revision})
	if err != nil {
		t.Fatalf("durable CAS 2: %v", err)
	}
	replayCh, err := eng.Watch(ctx, "/kv/tenants/", d1.Revision)
	if err != nil {
		t.Fatalf("Watch replay: %v", err)
	}
	select {
	case ev := <-replayCh:
		if ev.Revision != d2.Revision {
			t.Fatalf("replayed rev=%d, want %d", ev.Revision, d2.Revision)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for replayed durable event after ephemeral storm")
	}

	// Get, ListPrefix (merged with durable keys + paginated), and conditional DeleteIf work on ephemeral entries.
	got, err := eng.Get(ctx, lastEph.Key)
	if err != nil || got.Revision != lastEph.Revision {
		t.Fatalf("Get ephemeral = %+v, err=%v", got, err)
	}
	all, next, err := eng.ListPrefix(ctx, "/kv/tenants/t1/", "", 5)
	if err != nil || len(all) != 5 || next == "" {
		t.Fatalf("ListPrefix page 1 = len %d next=%q err=%v", len(all), next, err)
	}
	if err := eng.DeleteIf(ctx, lastEph.Key, coord.CASCondition{ExpectedRevision: lastEph.Revision, Ephemeral: true}); err != nil {
		t.Fatalf("DeleteIf ephemeral: %v", err)
	}
	if _, err := eng.Get(ctx, lastEph.Key); !errors.Is(err, coord.ErrNotFound) {
		t.Fatalf("expected ErrNotFound after ephemeral delete, got %v", err)
	}

	// Remaining ephemeral entries expire cleanly once clock passes TTL.
	nowMu.Lock()
	cur = cur.Add(11 * time.Second)
	nowMu.Unlock()
	rem, _, err := eng.ListPrefix(ctx, "/kv/tenants/t1/control/readers/", "", 0)
	if err != nil || len(rem) != 0 {
		t.Fatalf("expected all ephemeral heartbeats expired, got %d (err=%v)", len(rem), err)
	}
}

// TestEngineWatchFollowerRingContinuityAndCompactionGap verifies:
//  1. Raft followers applying committed FSMCommands with emitWatch=false still populate
//     watchRing so a newly promoted leader replays recent events on sinceRevision.
//  2. Ring wrap-around and RestoreSnapshot advance watchCompactedRev so requesting a
//     compacted sinceRevision fails explicitly with coord.ErrWatchCompacted rather than
//     silently skipping missed mutations.
func TestEngineWatchFollowerRingContinuityAndCompactionGap(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	eng, err := Open(Config{Storage: StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer eng.Close()

	// Simulate Raft follower applying 5 entries with emitWatch=false.
	var revs []uint64
	now := time.Now().UTC()
	for i := 1; i <= 5; i++ {
		res := eng.ApplyFSMCommand(FSMCommand{
			Op:         FSMOpCAS,
			ProposedAt: now.Add(time.Duration(i) * time.Millisecond),
			Key:        fmt.Sprintf("/kv/tenants/t1/k-%d", i),
			Value:      []byte(fmt.Sprintf("v%d", i)),
		}, false)
		if res.Err != nil {
			t.Fatalf("ApplyFSMCommand %d: %v", i, res.Err)
		}
		revs = append(revs, res.Entry.Revision)
	}

	// Node is promoted to Leader: watcher resuming since revs[1] MUST receive revs[2..4].
	ch, err := eng.Watch(ctx, "/kv/tenants/t1/", revs[1])
	if err != nil {
		t.Fatalf("Watch replay on promoted follower: %v", err)
	}
	for idx := 2; idx < 5; idx++ {
		select {
		case ev := <-ch:
			if ev.Revision != revs[idx] {
				t.Fatalf("replayed rev=%d, want %d", ev.Revision, revs[idx])
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for replayed event %d", idx)
		}
	}

	// Overflow watchRing by 50 events so oldest revisions are evicted.
	totalOverflow := watchRingSize + 50
	for i := 0; i < totalOverflow; i++ {
		res := eng.ApplyFSMCommand(FSMCommand{
			Op:         FSMOpCAS,
			ProposedAt: now.Add(time.Duration(10+i) * time.Millisecond),
			Key:        "/kv/tenants/t1/hot",
			Value:      []byte(fmt.Sprintf("w%d", i)),
		}, false)
		if res.Err != nil {
			t.Fatalf("overflow apply %d: %v", i, res.Err)
		}
	}
	// Evicted revision revs[0] MUST return ErrWatchCompacted.
	if _, err := eng.Watch(ctx, "/kv/tenants/t1/", revs[0]); !errors.Is(err, coord.ErrWatchCompacted) {
		t.Fatalf("Watch on evicted rev err = %v, want ErrWatchCompacted", err)
	}
	// Exact compacted boundary MUST still succeed without gap (all events > boundary remain in ring).
	eng.mu.RLock()
	compacted := eng.watchCompactedRev
	eng.mu.RUnlock()
	if compacted == 0 {
		t.Fatal("expected watchCompactedRev > 0 after ring wrap")
	}
	if _, err := eng.Watch(ctx, "/kv/tenants/t1/", compacted-1); !errors.Is(err, coord.ErrWatchCompacted) {
		t.Fatalf("Watch(compacted-1) err = %v, want ErrWatchCompacted", err)
	}
	exactCh, err := eng.Watch(ctx, "/kv/tenants/t1/", compacted)
	if err != nil {
		t.Fatalf("Watch(compacted) err = %v, want nil", err)
	}
	select {
	case ev := <-exactCh:
		if ev.Revision != compacted+1 {
			t.Fatalf("first event after compacted boundary = %d, want %d", ev.Revision, compacted+1)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first event after compacted boundary")
	}

	// RestoreSnapshot resets watchRing and sets watchCompactedRev = snapshot.Revision.
	snapBytes, snapRev, err := eng.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	eng2, err := Open(Config{Storage: StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatalf("Open eng2: %v", err)
	}
	defer eng2.Close()
	if err := eng2.RestoreSnapshot(snapBytes); err != nil {
		t.Fatalf("RestoreSnapshot: %v", err)
	}
	if _, err := eng2.Watch(ctx, "/kv/tenants/t1/", snapRev-1); !errors.Is(err, coord.ErrWatchCompacted) {
		t.Fatalf("Watch(snapRev-1) after RestoreSnapshot err = %v, want ErrWatchCompacted", err)
	}
	if _, err := eng2.Watch(ctx, "/kv/tenants/t1/", snapRev); err != nil {
		t.Fatalf("Watch(snapRev) after RestoreSnapshot err = %v, want nil", err)
	}
}
