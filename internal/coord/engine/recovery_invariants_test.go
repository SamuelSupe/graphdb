package engine

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

func TestLocalReplayRequiresContiguousSuffixBeyondSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name    string
		base    uint64
		records []uint64
		valid   bool
	}{
		{"lost first record", 0, []uint64{2}, false},
		{"lost middle record", 0, []uint64{1, 3}, false},
		{"repeated record past base", 0, []uint64{1, 2, 2}, false},
		{"snapshot followed by gap", 2, []uint64{1, 2, 4}, false},
		{"overlap after compaction", 2, []uint64{1, 2, 3}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if tc.base != 0 {
				snap, err := BuildSnapshotBytes(tc.base, []coord.Entry{{Key: "base", Revision: tc.base}}, nil, nil, time.Now())
				if err != nil {
					t.Fatal(err)
				}
				if err := WriteLocalSnapshotFile(dir, tc.base, snap); err != nil {
					t.Fatal(err)
				}
			}
			var data []byte
			for _, rev := range tc.records {
				rec := walRecord{Type: walOpPut, Revision: rev, Entry: coord.Entry{Key: fmt.Sprint(rev), Revision: rev}}
				var err error
				data, err = appendWALFrame(data, rec)
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(filepath.Join(dir, "wal.00000000000000000001.log"), data, 0600); err != nil {
				t.Fatal(err)
			}
			e, err := Open(Config{Storage: StorageLocal, DataDir: dir, DisableBackgroundLoop: true})
			if e != nil {
				defer e.Close()
			}
			if !tc.valid {
				if !errors.Is(err, ErrWALCorrupt) || e != nil {
					t.Fatalf("recovered a non-contiguous log, err=%v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, err := e.Get(context.Background(), "base"); err != nil {
				t.Fatal(err)
			}
			if entry, err := e.Get(context.Background(), "3"); err != nil || entry.Revision != 3 {
				t.Fatalf("lost suffix, entry=%v err=%v", entry, err)
			}
			if _, err := e.Get(context.Background(), "1"); !errors.Is(err, coord.ErrNotFound) {
				t.Fatalf("replayed compacted key, err=%v", err)
			}
		})
	}
}

func TestReplayReturnsFirstApplyErrorWithoutRetry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal")
	data, err := appendWALFrame(nil, walRecord{Type: walOpDelete, Revision: 1, Key: "removed"})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	stop := errors.New("stop applying this WAL")
	calls := 0
	n, _, err := replayWALFile(path, false, func(walRecord) error {
		calls++
		if calls == 1 {
			return stop
		}
		return nil
	})
	if calls != 1 || n != 0 || !errors.Is(err, stop) {
		t.Fatalf("apply calls=%d replayed=%d err=%v", calls, n, err)
	}
}

func TestSnapshotRejectsAmbiguousOrFutureEntriesBeforeRestore(t *testing.T) {
	ctx := context.Background()
	e, err := Open(Config{Storage: StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if _, err := e.CompareAndSwap(ctx, "original", []byte("ok"), 0, coord.CASCondition{}); err != nil {
		t.Fatal(err)
	}
	for name, p := range map[string]snapshotPayload{
		"repeated key":       {Revision: 2, Entries: []coord.Entry{{Key: "row", Revision: 1}, {Key: "row", Revision: 2}}},
		"future entry":       {Revision: 1, Entries: []coord.Entry{{Key: "row", Revision: 2}}},
		"ephemeral revision": {Revision: ephemeralRevMask | 1},
	} {
		t.Run(name, func(t *testing.T) {
			raw, err := encodeSnapshotBinary(p)
			if err != nil {
				t.Fatal(err)
			}
			if err := e.RestoreSnapshot(raw); err == nil {
				t.Fatal("restore admitted invalid state")
			}
			if got, err := e.Get(ctx, "original"); err != nil || string(got.Value) != "ok" {
				t.Fatalf("restore changed live state, err=%v", err)
			}
		})
	}
}

func TestEpochAndRevisionExhaustionCannotPublishWrappedWrites(t *testing.T) {
	ctx := context.Background()
	e, err := Open(Config{Storage: StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if err := e.EnsureMinEpoch(ctx, "stream", math.MaxInt64-1); err != nil {
		t.Fatal(err)
	}
	last, err := e.AcquireLease(ctx, "stream", "a", time.Minute)
	if err != nil || last.FenceEpoch != math.MaxInt64 {
		t.Fatalf("last epoch=%d err=%v", last.FenceEpoch, err)
	}
	if err := e.ReleaseLease(ctx, "stream", "a", last.FenceToken, last.FenceEpoch); err != nil {
		t.Fatal(err)
	}
	before, err := e.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.AcquireLease(ctx, "stream", "b", time.Minute); err == nil {
		t.Error("accepted a wrapped writer epoch")
	}
	after, err := e.Stats(ctx)
	if err != nil || after.Revision != before.Revision {
		t.Errorf("epoch overflow mutated state, %v -> %v err=%v", before.Revision, after.Revision, err)
	}
	data, err := BuildSnapshotBytes(ephemeralRevMask-2, nil, nil, nil, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if err := e.RestoreSnapshot(data); err != nil {
		t.Fatal(err)
	}
	if got, err := e.CompareAndSwap(ctx, "last", nil, 0, coord.CASCondition{}); err != nil || got.Revision != ephemeralRevMask-1 {
		t.Fatalf("last revision=%d err=%v", got.Revision, err)
	}
	if _, err := e.CompareAndSwap(ctx, "overflow", nil, 0, coord.CASCondition{}); err == nil {
		t.Error("durable CAS consumed an ephemeral revision")
	}
	if _, err := e.Get(ctx, "overflow"); !errors.Is(err, coord.ErrNotFound) {
		t.Fatalf("exhausted write became visible, err=%v", err)
	}
}

func TestFSMRequiresLeaderTimeForReproducibleExpiry(t *testing.T) {
	ctx := context.Background()
	e, err := Open(Config{Storage: StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	cmd := FSMCommand{Op: FSMOpCAS, Key: "ttl", TTL: time.Second}
	if res := e.ApplyFSMCommand(cmd, false); res.Err == nil {
		t.Error("replicated expiry depended on local time")
	}
	res := e.ApplyFSMBatch([][]byte{EncodeFSMCommand(cmd)}, false)
	if res[0].Err == nil {
		t.Error("batched replicated expiry depended on local time")
	}
	if _, err := e.Get(ctx, "ttl"); !errors.Is(err, coord.ErrNotFound) {
		t.Fatalf("invalid command changed the store, err=%v", err)
	}
}

func TestCommittedTTLSurvivesLocalReplay(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 1).UTC()
	cfg := Config{Storage: StorageLocal, DataDir: t.TempDir(), Clock: func() time.Time { return now }, DisableBackgroundLoop: true}
	e, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	boundary := time.Duration(math.MaxInt64 - now.UnixNano())
	end := time.Unix(0, math.MaxInt64)
	valid, err := e.CompareAndSwap(ctx, "edge", nil, boundary, coord.CASCondition{})
	if err != nil || !valid.ExpiresAt.Equal(end) {
		t.Fatalf("boundary expiration %v, %v", valid, err)
	}
	l, err := e.AcquireLease(ctx, "edge", "writer", boundary)
	if err != nil || !l.ExpiresAt.Equal(end) {
		t.Fatalf("boundary lease %v, %v", l, err)
	}
	_, putErr := e.CompareAndSwap(ctx, "out", nil, boundary+1, coord.CASCondition{})
	_, leaseErr := e.AcquireLease(ctx, "out", "writer", boundary+1)
	_, renewErr := e.RenewLease(ctx, "edge", "writer", l.FenceToken, l.FenceEpoch, boundary+1)
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if entry, err := reopened.Get(ctx, "edge"); err != nil || !entry.ExpiresAt.Equal(end) {
		t.Errorf("lost edge value at reopen %v %v", entry, err)
	}
	if entry, err := reopened.Get(ctx, "out"); putErr == nil || !errors.Is(err, coord.ErrNotFound) {
		t.Errorf("accepted an unrepresentable TTL: put %v, reopened %v %v", putErr, entry, err)
	}
	if after, err := reopened.GetLease(ctx, "edge"); renewErr == nil || err != nil || !after.ExpiresAt.Equal(end) {
		t.Errorf("unrepresentable renewal changed lease: %v %v %v", renewErr, after.ExpiresAt, err)
	}
	if after, err := reopened.GetLease(ctx, "out"); leaseErr == nil || !errors.Is(err, coord.ErrNotFound) {
		t.Errorf("accepted unrepresentable lease: %v %v %v", leaseErr, after.ExpiresAt, err)
	}
}
func TestRejectedFSMInputsDoNotChangeSnapshot(t *testing.T) {
	e, err := Open(Config{Storage: StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	now := time.Now().UTC()
	for _, c := range []FSMCommand{
		{Op: FSMOpCAS, Key: "zero-time"},
		{Op: FSMOpCAS, ProposedAt: now},
		{Op: FSMOpAcquireLease, ProposedAt: now, Namespace: "n", OwnerID: "owner", TTL: time.Minute},
		{Op: FSMOpAcquireLease, ProposedAt: now, Namespace: "n", OwnerID: "owner", GeneratedToken: "fixed"},
		{Op: FSMOpEnsureMinEpoch, ProposedAt: now, Epoch: 5},
		{Op: FSMOpCAS, ProposedAt: now, Key: "temporary", Cond: coord.CASCondition{Ephemeral: true}},
	} {
		if res := e.ApplyFSMCommand(c, true); res.Err == nil {
			t.Errorf("accepted incomplete durable op %v, key %q namespace %q", c.Op, c.Key, c.Namespace)
		}
	}
	raw, rev, err := e.SnapshotRaw(context.Background())
	if err != nil || rev != 0 {
		t.Fatalf("rejected proposals changed revision %d: %v", rev, err)
	}
	if _, err := DecodeSnapshot(raw); err != nil {
		t.Fatalf("invalid empty snapshot: %v", err)
	}
}
