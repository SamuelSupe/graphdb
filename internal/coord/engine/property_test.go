package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

// TestProp_EngineStateMachineModelEquivalence verifies that random sequences of
// Put, CAS, Delete, TTL expiry, ListPrefix pagination, and Snapshot round-trips
// match a simple reference map model 100% (covers Bug #10 + sorted key index).
func TestProp_EngineStateMachineModelEquivalence(t *testing.T) {
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(0xC00D2026, 0xCAFEBABE))

	var nowMu sync.Mutex
	curTime := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return curTime
	}
	advance := func(d time.Duration) {
		nowMu.Lock()
		curTime = curTime.Add(d)
		nowMu.Unlock()
	}

	dir := t.TempDir()
	eng, err := Open(Config{
		Storage:       StorageLocal,
		DataDir:       dir,
		Clock:         clock,
		SweepInterval: time.Hour, // control expiry deterministically via clock
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	type modelEntry struct {
		val       []byte
		rev       uint64
		expiresAt time.Time
	}
	model := make(map[string]modelEntry)
	prefixes := []string{"/a/", "/b/", "/tenants/t1/", "/tenants/t2/"}
	keyPool := make([]string, 40)
	for i := range keyPool {
		keyPool[i] = fmt.Sprintf("%sk%02d", prefixes[i%len(prefixes)], i)
	}

	alive := func(k string) (modelEntry, bool) {
		m, ok := model[k]
		if !ok {
			return modelEntry{}, false
		}
		if !m.expiresAt.IsZero() && !clock().Before(m.expiresAt) {
			delete(model, k)
			return modelEntry{}, false
		}
		return m, true
	}

	for step := range 400 {
		op := rng.IntN(100)
		k := keyPool[rng.IntN(len(keyPool))]

		switch {
		case op < 40: // Put / CAS
			val := make([]byte, rng.IntN(64))
			for i := range val {
				val[i] = byte(rng.IntN(256))
			}
			var ttl time.Duration
			if rng.IntN(4) == 0 {
				ttl = time.Duration(1+rng.IntN(5)) * time.Second
			}
			m, exists := alive(k)
			var cond coord.CASCondition
			switch rng.IntN(4) {
			case 0:
				cond.MustNotExist = true
			case 1:
				cond.MustExist = true
			case 2:
				if exists && rng.IntN(2) == 0 {
					cond.ExpectedRevision = m.rev
				} else {
					cond.ExpectedRevision = uint64(rng.IntN(20) + 1)
				}
			}
			got, err := eng.CompareAndSwap(ctx, k, val, ttl, cond)
			wantConflict := (cond.MustNotExist && exists) ||
				(cond.MustExist && !exists) ||
				(cond.ExpectedRevision > 0 && (!exists || m.rev != cond.ExpectedRevision))
			if wantConflict {
				if err == nil {
					t.Fatalf("step %d: expected CAS error for key=%q cond=%+v exists=%v modelRev=%d, got %+v", step, k, cond, exists, m.rev, got)
				}
			} else {
				if err != nil {
					t.Fatalf("step %d: unexpected CAS error for key=%q cond=%+v: %v", step, k, cond, err)
				}
				var exp time.Time
				if ttl > 0 {
					exp = clock().Add(ttl)
				}
				model[k] = modelEntry{val: val, rev: got.Revision, expiresAt: exp}
			}

		case op < 60: // DeleteIf
			m, exists := alive(k)
			var cond coord.CASCondition
			if rng.IntN(2) == 0 && exists {
				cond.ExpectedRevision = m.rev
			} else if rng.IntN(2) == 0 {
				cond.MustExist = true
			}
			err := eng.DeleteIf(ctx, k, cond)
			if cond.MustExist && !exists {
				if !errors.Is(err, coord.ErrNotFound) {
					t.Fatalf("step %d: DeleteIf MustExist err=%v, want ErrNotFound", step, err)
				}
			} else if err != nil {
				t.Fatalf("step %d: DeleteIf unexpected err=%v", step, err)
			} else {
				delete(model, k)
			}

		case op < 75: // Advance virtual clock
			advance(time.Duration(1+rng.IntN(3)) * time.Second)

		case op < 90: // Paginated ListPrefix must match sorted live model keys
			pfx := prefixes[rng.IntN(len(prefixes))]
			if rng.IntN(3) == 0 {
				pfx = ""
			}
			pageSize := 1 + rng.IntN(7)
			var gotKeys []string
			after := ""
			for {
				items, next, err := eng.ListPrefix(ctx, pfx, after, pageSize)
				if err != nil {
					t.Fatalf("step %d: ListPrefix: %v", step, err)
				}
				for _, item := range items {
					gotKeys = append(gotKeys, item.Key)
					m, ok := alive(item.Key)
					if !ok || !bytes.Equal(m.val, item.Value) || m.rev != item.Revision {
						t.Fatalf("step %d: ListPrefix entry mismatch for %q: got=%+v model=%+v ok=%v", step, item.Key, item, m, ok)
					}
				}
				if next == "" {
					break
				}
				if next <= after {
					t.Fatalf("step %d: non-advancing cursor %q <= %q", step, next, after)
				}
				after = next
			}
			var wantKeys []string
			for mk := range model {
				if _, ok := alive(mk); ok && (pfx == "" || strings.HasPrefix(mk, pfx)) {
					wantKeys = append(wantKeys, mk)
				}
			}
			slices.Sort(wantKeys)
			if !slices.Equal(gotKeys, wantKeys) {
				t.Fatalf("step %d: ListPrefix(%q) keys=%v, want %v", step, pfx, gotKeys, wantKeys)
			}

		default: // Snapshot round-trip & restart equivalence
			snapBytes, snapRev, err := eng.Snapshot(ctx)
			if err != nil {
				t.Fatalf("step %d: Snapshot: %v", step, err)
			}
			p, err := decodeSnapshotBinary(snapBytes)
			if err != nil || p.Revision != snapRev {
				t.Fatalf("step %d: decodeSnapshotBinary rev=%d want %d err=%v", step, p.Revision, snapRev, err)
			}
			if err := eng.Close(); err != nil {
				t.Fatalf("step %d: Close: %v", step, err)
			}
			eng, err = Open(Config{Storage: StorageLocal, DataDir: dir, Clock: clock, SweepInterval: time.Hour})
			if err != nil {
				t.Fatalf("step %d: Reopen: %v", step, err)
			}
			for _, mk := range keyPool {
				m, exists := alive(mk)
				got, err := eng.Get(ctx, mk)
				if exists {
					if err != nil || !bytes.Equal(got.Value, m.val) || got.Revision != m.rev {
						t.Fatalf("step %d: post-reopen Get(%q) = %+v err=%v, want %+v", step, mk, got, err, m)
					}
				} else if !errors.Is(err, coord.ErrNotFound) {
					t.Fatalf("step %d: post-reopen expired/deleted Get(%q) = %+v err=%v, want ErrNotFound", step, mk, got, err)
				}
			}
		}
	}
	_ = eng.Close()
}

// TestProp_EngineConcurrentWALCrashRecoveryModelEquivalence turns Bug #1 into
// a property test: concurrent writes across 16 goroutines MUST write strictly
// increasing revisions to WAL and recover 100% of acknowledged winners after reopen.
func TestProp_EngineConcurrentWALCrashRecoveryModelEquivalence(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	eng, err := Open(Config{Storage: StorageLocal, DataDir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	const workers = 16
	const opsPerWorker = 40
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range opsPerWorker {
				key := fmt.Sprintf("/w%02d/k%03d", id, i)
				val := []byte(fmt.Sprintf("val-%02d-%03d", id, i))
				if _, err := eng.CompareAndSwap(ctx, key, val, 0, coord.CASCondition{MustNotExist: true}); err != nil {
					errCh <- fmt.Errorf("worker %d op %d: %w", id, i, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	beforeItems, _, err := eng.ListPrefix(ctx, "", "", 0)
	if err != nil {
		t.Fatalf("ListPrefix before close: %v", err)
	}
	if len(beforeItems) != workers*opsPerWorker {
		t.Fatalf("committed count = %d, want %d", len(beforeItems), workers*opsPerWorker)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Property: On-disk WAL frames MUST have strictly increasing revisions (INV-1).
	walFiles, err := listNumberedFiles(dir, walFilePrefix, walFileSuffix)
	if err != nil || len(walFiles) == 0 {
		t.Fatalf("list WAL files: %v, count=%d", err, len(walFiles))
	}
	var prevRev uint64
	for _, wf := range walFiles {
		_, _, err := replayWALFile(wf.path, false, func(rec walRecord) error {
			if rec.Revision <= prevRev {
				return fmt.Errorf("non-monotonic WAL revision: %d <= %d in %s", rec.Revision, prevRev, wf.path)
			}
			prevRev = rec.Revision
			return nil
		})
		if err != nil {
			t.Fatalf("WAL monotonicity check failed: %v", err)
		}
	}

	// Property: Reopening recovers 100% of acknowledged entries with identical revisions & values.
	reopened, err := Open(Config{Storage: StorageLocal, DataDir: dir})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer reopened.Close()
	afterItems, _, err := reopened.ListPrefix(ctx, "", "", 0)
	if err != nil || len(afterItems) != len(beforeItems) {
		t.Fatalf("post-recovery count = %d, want %d (err=%v)", len(afterItems), len(beforeItems), err)
	}
	for i := range beforeItems {
		if beforeItems[i].Key != afterItems[i].Key ||
			beforeItems[i].Revision != afterItems[i].Revision ||
			!bytes.Equal(beforeItems[i].Value, afterItems[i].Value) {
			t.Fatalf("entry[%d] mismatch after recovery: before=%+v after=%+v", i, beforeItems[i], afterItems[i])
		}
	}
}

// TestProp_EngineCancelledContextNeverSplitsMemoryAndWAL turns Bug #2 into a
// property test: concurrent writes with pre-canceled and short-deadline contexts
// MUST NEVER leave memory and durable WAL out of sync.
func TestProp_EngineCancelledContextNeverSplitsMemoryAndWAL(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(Config{Storage: StorageLocal, DataDir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	var wg sync.WaitGroup
	for w := range 12 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(id+1), 0x9999))
			for i := range 30 {
				var cctx context.Context
				var cancel context.CancelFunc
				switch rng.IntN(3) {
				case 0: // already canceled
					cctx, cancel = context.WithCancel(context.Background())
					cancel()
				case 1: // microsecond deadline racing commitLoop
					cctx, cancel = context.WithTimeout(context.Background(), time.Duration(rng.IntN(50))*time.Microsecond)
				default:
					cctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
				}
				key := fmt.Sprintf("/cancel/k-%02d", rng.IntN(15))
				_, _ = eng.CompareAndSwap(cctx, key, []byte(fmt.Sprintf("w%d-i%d", id, i)), 0, coord.CASCondition{})
				cancel()
			}
		}(w)
	}
	wg.Wait()

	beforeItems, _, err := eng.ListPrefix(context.Background(), "", "", 0)
	if err != nil {
		t.Fatalf("ListPrefix before close: %v", err)
	}
	beforeStats, _ := eng.Stats(context.Background())
	if err := eng.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(Config{Storage: StorageLocal, DataDir: dir})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer reopened.Close()
	afterItems, _, err := reopened.ListPrefix(context.Background(), "", "", 0)
	if err != nil {
		t.Fatalf("ListPrefix after reopen: %v", err)
	}
	afterStats, _ := reopened.Stats(context.Background())
	if beforeStats.Revision != afterStats.Revision || len(beforeItems) != len(afterItems) {
		t.Fatalf("memory/WAL split detected! before(rev=%d keys=%d) != after(rev=%d keys=%d)",
			beforeStats.Revision, len(beforeItems), afterStats.Revision, len(afterItems))
	}
	for i := range beforeItems {
		if beforeItems[i].Key != afterItems[i].Key ||
			beforeItems[i].Revision != afterItems[i].Revision ||
			!bytes.Equal(beforeItems[i].Value, afterItems[i].Value) {
			t.Fatalf("memory/WAL divergence on %q: before=%+v after=%+v", beforeItems[i].Key, beforeItems[i], afterItems[i])
		}
	}
}

// TestProp_EngineWatchStrictMonotonicityAndZeroMissedEvents turns Bug #3 into a
// property test: concurrent writes MUST emit strictly increasing Watch revisions
// with zero gaps or out-of-order deliveries.
func TestProp_EngineWatchStrictMonotonicityAndZeroMissedEvents(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	eng, err := Open(Config{Storage: StorageLocal, DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer eng.Close()

	watchCh, err := eng.Watch(ctx, "/w/", 0)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}

	const totalOps = 120
	received := make([]coord.WatchEvent, 0, totalOps)
	var watchErr error
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		var prev uint64
		for ev := range watchCh {
			if ev.Revision <= prev {
				watchErr = fmt.Errorf("out-of-order watch revision: %d <= %d", ev.Revision, prev)
				return
			}
			prev = ev.Revision
			received = append(received, ev)
			if len(received) == totalOps {
				return
			}
		}
	}()

	var wg sync.WaitGroup
	for w := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range totalOps / 8 {
				key := fmt.Sprintf("/w/k-%02d-%02d", id, i)
				if _, err := eng.CompareAndSwap(ctx, key, []byte("v"), 0, coord.CASCondition{MustNotExist: true}); err != nil {
					t.Errorf("CAS %s: %v", key, err)
				}
			}
		}(w)
	}
	wg.Wait()

	select {
	case <-watchDone:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for %d watch events (got %d)", totalOps, len(received))
	}
	if watchErr != nil {
		t.Fatal(watchErr)
	}

	// Replaying since midpoint revision must deliver exact remaining events in strictly ascending order.
	midRev := received[len(received)/2].Revision
	replayCh, err := eng.Watch(ctx, "/w/", midRev)
	if err != nil {
		t.Fatalf("replay Watch: %v", err)
	}
	wantRemaining := len(received) - len(received)/2 - 1
	var lastReplay uint64 = midRev
	for range wantRemaining {
		select {
		case ev := <-replayCh:
			if ev.Revision <= lastReplay {
				t.Fatalf("replay out of order: %d <= %d", ev.Revision, lastReplay)
			}
			lastReplay = ev.Revision
		case <-time.After(time.Second):
			t.Fatalf("replay missed events after rev %d", midRev)
		}
	}
	cancel()
}

// TestProp_EngineLeasesNeverImmortalAndEpochStrictlyMonotonic turns Bug #7
// (+ INV-4, INV-5, INV-6) into a randomized property test.
func TestProp_EngineLeasesNeverImmortalAndEpochStrictlyMonotonic(t *testing.T) {
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(0x1EA5E, 0xFE4CE))

	var mu sync.Mutex
	now := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}

	eng, err := Open(Config{Storage: StorageMemory, Clock: clock})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer eng.Close()

	// Property INV-6: ttl <= 0 MUST ALWAYS be rejected on AcquireLease and RenewLease.
	for _, badTTL := range []time.Duration{0, -time.Millisecond, -time.Hour} {
		if _, err := eng.AcquireLease(ctx, "tenant:a", "w1", badTTL); err == nil {
			t.Fatalf("AcquireLease accepted non-positive ttl %s", badTTL)
		}
		if _, err := eng.RenewLease(ctx, "tenant:a", "w1", "tok", 1, badTTL); err == nil {
			t.Fatalf("RenewLease accepted non-positive ttl %s", badTTL)
		}
	}

	owners := []string{"w1", "w2", "w3", "w4", "w5"}
	const ns = "tenant:prop"
	var (
		highestEpoch int64
		staleFences  []coord.FenceCheck
		curLease     coord.Lease
		hasActive    bool
	)

	for step := range 300 {
		switch rng.IntN(5) {
		case 0, 1: // AcquireLease by random owner
			owner := owners[rng.IntN(len(owners))]
			ttl := time.Duration(1+rng.IntN(5)) * time.Second
			l, err := eng.AcquireLease(ctx, ns, owner, ttl)
			activeNow := hasActive && curLease.Active(clock())
			if activeNow && curLease.OwnerID != owner {
				if !errors.Is(err, coord.ErrLeaseHeld) {
					t.Fatalf("step %d: mutual exclusion violated! active=%+v attacker=%q err=%v", step, curLease, owner, err)
				}
			} else {
				if err != nil {
					t.Fatalf("step %d: expected AcquireLease success for %q, got %v", step, owner, err)
				}
				if l.ExpiresAt.IsZero() {
					t.Fatalf("step %d: immortal lease returned: %+v", step, l)
				}
				if activeNow && curLease.OwnerID == owner {
					if l.FenceEpoch != curLease.FenceEpoch || l.FenceToken != curLease.FenceToken {
						t.Fatalf("step %d: same-owner refresh altered epoch/token: %+v -> %+v", step, curLease, l)
					}
				} else {
					if l.FenceEpoch <= highestEpoch {
						t.Fatalf("step %d: FenceEpoch regressed or stalled: %d <= %d", step, l.FenceEpoch, highestEpoch)
					}
					if hasActive {
						staleFences = append(staleFences, coord.FenceCheck{
							Namespace: ns, OwnerID: curLease.OwnerID,
							FenceToken: curLease.FenceToken, FenceEpoch: curLease.FenceEpoch,
						})
					}
					highestEpoch = l.FenceEpoch
				}
				curLease, hasActive = l, true
			}

		case 2: // ReleaseLease
			if hasActive && curLease.Active(clock()) {
				if err := eng.ReleaseLease(ctx, ns, curLease.OwnerID, curLease.FenceToken, curLease.FenceEpoch); err != nil {
					t.Fatalf("step %d: ReleaseLease: %v", step, err)
				}
				staleFences = append(staleFences, coord.FenceCheck{
					Namespace: ns, OwnerID: curLease.OwnerID,
					FenceToken: curLease.FenceToken, FenceEpoch: curLease.FenceEpoch,
				})
				hasActive = false
			}

		case 3: // EnsureMinEpoch random jump
			bump := highestEpoch + int64(1+rng.IntN(10))
			if err := eng.EnsureMinEpoch(ctx, ns, bump); err != nil {
				t.Fatalf("step %d: EnsureMinEpoch: %v", step, err)
			}
			if hasActive && curLease.FenceEpoch < bump {
				staleFences = append(staleFences, coord.FenceCheck{
					Namespace: ns, OwnerID: curLease.OwnerID,
					FenceToken: curLease.FenceToken, FenceEpoch: curLease.FenceEpoch,
				})
				hasActive = false
			}
			highestEpoch = max(highestEpoch, bump)

		case 4: // Advance clock
			mu.Lock()
			now = now.Add(time.Duration(1+rng.IntN(4)) * time.Second)
			mu.Unlock()
		}

		// Property INV-4: EVERY historical stale fence MUST be rejected by CompareAndSwap.
		if len(staleFences) > 0 {
			sf := staleFences[rng.IntN(len(staleFences))]
			if _, err := eng.CompareAndSwap(ctx, "/fenced/k", []byte("bad"), 0, coord.CASCondition{RequireFence: &sf}); !errors.Is(err, coord.ErrLeaseFenced) {
				t.Fatalf("step %d: stale fence %+v was NOT rejected (cur=%+v err=%v)", step, sf, curLease, err)
			}
		}
	}
}

// TestProp_EngineWALCorruptionVsTornTailClassification turns Bug #8 into a
// randomized fault-injection property test across 40 trials.
func TestProp_EngineWALCorruptionVsTornTailClassification(t *testing.T) {
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(0xBADF00D, 0x123456))

	// Exhaustive property: flipping a bit at EVERY byte offset 0..len(wal)-1 of
	// a multi-frame WAL MUST return ErrWALCorrupt (zero silent truncation holes).
	exhDir := t.TempDir()
	exhEng, err := Open(Config{Storage: StorageLocal, DataDir: exhDir})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		_, _ = exhEng.CompareAndSwap(ctx, fmt.Sprintf("/exh/%d", i), []byte("exhaustive-wal-check"), 0, coord.CASCondition{})
	}
	_ = exhEng.Close()
	exhRaw, err := os.ReadFile(filepath.Join(exhDir, fmt.Sprintf("%s%020d%s", walFilePrefix, 1, walFileSuffix)))
	if err != nil {
		t.Fatal(err)
	}
	for offset := range exhRaw {
		tmpDir := t.TempDir()
		mut := append([]byte(nil), exhRaw...)
		mut[offset] ^= 0x80
		if err := os.WriteFile(filepath.Join(tmpDir, fmt.Sprintf("%s%020d%s", walFilePrefix, 1, walFileSuffix)), mut, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(Config{Storage: StorageLocal, DataDir: tmpDir}); !errors.Is(err, ErrWALCorrupt) {
			t.Fatalf("exhaustive bit-flip at offset %d/%d NOT detected as ErrWALCorrupt: err=%v", offset, len(exhRaw), err)
		}
	}

	for trial := range 20 {
		// Sub-property A: Random single-bit flip anywhere in any committed WAL frame
		// (including header magic/ver/op/payloadLen/headerCRC, payload, and frame CRC)
		// MUST return ErrWALCorrupt — never silently misclassified as torn tail (Bug #11).
		dir := t.TempDir()
		eng, err := Open(Config{Storage: StorageLocal, DataDir: dir})
		if err != nil {
			t.Fatal(err)
		}
		for i := range 5 {
			_, _ = eng.CompareAndSwap(ctx, fmt.Sprintf("/k/%d", i), []byte("payload-data-for-crc"), 0, coord.CASCondition{})
		}
		_ = eng.Close()

		walPath := filepath.Join(dir, fmt.Sprintf("%s%020d%s", walFilePrefix, 1, walFileSuffix))
		raw, err := os.ReadFile(walPath)
		if err != nil {
			t.Fatal(err)
		}
		corrupt := append([]byte(nil), raw...)
		idx := rng.IntN(len(corrupt))
		corrupt[idx] ^= byte(1 << uint(rng.IntN(8)))
		if err := os.WriteFile(walPath, corrupt, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(Config{Storage: StorageLocal, DataDir: dir}); !errors.Is(err, ErrWALCorrupt) {
			t.Fatalf("trial %d: bit-flip at offset %d/%d NOT detected as ErrWALCorrupt: err=%v", trial, idx, len(corrupt), err)
		}

		// Sub-property B: Truncation in a NON-FINAL WAL segment MUST return ErrWALCorrupt (Bug #8).
		dir2 := t.TempDir()
		wal1 := filepath.Join(dir2, fmt.Sprintf("%s%020d%s", walFilePrefix, 1, walFileSuffix))
		wal2 := filepath.Join(dir2, fmt.Sprintf("%s%020d%s", walFilePrefix, 2, walFileSuffix))
		// Put a valid frame + torn tail into wal1, AND a valid wal2 after it.
		extra, _ := appendWALFrame(nil, walRecord{Type: walOpPut, Revision: 99, Entry: coord.Entry{Key: "/torn", Value: []byte("partial")}})
		torn1 := append(append([]byte(nil), raw...), extra[:len(extra)-3]...)
		if err := os.WriteFile(wal1, torn1, 0o600); err != nil {
			t.Fatal(err)
		}
		frame2, _ := appendWALFrame(nil, walRecord{Type: walOpPut, Revision: 100, Entry: coord.Entry{Key: "/later", Value: []byte("ok")}})
		if err := os.WriteFile(wal2, frame2, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(Config{Storage: StorageLocal, DataDir: dir2}); !errors.Is(err, ErrWALCorrupt) {
			t.Fatalf("trial %d: truncated non-final WAL segment was silently accepted: err=%v", trial, err)
		}
	}
}

// TestProp_EngineConcurrentCompactionZeroDataLoss turns Bug #9 into a stress
// property test: concurrent CompactLocal calls racing 16 writer goroutines MUST
// NEVER lose a single acknowledged commit across close & reopen.
func TestProp_EngineConcurrentCompactionZeroDataLoss(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	eng, err := Open(Config{Storage: StorageLocal, DataDir: dir, SweepInterval: time.Hour})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	const writers = 12
	const opsPerWriter = 40
	var done atomic.Bool
	var compactWG sync.WaitGroup
	compactWG.Add(1)
	go func() {
		defer compactWG.Done()
		for !done.Load() {
			if err := eng.CompactLocal(ctx); err != nil {
				t.Errorf("CompactLocal during concurrent writes: %v", err)
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()

	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range opsPerWriter {
				key := fmt.Sprintf("/c/w%02d/k%03d", id, i)
				val := []byte(fmt.Sprintf("v-%02d-%03d", id, i))
				if _, err := eng.CompareAndSwap(ctx, key, val, 0, coord.CASCondition{MustNotExist: true}); err != nil {
					t.Errorf("CAS %s: %v", key, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	done.Store(true)
	compactWG.Wait()

	if err := eng.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(Config{Storage: StorageLocal, DataDir: dir})
	if err != nil {
		t.Fatalf("Reopen after concurrent compactions: %v", err)
	}
	defer reopened.Close()

	items, _, err := reopened.ListPrefix(ctx, "/c/", "", 0)
	if err != nil {
		t.Fatalf("ListPrefix: %v", err)
	}
	want := writers * opsPerWriter
	if len(items) != want {
		t.Fatalf("DATA LOSS during concurrent compaction! recovered=%d want=%d", len(items), want)
	}
}

// TestProp_EngineWALPartialWriteRollbackPreservesRecoverability turns Bug #12
// (discovered during the formal proof of INV-2) into a randomized fault-injection
// property test: injected partial WAL writes (simulating ENOSPC) and fdatasync
// failures (simulating EIO) MUST be rolled back cleanly so subsequent committed
// writes never land after torn bytes and full recovery succeeds with zero phantom
// or lost keys.
func TestProp_EngineWALPartialWriteRollbackPreservesRecoverability(t *testing.T) {
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(0x12B06, 0xA110C))
	errInjectedSpace := errors.New("injected ENOSPC partial write")
	errInjectedSync := errors.New("injected EIO fdatasync failure")

	for trial := range 30 {
		dir := t.TempDir()
		eng, err := Open(Config{Storage: StorageLocal, DataDir: dir, SweepInterval: time.Hour})
		if err != nil {
			t.Fatalf("trial %d Open: %v", trial, err)
		}

		expected := make(map[string]string)
		// Fault injection state read exclusively by commitLoop (via writeFn/syncFn).
		var faultMode atomic.Int32 // 0=ok, 1=partial write, 2=fdatasync fail
		var partialCut atomic.Int64

		eng.wal.writeFn = func(data []byte) (int, error) {
			if faultMode.Load() == 1 {
				cut := int(partialCut.Load())
				if cut <= 0 || cut >= len(data) {
					cut = max(1, len(data)/2)
				}
				n, _ := eng.wal.file.Write(data[:cut])
				return n, errInjectedSpace
			}
			return eng.wal.file.Write(data)
		}
		eng.wal.syncFn = func() error {
			if faultMode.Load() == 2 {
				return errInjectedSync
			}
			return coord.Fdatasync(eng.wal.file)
		}

		for step := range 25 {
			key := fmt.Sprintf("/k/%02d", rng.IntN(8))
			val := fmt.Sprintf("t%d-s%d", trial, step)
			mode := rng.IntN(3) // ~1/3 normal, ~1/3 partial write, ~1/3 fdatasync fail
			faultMode.Store(int32(mode))
			partialCut.Store(int64(1 + rng.IntN(32)))

			_, err := eng.CompareAndSwap(ctx, key, []byte(val), 0, coord.CASCondition{})
			if mode == 0 {
				if err != nil {
					t.Fatalf("trial %d step %d: expected clean commit, got %v", trial, step, err)
				}
				expected[key] = val
			} else {
				if err == nil {
					t.Fatalf("trial %d step %d mode %d: expected injected error, got nil", trial, step, mode)
				}
			}
		}

		// Reset hooks and write one final committed key after all injected faults.
		faultMode.Store(0)
		if _, err := eng.CompareAndSwap(ctx, "/final", []byte("committed"), 0, coord.CASCondition{}); err != nil {
			t.Fatalf("trial %d final CAS after fault rollbacks failed: %v", trial, err)
		}
		expected["/final"] = "committed"

		if err := eng.Close(); err != nil {
			t.Fatalf("trial %d Close: %v", trial, err)
		}

		// Reopen MUST NOT hit ErrWALCorrupt and MUST match expected 100%.
		reopened, err := Open(Config{Storage: StorageLocal, DataDir: dir, SweepInterval: time.Hour})
		if err != nil {
			t.Fatalf("trial %d Reopen failed (mid-file torn bytes leaked!): %v", trial, err)
		}
		items, _, err := reopened.ListPrefix(ctx, "/", "", 0)
		_ = reopened.Close()
		if err != nil {
			t.Fatalf("trial %d ListPrefix: %v", trial, err)
		}
		if len(items) != len(expected) {
			t.Fatalf("trial %d recovered key count=%d want=%d", trial, len(items), len(expected))
		}
		for _, it := range items {
			if want, ok := expected[it.Key]; !ok || string(it.Value) != want {
				t.Fatalf("trial %d key %q=%q want=%q (ok=%v)", trial, it.Key, string(it.Value), want, ok)
			}
		}
	}

	// Sub-property: if rollback itself fails (double-fault), WAL enters poisoned
	// fail-fast state and refuses all subsequent writes with ErrWALCorrupt.
	poisonDir := t.TempDir()
	pEng, err := Open(Config{Storage: StorageLocal, DataDir: poisonDir, SweepInterval: time.Hour})
	if err != nil {
		t.Fatalf("poison Open: %v", err)
	}
	defer pEng.Close()
	if _, err := pEng.CompareAndSwap(ctx, "/ok", []byte("1"), 0, coord.CASCondition{}); err != nil {
		t.Fatalf("poison baseline CAS: %v", err)
	}
	pEng.wal.writeFn = func(data []byte) (int, error) {
		_ = pEng.wal.file.Close() // force rollback Truncate to fail
		return 0, errInjectedSpace
	}
	if _, err := pEng.CompareAndSwap(ctx, "/fail1", []byte("x"), 0, coord.CASCondition{}); err == nil {
		t.Fatalf("expected write error on double-fault")
	}
	pEng.wal.writeFn = nil
	if _, err := pEng.CompareAndSwap(ctx, "/fail2", []byte("y"), 0, coord.CASCondition{}); !errors.Is(err, ErrWALCorrupt) {
		t.Fatalf("expected ErrWALCorrupt from poisoned WAL, got %v", err)
	}
}
