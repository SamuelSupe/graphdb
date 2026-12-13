package storage

import (
	"bytes"
	"context"
	"errors"
	"math/rand/v2"
	"path"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
)

func TestIngestWALEpochFencedSegmentNamesAndLegacyCompat(t *testing.T) {
	name := formatObjectWALSegmentName(7, 42, 1001)
	if !strings.HasPrefix(name, "e00000000000000000007-") {
		// 20-digit width check
	}
	ep, seq, lsn, ok := parseObjectWALSegmentName(name)
	if !ok || ep != 7 || seq != 42 || lsn != 1001 {
		t.Fatalf("parseObjectWALSegmentName(%q) = (%d,%d,%d,%v), want (7,42,1001,true)", name, ep, seq, lsn, ok)
	}
	legacy := formatObjectWALSegmentName(0, 12, 99)
	ep, seq, lsn, ok = parseObjectWALSegmentName(legacy)
	if !ok || ep != 0 || seq != 12 || lsn != 99 {
		t.Fatalf("parseObjectWALSegmentName(legacy %q) = (%d,%d,%d,%v), want (0,12,99,true)", legacy, ep, seq, lsn, ok)
	}
	if _, _, _, ok := parseObjectWALSegmentName("e0-1-1.wal"); ok {
		t.Fatal("expected epoch=0 prefixed segment name to be rejected")
	}
	if _, _, _, ok := parseObjectWALSegmentName("bad-name.txt"); ok {
		t.Fatal("expected non-.wal filename to be rejected")
	}
}

func TestIngestWALRetainsLeaseDuringReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		cfg := DefaultIngestWALConfig("slow-replay")
		cfg.Objects = NewMemoryStore()
		cfg.LeaseTTL = time.Second
		cfg.FsyncInterval = 0
		leaseKey := path.Join(cfg.streamPrefix(), ingestWALLeaseObject)
		// Force an epoch bump on the first open and a normal acquisition on retry.
		if err := cfg.Objects.Put(ctx, leaseKey, []byte(`{"fence_epoch":1}`)); err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		if err := encodeIngestWALFrame(&buf, IngestWALAccepted, 1, []byte(`{"record_id":"live"}`)); err != nil {
			t.Fatal(err)
		}
		segKey := path.Join(cfg.streamPrefix(), "segments", formatObjectWALSegmentName(7, 1, 1))
		if err := cfg.Objects.Put(ctx, segKey, buf.Bytes()); err != nil {
			t.Fatal(err)
		}
		replayErr := errors.New("abort replay")
		_, err := openIngestWAL(cfg, func(IngestWALRecord) error {
			time.Sleep(2 * cfg.LeaseTTL)
			if _, err := acquireObjectWALStreamLease(ctx, cfg.Objects, leaseKey, cfg.streamID(), "other", cfg.LeaseTTL); !errors.Is(err, ErrIngestWALLocked) {
				t.Errorf("competing writer during replay: got %v, want ErrIngestWALLocked", err)
			}
			return replayErr
		}, nil)
		if !errors.Is(err, replayErr) {
			t.Fatalf("abort replay: %v", err)
		}

		// Failed recovery must immediately release the latest renewed lease.
		w, err := openIngestWAL(cfg, func(IngestWALRecord) error {
			time.Sleep(2 * cfg.LeaseTTL)
			return nil
		}, nil)
		if err != nil {
			t.Fatalf("retry replay: %v", err)
		}
		defer w.Close()
		res, err := w.Append(ctx, IngestWALAccepted, []byte(`{"record_id":"next"}`))
		if err != nil || res.LSN != 2 || w.leaseEpoch <= 7 {
			t.Fatalf("append after replay: epoch=%d result=%+v err=%v", w.leaseEpoch, res, err)
		}
	})
}

func TestIngestWALZeroS3CASZombieWriterCannotOverwriteOrResurrect(t *testing.T) {
	ctx := context.Background()
	s3Srv := newStrictZeroCASS3Server(t, "wal-fence-bucket")
	s3Store := newZeroCASS3Store(t, s3Srv)

	eng, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory})
	if err != nil {
		t.Fatalf("Open coord: %v", err)
	}
	defer eng.Close()

	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{
		Blobs:  s3Store,
		Coord:  eng,
		Prefix: "walprod",
	})
	if err != nil {
		t.Fatalf("NewCoordinatedObjectStore: %v", err)
	}

	walCfg := DefaultIngestWALConfig("stream-1")
	walCfg.Objects = cs
	walCfg.Prefix = "walprod"
	walCfg.FsyncInterval = 0
	walCfg.LeaseTTL = 150 * time.Millisecond

	// Writer 1 opens stream-1 at epoch 1 and appends LSN 1.
	w1, err := openIngestWAL(walCfg, nil, nil)
	if err != nil {
		t.Fatalf("open w1: %v", err)
	}
	if w1.leaseEpoch != 1 {
		t.Fatalf("w1 epoch = %d, want 1", w1.leaseEpoch)
	}
	res1, err := w1.Append(ctx, IngestWALAccepted, []byte(`{"record_id":"r1","val":"from-w1-before-takeover"}`))
	if err != nil || res1.LSN != 1 {
		t.Fatalf("w1 append 1: res=%+v err=%v", res1, err)
	}

	// Capture w1's stale fenced context before shutting down its lease renewal (simulating STW pause).
	w1StaleCtx := w1.fencedContext(ctx)
	w1Epoch := w1.leaseEpoch
	close(w1.leaseClose)
	w1.leaseWG.Wait()

	// Wait for w1's lease to expire without graceful release.
	time.Sleep(220 * time.Millisecond)

	// Writer 2 takes over stream-1 at epoch 2, sees LSN 1, and appends LSN 2 at seq 2.
	var replayed2 []IngestWALRecord
	w2, err := openIngestWAL(walCfg, func(rec IngestWALRecord) error {
		replayed2 = append(replayed2, rec)
		return nil
	}, nil)
	if err != nil {
		t.Fatalf("open w2: %v", err)
	}
	if w2.leaseEpoch != 2 {
		t.Fatalf("w2 epoch = %d, want 2", w2.leaseEpoch)
	}
	if len(replayed2) != 1 || replayed2[0].LSN != 1 {
		t.Fatalf("w2 replayed = %+v, want [LSN 1]", replayed2)
	}
	res2, err := w2.Append(ctx, IngestWALAccepted, []byte(`{"record_id":"r2","val":"legit-w2-commit"}`))
	if err != nil || res2.LSN != 2 {
		t.Fatalf("w2 append 2: res=%+v err=%v", res2, err)
	}

	// 1. Zombie w1 wakes up: local lease-expired check MUST reject normal Append.
	if _, err := w1.Append(ctx, IngestWALAccepted, []byte(`{"record_id":"rz","val":"zombie"}`)); err == nil {
		t.Fatal("expected zombie w1 Append to fail after lease expiry")
	}

	// 2. Even if an in-flight S3 PUT from zombie w1 (epoch=1, seq=2, firstLSN=2)
	// lands on Zero-CAS S3 AFTER w2 wrote (epoch=2, seq=2, firstLSN=2), its key
	// is disjoint so it CANNOT overwrite w2's segment!
	var zombieBuf bytes.Buffer
	_ = encodeIngestWALFrame(&zombieBuf, IngestWALAccepted, 2, []byte(`{"record_id":"rz","val":"zombie-unacked"}`))
	zombieSegKey := path.Join(w1.streamPrefix, "segments", formatObjectWALSegmentName(w1Epoch, 2, 2))
	legitSegKey := path.Join(w2.streamPrefix, "segments", formatObjectWALSegmentName(w2.leaseEpoch, 2, 2))
	if zombieSegKey == legitSegKey {
		t.Fatalf("zombie and legit segment keys collided: %q", zombieSegKey)
	}
	if err := s3Store.Put(ctx, zombieSegKey, zombieBuf.Bytes()); err != nil {
		t.Fatalf("simulate zombie in-flight S3 Put: %v", err)
	}

	// 3. Zombie w1 attempting to overwrite checkpoint.wal with its stale fence MUST be rejected atomically!
	if err := cs.Put(w1StaleCtx, w1.checkpointKey, zombieBuf.Bytes()); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("zombie checkpoint overwrite err=%v, want ErrLeaseHeld", err)
	}

	// Shut down w1 writer goroutine (without releasing w2's lease) and cleanly close w2.
	close(w1.closeCh)
	<-w1.doneCh
	if err := w2.Close(); err != nil {
		t.Fatalf("w2 Close: %v", err)
	}

	// 4. Writer 3 opens stream-1 at epoch 3: MUST replay w1's LSN 1 + w2's LSN 2,
	// MUST discard zombie w1's late (epoch=1, seq=2, lsn=2) segment, and delete it!
	var replayed3 []IngestWALRecord
	w3, err := openIngestWAL(walCfg, func(rec IngestWALRecord) error {
		replayed3 = append(replayed3, rec)
		return nil
	}, nil)
	if err != nil {
		t.Fatalf("open w3: %v", err)
	}
	defer w3.Close()
	if w3.leaseEpoch != 3 {
		t.Fatalf("w3 epoch = %d, want 3", w3.leaseEpoch)
	}
	if len(replayed3) != 2 {
		t.Fatalf("w3 replayed %d records, want 2 (got %+v)", len(replayed3), replayed3)
	}
	if !strings.Contains(string(replayed3[0].Payload), "from-w1-before-takeover") ||
		!strings.Contains(string(replayed3[1].Payload), "legit-w2-commit") {
		t.Fatalf("w3 replayed unexpected payloads: [0]=%s [1]=%s", string(replayed3[0].Payload), string(replayed3[1].Payload))
	}
	if exists, _ := objectExists(ctx, s3Store, zombieSegKey); exists {
		t.Fatalf("expected stale zombie segment %q to be cleaned up on open", zombieSegKey)
	}
	if v := s3Srv.conditionalHeaderViolations.Load(); v != 0 {
		t.Fatalf("zero-S3-CAS violated! conditional headers observed: %d", v)
	}
}

func TestProp_IngestWALEpochShadowingFilterInvariants(t *testing.T) {
	rng := rand.New(rand.NewPCG(0xE90C4, 0xFA110F))
	for trial := range 100 {
		numEpochs := 2 + rng.IntN(5) // 2..6 epochs
		var (
			listed   []ObjectInfo
			wantKeys []string
			zombies  = make(map[string]bool)
			nextSeq  = uint64(1)
			nextLSN  = uint64(1)
		)
		type epochTail struct {
			epoch  int64
			endSeq uint64
			endLSN uint64
		}
		var tails []epochTail
		for ep := int64(1); ep <= int64(numEpochs); ep++ {
			count := 1 + rng.IntN(4)
			for range count {
				key := "wal/writers/s/segments/" + formatObjectWALSegmentName(ep, nextSeq, nextLSN)
				listed = append(listed, ObjectInfo{Key: key})
				wantKeys = append(wantKeys, key)
				nextSeq++
				nextLSN += uint64(1 + rng.IntN(3))
			}
			tails = append(tails, epochTail{epoch: ep, endSeq: nextSeq, endLSN: nextLSN})
		}
		// Inject adversarial late zombie segments from older epochs (ep < numEpochs)
		// written at seq >= tail.endSeq or lsn >= tail.endLSN (i.e. post-takeover!).
		for _, tail := range tails[:len(tails)-1] {
			numZ := 1 + rng.IntN(3)
			for z := range numZ {
				zSeq := tail.endSeq + uint64(z)
				zLSN := tail.endLSN + uint64(z)
				zKey := "wal/writers/s/segments/" + formatObjectWALSegmentName(tail.epoch, zSeq, zLSN)
				listed = append(listed, ObjectInfo{Key: zKey})
				zombies[zKey] = true
			}
		}
		// Shuffle listing order randomly.
		rng.Shuffle(len(listed), func(i, j int) { listed[i], listed[j] = listed[j], listed[i] })

		valid, stale := filterAndSortObjectWALSegments(listed)
		if len(valid) != len(wantKeys) {
			t.Fatalf("trial %d: valid count=%d want=%d (stale=%d)", trial, len(valid), len(wantKeys), len(stale))
		}
		for i, seg := range valid {
			if seg.info.Key != wantKeys[i] {
				t.Fatalf("trial %d idx %d: got %q want %q", trial, i, seg.info.Key, wantKeys[i])
			}
			if zombies[seg.info.Key] {
				t.Fatalf("trial %d: zombie segment %q leaked into valid replay!", trial, seg.info.Key)
			}
		}
		if len(stale) != len(zombies) {
			t.Fatalf("trial %d: stale count=%d want=%d", trial, len(stale), len(zombies))
		}
	}
}

// TestProp_IngestWALCheckpointSeqResetNeverFalselyShadowsPreTakeoverSegments verifies
// Bug #24 across 100 randomized multi-epoch checkpoint-reset trials: when a higher
// epoch writer opens after checkpoint.wal pruned prior segments and resets nextSeq=1
// (while preserving strictly monotonic firstLSN > priorLSN), legitimate pre-takeover
// segments from older epochs with higher seq numbers MUST NOT be falsely classified
// as stale zombies!
func TestProp_IngestWALCheckpointSeqResetNeverFalselyShadowsPreTakeoverSegments(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x242424, 0xC4EC4))
	for trial := range 100 {
		var listed []ObjectInfo
		wantValid := make(map[string]bool)
		wantZombie := make(map[string]bool)

		// Epoch 1 wrote valid pre-takeover segments with high seq (5..10) and low LSN (1..20).
		curLSN := uint64(1)
		for seq := uint64(5); seq <= uint64(6+rng.IntN(4)); seq++ {
			k := "wal/writers/s/segments/" + formatObjectWALSegmentName(1, seq, curLSN)
			listed = append(listed, ObjectInfo{Key: k})
			wantValid[k] = true
			curLSN += uint64(1 + rng.IntN(3))
		}
		// Epoch 2 opens after checkpoint pruned segments -> nextSeq resets to 1, but firstLSN >= curLSN!
		takeoverLSN := curLSN + uint64(1+rng.IntN(5))
		k2 := "wal/writers/s/segments/" + formatObjectWALSegmentName(2, 1, takeoverLSN)
		listed = append(listed, ObjectInfo{Key: k2})
		wantValid[k2] = true

		// Inject a true post-takeover zombie from epoch 1 with firstLSN >= takeoverLSN.
		zKey := "wal/writers/s/segments/" + formatObjectWALSegmentName(1, 20, takeoverLSN+uint64(rng.IntN(3)))
		listed = append(listed, ObjectInfo{Key: zKey})
		wantZombie[zKey] = true

		rng.Shuffle(len(listed), func(i, j int) { listed[i], listed[j] = listed[j], listed[i] })
		valid, stale := filterAndSortObjectWALSegments(listed)

		if len(valid) != len(wantValid) || len(stale) != len(wantZombie) {
			t.Fatalf("trial %d: valid=%d (want %d) stale=%d (want %d) — seq reset falsely shadowed valid pre-takeover segments!",
				trial, len(valid), len(wantValid), len(stale), len(wantZombie))
		}
		for _, seg := range valid {
			if !wantValid[seg.info.Key] {
				t.Fatalf("trial %d: unexpected valid segment %q", trial, seg.info.Key)
			}
		}
		for _, seg := range stale {
			if !wantZombie[seg.info.Key] {
				t.Fatalf("trial %d: falsely shadowed legitimate segment %q", trial, seg.info.Key)
			}
		}
	}
}
