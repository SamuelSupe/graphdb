package storage

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

const checkpointDir = "prod/wal/writers/p/checkpoints/"

func TestCoordGCCheckpointArchiveOrderAndOwnership(t *testing.T) {
	ctx := t.Context()
	_, cs, mem := gcCoordFixture(t)
	checkpoint := checkpointFrame(t, 4, encodeObjectWALCheckpointMeta(2))
	put := func(name string) {
		t.Helper()
		if err := mem.Put(ctx, checkpointDir+name, checkpoint); err != nil {
			t.Fatal(err)
		}
	}
	for _, r := range []int{8, 9, 10, 11} {
		put(fmt.Sprintf("r%d-put-id.wal", r))
	}
	spill := "01760000000000000000-0123456789abcdef-deadbeef.wal"
	put(spill)
	untouched := []string{"pending.wal", "r12-unknown-id.wal", "r0-put-id.wal", "sub/" + spill, "sub/r99-put-id.wal", "r00000000000000000007-put-.wal"}
	for _, key := range untouched {
		put(key)
	}
	probe := func() {
		t.Helper()
		report, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{Blobs: mem, Prefix: "prod", DryRun: true})
		if err != nil || report.WALCheckpointsLoaded != 1 || report.RebuiltRevision != 11 {
			t.Errorf("expected revision 11, got %+v err=%v", report, err)
		}
	}
	probe()
	for _, dry := range []bool{true, false} {
		rep, err := cs.CleanupCoordBlobs(ctx, 0, dry)
		if err != nil || rep.Deleted != 3 {
			t.Errorf("dry=%t report=%+v err=%v", dry, rep, err)
		}
	}
	for _, name := range append(untouched, "r10-put-id.wal", "r11-put-id.wal") {
		if _, err := mem.Get(ctx, checkpointDir+name); err != nil {
			t.Errorf("lost %q: %v", name, err)
		}
	}
	for _, name := range []string{spill, "r8-put-id.wal", "r9-put-id.wal"} {
		if _, err := mem.Get(ctx, checkpointDir+name); !errors.Is(err, ErrNotFound) {
			t.Errorf("kept %q: %v", name, err)
		}
	}
	probe()
}

func TestCoordArchiveBundleNameBindsItsContents(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		name              string
		revision, claimed uint64
	}{{"covered by name only", 7, 3}, {"overstated", 4, 20}, {"unallocated", 0, 1}, {"outside revision space", coord.MaxDurableRevision + 1, coord.MaxDurableRevision + 1}} {
		t.Run(tc.name, func(t *testing.T) {
			_, cs, mem := gcCoordFixture(t)
			putCoordRecoverySnapshot(t, mem, 5, 5)
			value := encodeControlArchiveBundle([]controlArchiveBundleEntry{{ObjectKey: "prod/tenants/t/tasks/item", Rev: tc.revision, Data: []byte("new")}})
			key := controlArchiveBundleKey("prod", tc.claimed)
			if err := mem.Put(ctx, key, value); err != nil {
				t.Fatal(err)
			}
			if _, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{Blobs: mem, Prefix: "prod", DryRun: true}); err == nil {
				t.Error("accepted inconsistent bundle")
			}
			if tc.claimed <= 5 {
				for _, dry := range []bool{true, false} {
					if report, err := cs.CleanupCoordBlobs(ctx, 0, dry); err == nil || report.Deleted != 0 {
						t.Errorf("invalid retirement evidence: %+v err=%v", report, err)
					}
				}
			}
			if _, err := mem.Get(ctx, key); err != nil {
				t.Errorf("lost conflicting bundle: %v", err)
			}
		})
	}
}

type interruptedRetirementStore struct {
	ObjectStore
	failure error
}

func (o interruptedRetirementStore) PutConditional(ctx context.Context, key string, raw []byte, cond PutCondition) (ObjectMeta, error) {
	if key == "prod/coord/blob-gc-candidates.json" {
		return ObjectMeta{}, o.failure
	}
	return o.ObjectStore.PutConditional(ctx, key, raw, cond)
}

func (o interruptedRetirementStore) DeleteConditional(ctx context.Context, key string, cond PutCondition) error {
	if key == "prod/coord/blob-gc-candidates.json" {
		return o.failure
	}
	return o.ObjectStore.DeleteConditional(ctx, key, cond)
}

func TestCoordGCRequiresPersistedRetirementObservation(t *testing.T) {
	ctx := t.Context()
	for _, op := range []string{"mark", "clear"} {
		t.Run(op, func(t *testing.T) {
			_, cs, mem := gcCoordFixture(t)
			const key = "prod/coord/blobs/a.bin"
			if err := mem.Put(ctx, key, []byte("unused")); err != nil {
				t.Fatal(err)
			}
			if op == "clear" {
				if _, err := cs.CleanupCoordBlobs(ctx, time.Nanosecond, false); err != nil {
					t.Fatal(err)
				}
			}
			failure := errors.New("retirement log unavailable")
			cs.blobs = interruptedRetirementStore{mem, failure}
			if _, err := cs.CleanupCoordBlobs(ctx, time.Nanosecond, false); !errors.Is(err, failure) {
				t.Errorf("lost %s error: %v", op, err)
			}
			cs.blobs = mem
			if _, err := cs.CleanupCoordBlobs(ctx, time.Nanosecond, false); err != nil {
				t.Fatal(err)
			}
			if op == "mark" {
				if _, err := mem.Get(ctx, key); err != nil {
					t.Errorf("deleted before first successful observation: %v", err)
				}
			}
			if _, err := cs.CleanupCoordBlobs(ctx, time.Nanosecond, false); err != nil {
				t.Fatal(err)
			}
			if _, err := mem.Get(ctx, key); !errors.Is(err, ErrNotFound) {
				t.Errorf("did not retire unused blob: %v", err)
			}
			if _, err := mem.Get(ctx, "prod/coord/blob-gc-candidates.json"); !errors.Is(err, ErrNotFound) {
				t.Errorf("stale observation: %v", err)
			}
		})
	}
}

func TestCoordGCNegativeAgeDoesNotRetireImmediately(t *testing.T) {
	_, cs, mem := gcCoordFixture(t)
	const k = "prod/coord/blobs/keep.bin"
	if err := mem.Put(t.Context(), k, []byte("old")); err != nil {
		t.Fatal(err)
	}
	if rep, err := cs.CleanupCoordBlobs(t.Context(), -time.Second, false); err == nil || rep.Deleted != 0 {
		t.Errorf("negative duration removed objects: %+v %v", rep, err)
	}
	if _, err := mem.Get(t.Context(), k); err != nil {
		t.Fatal(err)
	}
}

type coordGCListPause struct {
	ObjectStore
	waitOnce atomic.Bool
	entered  chan struct{}
	resume   chan struct{}
	slow     bool
}

func (o *coordGCListPause) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	if o.waitOnce.CompareAndSwap(false, true) {
		if o.slow {
			time.Sleep(3 * time.Minute)
		} else {
			close(o.entered)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-o.resume:
			}
		}
	}
	return o.ObjectStore.List(ctx, prefix)
}

func TestCoordGCCannotReenterOrUseExpiredLease(t *testing.T) {
	const key = "prod/coord/blobs/a.bin"
	t.Run("concurrent", func(t *testing.T) {
		ctx := t.Context()
		_, cs, mem := gcCoordFixture(t)
		if err := mem.Put(ctx, key, []byte("unused")); err != nil {
			t.Fatal(err)
		}
		gate := &coordGCListPause{ObjectStore: mem, entered: make(chan struct{}), resume: make(chan struct{})}
		cs.blobs = gate
		done := make(chan error, 1)
		go func() { _, err := cs.CleanupCoordBlobs(ctx, 0, false); done <- err }()
		<-gate.entered
		rep, err := cs.CleanupCoordBlobs(ctx, 0, false)
		if err != nil || rep.Scanned != 0 || rep.Deleted != 0 {
			t.Errorf("second sweep joined a live lease: %+v err=%v", rep, err)
		}
		close(gate.resume)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if _, err := mem.Get(ctx, key); !errors.Is(err, ErrNotFound) {
			t.Errorf("first sweep did not complete: %v", err)
		}
	})
	t.Run("expired", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx := t.Context()
			_, cs, mem := gcCoordFixture(t)
			if err := mem.Put(ctx, key, []byte("unused")); err != nil {
				t.Fatal(err)
			}
			cs.blobs = &coordGCListPause{ObjectStore: mem, slow: true}
			rep, err := cs.CleanupCoordBlobs(ctx, 0, false)
			if err == nil || rep.Deleted != 0 {
				t.Errorf("expired collector removed objects: %+v err=%v", rep, err)
			}
			if _, err := mem.Get(ctx, key); err != nil {
				t.Fatal(err)
			}
		})
	})
}

func TestRecoveryConflictingControlRevisionIsNotAnOrderingRule(t *testing.T) {
	ctx := t.Context()
	for _, scope := range []string{"root", "tenant", "checkpoint", "two bundles", "bundle and single"} {
		t.Run(scope, func(t *testing.T) {
			mem := NewMemoryStore()
			put := func(key string, data []byte) {
				t.Helper()
				if err := mem.Put(ctx, key, data); err != nil {
					t.Fatal(err)
				}
			}
			prefix := "prod/tenants/t/control-archives/tasks%2Fone/"
			extension := ".bin"
			payload := []byte("one")
			switch scope {
			case "root":
				prefix = "prod/control-archives/_root/control%2Fone/"
			case "checkpoint":
				prefix = checkpointDir
				extension = ".wal"
				payload = checkpointFrame(t, 5, encodeObjectWALCheckpointMeta(4))
			}
			if scope == "two bundles" || scope == "bundle and single" {
				object := "prod/tenants/t/tasks/one"
				put(controlArchiveBundleKey("prod", 4), encodeControlArchiveBundle([]controlArchiveBundleEntry{{ObjectKey: object, Rev: 4, Deleted: true}}))
				if scope == "two bundles" {
					put(controlArchiveBundleKey("prod", 4), encodeControlArchiveBundle([]controlArchiveBundleEntry{{ObjectKey: object, Rev: 4, Data: payload}}))
				} else {
					put(prefix+"r00000000000000000004-put-a.bin", payload)
				}
			} else {
				put(prefix+"r00000000000000000004-del-a"+extension, nil)
				put(prefix+"r00000000000000000004-put-b"+extension, payload)
			}
			if _, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{Blobs: mem, Prefix: "prod", DryRun: true}); err == nil {
				t.Error("conflicting revision was silently resolved")
			}
		})
	}
}

func TestGCArchiveRetentionPreservesRecoveryAfterRollback(t *testing.T) {
	ctx := t.Context()
	s, _, mem := gcCoordFixture(t)
	const tenant = "t"
	putEmptySnapshots(t, s, tenant, 1, 2, 98, 99)
	root := s.tenantObjectPrefix(tenant)
	var want string
	for i, v := range []int64{98, 99, 1, 2} {
		raw, err := marshalParquetManifest(ctx, Manifest{LayoutVersion: CurrentObjectLayoutVersion, TenantID: tenant, Version: v, SnapshotVersion: v, SnapshotKey: s.snapshotKey(tenant, v), WriterFenceEpoch: 1})
		if err != nil {
			t.Fatal(err)
		}
		want = fmt.Sprintf("%smanifests/%020d-r%020d-e1-s%d-id.parquet", root, v, i+7, v)
		if err := mem.Put(ctx, want, raw); err != nil {
			t.Fatal(err)
		}
	}
	check := func() {
		t.Helper()
		result, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{Prefix: "prod", Blobs: mem, DryRun: true})
		if err != nil || len(result.Tenants) != 1 || result.Tenants[0].ManifestArchive != want || result.Tenants[0].Version != 2 {
			t.Fatalf("lost latest available recovery point: %+v err=%v", result.Tenants, err)
		}
	}
	check()
	// The writer has published v3, but its asynchronous archive is not visible yet.
	options := GCOptions{KeepCoordArchives: 2}
	report := GCReport{}
	if err := s.cleanupCoordArchivesLocked(ctx, tenant, Manifest{TenantID: tenant, Version: 3}, options, newGCCheckpointRunner(options), &report); err != nil {
		t.Fatal(err)
	}
	check()
}

func TestRecoveryUsesOnlyDirectMetadataAndSnapshotNames(t *testing.T) {
	ctx := t.Context()
	for _, kind := range []string{"numeric order", "nested metadata", "nested manifest", "nested coordinator snapshot", "invalid latest consumes revision"} {
		t.Run(kind, func(t *testing.T) {
			mem := NewMemoryStore()
			s := NewTenantStore(mem, "prod")
			defer s.StopBackground()
			put := func(key string, data []byte) {
				t.Helper()
				if err := mem.Put(ctx, key, data); err != nil {
					t.Fatal(err)
				}
			}
			root := s.tenantObjectPrefix("t")
			man, err := marshalParquetManifest(ctx, Manifest{TenantID: "t", LayoutVersion: CurrentObjectLayoutVersion})
			if err != nil {
				t.Fatal(err)
			}
			current := root + "manifests/00000000000000000000-r00000000000000000003-e0-s0-id.parquet"
			put(current, man)
			meta, err := marshalParquetTenantMetadata(ctx, TenantMetadata{TenantID: "t", Status: TenantStatusActive})
			if err != nil {
				t.Fatal(err)
			}
			md := root + "metadata-snapshots/"
			wantMetadata := md + "10-current.parquet"
			put(wantMetadata, meta)
			// The rebuilt tenant registry consumes the next coordinator revision.
			wantRevision := uint64(11)
			switch kind {
			case "numeric order":
				put(md+"9-old.parquet", meta)
			case "nested metadata":
				put(md+"tmp/50-other.parquet", meta)
			case "nested manifest":
				put(root+"manifests/tmp/0-r90-e0-s0-old.parquet", man)
			case "nested coordinator snapshot":
				snap, err := coordengine.BuildSnapshotBytes(50, nil, nil, nil, time.Now())
				if err != nil {
					t.Fatal(err)
				}
				put(coordengine.S3SnapshotPrefix("prod")+"tmp/snap-50.snap.gz", snap)
			case "invalid latest consumes revision":
				wantRevision = 51
				put(md+"50-incomplete.parquet", []byte("incomplete"))
			}
			r, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{Prefix: "prod", Blobs: mem, DryRun: true})
			if err != nil || r.RebuiltRevision != wantRevision || len(r.Tenants) != 1 || r.Tenants[0].ManifestArchive != current || r.Tenants[0].MetadataRestored != wantMetadata {
				t.Errorf("wrong recovery head at revision %d: %+v %v", r.RebuiltRevision, r.Tenants, err)
			}
		})
	}
}

type interruptedArchiveDelete struct {
	ObjectStore
	key     string
	failure error
}

func (o interruptedArchiveDelete) Delete(ctx context.Context, key string) error {
	if key == o.key {
		return o.failure
	}
	return o.ObjectStore.Delete(ctx, key)
}

func TestCoordGCFaultLeavesTombstoneUntilPrefixIsGone(t *testing.T) {
	ctx := t.Context()
	_, cs, mem := gcCoordFixture(t)
	putCoordRecoverySnapshot(t, mem, 3, 3)
	for i, op := range []string{"put", "put", "del"} {
		k := fmt.Sprintf("%sr%020d-%s-a.wal", checkpointDir, i+1, op)
		if err := mem.Put(ctx, k, []byte("unused")); err != nil {
			t.Fatal(err)
		}
	}
	failure := errors.New("transient delete failure")
	cs.blobs = interruptedArchiveDelete{mem, checkpointDir + "r00000000000000000002-put-a.wal", failure}
	rep, err := cs.CleanupCoordBlobs(ctx, 0, false)
	if !errors.Is(err, failure) || rep.Deleted != 1 || len(rep.DeletedKeys) != 1 {
		t.Fatalf("wrong completed prefix: %+v err=%v", rep, err)
	}
	if _, err := mem.Get(ctx, checkpointDir+"r00000000000000000003-del-a.wal"); err != nil {
		t.Fatal(err)
	}
	cs.blobs = mem
	rep, err = cs.CleanupCoordBlobs(ctx, 0, false)
	if err != nil || rep.Deleted != 2 {
		t.Fatalf("retry: %+v err=%v", rep, err)
	}
}

func TestCoordRecoverySkipsDamagedMetadataWithoutClaimingAHealthyCopy(t *testing.T) {
	ctx := t.Context()
	s, cs, mem := gcCoordFixture(t)
	_, err := s.CreateTenant(ctx, "t", TenantCreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(ctx, "t", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "one", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := cs.FlushArchive(ctx); err != nil {
		t.Fatal(err)
	}
	opts := ShadowDRProbeOptions{IgnoreCoordSnapshots: true}
	if p, err := s.RunShadowDRProbe(ctx, opts); err != nil || !p.Healthy || len(p.Tenants) != 1 {
		t.Fatalf("clean archive: %+v err=%v", p, err)
	}
	if err := mem.Put(ctx, "prod/tenants/t/metadata-snapshots/00000000000000000090-unavailable.parquet", []byte("missing data")); err != nil {
		t.Fatal(err)
	}
	r, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{Blobs: mem, Prefix: "prod", DryRun: true, IgnoreCoordSnapshots: true})
	if err != nil || len(r.Tenants) != 1 || r.Tenants[0].SkippedInvalid != 0 || r.Tenants[0].SkippedInvalidMetadata != 1 || r.Tenants[0].MetadataRestored == "" || r.RebuiltRevision <= 90 {
		t.Errorf("metadata fallback reported as a graph failure: %+v, %v", r, err)
	}
	if p, err := s.RunShadowDRProbe(ctx, opts); err != nil || p.Healthy || p.MissingOrStaleTenants != 1 {
		t.Errorf("unconfirmed metadata reported healthy: %+v err=%v", p, err)
	}
}

func TestCoordControlArchiveRetryNeedsTheSamePayload(t *testing.T) {
	ctx := t.Context()
	for _, same := range []bool{true, false} {
		mem := NewMemoryStore()
		const key = "prod/tenants/t/tasks/job"
		if err := mem.Put(ctx, "prod/tenants/t/control-archives/tasks%2Fjob/r00000000000000000007-put-first.bin", []byte("value")); err != nil {
			t.Fatal(err)
		}
		retry := "value"
		if !same {
			retry = "changed"
		}
		raw := encodeControlArchiveBundle([]controlArchiveBundleEntry{{ObjectKey: key, Rev: 7, Data: []byte(retry)}})
		if err := mem.Put(ctx, controlArchiveBundleKey("prod", 7), raw); err != nil {
			t.Fatal(err)
		}
		rep, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{Blobs: mem, Prefix: "prod", DryRun: true})
		if same && (err != nil || rep.TotalRecoveredEntries != 1) || !same && err == nil {
			t.Errorf("same=%t rep=%+v err=%v", same, rep, err)
		}
	}
}
