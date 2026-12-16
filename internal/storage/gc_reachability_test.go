package storage

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestGCIncompleteSnapshotRootsRetainReusedData(t *testing.T) {
	for _, mode := range []string{"missing", "invalid", "wrong version", "other tenant"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			mem := NewMemoryStore()
			s := NewTenantStore(mem, "prod")
			defer s.StopBackground()
			const tenant = "tenant-a"
			for _, mut := range []graph.Mutations{
				{UpsertEntities: []graph.Entity{{ID: "host:a", Kind: "host"}}},
				{UpsertCITypes: []graph.CIType{{Name: "host"}}},
			} {
				if _, err := s.Commit(ctx, tenant, mut, CommitOptions{}); err != nil {
					t.Fatal(err)
				}
				if _, err := s.Compact(ctx, tenant); err != nil {
					t.Fatal(err)
				}
			}
			cat, m, err := s.CurrentShardedSnapshotCatalog(ctx, tenant)
			if err != nil || len(cat.EntityPages) != 1 || cat.EntityPages[0].Key == "" {
				t.Fatalf("catalog=%+v err=%v", cat, err)
			}
			old, err := s.getShardedSnapshotCatalog(ctx, tenant, s.snapshotCatalogKey(tenant, 1))
			if err != nil || len(old.EntityPages) != 1 || old.EntityPages[0].Key != cat.EntityPages[0].Key {
				t.Fatalf("expected reuse: old=%+v new=%+v err=%v", old, cat, err)
			}
			raw, err := mem.Get(ctx, m.SnapshotCatalogKey)
			if err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "missing":
				err = mem.Delete(ctx, m.SnapshotCatalogKey)
			case "invalid":
				err = mem.Put(ctx, m.SnapshotCatalogKey, []byte("incomplete"))
			default:
				broken := cat
				if mode == "wrong version" {
					broken.Version++
				} else {
					broken.TenantID = "different"
				}
				broken.EntityPages = nil
				data, e := marshalParquetShardedSnapshotCatalog(ctx, broken)
				if e != nil {
					t.Fatal(e)
				}
				err = mem.Put(ctx, m.SnapshotCatalogKey, data)
			}
			if err != nil {
				t.Fatal(err)
			}
			report, err := s.RunGC(ctx, tenant, GCOptions{KeepSnapshots: 1})
			if err == nil || report.Checkpoint.Completed || len(report.DeletedKeys) != 0 {
				t.Errorf("GC trusted an incomplete protected set, deleted %d objects", len(report.DeletedKeys))
			}
			if err := mem.Put(ctx, m.SnapshotCatalogKey, raw); err != nil {
				t.Fatal(err)
			}
			cold := NewTenantStore(mem, "prod")
			defer cold.StopBackground()
			g, _, err := cold.Load(ctx, tenant)
			if err != nil || g.Entities.Len() != 1 || g.Version != 2 {
				t.Fatalf("restoring only the catalog should restore the whole graph: %v", err)
			}
		})
	}
}

func gcCoordFixture(t *testing.T) (*TenantStore, *CoordinatedObjectStore, *MemoryStore) {
	t.Helper()
	mem := NewMemoryStore()
	e, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory, DisableBackgroundLoop: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{Coord: e, Blobs: mem, Prefix: "prod", SyncArchive: true})
	if err != nil {
		t.Fatal(err)
	}
	s := NewTenantStore(cs, "prod")
	s.GCGracePeriod = 0
	t.Cleanup(s.StopBackground)
	return s, cs, mem
}

func TestGCDamagedCoordRootsDoNotAuthorizeRetirement(t *testing.T) {
	for _, mode := range []string{"revision", "pointer", "unreadable"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			s, cs, mem := gcCoordFixture(t)
			switch mode {
			case "revision":
				putCoordRecoverySnapshot(t, mem, 100, 5)
			case "pointer":
				putCoordRecoverySnapshot(t, mem, 100, 100, coord.Entry{Key: coordKVKey("prod/config"), Revision: 6, Value: append(append([]byte(nil), coordBlobPointerMagic...), []byte(`{"size":-1}`)...)})
			case "unreadable":
				if err := mem.Put(ctx, coordengine.S3SnapshotPrefix("prod")+"snap-100.snap.gz", []byte("bad")); err != nil {
					t.Fatal(err)
				}
			}
			root := "prod/" + controlArchivesDirName + "/" + rootControlArchivesSubdir + "/a/r00000000000000000050-del-abc.bin"
			tenant := s.tenantObjectPrefix("t") + controlArchivesDirName + "/a/r00000000000000000050-del-abc.bin"
			bundle := "prod/" + controlArchivesDirName + "/" + controlArchiveBundlesSubdir + "/r00000000000000000060-abc.arc"
			blob := "prod/coord/blobs/orphan"
			for _, key := range []string{root, tenant, bundle, blob} {
				if err := mem.Put(ctx, key, []byte("retained")); err != nil {
					t.Fatal(err)
				}
			}
			if report, err := cs.CleanupCoordBlobs(ctx, 0, false); err == nil || report.Deleted != 0 {
				t.Errorf("bad root did not stop cleanup: %+v %v", report, err)
			}
			var report GCReport
			if err := s.cleanupControlArchivesLocked(ctx, "t", GCOptions{}, newGCCheckpointRunner(GCOptions{}), &report); err != nil {
				t.Log(err)
			}
			for _, key := range []string{root, tenant, bundle, blob} {
				if _, err := mem.Get(ctx, key); err != nil {
					t.Errorf("lost %s: %v", key, err)
				}
			}
		})
	}
}

func TestDirectCleanupCommitsRespectsLaggingReader(t *testing.T) {
	ctx := t.Context()
	for _, segment := range []bool{false, true} {
		t.Run(fmt.Sprint("segment=", segment), func(t *testing.T) {
			s := NewTenantStore(NewMemoryStore(), "prod")
			defer s.StopBackground()
			if _, err := s.InitTenant(ctx, "t"); err != nil {
				t.Fatal(err)
			}
			entries := []IngestBatchEntry{{Request: ingestEntityRequest("b1", "a")}, {Request: ingestEntityRequest("b2", "b")}}
			if segment {
				if _, err := s.IngestDurableBatch(ctx, "t", entries); err != nil {
					t.Fatal(err)
				}
			} else {
				for _, entry := range entries {
					if _, err := s.Commit(ctx, "t", graph.Mutations{UpsertEntities: []graph.Entity{*entry.Request.Items[0].Entity}}, CommitOptions{}); err != nil {
						t.Fatal(err)
					}
				}
			}
			before, err := s.CurrentManifest(ctx, "t")
			if err != nil || before.Version != 2 || (len(before.CommitSegments) > 0) != segment {
				t.Fatalf("manifest=%+v err=%v", before, err)
			}
			if _, err := s.Compact(ctx, "t"); err != nil {
				t.Fatal(err)
			}
			if _, err := s.PutReaderHeartbeat(ctx, "t", ReaderHeartbeat{ReaderID: "reader-1", VisibleVersion: 1, LastSeenAt: time.Now().UTC()}); err != nil {
				t.Fatal(err)
			}
			got, err := s.CleanupCommits(ctx, "t")
			if err != nil || got.Deleted != 0 {
				t.Fatalf("lagging reader lost history: %+v err=%v", got, err)
			}
			if _, err := s.PutReaderHeartbeat(ctx, "t", ReaderHeartbeat{ReaderID: "reader-1", VisibleVersion: 2, SnapshotVersion: 2, Consistent: true, LastSeenAt: time.Now().UTC()}); err != nil {
				t.Fatal(err)
			}
			got, err = s.CleanupCommits(ctx, "t")
			if err != nil || got.Deleted == 0 {
				t.Fatalf("history retained after reader caught up: %+v err=%v", got, err)
			}
		})
	}
}

func TestGCUnlimitedRetentionOnSmallHistory(t *testing.T) {
	s := NewTenantStore(NewMemoryStore(), "prod")
	defer s.StopBackground()
	ctx := t.Context()
	if _, err := s.Commit(ctx, "t", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "a", Kind: "host"}}}, CommitOptions{}); err != nil {
		t.Fatal(err)
	}
	m, err := s.Compact(ctx, "t")
	if err != nil {
		t.Fatal(err)
	}
	cp := newGCCheckpointRunner(GCOptions{MaxDeletes: 2})
	if _, _, err := s.resolveProtectedShardedSnapshotStateLocked(ctx, "t", m, math.MaxInt, cp); err != nil {
		t.Fatal(err)
	}
	if report, err := s.RunGC(ctx, "t", GCOptions{KeepSnapshots: math.MaxInt, KeepCoordArchives: math.MaxInt}); err != nil || report.DeletedSnapshots != 0 || !report.Checkpoint.Completed {
		t.Fatalf("retention: %+v err=%v", report, err)
	}
}

func TestGCArchiveRetentionCountsOnlyRecognizedObjects(t *testing.T) {
	ctx := t.Context()
	s, cs, mem := gcCoordFixture(t)
	base := s.tenantObjectPrefix("t")
	var removed, retained []string
	for group, prefix := range map[string]string{
		"tenant":   base + controlArchivesDirName + "/cfg/",
		"root":     "prod/" + controlArchivesDirName + "/" + rootControlArchivesSubdir + "/cfg/",
		"manifest": base + "manifests/",
		"metadata": base + "metadata-snapshots/",
	} {
		for i := 1; i <= 3; i++ {
			name := fmt.Sprintf("r%020d-put-abc.bin", i)
			if group == "manifest" || group == "metadata" {
				name = fmt.Sprintf("%020d-abc.parquet", i)
			}
			if i == 1 {
				removed = append(removed, prefix+name)
			} else {
				retained = append(retained, prefix+name)
			}
		}
		for _, name := range []string{"00-note", "zz-note", "zz-note2"} {
			retained = append(retained, prefix+name)
		}
	}
	for _, key := range append(removed, retained...) {
		if err := mem.Put(ctx, key, []byte("object")); err != nil {
			t.Fatal(err)
		}
	}
	opts := GCOptions{KeepCoordArchives: 2}
	cp := newGCCheckpointRunner(opts)
	var report GCReport
	if err := s.cleanupControlArchivesLocked(ctx, "t", opts, cp, &report); err != nil {
		t.Fatal(err)
	}
	if err := s.cleanupCoordArchivesLocked(ctx, "t", Manifest{Version: 7}, opts, cp, &report); err != nil {
		t.Fatal(err)
	}
	if _, err := cs.CleanupCoordBlobs(ctx, 0, false); err != nil {
		t.Fatal(err)
	}
	for _, key := range retained {
		if _, err := mem.Get(ctx, key); err != nil {
			t.Errorf("retention lost %q: %v", key, err)
		}
	}
	for _, key := range removed {
		if _, err := mem.Get(ctx, key); !errors.Is(err, ErrNotFound) {
			t.Errorf("unretired %q: %v", key, err)
		}
	}
}

func TestGCResumedControlTombstoneChecksPriorRevisions(t *testing.T) {
	ctx := t.Context()
	s, _, mem := gcCoordFixture(t)
	putCoordRecoverySnapshot(t, mem, 50, 50)
	group := s.tenantObjectPrefix("t") + controlArchivesDirName + "/settings/"
	earlier := group + "r00000000000000000010-put-a.bin"
	cursor := group + "r00000000000000000020-put-b.bin"
	tomb := group + "r00000000000000000030-del-c.bin"
	for _, key := range []string{earlier, tomb} {
		if err := mem.Put(ctx, key, nil); err != nil {
			t.Fatal(err)
		}
	}
	// The cursor is exclusive. A preceding PUT can have been deferred, or
	// arrived after the first page was processed.
	sweep := func() {
		t.Helper()
		opts := GCOptions{CheckpointCursor: cursor}
		if err := s.cleanupControlArchivesLocked(ctx, "t", opts, newGCCheckpointRunner(opts), &GCReport{}); err != nil {
			t.Fatal(err)
		}
	}
	sweep()
	if _, err := mem.Get(ctx, tomb); err != nil {
		t.Fatalf("lost deletion while previous revision is still visible: %v", err)
	}
	if err := mem.Delete(ctx, earlier); err != nil {
		t.Fatal(err)
	}
	sweep()
	if _, err := mem.Get(ctx, tomb); !errors.Is(err, ErrNotFound) {
		t.Fatalf("did not retire marker after its predecessors were gone: %v", err)
	}
}

func TestGCControlPlanIncludesEligibleTombstone(t *testing.T) {
	ctx := t.Context()
	s, _, mem := gcCoordFixture(t)
	putCoordRecoverySnapshot(t, mem, 50, 50)
	group := s.tenantObjectPrefix("t") + controlArchivesDirName + "/settings/"
	keys := []string{group + "r00000000000000000010-put-a.bin", group + "r00000000000000000020-del-b.bin"}
	for _, key := range keys {
		if err := mem.Put(ctx, key, nil); err != nil {
			t.Fatal(err)
		}
	}
	var actual GCReport
	for _, dry := range []bool{true, false} {
		opts := GCOptions{DryRun: dry}
		cp := newGCCheckpointRunner(opts)
		if err := s.cleanupControlArchivesLocked(ctx, "t", opts, cp, &actual); err != nil {
			t.Fatal(err)
		}
		if dry {
			if !slices.Equal(cp.result().PlannedKeys, keys) || len(actual.DeletedKeys) != 0 {
				t.Errorf("dry run planned=%v deleted=%v", cp.result().PlannedKeys, actual.DeletedKeys)
			}
			for _, key := range keys {
				if _, err := mem.Get(ctx, key); err != nil {
					t.Fatal("dry run changed live data", err)
				}
			}
		} else if !slices.Equal(actual.DeletedKeys, keys) {
			t.Errorf("live deletion: %v", actual.DeletedKeys)
		}
	}
}

func TestGCRequiresWholeRetirementObservation(t *testing.T) {
	for _, bad := range []string{
		`{"prod/coord/blobs/a.bin":null}`,
		`{"prod/coord/blobs/a.bin":"2020-01-01T00:00:00Z","other":"bad"}`,
	} {
		t.Run(bad, func(t *testing.T) {
			ctx := t.Context()
			_, cs, mem := gcCoordFixture(t)
			const key = "prod/coord/blobs/a.bin"
			const marker = "prod/coord/blob-gc-candidates.json"
			if err := mem.Put(ctx, key, []byte("unused")); err != nil {
				t.Fatal(err)
			}
			if err := mem.Put(ctx, marker, []byte(bad)); err != nil {
				t.Fatal(err)
			}
			for _, dryRun := range []bool{true, false} {
				report, err := cs.CleanupCoordBlobs(ctx, time.Nanosecond, dryRun)
				if err != nil || report.Deleted != 0 || report.DeferredRecent != 1 {
					t.Fatalf("unsafe retirement observation, dry=%t: %+v %v", dryRun, report, err)
				}
			}
			if _, err := mem.Get(ctx, key); err != nil {
				t.Fatal(err)
			}
			report, err := cs.CleanupCoordBlobs(ctx, time.Nanosecond, false)
			if err != nil || report.Deleted != 1 {
				t.Fatalf("fresh observation failed: %+v %v", report, err)
			}
		})
	}
}
