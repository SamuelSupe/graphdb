package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"math"
	"os"
	"path"
	"testing"
	"time"
)

func checkpointFrame(t testing.TB, lsn uint64, payload []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := encodeIngestWALFrame(&buf, IngestWALCheckpointMeta, lsn, payload); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestRecoveryInvalidCheckpointStopsBeforePublishing(t *testing.T) {
	ctx := context.Background()
	good := checkpointFrame(t, 42, encodeObjectWALCheckpointMeta(7))
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"empty", nil},
		{"truncated", good[:len(good)-1]},
		{"invalid epoch", checkpointFrame(t, 42, []byte(`{"epoch":-1}`))},
		{"invalid JSON with valid CRC", checkpointFrame(t, 42, []byte(`{"epoch":`))},
		{"two watermarks", append(bytes.Clone(good), good...)},
		{"epoch exhausted", checkpointFrame(t, 42, encodeObjectWALCheckpointMeta(math.MaxInt64))},
		{"LSN exhausted", checkpointFrame(t, math.MaxUint64, encodeObjectWALCheckpointMeta(7))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, dry := range []bool{true, false} {
				blobs := NewMemoryStore()
				if err := blobs.Put(ctx, "prod/wal/writers/p/checkpoints/r00000000000000000003-put-id.wal", tc.data); err != nil {
					t.Fatal(err)
				}
				dir := t.TempDir()
				if _, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{Blobs: blobs, Prefix: "prod", DataDir: dir, DryRun: dry}); err == nil {
					t.Errorf("dry=%v: recovery accepted invalid checkpoint", dry)
				}
				files, err := os.ReadDir(dir)
				if err != nil {
					t.Fatal(err)
				}
				for _, f := range files {
					if f.Name() != "LOCK" {
						t.Errorf("dry=%v: published %q after failed rebuild", dry, f.Name())
					}
				}
			}
			cfg := DefaultIngestWALConfig("p")
			cfg.Objects = NewMemoryStore()
			if err := cfg.Objects.Put(ctx, path.Join(cfg.streamPrefix(), ingestWALCheckpointObject), tc.data); err != nil {
				t.Fatal(err)
			}
			w, err := openIngestWAL(cfg, nil, nil)
			if w != nil {
				_ = w.Close()
			}
			if err == nil {
				t.Error("normal stream recovery accepted invalid checkpoint")
			}
		})
	}
}

func putCoordRecoverySnapshot(t testing.TB, blobs ObjectStore, nameRev, bodyRev uint64, entries ...coord.Entry) {
	t.Helper()
	snap, err := coordengine.BuildSnapshotBytes(bodyRev, entries, nil, nil, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	name := coordengine.S3SnapshotPrefix("prod") + fmt.Sprintf("%020d-01.snap.gz", nameRev)
	if err := blobs.Put(context.Background(), name, snap); err != nil {
		t.Fatal(err)
	}
}

func TestRecoverySnapshotIsAuthoritativeThroughItsRevision(t *testing.T) {
	ctx := context.Background()
	for _, r := range []uint64{4, 5, 6} {
		t.Run(fmt.Sprint(r), func(t *testing.T) {
			blobs := NewMemoryStore()
			putCoordRecoverySnapshot(t, blobs, 5, 5)
			ckpt := checkpointFrame(t, 4, encodeObjectWALCheckpointMeta(2))
			archive := fmt.Sprintf("prod/wal/writers/p/checkpoints/r%020d-put-id.wal", r)
			if err := blobs.Put(ctx, archive, ckpt); err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			report, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{Blobs: blobs, Prefix: "prod", DataDir: dir})
			if err != nil {
				t.Fatal(err)
			}
			e, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageLocal, DataDir: dir, DisableBackgroundLoop: true})
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			val, err := e.Get(ctx, coordKVKey("prod/wal/writers/p/checkpoint.wal"))
			if r <= 5 {
				if !errors.Is(err, coord.ErrNotFound) || report.WALCheckpointsLoaded != 0 {
					t.Fatalf("resurrected revision %d absent in snapshot 5: %v", r, err)
				}
			} else if err != nil || val.Revision != r || !bytes.Equal(ckpt, val.Value) || report.WALCheckpointsLoaded != 1 {
				t.Fatalf("newer checkpoint missing: %v %v", val, err)
			}
		})
	}
}

func TestRecoveryRejectsUnusableBaseState(t *testing.T) {
	ctx := context.Background()
	pointer, err := encodeBlobPointer(coordBlobPointer{BlobKey: "prod/coord/blobs/lost", Size: 120})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, key string
		rev       uint64
		v         []byte
	}{
		{"revision mismatch", "", 9, nil},
		{"missing checkpoint contents", "prod/wal/writers/p/checkpoint.wal", 5, pointer},
		{"undecodable manifest", "prod/tenants/t/manifest.parquet", 5, []byte("incomplete")},
		{"missing manifest contents", "prod/tenants/t/manifest.parquet", 5, pointer},
		{"unreadable purge marker", "prod/control/tenant-purges/t.parquet", 5, pointer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blobs := NewMemoryStore()
			var entries []coord.Entry
			if tc.key != "" {
				entries = []coord.Entry{{Key: coordKVKey(tc.key), Revision: 3, Value: tc.v}}
			}
			putCoordRecoverySnapshot(t, blobs, tc.rev, 5, entries...)
			if _, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{Blobs: blobs, Prefix: "prod", DryRun: true}); err == nil {
				t.Error("reported unusable state as recoverable")
			}
		})
	}
}

func TestRecoverySegmentFramesMustMatchTheirObject(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name  string
		lsns  []uint64
		kind  IngestWALRecordType
		valid bool
	}{
		{"valid segment", []uint64{1, 2}, IngestWALAccepted, true},
		{"empty", nil, IngestWALAccepted, false},
		{"wrong start", []uint64{3}, IngestWALAccepted, false},
		{"gap", []uint64{1, 3}, IngestWALAccepted, false},
		{"duplicate", []uint64{1, 1}, IngestWALAccepted, false},
		{"zero", []uint64{0}, IngestWALAccepted, false},
		{"unknown type", []uint64{1}, IngestWALRecordType(99), false},
		{"metadata in segment", []uint64{1}, IngestWALCheckpointMeta, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultIngestWALConfig("p")
			cfg.Objects = NewMemoryStore()
			var buf bytes.Buffer
			for _, lsn := range tc.lsns {
				if err := encodeIngestWALFrame(&buf, tc.kind, lsn, []byte(fmt.Sprintf(`{"record_id":"id%d","epoch":1}`, lsn))); err != nil {
					t.Fatal(err)
				}
			}
			key := path.Join(cfg.streamPrefix(), "segments", formatObjectWALSegmentName(1, 1, 1))
			if err := cfg.Objects.Put(ctx, key, buf.Bytes()); err != nil {
				t.Fatal(err)
			}
			w, err := openIngestWAL(cfg, nil, nil)
			if w != nil {
				_ = w.Close()
			}
			if tc.valid && err != nil || !tc.valid && !errors.Is(err, ErrIngestWALCorrupt) {
				t.Errorf("open: %v, valid=%t", err, tc.valid)
			}
		})
	}
}

func TestRecoveryEpochExhaustionPreservesLastOwner(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	store := NewTenantStore(objects, "prod")
	store.InstanceID = "next"
	prev := WriterLease{TenantID: "t", OwnerID: "old", FenceEpoch: math.MaxInt64, FenceToken: "last", ExpiresAt: time.Now().Add(-time.Hour), UpdatedAt: time.Now().Add(-2 * time.Hour)}
	raw, err := marshalParquetWriterLease(ctx, prev)
	if err != nil {
		t.Fatal(err)
	}
	key := store.writerLeaseKey("t")
	if err := objects.Put(ctx, key, raw); err != nil {
		t.Fatal(err)
	}
	if err := store.acquireWriterLease(ctx, "t"); err == nil {
		t.Error("writer epoch wrapped")
	}
	if after, err := objects.Get(ctx, key); err != nil || !bytes.Equal(after, raw) {
		t.Errorf("owner changed after epoch exhaustion, err=%v", err)
	}
	cfg := DefaultIngestWALConfig("p")
	cfg.Objects = objects
	key = path.Join(cfg.streamPrefix(), ingestWALLeaseObject)
	raw = []byte(`{"fence_epoch":9223372036854775807}`)
	if err := objects.Put(ctx, key, raw); err != nil {
		t.Fatal(err)
	}
	if w, err := openIngestWAL(cfg, nil, nil); err == nil {
		_ = w.Close()
		t.Error("WAL stream epoch wrapped")
	}
	if after, err := objects.Get(ctx, key); err != nil || !bytes.Equal(after, raw) {
		t.Errorf("stream lease changed after epoch exhaustion, err=%v", err)
	}
}

func TestRecoveryBaseAbsentManifestDoesNotResurrectOldTenant(t *testing.T) {
	ctx := context.Background()
	blobs := NewMemoryStore()
	putCoordRecoverySnapshot(t, blobs, 9, 9)
	raw, err := marshalParquetManifest(ctx, Manifest{LayoutVersion: CurrentObjectLayoutVersion, TenantID: "t", Version: 2, SnapshotVersion: 2, SnapshotKey: "prod/tenants/t/snap", UpdatedAt: time.Now().UTC()})
	if err != nil {
		t.Fatal(err)
	}
	if err := blobs.Put(ctx, "prod/tenants/t/snap", []byte("content")); err != nil {
		t.Fatal(err)
	}
	if err := blobs.Put(ctx, "prod/tenants/t/manifests/00000000000000000002-r00000000000000000008-e1-s2-a.parquet", raw); err != nil {
		t.Fatal(err)
	}
	rep, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{Blobs: blobs, Prefix: "prod", DryRun: true})
	if err != nil || len(rep.Tenants) != 0 {
		t.Fatalf("deleted tenant resurrected: %+v %v", rep, err)
	}
}

func TestRecoverySpilledValueCannotSilentlyChangeOrDisappear(t *testing.T) {
	ctx := context.Background()
	e, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	blobs := NewMemoryStore()
	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{Blobs: blobs, Coord: e, Prefix: "prod", BlobThresholdBytes: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer cs.CloseArchive(ctx)
	key := "prod/tenants/t/config/tenant.json"
	raw := []byte("original")
	if err := cs.Put(ctx, key, raw); err != nil {
		t.Fatal(err)
	}
	en, err := e.Get(ctx, coordKVKey(key))
	if err != nil {
		t.Fatal(err)
	}
	ptr, ok, err := decodeBlobPointer(en.Value)
	if err != nil || !ok {
		t.Fatalf("no spill: %v", err)
	}
	if got, err := cs.Get(ctx, key); err != nil || !bytes.Equal(got, raw) {
		t.Fatalf("intact blob: %q %v", got, err)
	}
	for _, replacement := range [][]byte{[]byte("modified"), []byte("short"), nil} {
		if replacement == nil {
			err = blobs.Delete(ctx, ptr.BlobKey)
		} else {
			err = blobs.Put(ctx, ptr.BlobKey, replacement)
		}
		if err != nil {
			t.Fatal(err)
		}
		if got, err := cs.Get(ctx, key); err == nil || errors.Is(err, ErrNotFound) || len(got) != 0 {
			t.Errorf("corrupt live pointer treated as data or absent key, got=%q err=%v", got, err)
		}
	}
}

func TestRecoveryNewerCatalogWithMissingPageIsNotIntact(t *testing.T) {
	ctx := context.Background()
	blobs := NewMemoryStore()
	cat := ShardedSnapshotCatalog{TenantID: "t", Version: 3, Format: snapshotFormatParquetSharded, Key: "prod/tenants/t/snapshots/catalog.parquet",
		Schema:      SnapshotSchemaSpec{Key: "prod/tenants/t/schema.parquet", Format: snapshotSchemaFormatParquet},
		EntityPages: []SnapshotEntityPageSpec{{Key: "prod/tenants/t/page.parquet", Shard: "01", EntityCount: 1}},
	}
	raw, err := marshalParquetShardedSnapshotCatalog(ctx, cat)
	if err != nil {
		t.Fatal(err)
	}
	if err := blobs.Put(ctx, cat.Key, raw); err != nil {
		t.Fatal(err)
	}
	if err := blobs.Put(ctx, cat.Schema.Key, []byte("schema")); err != nil {
		t.Fatal(err)
	}
	m := Manifest{LayoutVersion: CurrentObjectLayoutVersion, TenantID: "t", Version: 3, SnapshotVersion: 3, SnapshotCatalogKey: cat.Key, UpdatedAt: time.Now().UTC()}
	raw, err = marshalParquetManifest(ctx, m)
	if err != nil {
		t.Fatal(err)
	}
	if err := blobs.Put(ctx, "prod/tenants/t/manifests/3-r8-e1-s3-id.parquet", raw); err != nil {
		t.Fatal(err)
	}
	for _, want := range []int{0, 1} {
		if want == 1 {
			if err := blobs.Put(ctx, cat.EntityPages[0].Key, []byte("page")); err != nil {
				t.Fatal(err)
			}
		}
		rep, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{Blobs: blobs, Prefix: "prod", DryRun: true})
		if err != nil || len(rep.Tenants) != want {
			t.Errorf("want %d intact tenants, got %+v %v", want, rep, err)
		}
	}
	m.SnapshotVersion = 2
	if ok, err := manifestReferencesIntactOnDemand(ctx, blobs, m, make(map[string]bool)); err != nil || ok {
		t.Errorf("catalog version mismatch considered intact: %v %v", ok, err)
	}
}

func TestRecoveryNewerArchiveOnlyWALDegradesProbe(t *testing.T) {
	ctx := context.Background()
	e, err := coordengine.Open(coordengine.Config{Storage: coordengine.StorageMemory})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	blobs := NewMemoryStore()
	cs, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{Blobs: blobs, Coord: e, Prefix: "prod"})
	if err != nil {
		t.Fatal(err)
	}
	defer cs.CloseArchive(ctx)
	store := NewTenantStore(cs, "prod")
	defer store.StopBackground()
	if err := blobs.Put(ctx, "prod/wal/writers/p/checkpoints/r00000000000000000003-put-id.wal", checkpointFrame(t, 4, encodeObjectWALCheckpointMeta(7))); err != nil {
		t.Fatal(err)
	}
	rep, err := store.RunShadowDRProbe(ctx, ShadowDRProbeOptions{IgnoreCoordSnapshots: true})
	if err != nil || rep.Healthy || rep.WALCheckpointsUnconfirmed != 1 || rep.WALCheckpointsChecked != 1 {
		t.Fatalf("archived checkpoint absent from live state not reported: %+v %v", rep, err)
	}
}

func TestRecoveryCheckpointOrderAndReceiptOwners(t *testing.T) {
	type frame struct {
		kind    IngestWALRecordType
		lsn     uint64
		payload string
	}
	a := frame{IngestWALAccepted, 1, `{"record_id":"a","tenant_id":"t","request":{"batch_id":"a","idempotency_key":"k"}}`}
	b := frame{IngestWALAccepted, 2, `{"record_id":"b","tenant_id":"t","request":{"batch_id":"b"}}`}
	prepA := frame{IngestWALPrepared, 3, `{"items":[{"record_id":"a","prepared":{"flush_id":"x"}}]}`}
	prepB := frame{IngestWALPrepared, 3, `{"items":[{"record_id":"b","prepared":{"flush_id":"x"}}]}`}
	atSameLSN := b
	atSameLSN.lsn = a.lsn
	for _, tc := range []struct {
		name   string
		frames []frame
		valid  bool
	}{
		{"split plan", []frame{a, b, prepA, prepB}, true},
		{"accepted tie", []frame{a, atSameLSN}, false},
		{"mixed tie", []frame{a, b, {IngestWALPrepared, 2, prepA.payload}}, false},
		{"same plan twice", []frame{a, b, prepA, prepB, prepA}, false},
		{"duplicate in frame", []frame{a, {IngestWALPrepared, 3, `{"items":[{"record_id":"a","prepared":{"flush_id":"x"}},{"record_id":"a","prepared":{"flush_id":"y"}}]}`}}, false},
		{"replanned later", []frame{a, prepA, {IngestWALPrepared, 4, prepA.payload}}, true},
		{"duplicate active batch", []frame{a, {IngestWALAccepted, 2, `{"record_id":"c","tenant_id":"t","request":{"batch_id":"a","idempotency_key":"other"}}`}}, false},
		{"duplicate active alias", []frame{a, {IngestWALAccepted, 2, `{"record_id":"c","tenant_id":"t","request":{"batch_id":"other","idempotency_key":"k"}}`}}, false},
		{"different tenants", []frame{a, {IngestWALAccepted, 2, `{"record_id":"c","tenant_id":"t2","request":{"batch_id":"a","idempotency_key":"k"}}`}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			for _, f := range tc.frames {
				if err := encodeIngestWALFrame(&buf, f.kind, f.lsn, []byte(f.payload)); err != nil {
					t.Fatal(err)
				}
			}
			buf.Write(checkpointFrame(t, tc.frames[len(tc.frames)-1].lsn, encodeObjectWALCheckpointMeta(1)))
			var r ingestRecovery
			_, err := decodeIngestWALFrames(buf.Bytes(), ingestWALCheckpointObject, r.apply)
			if err == nil {
				err = r.validate()
			}
			if tc.valid && err != nil || !tc.valid && !errors.Is(err, ErrIngestWALCorrupt) {
				t.Fatalf("valid=%v err=%v", tc.valid, err)
			}
		})
	}
}

func TestRecoveryManifestUsesCoordinatorOrderAcrossRestore(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		name         string
		baseVersion  int64
		deleted      bool
		archives     map[uint64]int64
		want         int64
		wantRevision uint64
	}{
		{"stale higher version", 2, false, map[uint64]int64{8: 99}, 2, 9},
		{"delete and recreate", 99, true, map[uint64]int64{11: 1}, 1, 11},
		{"lower version after restore", 99, false, map[uint64]int64{12: 4}, 4, 12},
		{"no snapshot", 0, false, map[uint64]int64{8: 99, 10: 2}, 2, 10},
		{"skipped candidate still consumes its revision", 0, false, map[uint64]int64{1: 1, 30: 101}, 1, 30},
	} {
		t.Run(tc.name, func(t *testing.T) {

			mem := NewMemoryStore()
			blobs := &countingGetStore{ObjectStore: mem, gets: map[string]int{}}
			manifest := func(v int64) []byte {
				raw, err := marshalParquetManifest(ctx, Manifest{LayoutVersion: CurrentObjectLayoutVersion, TenantID: "t", Version: v, SnapshotVersion: v, SnapshotKey: fmt.Sprintf("prod/tenants/t/snap-%d", v), WriterFenceEpoch: 1, UpdatedAt: time.Now().UTC()})
				if err != nil {
					t.Fatal(err)
				}
				if v != 101 {
					if err := mem.Put(ctx, fmt.Sprintf("prod/tenants/t/snap-%d", v), []byte("ok")); err != nil {
						t.Fatal(err)
					}
				}
				return raw
			}
			const spill = "prod/coord/blobs/basemanifest.bin"
			if tc.baseVersion != 0 {
				data := manifest(tc.baseVersion)
				if err := mem.Put(ctx, spill, data); err != nil {
					t.Fatal(err)
				}
				ptr, err := encodeBlobPointer(coordBlobPointer{BlobKey: spill, Size: int64(len(data))})
				if err != nil {
					t.Fatal(err)
				}
				putCoordRecoverySnapshot(t, mem, 9, 9, coord.Entry{Key: coordKVKey("prod/tenants/t/manifest.parquet"), Revision: 7, Value: ptr})
			}
			if tc.deleted {
				if err := mem.Put(ctx, fmt.Sprintf("prod/tenants/t/control-archives/manifest.parquet/r%020d-del-a.bin", 10), nil); err != nil {
					t.Fatal(err)
				}
			}
			for rev, v := range tc.archives {
				key := fmt.Sprintf("prod/tenants/t/manifests/%020d-r%020d-e1-s%d-a.parquet", v, rev, v)
				if err := mem.Put(ctx, key, manifest(v)); err != nil {
					t.Fatal(err)
				}
			}
			rep, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{Blobs: blobs, Prefix: "prod", DryRun: true})
			if err != nil || len(rep.Tenants) != 1 || rep.Tenants[0].Version != tc.want || rep.RebuiltRevision < tc.wantRevision {
				t.Errorf("want graph v%d coordinator r>=%d, got %+v err=%v", tc.want, tc.wantRevision, rep, err)
			}
			if n := blobs.gets[spill]; n > 1 {
				t.Errorf("reread base manifest %d times", n)
			}
		})
	}
}

func TestRecoveryProbeComparesHeadsAndOwnsReport(t *testing.T) {
	ctx := t.Context()
	store, cs, blobs := gcCoordFixture(t)
	man, err := store.Commit(ctx, "t", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "e", Kind: "host"}}}, CommitOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := cs.FlushArchive(ctx); err != nil {
		t.Fatal(err)
	}
	if man.HeadCommitID == "" || man.DataHash == "" {
		t.Fatal("test requires concrete head and digest")
	}
	opts := ShadowDRProbeOptions{IgnoreCoordSnapshots: true}
	rep, err := store.RunShadowDRProbe(ctx, opts)
	if err != nil || !rep.Healthy || len(rep.Tenants) != 1 {
		t.Fatalf("initial probe %+v, %v", rep, err)
	}
	rep.Tenants[0].Status = "caller"
	got := store.LastShadowDRProbe()
	if got.Tenants[0].Status != "ok" {
		t.Error("returned result shares the saved report")
	}
	got.Healthy = false
	got.Tenants[0].Status = "reader"
	if next := store.LastShadowDRProbe(); !next.Healthy || next.Tenants[0].Status != "ok" {
		t.Error("reading last probe allowed mutation of subsequent reads")
	}
	for _, mode := range []string{"content", "commit"} {
		t.Run(mode, func(t *testing.T) {
			other := man
			if mode == "content" {
				other.DataHash = graph.ContentHashAlgorithm + ":different"
			} else {
				other.HeadCommitID = "different"
			}
			data, err := marshalParquetManifest(ctx, other)
			if err != nil {
				t.Fatal(err)
			}
			arch := "prod/tenants/t/manifests/00000000000000000001-r00000000000000000100-e1-s0-a.parquet"
			if err := blobs.Put(ctx, arch, data); err != nil {
				t.Fatal(err)
			}
			report, err := store.RunShadowDRProbe(ctx, opts)
			if err != nil || report.Healthy || report.RecoverableTenants != 0 || report.MissingOrStaleTenants != 1 || len(report.Tenants) != 1 || report.Tenants[0].Status != "diverged" || report.Tenants[0].VersionLag != 0 {
				t.Fatalf("different head at same version: %+v %v", report, err)
			}
		})
	}
}

func TestRecoveryManifestRequiresAReconstructibleVersionRange(t *testing.T) {
	ctx := t.Context()
	blobs := NewMemoryStore()
	store := NewTenantStore(blobs, "prod")
	defer store.StopBackground()
	h1, h2, h3 := store.commitKey("t", 1, "a"), store.commitKey("t", 2, "b"), store.commitKey("t", 3, "c")
	seg := CommitSegmentRef{Key: store.commitSegmentKey("t", 1, 2, "id"), FirstVersion: 1, LastVersion: 2, Count: 2}
	for _, k := range []string{h1, h2, h3, seg.Key, "s1"} {
		if err := blobs.Put(ctx, k, []byte("present")); err != nil {
			t.Fatal(err)
		}
	}
	check := func(name string, m Manifest, want bool) {
		t.Helper()
		m.TenantID = "t"
		intact, err := manifestReferencesIntactOnDemand(ctx, blobs, m, nil)
		if err != nil || intact != want {
			t.Errorf("%s intact=%t, want %t err=%v", name, intact, want, err)
		}
	}
	check("empty", Manifest{}, true)
	check("no root", Manifest{Version: 2}, false)
	check("missing snapshot identity", Manifest{Version: 2, SnapshotVersion: 2}, false)
	check("tail gap", Manifest{Version: 3, CommitKeys: []string{h1, h3}}, false)
	check("earlier head", Manifest{Version: 2, CommitKeys: []string{h1, h2, h3}}, false)
	check("overlap beyond snapshot", Manifest{Version: 3, CommitSegments: []CommitSegmentRef{seg}, CommitKeys: []string{h2, h3}}, false)
	check("crossing base", Manifest{Version: 3, SnapshotVersion: 1, SnapshotKey: "s1", CommitSegments: []CommitSegmentRef{seg}, CommitKeys: []string{h3}}, true)
	check("head points elsewhere", Manifest{Version: 2, CommitKeys: []string{h1, h2}, HeadCommitID: "c"}, false)
	seg.Count = 1
	check("segment count", Manifest{Version: 2, CommitSegments: []CommitSegmentRef{seg}}, false)
}

func TestRecoveryArchiveWinnerIsUniqueWithoutOlderDownloads(t *testing.T) {
	ctx := t.Context()
	for _, invalidFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("unavailable-first-%t", invalidFirst), func(t *testing.T) {
			mem := NewMemoryStore()
			blobs := &countingGetStore{ObjectStore: mem, gets: map[string]int{}}
			put := func(revision uint64, epoch int64, suffix string, version int64) ObjectInfo {
				t.Helper()
				m := Manifest{LayoutVersion: CurrentObjectLayoutVersion, TenantID: "t", WriterFenceEpoch: epoch, Version: version, SnapshotVersion: version, UpdatedAt: time.Unix(7, 0).UTC()}
				if version > 0 {
					m.SnapshotKey = fmt.Sprintf("prod/tenants/t/snapshots/%020d.parquet", version)
				}
				key := fmt.Sprintf("prod/tenants/t/manifests/%020d-r%020d-e%d-s%d-%s.parquet", version, revision, epoch, version, suffix)
				raw, err := marshalParquetManifest(ctx, m)
				if err != nil {
					t.Fatal(err)
				}
				if err := mem.Put(ctx, key, raw); err != nil {
					t.Fatal(err)
				}
				return ObjectInfo{Key: key}
			}
			old := put(3, 100, "old", 100)
			base := put(4, 90, "base", 80)
			winner, other := int64(2), int64(1)
			if invalidFirst {
				winner, other = other, winner
			}
			latest := put(8, 8, "latest", winner)
			s := NewTenantStore(mem, "prod")
			defer s.StopBackground()
			putEmptySnapshots(t, s, "t", winner)
			files := []ObjectInfo{base, latest, old}
			set, err := selectRecoveryManifest(ctx, blobs, "t", files, 4, nil)
			if err != nil || set.best == nil || set.best.key != latest.Key || set.observedEpoch != 100 || set.observedRevision != 8 {
				t.Fatalf("selection %+v err=%v", set, err)
			}
			if blobs.gets[old.Key] != 0 || blobs.gets[base.Key] != 0 || blobs.gets[latest.Key] != 1 {
				t.Fatalf("unexpected downloads: %+v", blobs.gets)
			}
			collision := put(8, 8, "other", other)
			if _, err := selectRecoveryManifest(ctx, blobs, "t", append(files, collision), 4, nil); err == nil {
				t.Error("different payloads accepted at the same revision")
			}
		})
	}
}
