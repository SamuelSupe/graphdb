package storage

import (
	"context"
	"fmt"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestArch_P1_2_ShardedWALAndEventDrivenOrphanTakeover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory})
	if err != nil {
		t.Fatalf("engine.Open: %v", err)
	}
	defer eng.Close()

	blobs := NewMemoryStore()
	coordObj, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{Blobs: blobs, Coord: eng, Prefix: "graphdb"})
	if err != nil {
		t.Fatalf("NewCoordinatedObjectStore: %v", err)
	}
	defer coordObj.CloseArchive(ctx)

	store := NewTenantStoreWithOptions(coordObj, "graphdb", TenantStoreOptions{
		InstanceID: "writer-sharded",
		LeaseTTL:   5 * time.Second,
	})

	cfg := DefaultIngestServiceConfig("")
	cfg.OwnerID = "writer-sharded"
	cfg.WALShards = 4
	cfg.WAL.LeaseTTL = 5 * time.Second
	cfg.FlushInterval = 50 * time.Millisecond
	sharded, err := OpenShardedIngestService(store, cfg)
	if err != nil {
		t.Fatalf("OpenShardedIngestService: %v", err)
	}
	defer sharded.Close(ctx)

	if sharded.ShardCount() != 4 {
		t.Fatalf("ShardCount = %d, want 4", sharded.ShardCount())
	}
	seenWriters := map[string]struct{}{}
	for i := 0; i < 12; i++ {
		tid := fmt.Sprintf("tenant-s-%02d", i)
		acc, err := sharded.Accept(ctx, tid, IngestRequest{
			Source:      "agent",
			CollectorID: "c1",
			BatchID:     fmt.Sprintf("b-%02d", i),
			Items: []IngestItem{
				{
					ExternalID: fmt.Sprintf("ext-%02d", i),
					Entity:     &graph.Entity{ID: fmt.Sprintf("host:%02d", i), Kind: "host"},
				},
			},
		})
		if err != nil {
			t.Fatalf("Accept %s: %v", tid, err)
		}
		seenWriters[acc.WriterID] = struct{}{}
		res, err := sharded.WaitCommitted(ctx, acc)
		if err != nil || res.Applied != 1 {
			t.Fatalf("WaitCommitted %s: res=%+v err=%v", tid, res, err)
		}
	}
	if len(seenWriters) < 2 {
		t.Fatalf("expected batches distributed across multiple WAL shards, got %v", seenWriters)
	}
	// Sibling shards must NOT steal each other during orphan recovery.
	if rec, err := sharded.RecoverOrphanWriterWALs(ctx); err != nil || rec != 0 {
		t.Fatalf("expected 0 orphans among live sibling shards, got rec=%d err=%v", rec, err)
	}

	// Event-driven orphan WAL takeover: create a crashed writer stream with short lease TTL
	// and verify watcher recovers it promptly without waiting for a 30s fallback sweep.
	storeCrashed := NewTenantStoreWithOptions(coordObj, "graphdb", TenantStoreOptions{
		InstanceID: "crashed-writer-99",
		LeaseTTL:   200 * time.Millisecond,
	})
	cfgCrashed := DefaultIngestServiceConfig("")
	cfgCrashed.OwnerID = "crashed-writer-99"
	cfgCrashed.WAL.OwnerID = "crashed-writer-99"
	cfgCrashed.WAL.LeaseTTL = 200 * time.Millisecond
	cfgCrashed.WAL.FsyncInterval = time.Millisecond
	cfgCrashed.FlushInterval = time.Hour
	crashedSvc, err := OpenIngestService(storeCrashed, cfgCrashed)
	if err != nil {
		t.Fatalf("OpenIngestService crashed: %v", err)
	}
	if _, err := crashedSvc.Accept(ctx, "tenant-orphan", IngestRequest{
		Source:      "agent",
		CollectorID: "c1",
		BatchID:     "orphan-batch-1",
		Items: []IngestItem{
			{
				ExternalID: "ext-orphan-1",
				Entity:     &graph.Entity{ID: "host:recovered", Kind: "host"},
			},
		},
	}); err != nil {
		t.Fatalf("accept orphan record: %v", err)
	}
	// Simulate abrupt SIGKILL: stop local goroutines WITHOUT flushing or releasing WAL lease!
	crashedSvc.cancel()
	<-crashedSvc.schedulerOK
	crashedSvc.workers.Wait()
	close(crashedSvc.wal.leaseClose)
	crashedSvc.wal.leaseWG.Wait()
	close(crashedSvc.wal.closeCh)
	<-crashedSvc.wal.doneCh
	storeCrashed.StopBackground()

	// Start event-driven watcher with 30s fallback (must take over via fast coord lease monitor in < 3s!).
	stopWatch := sharded.StartOrphanWALWatcher(ctx, 30*time.Second)
	defer stopWatch()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		g, _, err := store.Load(ctx, "tenant-orphan")
		if err == nil {
			if _, ok := g.GetEntity("host:recovered"); ok {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("event-driven orphan WAL watcher failed to recover host:recovered within 5s")
}

func TestArch_P1_3_IncrementalDirtyShardSnapshotAndGCProtectionINV43(t *testing.T) {
	for _, packed := range []bool{false, true} {
		t.Run(fmt.Sprintf("packed=%v", packed), func(t *testing.T) { testIncrementalSnapshotGC(t, packed) })
	}
}

func testIncrementalSnapshotGC(t *testing.T, packed bool) {
	ctx := context.Background()
	store := NewTenantStore(NewMemoryStore(), "graphdb")

	store.s3IndexOptimizations = packed
	// Seed 40 entities spread across multiple shards + edges.
	entities := make([]graph.Entity, 40)
	for i := range entities {
		entities[i] = graph.Entity{ID: fmt.Sprintf("host:%03d", i), Kind: "host"}
	}
	var edges []graph.Edge
	for i := 1; i < len(entities); i++ {
		edges = append(edges, graph.Edge{ID: fmt.Sprintf("e-%d", i), Type: "links", From: entities[i].ID, To: entities[i-1].ID})
	}
	if _, err := store.Commit(ctx, "t-inc", graph.Mutations{
		UpsertCITypes:       []graph.CIType{{Name: "host"}},
		UpsertRelationTypes: []graph.RelationType{{Name: "links", FromKind: "host", ToKind: "host"}},
		UpsertEntities:      entities,
		UpsertEdges:         edges,
	}, CommitOptions{}); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}
	if _, err := store.Compact(ctx, "t-inc"); err != nil {
		t.Fatalf("Compact v1: %v", err)
	}
	catV1, _, err := store.CurrentShardedSnapshotCatalog(ctx, "t-inc")
	if err != nil {
		t.Fatalf("Catalog v1: %v", err)
	}
	if len(catV1.EntityPages) < 2 {
		t.Fatalf("expected >= 2 entity shards for incremental test, got %d", len(catV1.EntityPages))
	}

	if packed {
		entityKeys := map[string]bool{}
		edgeKeys := map[string]bool{}
		for _, p := range catV1.EntityPages {
			entityKeys[p.Key] = true
		}
		for _, p := range catV1.EdgeShards {
			edgeKeys[p.Key] = true
		}
		if len(entityKeys) >= len(catV1.EntityPages) || len(edgeKeys) >= len(catV1.EdgeShards) {
			t.Fatal("expected shared physical objects for both entities and edges")
		}
		reads := &trackedSnapshotReadStore{ObjectStore: store.Objects}
		reader := NewTenantStore(reads, "graphdb")
		if _, _, _, err := reader.loadSnapshotParts(ctx, "t-inc", catV1); err != nil {
			t.Fatal(err)
		}
		if want := len(entityKeys) + len(edgeKeys); reads.SnapshotReads() != want {
			t.Fatalf("cold snapshot reads=%d, physical parts=%d", reads.SnapshotReads(), want)
		}
		reads.Reset()
		var health IndexHealth
		m, err := reader.CurrentManifest(ctx, "t-inc")
		if err != nil {
			t.Fatal(err)
		}
		reader.checkSnapshotCatalogObjects(ctx, "t-inc", m, &health)
		if want := len(entityKeys) + len(edgeKeys) + 2; len(health.Issues) != 0 || reads.SnapshotReads() != want {
			t.Fatalf("deep check reads=%d want=%d issues=%v", reads.SnapshotReads(), want, health.Issues)
		}
	}
	// Mutate ONLY 1 entity so almost all shards remain clean!
	if _, err := store.Commit(ctx, "t-inc", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:000", Kind: "host", Fields: map[string]any{"tag": "v2"}}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("Commit v2: %v", err)
	}
	if _, err := store.Compact(ctx, "t-inc"); err != nil {
		t.Fatalf("Compact v2: %v", err)
	}
	catV2, _, err := store.CurrentShardedSnapshotCatalog(ctx, "t-inc")
	if err != nil {
		t.Fatalf("Catalog v2: %v", err)
	}
	reusedCount, freshCount := 0, 0
	for _, p := range catV2.EntityPages {
		if strings.Contains(p.Key, "/v1/") {
			reusedCount++
		} else if strings.Contains(p.Key, "/v2/") {
			freshCount++
		}
	}
	if reusedCount == 0 || freshCount == 0 {
		t.Fatalf("expected incremental snapshot reuse (reused=%d fresh=%d, pages=%+v)", reusedCount, freshCount, catV2.EntityPages)
	}

	freshKeys := map[string]bool{}
	for _, p := range catV2.EntityPages {
		if strings.Contains(p.Key, "/v2/") {
			freshKeys[p.Key] = true
		}
	}
	if len(freshKeys) != 1 {
		t.Fatalf("one sparse change rewrote %d physical entity files", len(freshKeys))
	}
	for _, e := range catV2.EdgeShards {
		if !strings.Contains(e.Key, "/v1/") {
			t.Fatalf("untouched edges rewritten: %q", e.Key)
		}
	}
	// Commit v3 and compact again so v1 is eligible for GC (KeepSnapshots=1).
	if _, err := store.Commit(ctx, "t-inc", graph.Mutations{
		UpsertEntities: []graph.Entity{{ID: "host:000", Kind: "host", Fields: map[string]any{"tag": "v3"}}},
	}, CommitOptions{}); err != nil {
		t.Fatalf("Commit v3: %v", err)
	}
	if _, err := store.Compact(ctx, "t-inc"); err != nil {
		t.Fatalf("Compact v3: %v", err)
	}

	// Run GC with KeepSnapshots=1, MinObjectAge=0 -> MUST delete obsolete v1/v2 objects
	// while PRESERVING every v1 shard still referenced by v3 (INV-43)!
	gcRep, err := store.RunGC(ctx, "t-inc", GCOptions{KeepSnapshots: 1, MinObjectAge: 0})
	if err != nil {
		t.Fatalf("RunGC: %v", err)
	}
	if gcRep.DeletedSnapshots == 0 {
		t.Fatalf("expected GC to delete obsolete snapshots, got %+v", gcRep)
	}

	// Clear caches and load + integrity audit v3 from scratch!
	store = NewTenantStore(store.Objects, "graphdb")
	g, _, err := store.Load(ctx, "t-inc")
	if err != nil {
		t.Fatalf("Load after GC of reused shards failed (INV-43 violated!): %v", err)
	}
	if g.Entities.Len() != 40 || g.Edges.Len() != len(edges) {
		t.Fatalf("reopened entities=%d edges=%d", g.Entities.Len(), g.Edges.Len())
	}
	if _, err := store.RebuildIndexes(ctx, "t-inc"); err != nil {
		t.Fatalf("RebuildIndexes: %v", err)
	}
	audit, err := store.AuditIntegrity(ctx, "t-inc", IntegrityAuditOptions{Deep: true})
	if err != nil {
		t.Fatalf("IntegrityAudit: %v", err)
	}
	if len(audit.Issues) > 0 {
		t.Fatalf("IntegrityAudit reported issues on reused shards: %+v", audit.Issues)
	}
}

func TestArch_P1_3_ControlArchiveRollupBundlingRebuildAndGC(t *testing.T) {
	ctx := context.Background()
	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory})
	if err != nil {
		t.Fatalf("engine.Open: %v", err)
	}
	defer eng.Close()

	blobs := NewMemoryStore()
	coordObj, err := NewCoordinatedObjectStore(CoordinatedStoreConfig{
		Blobs:            blobs,
		Coord:            eng,
		Prefix:           "graphdb",
		ArchiveBundleMax: 8,
	})
	if err != nil {
		t.Fatalf("NewCoordinatedObjectStore: %v", err)
	}

	// Enqueue 12 low-priority control keys (ingest receipts) + delete 1 of them.
	for i := 0; i < 12; i++ {
		k := path.Join("graphdb", "tenants", "t-bun", "ingest", fmt.Sprintf("r-%02d.json", i))
		if err := coordObj.Put(ctx, k, []byte(fmt.Sprintf(`{"id":%d}`, i))); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}
	delKey := path.Join("graphdb", "tenants", "t-bun", "ingest", "r-03.json")
	if err := coordObj.Delete(ctx, delKey); err != nil {
		t.Fatalf("Delete %s: %v", delKey, err)
	}
	if err := coordObj.FlushArchive(ctx); err != nil {
		t.Fatalf("FlushArchive: %v", err)
	}
	st := coordObj.ArchiveStats()
	if st.Succeeded == 0 {
		t.Fatalf("expected archived jobs > 0, got %+v", st)
	}
	// Verify RebuildCoordFromS3 restores all live bundled keys and honors the delete tombstone!
	rebuildDir := t.TempDir()
	rep, err := RebuildCoordFromS3(ctx, CoordRebuildOptions{
		Blobs:                blobs,
		Prefix:               "graphdb",
		DataDir:              rebuildDir,
		IgnoreCoordSnapshots: true,
	})
	if err != nil {
		t.Fatalf("RebuildCoordFromS3: %v", err)
	}
	if rep.TotalRecoveredEntries < 11 {
		t.Fatalf("expected >= 11 recovered entries from bundled archives, got %+v", rep)
	}
	rebuiltEng, err := engine.Open(engine.Config{Storage: engine.StorageLocal, DataDir: rebuildDir})
	if err != nil {
		t.Fatalf("open rebuilt engine: %v", err)
	}
	defer rebuiltEng.Close()
	if _, err := rebuiltEng.Get(ctx, coordKVKey(delKey)); err == nil {
		t.Fatalf("deleted key %q should NOT exist after bundle replay", delKey)
	}
	liveKey := path.Join("graphdb", "tenants", "t-bun", "ingest", "r-07.json")
	if ent, err := rebuiltEng.Get(ctx, coordKVKey(liveKey)); err != nil || string(ent.Value) != `{"id":7}` {
		t.Fatalf("rebuilt key %q = %q err=%v, want {\"id\":7}", liveKey, string(ent.Value), err)
	}

	// Upload a fresh coordinator snapshot covering current rev and confirm CleanupCoordBlobs reclaims bundles!
	snapBytes, snapRev, err := eng.Snapshot(ctx)
	if err != nil {
		t.Fatalf("eng.Snapshot: %v", err)
	}
	snapKey := fmt.Sprintf("%s%020d-20261213T120000Z.snap.gz", engine.S3SnapshotPrefix("graphdb"), snapRev)
	if err := blobs.Put(ctx, snapKey, snapBytes); err != nil {
		t.Fatalf("put S3 coord snapshot: %v", err)
	}
	gcRep, err := coordObj.CleanupCoordBlobs(ctx, 0, false)
	if err != nil {
		t.Fatalf("CleanupCoordBlobs: %v", err)
	}
	if st.BundlesWritten > 0 && gcRep.Deleted == 0 {
		t.Fatalf("expected CleanupCoordBlobs to reclaim covered bundles (bundles=%d, gc=%+v)", st.BundlesWritten, gcRep)
	}
	_ = coordObj.CloseArchive(ctx)
}
