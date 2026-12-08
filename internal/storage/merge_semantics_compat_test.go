package storage

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"github.com/SamuelSupe/graphdb/v2/internal/storage/codec"
)

func seedLegacyUntaggedTenantHistory(
	t *testing.T,
	ctx context.Context,
	store *TenantStore,
	tenantID string,
	useLegacyRules bool,
) (expectedHash string, snapshotManifest Manifest) {
	t.Helper()
	baseTime := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	// Version 1 compacted into a snapshot (analogous to snapshot 1443).
	if _, err := store.Commit(ctx, tenantID, graph.Mutations{
		UpsertEntities: []graph.Entity{
			{
				ID:         "host:empty-owner",
				Kind:       "host",
				Source:     "cmdb",
				ExternalID: "cmdb-1",
				SourceRank: 100,
				Fields:     graph.Fields{"desc": ""},
			},
			{
				ID:         "host:existence",
				Kind:       "host",
				Source:     "scanner",
				ExternalID: "scan-2",
				SourceRank: 10,
				Fields:     graph.Fields{"name": "node-2"},
			},
		},
	}, CommitOptions{}); err != nil {
		t.Fatalf("seed commit: %v", err)
	}
	var err error
	snapshotManifest, err = store.Compact(ctx, tenantID)
	if err != nil {
		t.Fatalf("compact snapshot: %v", err)
	}

	g, _, err := store.Load(ctx, tenantID)
	if err != nil {
		t.Fatalf("load snapshot graph: %v", err)
	}

	opts := graph.ApplyOptions{LegacyUntaggedMergeSemantics: useLegacyRules}

	// Build untagged historical commits 2..4 (commit 2 & 3 in a segment, commit 4 loose),
	// exercising both empty-field provenance and entity ExistenceSource promotion.
	c2 := graph.Commit{
		LayoutVersion:    CurrentObjectLayoutVersion,
		IdentityEncoding: graph.IdentityEncodingTuple,
		MergeSemantics:   0,
		ID:               "legacy-c2",
		TenantID:         tenantID,
		Version:          2,
		CreatedAt:        baseTime.Add(time.Second),
		Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{
				{
					ID:         "host:empty-owner",
					Kind:       "host",
					Source:     "scanner",
					ExternalID: "scan-1",
					SourceRank: 10,
					Fields:     graph.Fields{"desc": ""},
				},
			},
		},
	}
	c3 := graph.Commit{
		LayoutVersion:    CurrentObjectLayoutVersion,
		IdentityEncoding: graph.IdentityEncodingTuple,
		MergeSemantics:   0,
		ID:               "legacy-c3",
		TenantID:         tenantID,
		Version:          3,
		CreatedAt:        baseTime.Add(2 * time.Second),
		Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{
				{
					ID:         "host:existence",
					Kind:       "host",
					Source:     "cmdb",
					ExternalID: "cmdb-2",
					SourceRank: 100,
					Fields:     graph.Fields{"name": "node-2"},
				},
			},
		},
	}
	c4 := graph.Commit{
		LayoutVersion:    CurrentObjectLayoutVersion,
		IdentityEncoding: graph.IdentityEncodingTuple,
		MergeSemantics:   0,
		ID:               "legacy-c4",
		TenantID:         tenantID,
		Version:          4,
		CreatedAt:        baseTime.Add(3 * time.Second),
		Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{
				{
					ID:         "host:extra",
					Kind:       "host",
					Source:     "scanner",
					ExternalID: "scan-3",
					SourceRank: 10,
					Fields:     graph.Fields{"env": "prod"},
				},
			},
		},
	}

	for _, c := range []graph.Commit{c2, c3, c4} {
		if err := g.ApplyCommitInPlaceForStorageWithOptions(c, opts); err != nil {
			t.Fatalf("apply historical commit %d: %v", c.Version, err)
		}
	}
	expectedHash, err = g.ContentHash()
	if err != nil {
		t.Fatalf("content hash: %v", err)
	}

	segItems := []commitSegmentItem{
		{Key: store.commitKey(tenantID, c2.Version, c2.ID), Commit: c2},
		{Key: store.commitKey(tenantID, c3.Version, c3.ID), Commit: c3},
	}
	segRef, err := store.putCommitSegment(ctx, tenantID, segItems)
	if err != nil {
		t.Fatalf("put commit segment: %v", err)
	}

	c4Key := store.commitKey(tenantID, c4.Version, c4.ID)
	c4Data, err := codec.MarshalCommit(ctx, c4)
	if err != nil {
		t.Fatalf("marshal loose commit: %v", err)
	}
	if err := store.Objects.Put(ctx, c4Key, c4Data); err != nil {
		t.Fatalf("put loose commit: %v", err)
	}

	manifest := snapshotManifest
	manifest.Version = 4
	manifest.HeadCommitID = c4.ID
	manifest.UpdatedAt = c4.CreatedAt
	manifest.DataHash = expectedHash
	manifest.CommitSegments = []CommitSegmentRef{segRef}
	manifest.CommitKeys = []string{c4Key}

	manifestData, err := marshalParquetManifest(ctx, manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	if err := store.Objects.Put(ctx, store.manifestKey(tenantID), manifestData); err != nil {
		t.Fatalf("put manifest: %v", err)
	}
	store.deleteWriteCache(tenantID)
	return expectedHash, snapshotManifest
}

func TestColdLoadLegacyUntaggedTailHashVerifiedFallbackAndMixedUpgrade(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	writer := NewTenantStore(objects, "test")
	const tenant = "tenant-legacy-upgrade"

	legacyHash, snapManifest := seedLegacyUntaggedTenantHistory(t, ctx, writer, tenant, true)

	// Confirm the hardened replay hash really differs from legacyHash so the
	// test genuinely exercises the hash-verified fallback path.
	snapGraph, err := NewTenantStore(objects, "test").loadSnapshotForVerification(ctx, tenant, snapManifest)
	if err != nil {
		t.Fatalf("load snapshot for check: %v", err)
	}
	manifest, _, err := writer.getManifest(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := writer.applyCommitSegments(ctx, tenant, manifest.CommitSegments, snapGraph, 0); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := writer.applyCommitTail(ctx, tenant, manifest.CommitKeys, snapGraph, 0); err != nil {
		t.Fatal(err)
	}
	hardenedHash, err := snapGraph.ContentHash()
	if err != nil {
		t.Fatal(err)
	}
	if hardenedHash == legacyHash {
		t.Fatalf("test fixture did not produce legacy/hardened hash divergence: %s", legacyHash)
	}

	// 1. Cold load with a fresh TenantStore must succeed via hash-verified fallback.
	cold := NewTenantStore(objects, "test")
	loaded, loadedManifest, err := cold.Load(ctx, tenant)
	if err != nil {
		t.Fatalf("cold load of pre-v2.7.0 tenant failed: %v", err)
	}
	if loadedManifest.Version != 4 || loaded.Version != 4 {
		t.Fatalf("loaded version = (%d, %d), want 4", loadedManifest.Version, loaded.Version)
	}
	gotHash, err := loaded.ContentHash()
	if err != nil || gotHash != legacyHash {
		t.Fatalf("loaded ContentHash = %q err=%v, want %q", gotHash, err, legacyHash)
	}
	emptyOwner, _ := loaded.Entities.Get("host:empty-owner")
	if emptyOwner.FieldSources["desc"].Source != "scanner" {
		t.Fatalf("replayed empty field source = %+v, want legacy scanner", emptyOwner.FieldSources["desc"])
	}
	existence, _ := loaded.Entities.Get("host:existence")
	if existence.ExistenceSource == nil || existence.ExistenceSource.Source != "scanner" {
		t.Fatalf("replayed ExistenceSource = %+v, want legacy scanner", existence.ExistenceSource)
	}

	// 2. Incremental advance from snapshot 1 to untagged legacy version 4 must NOT
	// silently return a diverged graph; it must signal unavailable so GraphCache falls back.
	baseGraph, err := cold.loadSnapshotForVerification(ctx, tenant, snapManifest)
	if err != nil {
		t.Fatal(err)
	}
	if _, available, err := cold.advanceGraphToManifest(ctx, tenant, baseGraph, snapManifest, loadedManifest); err != nil || available {
		t.Fatalf("advanceGraphToManifest on untagged legacy tail: available=%v err=%v, want available=false err=nil", available, err)
	}

	// 3. Subsequent WAL IngestDurableBatch flush (simulating LSN 2171996) and direct
	// Commit must both succeed and tag new commits with MergeSemanticsV1.
	results, err := cold.IngestDurableBatch(ctx, tenant, []IngestBatchEntry{{
		Request: IngestRequest{
			Source:      "cmdb",
			CollectorID: "c1",
			BatchID:     "migration-batch-2171996",
			Items: []IngestItem{{
				ExternalID: "cmdb-2",
				Entity: &graph.Entity{
					ID:         "host:existence",
					Kind:       "host",
					Source:     "cmdb",
					ExternalID: "cmdb-2",
					SourceRank: 100,
					Fields:     graph.Fields{"name": "node-2-upgraded"},
				},
			}},
		},
		AcceptedAt: time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC),
	}})
	if err != nil {
		t.Fatalf("IngestDurableBatch after legacy cold-load failed: %v", err)
	}
	if len(results) != 1 || results[0].Failed != 0 {
		t.Fatalf("unexpected ingest batch results: %+v", results)
	}

	m5, err := cold.CurrentManifest(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	if m5.Version != 5 {
		t.Fatalf("manifest version after ingest = %d, want 5", m5.Version)
	}

	// Direct commit 6 (loose commit) must also be tagged MergeSemanticsV1.
	m6, err := cold.Commit(ctx, tenant, graph.Mutations{
		UpsertEntities: []graph.Entity{{
			ID:         "host:new-v6",
			Kind:       "host",
			Source:     "cmdb",
			ExternalID: "cmdb-6",
			SourceRank: 100,
			Fields:     graph.Fields{"desc": ""},
		}},
	}, CommitOptions{})
	if err != nil {
		t.Fatalf("direct commit 6: %v", err)
	}
	if len(m6.CommitKeys) == 0 {
		t.Fatal("expected loose commit key for version 6")
	}
	c6Obj, err := cold.getCommitObject(ctx, m6.CommitKeys[len(m6.CommitKeys)-1])
	if err != nil {
		t.Fatal(err)
	}
	if c6Obj.MergeSemantics != graph.MergeSemanticsV1 {
		t.Fatalf("new commit MergeSemantics = %d, want %d", c6Obj.MergeSemantics, graph.MergeSemanticsV1)
	}

	// 4. Cold-load the MIXED tail (snapshot 1 + untagged legacy 2..4 + tagged hardened 5..6).
	restarted := NewTenantStore(objects, "test")
	mixedGraph, mixedManifest, err := restarted.Load(ctx, tenant)
	if err != nil {
		t.Fatalf("cold load of mixed legacy+tagged tail failed: %v", err)
	}
	if mixedManifest.Version != 6 || mixedGraph.Version != 6 {
		t.Fatalf("mixed loaded version = (%d, %d), want 6", mixedManifest.Version, mixedGraph.Version)
	}
	// Commit 5 was tagged MergeSemanticsV1, so it MUST have promoted host:existence to cmdb!
	promoted, _ := mixedGraph.Entities.Get("host:existence")
	if promoted.ExistenceSource == nil || promoted.ExistenceSource.Source != "cmdb" {
		t.Fatalf("mixed tail commit 5 did not apply hardened ExistenceSource promotion: %+v", promoted.ExistenceSource)
	}
	// Commit 2 remained untagged legacy, so host:empty-owner kept legacy scanner source!
	keptLegacy, _ := mixedGraph.Entities.Get("host:empty-owner")
	if keptLegacy.FieldSources["desc"].Source != "scanner" {
		t.Fatalf("mixed tail commit 2 lost legacy empty field source: %+v", keptLegacy.FieldSources["desc"])
	}
}

func TestColdLoadLegacyTailAfterUntaggedWrites(t *testing.T) {
	ctx := context.Background()
	writeCtx := UntaggedMergeSemanticsContext(ReplicatedContext(ctx, "raft-v5", time.Now()))
	const tenant = "tenant-legacy-raft"
	update := graph.Entity{
		ID: "host:existence", Kind: "host", Source: "cmdb",
		ExternalID: "cmdb-2", SourceRank: 100,
		Fields: graph.Fields{"name": "upgraded"},
	}
	for _, mode := range []string{"direct", "wal", "recovery"} {
		t.Run(mode, func(t *testing.T) {
			objects := NewMemoryStore()
			writer := NewTenantStore(objects, "test")
			_, snapshot := seedLegacyUntaggedTenantHistory(t, ctx, writer, tenant, true)

			switch mode {
			case "direct":
				// Direct writes can borrow the reader's already verified graph.
				cache := NewReaderCache(writer, time.Minute)
				t.Cleanup(cache.Close)
				if _, _, err := cache.Load(ctx, tenant); err != nil {
					t.Fatal(err)
				}
				if _, err := writer.Commit(writeCtx, tenant, graph.Mutations{
					UpsertEntities: []graph.Entity{update},
				}, CommitOptions{}); err != nil {
					t.Fatal(err)
				}
			case "wal":
				results, err := writer.IngestDurableBatch(writeCtx, tenant, []IngestBatchEntry{{
					Request: IngestRequest{
						Source: "cmdb", CollectorID: "c1", BatchID: "raft-v5",
						Items: []IngestItem{{ExternalID: update.ExternalID, Entity: &update}},
					},
					AcceptedAt: time.Now(),
				}})
				if err != nil || len(results) != 1 || results[0].Failed != 0 {
					t.Fatalf("WAL publication: %v, results=%+v", err, results)
				}
			case "recovery":
				// An older writer may have persisted the commit object before
				// interruption without publishing a manifest that references it.
				orphan := graph.Commit{
					LayoutVersion:    CurrentObjectLayoutVersion,
					IdentityEncoding: graph.IdentityEncodingTuple,
					ID:               "interrupted-v5", TenantID: tenant, Version: 5, CreatedAt: time.Now(),
					Mutations: graph.Mutations{UpsertEntities: []graph.Entity{update}},
				}
				if err := writer.putCommitObjectIfAbsent(ctx, writer.commitKey(tenant, orphan.Version, orphan.ID), orphan); err != nil {
					t.Fatal(err)
				}
				report, err := writer.RecoverTenant(ctx, tenant)
				if err != nil || report.Recovered != 1 {
					t.Fatalf("recovery publication: %+v err=%v", report, err)
				}
			}

			reopened := NewTenantStore(objects, "test")
			opened, manifest, err := reopened.Load(ctx, tenant)
			if err != nil {
				t.Fatalf("cold load after an acknowledged write: %v", err)
			}
			old, _ := opened.Entities.Get("host:empty-owner")
			updated, _ := opened.Entities.Get("host:existence")
			if manifest.Version != 5 || old.FieldSources["desc"].Source != "scanner" ||
				updated.ExistenceSource == nil || updated.ExistenceSource.Source != "cmdb" {
				t.Fatalf("cold load lost provenance at v%d: %+v %+v", manifest.Version, old, updated)
			}
			base, err := reopened.loadSnapshotForVerification(ctx, tenant, snapshot)
			if err != nil {
				t.Fatal(err)
			}
			advanced, available, err := reopened.advanceGraphToManifest(ctx, tenant, base, snapshot, manifest)
			if err != nil || !available || advanced.Version != manifest.Version {
				t.Fatalf("incremental replay of mixed history: available=%v err=%v", available, err)
			}
			compacted, err := reopened.Compact(ctx, tenant)
			if err != nil || compacted.SnapshotVersion != 5 || compacted.DataHash != manifest.DataHash {
				t.Fatalf("compact mixed history: %+v err=%v", compacted, err)
			}
			if _, _, err := NewTenantStore(objects, "test").Load(ctx, tenant); err != nil {
				t.Fatalf("cold load of compacted history: %v", err)
			}
		})
	}
}

func TestColdLoadUntaggedHardenedTailDoesNotRegress(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	writer := NewTenantStore(objects, "test")
	const tenant = "tenant-v27-untagged"

	hardenedHash, _ := seedLegacyUntaggedTenantHistory(t, ctx, writer, tenant, false)

	cold := NewTenantStore(objects, "test")
	loaded, manifest, err := cold.Load(ctx, tenant)
	if err != nil {
		t.Fatalf("cold load of untagged v2.7+ tenant failed: %v", err)
	}
	if manifest.Version != 4 || loaded.Version != 4 {
		t.Fatalf("version = (%d, %d), want 4", manifest.Version, loaded.Version)
	}
	gotHash, err := loaded.ContentHash()
	if err != nil || gotHash != hardenedHash {
		t.Fatalf("ContentHash = %q err=%v, want %q", gotHash, err, hardenedHash)
	}
	emptyOwner, _ := loaded.Entities.Get("host:empty-owner")
	if emptyOwner.FieldSources["desc"].Source != "cmdb" {
		t.Fatalf("v2.7+ empty field source = %+v, want cmdb", emptyOwner.FieldSources["desc"])
	}
	existence, _ := loaded.Entities.Get("host:existence")
	if existence.ExistenceSource == nil || existence.ExistenceSource.Source != "cmdb" {
		t.Fatalf("v2.7+ ExistenceSource = %+v, want cmdb", existence.ExistenceSource)
	}
}

func TestColdLoadCorruptedManifestHashStillFailsWithFallbackEnabled(t *testing.T) {
	ctx := context.Background()
	objects := NewMemoryStore()
	writer := NewTenantStore(objects, "test")
	const tenant = "tenant-corrupted"

	seedLegacyUntaggedTenantHistory(t, ctx, writer, tenant, true)

	manifest, _, err := writer.getManifest(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	// Corrupt the v2 content hash digest.
	corruptChar := "0"
	if strings.HasSuffix(manifest.DataHash, "0") {
		corruptChar = "1"
	}
	manifest.DataHash = manifest.DataHash[:len(manifest.DataHash)-1] + corruptChar
	manifestData, err := marshalParquetManifest(ctx, manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := objects.Put(ctx, writer.manifestKey(tenant), manifestData); err != nil {
		t.Fatal(err)
	}

	cold := NewTenantStore(objects, "test")
	if _, _, err := cold.Load(ctx, tenant); err == nil || !strings.Contains(err.Error(), "graph content hash mismatch") {
		t.Fatalf("corrupted manifest load err = %v, want graph content hash mismatch", err)
	}
}

func TestCommitCodecPreservesUntaggedHashAndRoundTripsMergeSemantics(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)

	untagged := graph.Commit{
		LayoutVersion:    CurrentObjectLayoutVersion,
		IdentityEncoding: graph.IdentityEncodingTuple,
		ID:               "c-untagged",
		TenantID:         "tenant-a",
		Version:          1,
		CreatedAt:        now,
		Mutations: graph.Mutations{
			UpsertEntities: []graph.Entity{{ID: "host:1", Kind: "host"}},
		},
	}
	rawJSON, err := codec.CommitPayloadJSON(untagged)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(rawJSON), "merge_semantics") {
		t.Fatalf("untagged commit JSON unexpectedly included merge_semantics: %s", rawJSON)
	}
	encodedUntagged, err := codec.MarshalCommit(ctx, untagged)
	if err != nil {
		t.Fatal(err)
	}
	decodedUntagged, err := codec.DecodeCommit(ctx, encodedUntagged)
	if err != nil {
		t.Fatal(err)
	}
	if decodedUntagged.MergeSemantics != 0 {
		t.Fatalf("decoded untagged MergeSemantics = %d, want 0", decodedUntagged.MergeSemantics)
	}

	tagged := untagged
	tagged.ID = "c-tagged"
	tagged.MergeSemantics = graph.MergeSemanticsV1
	encodedTagged, err := codec.MarshalCommit(ctx, tagged)
	if err != nil {
		t.Fatal(err)
	}
	decodedTagged, err := codec.DecodeCommit(ctx, encodedTagged)
	if err != nil {
		t.Fatal(err)
	}
	if decodedTagged.MergeSemantics != graph.MergeSemanticsV1 {
		t.Fatalf("decoded tagged MergeSemantics = %d, want %d", decodedTagged.MergeSemantics, graph.MergeSemanticsV1)
	}
}

func (s *TenantStore) loadSnapshotForVerification(ctx context.Context, tenantID string, manifest Manifest) (*graph.Graph, error) {
	snapOnly := manifest
	snapOnly.Version = manifest.SnapshotVersion
	snapOnly.CommitSegments = nil
	snapOnly.CommitKeys = nil
	snapOnly.DataHash = ""
	loaded, _, err := s.loadManifestGraphThrough(ctx, tenantID, snapOnly, ObjectMeta{}, 0)
	if err != nil {
		return nil, err
	}
	return loaded.Graph, nil
}
