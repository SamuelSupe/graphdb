package storage

import (
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func TestHistoricalSnapshotValidatesSchemaAndRecordIdentity(t *testing.T) {
	ctx := t.Context()
	s := NewTenantStore(NewMemoryStore(), "graphdb")
	defer s.StopBackground()
	const tenant = "source"
	for _, id := range []string{"v1", "v2"} {
		if _, err := s.Commit(ctx, tenant, graph.Mutations{UpsertEntities: []graph.Entity{{ID: id, Kind: "host"}}}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	live, _, err := s.getManifest(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	// A retained v1 commit provides an independent reconstruction path.
	snap := graph.Snapshot{Version: 1, Entities: []graph.Entity{{ID: "wrong", Kind: "host"}}}
	cat, err := s.putShardedSnapshot(ctx, tenant, snap)
	if err != nil {
		t.Fatal(err)
	}
	for _, version := range []int64{2, 1} {
		schema := snapshotSchemaData{Version: version, TenantID: tenant, CITypes: []graph.CIType{{Name: "unexpected"}}}
		raw, err := marshalParquetSnapshotSchema(ctx, schema)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Objects.Put(ctx, cat.Schema.Key, raw); err != nil {
			t.Fatal(err)
		}
		check := cat
		if version == 2 {
			check.Schema.ContentHash = snapshotSchemaContentHash(schema)
		}
		if _, _, err := s.loadSnapshotFromCatalog(ctx, tenant, check); err == nil {
			t.Errorf("snapshot 1 accepted stale schema or digest at version %d", version)
		}
		g, m, err := s.LoadAtVersion(ctx, tenant, 1)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := g.GetEntity("v1"); !ok || m.Version != 1 || m.SnapshotVersion != 0 {
			t.Errorf("PITR used mismatching schema %d, ids=%v snapshot=%d", version, g.MatchEntityIDs(""), m.SnapshotVersion)
		}
	}
	if err := s.Objects.Delete(ctx, cat.Key); err != nil {
		t.Fatal(err)
	}
	key := s.snapshotKey(tenant, 1)
	if err := s.putSnapshotRecordIfAbsentOrEquivalent(ctx, key, snapshotRecord{TenantID: "other", Snapshot: snap}); err != nil {
		t.Fatal(err)
	}
	for _, viaManifest := range []bool{false, true} {
		if viaManifest {
			live.SnapshotKey = key
			live.SnapshotVersion = 1
		}
		_, v, _, _, err := s.loadBestSnapshotAtOrBefore(ctx, tenant, live, 1)
		if err != nil || v != 0 {
			t.Errorf("viaManifest=%t used inconsistent flat record, v=%d err=%v", viaManifest, v, err)
		}
	}
}

func TestBranchPreservesLiteralStoredNamesAndValues(t *testing.T) {
	ctx := t.Context()
	objects := NewMemoryStore()
	s := NewTenantStore(objects, "graphdb")
	defer s.StopBackground()
	m, err := s.Commit(ctx, "source", graph.Mutations{
		UpsertCITypes:  []graph.CIType{{Name: "host", Fields: map[string]graph.FieldSpec{"note!": {Type: "string", Default: "literal"}}}},
		UpsertEntities: []graph.Entity{{ID: "one", Kind: "host", Fields: graph.Fields{"note": "first"}}},
	}, CommitOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []string{"copy1", "copy2"} {
		if target == "copy2" {
			m, err = s.Commit(ctx, "source", graph.Mutations{UpsertCITypes: []graph.CIType{{Name: "host", Fields: map[string]graph.FieldSpec{"note!": {Type: "string", Default: "new-default"}}}}}, CommitOptions{})
			if err != nil {
				t.Fatal(err)
			}
		}
		original, _, err := s.LoadAtVersion(ctx, "source", m.Version)
		if err != nil {
			t.Fatal(err)
		}
		want, _ := original.GetEntity("one")
		if _, err := s.CloneTenantAtVersion(ctx, "source", m.Version, target); err != nil {
			t.Fatal(err)
		}
		cold := NewTenantStore(objects, "graphdb")
		defer cold.StopBackground()
		g, _, err := cold.Load(ctx, target)
		if err != nil {
			t.Fatal(err)
		}
		got, ok := g.GetEntity("one")
		if !ok || !reflect.DeepEqual(got.Fields, want.Fields) {
			t.Errorf("branch %s has fields %#v, want %#v", target, got.Fields, want.Fields)
		}
	}
}

func TestBranchKeepsAliasesSourceOwnersAndIndependentVersions(t *testing.T) {
	ctx := t.Context()
	mem := NewMemoryStore()
	s := NewTenantStore(mem, "graphdb")
	defer s.StopBackground()
	_, err := s.Commit(ctx, "source", graph.Mutations{
		UpsertEntities: []graph.Entity{
			{ID: "a", Kind: "host", Source: "manual", ExternalID: "a", SourceRank: 1000, Fields: graph.Fields{"owner": "platform"}},
			{ID: "b", Kind: "host", Source: "agent", ExternalID: "b", SourceRank: 100, Fields: graph.Fields{"region": "west"}},
			{ID: "c", Kind: "host"},
		},
		UpsertEdges: []graph.Edge{{ID: "alias", Type: "connects_to", From: "b", To: "c", Source: "agent", ExternalID: "edge", Fields: graph.Fields{"label": "original"}}},
	}, CommitOptions{})
	if err != nil {
		t.Fatal(err)
	}
	m, err := s.Commit(ctx, "source", graph.Mutations{MergeEntities: []graph.MergeRequest{{TargetID: "a", SourceIDs: []string{"b"}}}}, CommitOptions{})
	if err != nil {
		t.Fatal(err)
	}
	original, _, err := s.Load(ctx, "source")
	if err != nil {
		t.Fatal(err)
	}
	before := original.Snapshot()
	digest, err := original.ContentHash()
	if err != nil {
		t.Fatal(err)
	}
	branch, err := s.CloneTenantAtVersion(ctx, "source", m.Version, "copy")
	if err != nil {
		t.Fatal(err)
	}
	if branch.Version != 1 || !reflect.DeepEqual(before, original.Snapshot()) {
		t.Fatal("branch did not create an independent first version")
	}
	cold := NewTenantStore(mem, "graphdb")
	defer cold.StopBackground()
	g, copyHead, err := cold.Load(ctx, "copy")
	if err != nil {
		t.Fatal(err)
	}
	actual, err := g.ContentHash()
	if err != nil {
		t.Fatal(err)
	}
	if digest != actual || copyHead.DataHash != digest {
		t.Fatalf("logical digest changed from %s to %s, manifest %s", digest, actual, copyHead.DataHash)
	}
	merged, ok := g.GetEntityByReference("b")
	if !ok || merged.ID != "a" || merged.Version != 1 || merged.FieldSources["region"].Source != "agent" || merged.FieldSources["region"].Version > 1 || len(merged.Sources) != 2 {
		t.Fatalf("missing branch history: %+v", merged)
	}
	edges := g.Snapshot().Edges
	if len(edges) != 1 {
		t.Fatalf("got %d edges, want 1", len(edges))
	}
	edge := edges[0]
	if !graph.EdgeSourceAliasMatches(edge, "alias") || edge.From != "a" || edge.Version != 1 || edge.FieldSources["label"].Version > 1 {
		t.Fatalf("missing edge alias or source: %+v", edge)
	}
	next, err := s.Commit(ctx, "copy", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "new", Kind: "host"}}}, CommitOptions{ExpectedVersion: &branch.Version})
	if err != nil || next.Version != 2 {
		t.Fatalf("cannot continue new version sequence: %+v, err=%v", next, err)
	}
	old, _, err := cold.LoadAtVersion(ctx, "copy", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := old.GetEntity("new"); exists {
		t.Fatal("second branch write changed the branch root")
	}
	if _, exists := original.GetEntity("new"); exists {
		t.Fatal("second branch write changed source")
	}
}

func TestHistoryAndRepairRequireEqualPayloadsForDuplicateCommitIDs(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		t.Run(fmt.Sprintf("conflict=%t", conflict), func(t *testing.T) {
			ctx := t.Context()
			s := NewTenantStore(NewMemoryStore(), "graphdb")
			defer s.StopBackground()
			const tenant = "source"
			c := graph.Commit{TenantID: tenant, Version: 1, ID: "same", Mutations: graph.Mutations{UpsertEntities: []graph.Entity{{ID: "loose", Kind: "host"}}}}
			key := s.commitKey(tenant, 1, c.ID)
			if err := s.putCommitObjectIfAbsent(ctx, key, c); err != nil {
				t.Fatal(err)
			}
			if conflict {
				c.Mutations.UpsertEntities[0].ID = "segment"
			}
			ref, err := s.putCommitSegment(ctx, tenant, []commitSegmentItem{{Key: key, Commit: c}})
			if err != nil {
				t.Fatal(err)
			}
			_, historyErr := s.discoverRetainedCommitsRange(ctx, tenant, Manifest{TenantID: tenant, Version: 2}, 1, 1)
			_, repairErr := s.reconstructManifestFromObjects(ctx, tenant)
			if conflict {
				if !errors.Is(historyErr, ErrHistoryUnavailable) || repairErr == nil {
					t.Errorf("conflicting inputs selected a winner, history=%v repair=%v", historyErr, repairErr)
				}
			} else if historyErr != nil || repairErr != nil {
				t.Errorf("equivalent duplicates rejected, history=%v repair=%v", historyErr, repairErr)
			}
			// A referenced segment is authoritative even when a stale loose copy differs.
			published, err := s.discoverRetainedCommitsRange(ctx, tenant, Manifest{Version: 2, TenantID: tenant, CommitSegments: []CommitSegmentRef{ref}}, 1, 1)
			if err != nil || len(published) != 1 || published[1].Commit.Mutations.UpsertEntities[0].ID != c.Mutations.UpsertEntities[0].ID {
				t.Errorf("lost published commit: %+v err=%v", published, err)
			}
		})
	}
}

func TestCommitSegmentRejectsInteriorGapsDuplicatesAndReversals(t *testing.T) {
	ctx := t.Context()
	s := NewTenantStore(NewMemoryStore(), "graphdb")
	defer s.StopBackground()
	const tenant = "t"
	for _, versions := range [][]int64{{1, 3}, {1, 2, 2, 3}, {2, 1, 3}, {0, 1}} {
		t.Run(fmt.Sprint(versions), func(t *testing.T) {
			var items []commitSegmentItem
			for i, v := range versions {
				id := fmt.Sprint("c", i)
				items = append(items, commitSegmentItem{Key: s.commitKey(tenant, v, id), Commit: graph.Commit{Version: v, ID: id, TenantID: tenant}})
			}
			if _, err := s.prepareCommitSegment(ctx, tenant, items, true); err == nil {
				t.Errorf("prepared a segment that skips or repeats a version: %v", versions)
			}
			// An old compacted object can still have a valid Parquet checksum.
			raw, err := marshalParquetCommitSegment(ctx, tenant, items)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := decodeCommitSegmentObject(ctx, raw, tenant, CommitSegmentRef{}, s); err == nil {
				t.Errorf("accepted invalid segment: %v", versions)
			}
		})
	}
}

func TestCompetingLiveCommitsFailBeforeReadOrRetirement(t *testing.T) {
	ctx := t.Context()
	mem := NewMemoryStore()
	source := NewTenantStore(mem, "prod")
	defer source.StopBackground()
	original, err := source.Commit(ctx, "t", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "first", Kind: "host"}}}, CommitOptions{})
	if err != nil {
		t.Fatal(err)
	}
	commit, err := source.getCommitObject(ctx, original.CommitKeys[0])
	if err != nil {
		t.Fatal(err)
	}
	commit.ID = "competing"
	commit.Mutations.UpsertEntities[0].ID = "other"
	key := source.commitKey("t", 1, commit.ID)
	if err := source.putCommitObjectIfAbsent(ctx, key, commit); err != nil {
		t.Fatal(err)
	}
	bad := cloneManifest(original)
	bad.CommitKeys = append(bad.CommitKeys, key)
	raw, err := marshalParquetManifest(ctx, bad)
	if err != nil {
		t.Fatal(err)
	}
	if err := mem.Put(ctx, source.manifestKey("t"), raw); err != nil {
		t.Fatal(err)
	}
	reader := NewTenantStore(mem, "prod")
	defer reader.StopBackground()
	if _, _, err := reader.Load(ctx, "t"); err == nil {
		t.Error("cold load silently ignored the competing published commit")
	}
	report, err := reader.AuditIntegrity(ctx, "t", IntegrityAuditOptions{})
	if err != nil || report.Status != "error" {
		t.Errorf("ambiguous tail passed the integrity audit: %+v err=%v", report, err)
	}
	if _, err := reader.ListVersionHistory(ctx, "t", 0); err == nil {
		t.Error("history chose one of two published commits")
	}
	if _, err := reader.CleanupCommits(ctx, "t"); err == nil {
		t.Error("cleanup accepted ambiguous references")
	}
	if _, err := reader.RunGC(ctx, "t", GCOptions{}); err == nil {
		t.Error("garbage collection accepted ambiguous references")
	}
}

func TestPublishedTailIdentityAcrossReadPaths(t *testing.T) {
	ctx := t.Context()
	for _, format := range []string{"segment", "loose key", "different tenant"} {
		t.Run(format, func(t *testing.T) {
			mem := NewMemoryStore()
			w := NewTenantStore(mem, "test")
			defer w.StopBackground()
			base, err := w.Commit(ctx, "t", graph.Mutations{UpsertCITypes: []graph.CIType{{Name: "base"}}}, CommitOptions{})
			if err != nil {
				t.Fatal(err)
			}
			g, _, err := w.Load(ctx, "t")
			if err != nil {
				t.Fatal(err)
			}
			head, err := w.Commit(ctx, "t", graph.Mutations{UpsertCITypes: []graph.CIType{{Name: "second"}}}, CommitOptions{})
			if err != nil {
				t.Fatal(err)
			}
			last := head.CommitKeys[1]
			if format == "segment" {
				ref, err := w.putCommitSegmentFromKeys(ctx, "t", head.CommitKeys)
				if err != nil {
					t.Fatal(err)
				}
				head.CommitSegments = []CommitSegmentRef{ref}
				head.CommitKeys = nil
				head.HeadCommitID = "another-lineage"
				if err := putManifestFixture(ctx, w, "t", head); err != nil {
					t.Fatal(err)
				}
			} else {
				c, err := w.getCommitObject(ctx, last)
				if err != nil {
					t.Fatal(err)
				}
				if format == "loose key" {
					c.ID = "another-lineage"
				} else {
					c.TenantID = "second"
				}
				raw, err := marshalCommitObject(c)
				if err != nil {
					t.Fatal(err)
				}
				if err := mem.Put(ctx, last, raw); err != nil {
					t.Fatal(err)
				}
			}
			r := NewTenantStore(mem, "test")
			defer r.StopBackground()
			if _, _, err := r.Load(ctx, "t"); err == nil {
				t.Error("cold load accepted the wrong commit identity")
			}
			if _, ok, err := r.advanceGraphToManifest(ctx, "t", g, base, head); err == nil && ok {
				t.Error("advanced onto the wrong history")
			}
			if _, _, err := r.ReadCurrentSchema(ctx, "t"); err == nil {
				t.Error("schema projected from the wrong history")
			}
			if _, _, err := r.ListCITypesAtLeast(ctx, "t", 2); err == nil {
				t.Error("catalog projected from the wrong history")
			}
			if _, ok, err := r.loadContiguousCommitTailRange(ctx, "t", head, 2, 2); err == nil && ok {
				t.Error("delta applied the wrong commit")
			}
			if _, _, err := r.loadManifestGraphDroppingMissingRelationTypeEdges(ctx, "t", head, ObjectMeta{}); err == nil {
				t.Error("repair applied the wrong commit")
			}
			if _, err := r.ListVersionHistory(ctx, "t", 0); err == nil {
				t.Error("history accepted another commit's identity")
			}
			report, err := r.AuditIntegrity(ctx, "t", IntegrityAuditOptions{})
			if err != nil || report.Status != "error" {
				t.Errorf("audit returned %q, %v", report.Status, err)
			}
		})
	}
}

func TestReceiptRequiresIdentityMatchInsideTail(t *testing.T) {
	ctx := t.Context()
	mem := NewMemoryStore()
	w := NewTenantStore(mem, "test")
	defer w.StopBackground()
	for _, id := range []string{"one", "two"} {
		if _, err := w.Commit(ctx, "t", graph.Mutations{UpsertEntities: []graph.Entity{{ID: id, Kind: "host"}}}, CommitOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	m, err := w.CurrentManifest(ctx, "t")
	if err != nil {
		t.Fatal(err)
	}
	c, err := w.getCommitObject(ctx, m.CommitKeys[0])
	if err != nil {
		t.Fatal(err)
	}
	c.ID = "competing"
	raw, err := marshalCommitObject(c)
	if err != nil {
		t.Fatal(err)
	}
	if err := mem.Put(ctx, m.CommitKeys[0], raw); err != nil {
		t.Fatal(err)
	}
	r := NewTenantStore(mem, "test")
	defer r.StopBackground()
	record := DirectCommitRecord{Result: CommitResult{Manifest: Manifest{Version: 1, HeadCommitID: c.ID}}}
	pub, decisive, err := r.directCommitPreparedPublished(ctx, "t", record)
	if pub || decisive || err == nil {
		t.Errorf("misfiled commit settled a receipt: published=%t decisive=%t err=%v", pub, decisive, err)
	}
}
