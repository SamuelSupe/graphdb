package graph

import (
	"strings"
	"testing"
	"time"
)

func TestMergeSemanticsLegacyMatchesPreV270EntityAndEdgeRules(t *testing.T) {
	baseTime := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

	newSeedGraph := func(t *testing.T) *Graph {
		t.Helper()
		g := New()
		seed := Commit{
			ID:        "c1",
			Version:   1,
			CreatedAt: baseTime,
			Mutations: Mutations{
				UpsertCITypes: []CIType{{
					Name: "host",
					Fields: map[string]FieldSpec{
						"env":  {Type: "string", Default: "prod"},
						"desc": {Type: "string"},
					},
				}},
				UpsertRelationTypes: []RelationType{{
					Name:     "depends_on",
					FromKind: "host",
					ToKind:   "host",
					Directed: true,
				}},
				UpsertEntities: []Entity{
					{
						ID:         "host:1",
						Kind:       "host",
						Source:     "cmdb",
						ExternalID: "c-1",
						SourceRank: 100,
						Fields:     Fields{"desc": "", "env": "prod"},
					},
					{
						ID:         "host:2",
						Kind:       "host",
						Source:     "scanner",
						ExternalID: "s-2",
						SourceRank: 10,
						Fields:     Fields{"env": "staging"},
					},
					{
						ID:         "host:3",
						Kind:       "host",
						Source:     "collector-a",
						ExternalID: "a-3",
						SourceRank: 50,
						Fields:     Fields{"env": "prod"},
					},
				},
				UpsertEdges: []Edge{
					{
						Type:       "depends_on",
						From:       "host:1",
						To:         "host:2",
						Source:     "cmdb",
						ExternalID: "e-1",
						SourceRank: 100,
						Fields:     Fields{"note": ""},
					},
				},
			},
		}
		if err := g.ApplyCommit(seed); err != nil {
			t.Fatalf("seed commit: %v", err)
		}
		return g
	}

	untaggedMutation := Commit{
		LayoutVersion:    2,
		IdentityEncoding: IdentityEncodingTuple,
		MergeSemantics:   0,
		ID:               "c2",
		Version:          2,
		CreatedAt:        baseTime.Add(time.Second),
		Mutations: Mutations{
			UpsertEntities: []Entity{
				// Rule 1: lower-priority empty value on existing empty field.
				{
					ID:         "host:1",
					Kind:       "host",
					Source:     "scanner",
					ExternalID: "s-1",
					SourceRank: 10,
					Fields:     Fields{"desc": ""},
				},
				// Rule 2 + Rule 4: higher-priority upsert omitting defaulted "env".
				{
					ID:         "host:2",
					Kind:       "host",
					Source:     "cmdb",
					ExternalID: "c-2",
					SourceRank: 100,
					Fields:     Fields{"desc": "authoritative"},
				},
				// Rule 2 (same-priority cross-source upsert).
				{
					ID:         "host:3",
					Kind:       "host",
					Source:     "collector-b",
					ExternalID: "b-3",
					SourceRank: 50,
					Fields:     Fields{"desc": "from-b"},
				},
				// Rule 6: client-supplied MergedFrom/SplitFrom on upsert.
				{
					ID:         "host:4",
					Kind:       "host",
					Source:     "scanner",
					ExternalID: "s-4",
					SourceRank: 10,
					MergedFrom: []string{"host:legacy-alias"},
					SplitFrom:  "host:legacy-parent",
				},
			},
			UpsertEdges: []Edge{
				// Edge empty-to-empty field source overwrite.
				{
					Type:       "depends_on",
					From:       "host:1",
					To:         "host:2",
					Source:     "scanner",
					ExternalID: "e-1-low",
					SourceRank: 10,
					Fields:     Fields{"note": ""},
				},
			},
		},
	}

	legacy := newSeedGraph(t)
	if err := legacy.ApplyCommitInPlaceForStorageWithOptions(untaggedMutation, ApplyOptions{LegacyUntaggedMergeSemantics: true}); err != nil {
		t.Fatalf("legacy apply: %v", err)
	}
	hardened := newSeedGraph(t)
	if err := hardened.ApplyCommitInPlaceForStorageWithOptions(untaggedMutation, ApplyOptions{}); err != nil {
		t.Fatalf("hardened apply: %v", err)
	}

	// Rule 1: entity empty-to-empty FieldSources.
	h1Legacy, _ := legacy.Entities.Get("host:1")
	h1Hardened, _ := hardened.Entities.Get("host:1")
	if h1Legacy.Fields["desc"] != "" || h1Hardened.Fields["desc"] != "" {
		t.Fatalf("expected empty desc in both graphs, got legacy=%#v hardened=%#v", h1Legacy.Fields["desc"], h1Hardened.Fields["desc"])
	}
	if h1Legacy.FieldSources["desc"].Source != "scanner" {
		t.Fatalf("legacy empty field source = %+v, want scanner", h1Legacy.FieldSources["desc"])
	}
	if h1Hardened.FieldSources["desc"].Source != "cmdb" {
		t.Fatalf("hardened empty field source = %+v, want cmdb", h1Hardened.FieldSources["desc"])
	}

	// Rule 2: entity ExistenceSource promotion (higher priority and same priority).
	h2Legacy, _ := legacy.Entities.Get("host:2")
	h2Hardened, _ := hardened.Entities.Get("host:2")
	if h2Legacy.ExistenceSource == nil || h2Legacy.ExistenceSource.Source != "scanner" {
		t.Fatalf("legacy host:2 ExistenceSource = %+v, want scanner", h2Legacy.ExistenceSource)
	}
	if h2Hardened.ExistenceSource == nil || h2Hardened.ExistenceSource.Source != "cmdb" {
		t.Fatalf("hardened host:2 ExistenceSource = %+v, want cmdb", h2Hardened.ExistenceSource)
	}
	h3Legacy, _ := legacy.Entities.Get("host:3")
	h3Hardened, _ := hardened.Entities.Get("host:3")
	if h3Legacy.ExistenceSource == nil || h3Legacy.ExistenceSource.Source != "collector-a" {
		t.Fatalf("legacy host:3 ExistenceSource = %+v, want collector-a", h3Legacy.ExistenceSource)
	}
	if h3Hardened.ExistenceSource == nil || h3Hardened.ExistenceSource.Source != "collector-b" {
		t.Fatalf("hardened host:3 ExistenceSource = %+v, want collector-b", h3Hardened.ExistenceSource)
	}

	// Rule 4: pre-merge vs post-merge schema default application.
	if h2Legacy.Fields["env"] != "prod" {
		t.Fatalf("legacy host:2 env = %v, want prod (pre-merge default overwrite)", h2Legacy.Fields["env"])
	}
	if h2Hardened.Fields["env"] != "staging" {
		t.Fatalf("hardened host:2 env = %v, want staging (preserved existing value)", h2Hardened.Fields["env"])
	}

	// Rule 6: MergedFrom/SplitFrom sanitization.
	h4Legacy, _ := legacy.Entities.Get("host:4")
	h4Hardened, _ := hardened.Entities.Get("host:4")
	if len(h4Legacy.MergedFrom) != 1 || h4Legacy.SplitFrom != "host:legacy-parent" {
		t.Fatalf("legacy host:4 unexpectedly stripped lineage: %+v", h4Legacy)
	}
	if len(h4Hardened.MergedFrom) != 0 || h4Hardened.SplitFrom != "" {
		t.Fatalf("hardened host:4 failed to strip client lineage: %+v", h4Hardened)
	}

	// Edge empty-to-empty FieldSources.
	edgeID := CanonicalEdgeIDParts("depends_on", "host:1", "host:2")
	eLegacy, _ := legacy.Edges.Get(edgeID)
	eHardened, _ := hardened.Edges.Get(edgeID)
	if eLegacy.FieldSources["note"].Source != "scanner" {
		t.Fatalf("legacy edge empty field source = %+v, want scanner", eLegacy.FieldSources["note"])
	}
	if eHardened.FieldSources["note"].Source != "cmdb" {
		t.Fatalf("hardened edge empty field source = %+v, want cmdb", eHardened.FieldSources["note"])
	}

	// ContentHash must diverge between legacy and hardened replay.
	legacyHash, err := legacy.ContentHash()
	if err != nil {
		t.Fatal(err)
	}
	hardenedHash, err := hardened.ContentHash()
	if err != nil {
		t.Fatal(err)
	}
	if legacyHash == hardenedHash {
		t.Fatalf("expected legacy and hardened content hashes to differ, both=%s", legacyHash)
	}
}

func TestMergeSemanticsLegacyMergeEntitiesDiffersFromHardened(t *testing.T) {
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	build := func(t *testing.T) *Graph {
		t.Helper()
		g := New()
		if err := g.ApplyCommit(Commit{
			Version:   1,
			CreatedAt: now,
			Mutations: Mutations{
				UpsertEntities: []Entity{
					{ID: "svc:a", Kind: "service", Source: "scanner", ExternalID: "sa", SourceRank: 10, Fields: Fields{"env": "dev"}},
					{ID: "svc:b", Kind: "service", Source: "monitoring", ExternalID: "mb", SourceRank: 50, Fields: Fields{"env": "prod"}},
				},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if err := g.ApplyCommit(Commit{
			Version:   2,
			CreatedAt: now.Add(time.Second),
			Mutations: Mutations{
				UpsertEntities: []Entity{
					{ID: "svc:a", Kind: "service", Source: "cmdb", ExternalID: "ca", SourceRank: 100, Fields: Fields{"owner": "sre"}},
				},
			},
		}); err != nil {
			t.Fatal(err)
		}
		return g
	}

	mergeCommit := Commit{
		LayoutVersion:    2,
		IdentityEncoding: IdentityEncodingTuple,
		Version:          3,
		CreatedAt:        now.Add(2 * time.Second),
		Mutations: Mutations{
			MergeEntities: []MergeRequest{{TargetID: "svc:b", SourceIDs: []string{"svc:a"}}},
		},
	}

	legacy := build(t)
	if err := legacy.ApplyCommitInPlaceForStorageWithOptions(mergeCommit, ApplyOptions{LegacyUntaggedMergeSemantics: true}); err != nil {
		t.Fatalf("legacy merge: %v", err)
	}
	hardened := build(t)
	if err := hardened.ApplyCommitInPlaceForStorageWithOptions(mergeCommit, ApplyOptions{}); err != nil {
		t.Fatalf("hardened merge: %v", err)
	}

	bLegacy, _ := legacy.Entities.Get("svc:b")
	bHardened, _ := hardened.Entities.Get("svc:b")
	if bLegacy.Fields["env"] != "dev" {
		t.Fatalf("legacy entity merge env = %v, want dev (entity-rank overwrite)", bLegacy.Fields["env"])
	}
	if bHardened.Fields["env"] != "prod" {
		t.Fatalf("hardened entity merge env = %v, want prod (per-field precedence)", bHardened.Fields["env"])
	}
}

func TestMergeSemanticsExplicitTagOverridesLegacyFallback(t *testing.T) {
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	g := New()
	if err := g.ApplyCommit(Commit{
		Version:   1,
		CreatedAt: now,
		Mutations: Mutations{
			UpsertEntities: []Entity{{
				ID:         "host:1",
				Kind:       "host",
				Source:     "scanner",
				ExternalID: "s-1",
				SourceRank: 10,
				Fields:     Fields{"desc": ""},
			}},
		},
	}); err != nil {
		t.Fatal(err)
	}

	tagged := Commit{
		LayoutVersion:    2,
		IdentityEncoding: IdentityEncodingTuple,
		MergeSemantics:   MergeSemanticsV1,
		Version:          2,
		CreatedAt:        now.Add(time.Second),
		Mutations: Mutations{
			UpsertEntities: []Entity{{
				ID:         "host:1",
				Kind:       "host",
				Source:     "cmdb",
				ExternalID: "c-1",
				SourceRank: 100,
				Fields:     Fields{"desc": ""},
			}},
		},
	}
	if err := g.ApplyCommitInPlaceForStorageWithOptions(tagged, ApplyOptions{LegacyUntaggedMergeSemantics: true}); err != nil {
		t.Fatalf("tagged commit replay: %v", err)
	}
	got, _ := g.Entities.Get("host:1")
	if got.ExistenceSource == nil || got.ExistenceSource.Source != "cmdb" {
		t.Fatalf("explicit MergeSemanticsV1 did not enforce hardened ExistenceSource promotion: %+v", got.ExistenceSource)
	}
}

func TestUnsupportedMergeSemanticsRejected(t *testing.T) {
	g := New()
	for _, bad := range []int{-1, MergeSemanticsV1 + 1} {
		commit := Commit{
			Version:        1,
			MergeSemantics: bad,
			Mutations: Mutations{
				UpsertEntities: []Entity{{ID: "host:1", Kind: "host"}},
			},
		}
		if _, _, err := g.ApplyCommitCopyWithOptions(commit, ApplyOptions{}); err == nil || !strings.Contains(err.Error(), "unsupported commit merge semantics") {
			t.Fatalf("ApplyCommitCopyWithOptions(MergeSemantics=%d) err = %v, want unsupported commit merge semantics", bad, err)
		}
		if err := g.ApplyCommitInPlaceForStorageWithOptions(commit, ApplyOptions{}); err == nil || !strings.Contains(err.Error(), "unsupported commit merge semantics") {
			t.Fatalf("ApplyCommitInPlaceForStorageWithOptions(MergeSemantics=%d) err = %v, want unsupported commit merge semantics", bad, err)
		}
		if _, _, err := g.PreviewStorageEntityNoop(commit); err == nil || !strings.Contains(err.Error(), "unsupported commit merge semantics") {
			t.Fatalf("PreviewStorageEntityNoop(MergeSemantics=%d) err = %v, want unsupported commit merge semantics", bad, err)
		}
	}
}
