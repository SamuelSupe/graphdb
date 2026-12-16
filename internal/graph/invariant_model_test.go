//go:build invariants

package graph

import (
	"encoding/json"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"
)

func invariantJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func invariantIndexImage(g *Graph) string {
	var s strings.Builder
	for _, k := range []string{"", "h", "k"} {
		fmt.Fprintf(&s, "%v;", g.MatchEntityIDs(k))
		for _, f := range []string{"env", "n", "team"} {
			for _, v := range []any{"a", "b", nil, false, 0, 1, "2"} {
				fmt.Fprintf(&s, "%v;", g.MatchFieldIndexIDs(k, f, []any{v}))
			}
		}
	}
	for i := 0; i < 64; i++ {
		ids := g.AppendEntityStorageShardIDs(i, nil)
		slices.Sort(ids)
		if len(ids) > 0 {
			fmt.Fprintf(&s, "s%d=%v;", i, ids)
		}
	}
	for _, id := range g.MatchEntityIDs("") {
		for _, d := range []string{"both", "out", "in"} {
			for _, n := range g.Neighbors(id, d, "") {
				fmt.Fprintf(&s, "(%s,%s,%s,%s)", id, d, n.Entity.ID, n.Edge.ID)
			}
		}
	}
	return s.String()
}

// The deep-copy path and a cold snapshot rebuild are independent oracles for
// the copy-on-write path, incremental indexes and cached logical digest.
func TestInvariantStorageMutationSequences(t *testing.T) {
	for i := 0; i < 250; i++ {
		t.Run(fmt.Sprint(i), func(t *testing.T) { t.Parallel(); compareMutationSequence(t, int64(i)) })
	}
}

func compareMutationSequence(t *testing.T, seed int64) {
	r := rand.New(rand.NewSource(seed))
	g := New()
	trace := []string{}
	now := time.Unix(100000, 3).UTC()
	mk := func(i int) string { return fmt.Sprintf("e%d", i) }
	pick := func() string { return mk(r.Intn(10)) }
	ent := func(id string) Entity {
		x := Entity{ID: id, Kind: "h", Fields: Fields{"team": []string{"a", "b"}[r.Intn(2)], "env": []any{"a", "b", false, []any{"a"}, nil}[r.Intn(5)], "n": r.Intn(3)}}
		if r.Intn(3) == 1 {
			x.Kind = "k"
		}
		if r.Intn(3) > 0 {
			x.Source = "src"
			x.ExternalID = id
		}
		return x
	}
	changed := 0
	for step := 1; step <= 120; step++ {
		m := Mutations{}
		if step == 1 {
			m.UpsertCITypes = []CIType{{Name: "h", Fields: map[string]FieldSpec{"team": {Type: "string", Indexed: true}, "n": {Type: "number", Indexed: true}, "env": {Type: "any", Indexed: true}}}, {Name: "k", Extends: []string{"h"}}}
			m.UpsertRelationTypes = []RelationType{{Name: "rr", Directed: true, AllowCrossKind: true}}
			for j := 0; j < 8; j++ {
				m.UpsertEntities = append(m.UpsertEntities, ent(mk(j)))
			}
		} else {
			for i := 0; i < 1+r.Intn(3); i++ {
				id := pick()
				switch r.Intn(17) {
				case 0:
					m.DeleteEntities = append(m.DeleteEntities, id)
				case 1:
					m.MergeEntities = append(m.MergeEntities, MergeRequest{TargetID: id, SourceIDs: []string{pick()}})
				case 2:
					m.SplitEntities = append(m.SplitEntities, SplitRequest{SourceID: id, Entities: []Entity{ent(pick()), ent(pick())}})
				case 3:
					m.DeleteEdgeRequests = append(m.DeleteEdgeRequests, EdgeDeleteRequest{Type: "rr", From: id, To: pick()})
				case 4, 5, 6:
					m.UpsertEdges = append(m.UpsertEdges, Edge{ID: fmt.Sprint("ex", id, r.Intn(2)), Type: "rr", From: id, To: pick(), Fields: Fields{"n": step % 2}, Source: "src"})
				case 7, 8:
					q := ConditionalEntityMutation{ID: id, Condition: &EntityCondition{Field: "team", Op: "eq", Value: "a"}}
					if r.Intn(2) == 1 {
						q.SetFields = Fields{"n": 0}
					} else {
						q.Delete = true
					}
					m.ConditionalEntities = append(m.ConditionalEntities, q)
				case 9:
					m.MarkSourceStale = append(m.MarkSourceStale, SourceStaleRequest{Source: "src", ObservedExternalIDs: []string{id}, Action: []string{"mark_stale", "delete"}[r.Intn(2)]})
				default:
					m.UpsertEntities = append(m.UpsertEntities, ent(id))
				}
			}
		}
		c := Commit{Version: int64(step), CreatedAt: now.Add(time.Duration(step) * time.Second), Mutations: m, IdentityEncoding: IdentityEncodingTuple, MergeSemantics: MergeSemanticsV1}
		trace = append(trace, invariantJSON(t, m))
		if len(trace) > 6 {
			trace = trace[1:]
		}
		fail := func(m string, info ...any) {
			t.Helper()
			t.Fatalf("seed=%d step=%d %s\n%s", seed, step, fmt.Sprintf(m, info...), strings.Join(trace, "\n"))
		}
		original := g.Snapshot()
		before := invariantJSON(t, original)
		beforeIx := invariantIndexImage(g)
		beforeHash, hashErr := g.ContentHash()
		if hashErr != nil {
			t.Fatal(hashErr)
		}
		one, report, err1 := g.ApplyCommitCopyWithOptions(c, ApplyOptions{})
		next, fast, err := g.ApplyCommitStorageCopyWithOptions(c, ApplyOptions{})
		if (err == nil) != (err1 == nil) {
			fail("error difference %v and %v", err, err1)
		}
		if before != invariantJSON(t, g.Snapshot()) || beforeIx != invariantIndexImage(g) {
			fail("source graph or index changed, err %v", err)
		}
		if err != nil {
			continue
		}
		if invariantJSON(t, one.Snapshot()) != invariantJSON(t, next.Snapshot()) || report.Changed != fast.Changed {
			fail("deep copy != storage COW")
		}
		fh, sz, e := next.ContentHashWithLogicalSize()
		if e != nil {
			fail("hash %s", e)
		}
		snap := next.Snapshot()
		restored, e := FromSnapshot(snap)
		if e != nil {
			fail("cannot reopen: %s", e)
		}
		rh, rs, err := restored.ContentHashWithLogicalSize()
		if err != nil {
			t.Fatal(err)
		}
		if rh != fh || rs != sz {
			fail("hash restored %s %d vs live %s %d", rh, rs, fh, sz)
		}
		if (fh != beforeHash) != report.Changed {
			fail("changed=%v hash changed=%v", report.Changed, fh != beforeHash)
		}
		if a, b := invariantIndexImage(next), invariantIndexImage(restored); a != b {
			fail("bad indexes\n%s\n%s", a, b)
		}
		if report.Changed {
			changed++
			old := map[string]string{}
			updated := map[string]string{}
			fill := func(data Snapshot, set map[string]string) {
				for _, e := range data.Entities {
					set["e"+e.ID] = invariantJSON(t, e)
				}
				for _, e := range data.Edges {
					set["d"+e.ID] = invariantJSON(t, e)
				}
			}
			fill(original, old)
			fill(snap, updated)
			for _, id := range report.AffectedEntityIDs {
				delete(old, "e"+id)
				delete(updated, "e"+id)
			}
			for _, id := range report.AffectedEdgeIDs {
				delete(old, "d"+id)
				delete(updated, "d"+id)
			}
			if !maps.Equal(old, updated) {
				for k, v := range old {
					if updated[k] != v {
						fail("unreported %s old=%s new=%s", k, v, updated[k])
					}
				}
				fail("unreported addition")
			}
			g = next
		}
	}
	if changed < 10 {
		t.Fatalf("insufficient changes %d", changed)
	}
}
