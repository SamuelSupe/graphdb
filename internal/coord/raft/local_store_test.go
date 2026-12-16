package raft

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

// A single voter never calls a transport method.
type localOnly struct{ Transport }

func TestRaftLocalStoreSnapshotAndSuffix(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	for _, threshold := range []uint64{1, 4, 1000} {
		t.Run(fmt.Sprint(threshold), func(t *testing.T) {
			cfg := StoreConfig{NodeID: "single", Peers: []Peer{{ID: "single"}}, DataDir: t.TempDir(), Transport: localOnly{}, ElectionMin: time.Hour, ElectionMax: 2 * time.Hour, SnapshotThreshold: threshold}
			var rev uint64
			var value string
			for round := 0; round < 3; round++ {
				func() {
					s, err := OpenStore(cfg)
					if err != nil {
						t.Fatal(err)
					}
					defer func() {
						if err := s.Close(); err != nil {
							t.Error(err)
						}
					}()
					s.Node().startElection()
					if err := s.Ready(ctx); err != nil {
						t.Fatal(err)
					}
					if round > 0 {
						e, err := s.Get(ctx, "key")
						if err != nil || string(e.Value) != value || e.Revision != rev {
							t.Fatalf("restart %d got %+v, %v want %s at %d", round, e, err, value, rev)
						}
						if _, err := s.Get(ctx, "temp"); !errors.Is(err, coord.ErrNotFound) {
							t.Fatalf("ephemeral retained: %v", err)
						}
					}
					for i := 0; i < 5; i++ {
						value = fmt.Sprintf("round-%d-value-%d", round, i)
						entry, err := s.CompareAndSwap(ctx, "key", []byte(value), 0, coord.CASCondition{ExpectedRevision: rev})
						if err != nil || entry.Revision != rev+1 {
							t.Fatalf("CAS got %+v, %v want %d", entry, err, rev+1)
						}
						rev = entry.Revision
						if _, err := s.CompareAndSwap(ctx, "key", []byte("unpublished"), 0, coord.CASCondition{ExpectedRevision: rev + 1}); !errors.Is(err, coord.ErrCASConflict) {
							t.Fatalf("stale CAS: %v", err)
						}
					}
					if _, err := s.CompareAndSwap(ctx, "temp", []byte("one"), time.Hour, coord.CASCondition{Ephemeral: true}); err != nil {
						t.Fatal(err)
					}
					_, term, _, _, commit, applied := s.Node().Status()
					if term != uint64(round+1) || commit != applied || commit <= rev {
						t.Fatalf("term=%d commit=%d applied=%d revision=%d", term, commit, applied, rev)
					}
				}()
			}
			if err := os.Remove(filepath.Join(cfg.DataDir, raftHardStateFile)); err != nil {
				t.Fatal(err)
			}
			s, err := OpenStore(cfg)
			if s != nil {
				_ = s.Close()
			}
			if !errors.Is(err, ErrRaftLogCorrupt) {
				t.Fatalf("opened without a term covering the durable log: %v", err)
			}
		})
	}
}

func TestRaftLocalLogExhaustion(t *testing.T) {
	dir := t.TempDir()
	if err := WriteBootstrapSnapshot(dir, 1, math.MaxUint64, []byte("s")); err == nil {
		t.Fatal("unrepresentable successor published")
	}
	if err := WriteBootstrapSnapshot(dir, 1, math.MaxUint64-2, []byte("s")); err != nil {
		t.Fatal(err)
	}
	st := openLocalLog(t, dir)
	if err := st.Append([]LogEntry{{Index: math.MaxUint64 - 1, Term: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := st.Append([]LogEntry{{Index: math.MaxUint64, Term: 1}}); err == nil {
		t.Fatal("exclusive end wrapped")
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openLocalLog(t, dir)
	if idx, term := reopened.LastIndexAndTerm(); idx != math.MaxUint64-1 || term != 1 {
		t.Fatalf("reopened %d/%d", idx, term)
	}
}
