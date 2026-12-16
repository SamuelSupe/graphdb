package raft

import (
	"bytes"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

func openLocalLog(t *testing.T, dir string) *raftStorage {
	t.Helper()
	st, err := openRaftStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Error(err)
		}
	})
	return st
}

func TestRaftLocalLogWritesKeepDurablePrefix(t *testing.T) {
	first := LogEntry{Index: 1, Term: 2, Kind: EntryCommand, Data: []byte("first")}
	second := LogEntry{Index: 2, Term: 2, Kind: EntryCommand, Data: []byte("second")}
	t.Run("short writes", func(t *testing.T) {
		dir := t.TempDir()
		st := openLocalLog(t, dir)
		if err := st.Append([]LogEntry{first}); err != nil {
			t.Fatal(err)
		}
		st.writeFn = func(frame []byte) (int, error) { return st.walFile.WriteAt(frame[:len(frame)/2], st.walPos) }
		if err := st.Append([]LogEntry{second}); !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("short frame returned %v", err)
		}
		if n, _ := st.LastIndexAndTerm(); n != 1 {
			t.Fatalf("memory advanced to %d", n)
		}
		st.writeFn = nil
		if err := st.Append([]LogEntry{second}); err != nil {
			t.Fatal(err)
		}
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
		reopened := openLocalLog(t, dir)
		if n, term := reopened.LastIndexAndTerm(); n != 2 || term != 2 {
			t.Fatalf("reopened at %d/%d", n, term)
		}
	})
	t.Run("out of order durable flush", func(t *testing.T) {
		dir := t.TempDir()
		st := openLocalLog(t, dir)
		f1, g1 := st.AppendMem([]LogEntry{first})
		f2, g2 := st.AppendMem([]LogEntry{second})
		if err := st.WriteWALFrameGuarded(f2, g2, 2, 2, 2, nil); err == nil {
			if err := st.Close(); err != nil {
				t.Fatal(err)
			}
			if recovered, err := openRaftStorage(dir); err != nil {
				t.Fatalf("acknowledged a log that cannot be replayed: %v", err)
			} else {
				_ = recovered.Close()
				t.Fatal("acknowledged gap")
			}
		}
		if err := st.WriteWALFrameGuarded(f1, g1, 1, 1, 2, nil); err != nil {
			t.Fatal(err)
		}
		if err := st.WriteWALFrameGuarded(f2, g2, 2, 2, 2, nil); err != nil {
			t.Fatal(err)
		}
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
		if n, _ := openLocalLog(t, dir).LastIndexAndTerm(); n != 2 {
			t.Fatalf("reopened at %d", n)
		}
	})
	for name, next := range map[string]LogEntry{
		"gap":               {Index: 3, Term: 2},
		"reused index":      {Index: 1, Term: 3},
		"term rollback":     {Index: 2, Term: 1},
		"unknown operation": {Index: 2, Term: 3, Kind: EntryKind(255)},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			st := openLocalLog(t, dir)
			if err := st.Append([]LogEntry{first}); err != nil {
				t.Fatal(err)
			}
			if err := st.Append([]LogEntry{next}); err == nil {
				t.Error("invalid suffix published")
			}
			if err := st.Close(); err != nil {
				t.Fatal(err)
			}
			if n, term := openLocalLog(t, dir).LastIndexAndTerm(); n != 1 || term != 2 {
				t.Fatalf("reopened at %d/%d", n, term)
			}
		})
	}
	t.Run("matching compacted prefix", func(t *testing.T) {
		st := openLocalLog(t, t.TempDir())
		if err := st.SaveSnapshot(SnapshotMeta{LastIncludedIndex: 1, LastIncludedTerm: 2}, []byte("s")); err != nil {
			t.Fatal(err)
		}
		if ok, _, _, _, err := st.AppendFromLeader(0, 0, []LogEntry{{Index: 1, Term: 1}, second}); ok && err == nil {
			t.Error("linked incompatible snapshot and suffix")
		}
		if n, _ := st.LastIndexAndTerm(); n != 1 {
			t.Fatalf("new end=%d", n)
		}
		if ok, _, _, _, err := st.AppendFromLeader(1, 2, []LogEntry{second}); err != nil || !ok {
			t.Fatalf("matching suffix failed: %v %v", ok, err)
		}
	})
}

func TestRaftLocalLogRejectsAmbiguousRecords(t *testing.T) {
	for _, tc := range []struct {
		name  string
		file  string
		write func(*coord.BinWriter)
	}{
		{"vote trailing byte", raftHardStateFile, func(w *coord.BinWriter) { w.U64(3); w.Str("a"); w.U8(1) }},
		{"snapshot trailing byte", raftSnapshotFile, func(w *coord.BinWriter) { w.U64(2); w.U64(2); w.Bytes([]byte("s")); w.U32(0); w.U8(1) }},
		{"append trailing byte", raftWALFile, func(w *coord.BinWriter) { writeEntries(w, []LogEntry{{Index: 1, Term: 1}}); w.U8(1) }},
		{"unknown entry type", raftWALFile, func(w *coord.BinWriter) { writeEntries(w, []LogEntry{{Index: 1, Term: 1, Kind: EntryKind(17)}}) }},
		{"descending term", raftWALFile, func(w *coord.BinWriter) { writeEntries(w, []LogEntry{{Index: 1, Term: 3}, {Index: 2, Term: 2}}) }},
		{"repeated index", raftWALFile, func(w *coord.BinWriter) { writeEntries(w, []LogEntry{{Index: 1, Term: 2}, {Index: 1, Term: 3}}) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			var w coord.BinWriter
			tc.write(&w)
			path := filepath.Join(dir, tc.file)
			var err error
			if tc.file == raftWALFile {
				err = os.WriteFile(path, coord.WrapFrame(nil, raftWALMagic, raftWALVersion, raftWALOpAppend, w.B), 0600)
			} else {
				err = coord.WriteCRCFile(path, w.B)
			}
			if err != nil {
				t.Fatal(err)
			}
			st, err := openRaftStorage(dir)
			if st != nil {
				_ = st.Close()
			}
			if !errors.Is(err, ErrRaftLogCorrupt) {
				t.Errorf("decoded invalid record: %v", err)
			}
		})
	}
}

func TestRaftLocalHardStateAndSnapshotTransition(t *testing.T) {
	for _, v := range []HardState{{CurrentTerm: 2, VotedFor: "a"}, {CurrentTerm: 3, VotedFor: "b"}, {CurrentTerm: 3}} {
		dir := t.TempDir()
		st := openLocalLog(t, dir)
		old := HardState{CurrentTerm: 3, VotedFor: "a"}
		for _, hs := range []HardState{{CurrentTerm: 2, VotedFor: "b"}, {CurrentTerm: 3}, old, old} {
			if err := st.SaveHardState(hs); err != nil {
				t.Fatal(err)
			}
		}
		if err := st.SaveHardState(v); err == nil {
			t.Errorf("published transition %+v to %+v", old, v)
		}
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
		if hs := openLocalLog(t, dir).HardState(); hs != old {
			t.Errorf("reopened at %+v", hs)
		}
	}
	t.Run("snapshot published before wal replacement fails", func(t *testing.T) {
		dir := t.TempDir()
		st := openLocalLog(t, dir)
		if err := st.Append([]LogEntry{{Index: 1, Term: 1}}); err != nil {
			t.Fatal(err)
		}
		wal := filepath.Join(dir, raftWALFile)
		if err := os.Rename(wal, wal+".old"); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(wal, 0700); err != nil {
			t.Fatal(err)
		}
		if err := st.SaveSnapshot(SnapshotMeta{LastIncludedIndex: 1, LastIncludedTerm: 1}, []byte("saved")); err == nil {
			t.Fatal("expected replacement failure")
		}
		if err := st.Append([]LogEntry{{Index: 2, Term: 2}}); err == nil {
			t.Error("acknowledged append to detached WAL")
		}
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(wal); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(wal+".old", wal); err != nil {
			t.Fatal(err)
		}
		reopened := openLocalLog(t, dir)
		if n, term := reopened.LastIndexAndTerm(); n != 1 || term != 1 {
			t.Fatalf("recovery at %d/%d", n, term)
		}
	})
}

func TestRaftLocalSliceLimits(t *testing.T) {
	st := openLocalLog(t, "")
	if err := st.Append([]LogEntry{{Index: 1, Term: 1}, {Index: 2, Term: 1}}); err != nil {
		t.Fatal(err)
	}
	if es, ok := st.EntriesFrom(2, math.MaxInt); !ok || len(es) != 1 || es[0].Index != 2 {
		t.Fatalf("unexpected suffix %v %v", es, ok)
	}
	if es, ok := st.EntriesFrom(math.MaxUint64, 1); !ok || len(es) != 0 {
		t.Fatalf("unexpected empty suffix %v %v", es, ok)
	}
	if _, _, _, _, es, ok := st.ReadReplicationSlice(2, math.MaxInt, math.MaxInt); !ok || len(es) != 1 || es[0].Index != 2 {
		t.Fatalf("unexpected bounded suffix %v %v", es, ok)
	}
}

// Exercise every byte boundary of a legitimate truncate+replacement write.
// Zero-padded partial CRC bytes cannot always be distinguished from disk
// corruption. In that case the previous bytes must stay intact for diagnosis.
func TestRaftLocalCrashCutsKeepCommittedPrefix(t *testing.T) {
	base := []LogEntry{{Index: 1, Term: 1, Kind: EntryCommand, Data: []byte("keep")}, {Index: 2, Term: 1, Kind: EntryCommand, Data: []byte("old")}}
	replacement := LogEntry{Index: 2, Term: 2, Kind: EntryCommand, Data: []byte("different")}
	before := encodeRaftWALAppend(base)
	var w coord.BinWriter
	w.U64(2)
	trunc := coord.WrapFrame(nil, raftWALMagic, raftWALVersion, raftWALOpTruncate, w.B)
	write := append(trunc, encodeRaftWALAppend([]LogEntry{replacement})...)
	dir := t.TempDir()
	path := filepath.Join(dir, raftWALFile)
	checked, uncertain := 0, 0
	for _, pad := range []int{0, 64} {
		for cut := 0; cut <= len(write); cut++ {
			raw := append(append([]byte{}, before...), write[:cut]...)
			if pad > 0 {
				raw = append(raw, make([]byte, len(write)-cut+pad)...)
			}
			if err := os.WriteFile(path, raw, 0600); err != nil {
				t.Fatal(err)
			}
			st, err := openRaftStorage(dir)
			if err != nil {
				tail := cut
				frameLen := len(trunc)
				if cut >= frameLen {
					tail -= frameLen
					frameLen = len(write) - frameLen
				}
				if !errors.Is(err, ErrRaftLogCorrupt) || pad == 0 || tail <= frameLen-coord.FrameCRCSize || tail >= frameLen {
					t.Fatalf("pad=%d cut=%d open: %v", pad, cut, err)
				}
				if got, e := os.ReadFile(path); e != nil || !bytes.Equal(got, raw) {
					t.Fatalf("uncertain checksum changed file at %d, err=%v", cut, e)
				}
				uncertain++
				continue
			}
			want := base
			if cut >= len(trunc) {
				want = base[:1]
			}
			if cut == len(write) {
				want = []LogEntry{base[0], replacement}
			}
			got, ok := st.EntriesFrom(1, 0)
			if !ok || !reflect.DeepEqual(got, want) {
				_ = st.Close()
				t.Fatalf("pad=%d cut=%d got=%v expected=%v", pad, cut, got, want)
			}
			next := LogEntry{Index: uint64(len(want) + 1), Term: 3, Kind: EntryCommand, Data: []byte("next")}
			if err := st.Append([]LogEntry{next}); err != nil {
				t.Fatal(err)
			}
			if err := st.Close(); err != nil {
				t.Fatal(err)
			}
			restarted, err := openRaftStorage(dir)
			if err != nil {
				t.Fatalf("reopen pad=%d cut=%d: %v", pad, cut, err)
			}
			persisted, ok := restarted.EntriesFrom(1, 0)
			if err := restarted.Close(); err != nil {
				t.Fatal(err)
			}
			if !ok || !reflect.DeepEqual(persisted, append(want[:len(want):len(want)], next)) {
				t.Fatalf("reopen pad=%d cut=%d got=%v", pad, cut, persisted)
			}
			checked++
		}
	}
	t.Logf("cuts %d recovered %d retained without opening %d", checked+uncertain, checked, uncertain)
}
