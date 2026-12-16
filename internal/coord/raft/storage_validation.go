package raft

import (
	"bytes"
	"fmt"
	"math"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

// A log's exclusive end is also a valid nextIndex, including at exhaustion.
const maxRaftLogIndex = math.MaxUint64 - 1

func checkRaftExtension(index, term uint64, entries []LogEntry) error {
	for _, e := range entries {
		if index >= maxRaftLogIndex || e.Index != index+1 || e.Term == 0 || e.Term < term {
			return fmt.Errorf("%w: invalid log transition %d/%d to %d/%d", ErrRaftLogCorrupt, index, term, e.Index, e.Term)
		}
		if e.Kind > EntryConfChange || len(e.Data) > raftWALMaxFrame-25 {
			return fmt.Errorf("%w: invalid entry at %d", ErrRaftLogCorrupt, e.Index)
		}
		index, term = e.Index, e.Term
	}
	return nil
}

func checkRaftRecord(rd *coord.BinReader) error {
	if rd.Err != nil {
		return fmt.Errorf("%w: %v", ErrRaftLogCorrupt, rd.Err)
	}
	if rd.Pos != len(rd.B) {
		return fmt.Errorf("%w: %d trailing record bytes", ErrRaftLogCorrupt, len(rd.B)-rd.Pos)
	}
	return nil
}

// A compacted WAL need not start at 1. The first retained index is checked
// against the snapshot after all frames have been decoded. Older writers can
// repeat an already flushed prefix. Only an explicit truncate can replace it.
func replayRaftAppend(log, entries []LogEntry) ([]LogEntry, error) {
	if len(entries) == 0 || entries[0].Index == 0 {
		return nil, fmt.Errorf("%w: empty or unindexed append", ErrRaftLogCorrupt)
	}
	first := entries[0].Index
	if err := checkRaftExtension(first-1, 0, entries); err != nil {
		return nil, err
	}
	if len(log) == 0 {
		return entries, nil
	}
	base, last := log[0].Index, log[len(log)-1]
	if first < base || first > last.Index+1 {
		return nil, fmt.Errorf("%w: entry index gap %d after %d", ErrRaftLogCorrupt, first, last.Index)
	}
	overlap := min(len(log)-int(first-base), len(entries))
	for i, e := range entries[:overlap] {
		prev := log[int(first-base)+i]
		if prev.Term != e.Term || prev.Kind != e.Kind || !bytes.Equal(prev.Data, e.Data) {
			return nil, fmt.Errorf("%w: conflicting append at %d without truncation", ErrRaftLogCorrupt, e.Index)
		}
	}
	if overlap < len(entries) && entries[overlap].Term < last.Term {
		return nil, fmt.Errorf("%w: term regression after %d", ErrRaftLogCorrupt, last.Index)
	}
	return append(log, entries[overlap:]...), nil
}
