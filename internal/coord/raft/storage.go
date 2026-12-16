package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

const (
	raftWALMagic         = "GCR1"
	raftWALVersion       = uint8(1)
	raftWALMaxFrame      = 64 << 20
	raftWALPreallocChunk = 256 << 10 // 256 KiB prealloc avoids btrfs/ext4 metadata sync per append without stalling post-snapshot writes (Bug #26A)
	raftWALOpAppend      = uint8(1)
	raftWALOpTruncate    = uint8(2)
	raftHardStateFile    = "raft.hardstate"
	raftWALFile          = "raft.wal"
	raftSnapshotFile     = "raft.snap.gz"
)

// WriteBootstrapSnapshot writes a fresh Raft snapshot and matching HardState
// (removing any obsolete raft.wal) so DR tools such as RebuildCoordFromS3 can
// bootstrap standalone AND 3-node Raft coordinator data directories identically.
func WriteBootstrapSnapshot(dir string, term, index uint64, fsmSnapshot []byte, peers ...Peer) error {
	if dir == "" {
		return nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("coord raft: mkdir %q: %w", dir, err)
	}
	if term == 0 {
		term = 1
	}
	if index == 0 {
		index = 1
	}
	if index > maxRaftLogIndex {
		return fmt.Errorf("%w: snapshot index %d has no successor", ErrRaftLogCorrupt, index)
	}
	snapW := coord.BinWriter{B: make([]byte, 0, 24+len(fsmSnapshot))}
	snapW.U64(index)
	snapW.U64(term)
	snapW.Bytes(fsmSnapshot)
	if len(peers) > 0 {
		writePeers(&snapW, clonePeers(peers))
	}
	if err := coord.WriteCRCFile(filepath.Join(dir, raftSnapshotFile), snapW.B); err != nil {
		return err
	}
	hsW := coord.BinWriter{B: make([]byte, 0, 24)}
	hsW.U64(term)
	hsW.Str("")
	if err := coord.WriteCRCFile(filepath.Join(dir, raftHardStateFile), hsW.B); err != nil {
		return err
	}
	if err := os.Remove(filepath.Join(dir, raftWALFile)); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("coord raft: remove obsolete %s: %w", raftWALFile, err)
	}
	coord.SyncDir(dir)
	return nil
}

var (
	ErrRaftLogCorrupt     = errors.New("coord raft: persistent log is corrupt")
	errSupersededWALWrite = errors.New("coord raft: WAL frame superseded by newer log generation")
	zeroBlock64K          [64 << 10]byte
)

type raftStorage struct {
	diskMu   sync.Mutex // strict lock order: diskMu -> mu
	dir      string
	dirLock  *coord.DirLock
	walFile  *os.File
	walPos   int64
	walCap   int64
	diskEnd  uint64 // highest log index durably written to WAL (Bug #26B)
	poisoned atomic.Bool

	mu        sync.Mutex
	logGen    uint64 // monotonic generation bumped on any log truncation / divergent snapshot
	hardState HardState
	snapMeta  SnapshotMeta
	snapData  []byte
	entries   []LogEntry

	writeFn func([]byte) (int, error)
	syncFn  func() error
}

func openRaftStorage(dir string) (*raftStorage, error) {
	st := &raftStorage{dir: dir}
	if dir == "" {
		return st, nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("coord raft: mkdir %q: %w", dir, err)
	}
	lock, err := coord.AcquireDirLock(filepath.Join(dir, "LOCK"))
	if err != nil {
		return nil, err
	}
	st.dirLock = lock
	// Remove any orphaned partial streaming snapshot staging files left by a prior crash.
	if matches, globErr := filepath.Glob(filepath.Join(dir, "install-*.tmp")); globErr == nil {
		for _, p := range matches {
			_ = os.Remove(p)
		}
	}
	if err := st.loadHardState(); err != nil {
		_ = st.Close()
		return nil, err
	}
	if err := st.loadSnapshot(); err != nil {
		_ = st.Close()
		return nil, err
	}
	if err := st.openAndReplayWAL(); err != nil {
		_ = st.Close()
		return nil, err
	}
	return st, nil
}

func (s *raftStorage) Close() error {
	s.diskMu.Lock()
	defer s.diskMu.Unlock()
	s.poisoned.Store(true)
	var err error
	if s.walFile != nil {
		err = s.walFile.Close()
		s.walFile = nil
	}
	if s.dirLock != nil {
		if lErr := s.dirLock.Close(); err == nil {
			err = lErr
		}
		s.dirLock = nil
	}
	return err
}

func (s *raftStorage) HardState() HardState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hardState
}
func (s *raftStorage) Snapshot() (SnapshotMeta, []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.snapMeta, s.snapData
}
func (s *raftStorage) LastIndexAndTerm() (uint64, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastIndexAndTermLocked()
}

func (s *raftStorage) lastIndexAndTermLocked() (uint64, uint64) {
	if n := len(s.entries); n > 0 {
		return s.entries[n-1].Index, s.entries[n-1].Term
	}
	return s.snapMeta.LastIncludedIndex, s.snapMeta.LastIncludedTerm
}
func (s *raftStorage) Term(index uint64) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.termLocked(index)
}

// TermAndMark checks whether index exists at expectedTerm while holding s.mu,
// invoking onMatch inside s.mu so commitAtomic updates are strictly serialized
// with WriteWALFrameGuarded's failure rollback check.
func (s *raftStorage) TermAndMark(index, expectedTerm uint64, onMatch func()) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.termLocked(index)
	if !ok || t != expectedTerm {
		return false
	}
	if onMatch != nil {
		onMatch()
	}
	return true
}

func (s *raftStorage) termLocked(index uint64) (uint64, bool) {
	if index == 0 {
		return 0, true
	}
	if index == s.snapMeta.LastIncludedIndex {
		return s.snapMeta.LastIncludedTerm, true
	}
	if index < s.snapMeta.LastIncludedIndex {
		return 0, false
	}
	off := index - s.snapMeta.LastIncludedIndex - 1
	if off >= uint64(len(s.entries)) {
		return 0, false
	}
	return s.entries[off].Term, true
}

func (s *raftStorage) EntriesFrom(startIndex uint64, maxCount int) ([]LogEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if startIndex <= s.snapMeta.LastIncludedIndex {
		return nil, false
	}
	offset := startIndex - s.snapMeta.LastIncludedIndex - 1
	if offset >= uint64(len(s.entries)) {
		return nil, true
	}
	off := int(offset)
	end := len(s.entries)
	if maxCount > 0 && maxCount < end-off {
		end = off + maxCount
	}
	out := make([]LogEntry, end-off)
	copy(out, s.entries[off:end])
	return out, true
}

// ConfChangeEntries returns all EntryConfChange records currently in the active log
// suffix (after snapMeta.LastIncludedIndex) in index order, along with snapMeta.Peers.
func (s *raftStorage) ConfChangeEntries() ([]Peer, []LogEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var base []Peer
	if len(s.snapMeta.Peers) > 0 {
		base = append([]Peer(nil), s.snapMeta.Peers...)
	}
	var out []LogEntry
	for _, e := range s.entries {
		if e.Kind == EntryConfChange {
			out = append(out, e)
		}
	}
	return base, out
}

// ReadReplicationSlice atomically inspects snapshot vs log suffix under s.mu so a
// concurrent SaveSnapshot cannot compact prevIdx between Snapshot() and Term()/EntriesFrom().
// Bounds returned entries by both maxCount and maxBytes (always allowing at least 1 entry).
func (s *raftStorage) ReadReplicationSlice(nextIdx uint64, maxCount, maxBytes int) (needSnap bool, snapMeta SnapshotMeta, snapData []byte, prevTerm uint64, entries []LogEntry, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if nextIdx <= s.snapMeta.LastIncludedIndex {
		return true, s.snapMeta, s.snapData, 0, nil, true
	}
	prevTerm, ok = s.termLocked(nextIdx - 1)
	if !ok {
		return false, SnapshotMeta{}, nil, 0, nil, false
	}
	off := int(nextIdx - s.snapMeta.LastIncludedIndex - 1)
	if off >= len(s.entries) {
		return false, SnapshotMeta{}, nil, prevTerm, nil, true
	}
	end := len(s.entries)
	if maxCount > 0 && maxCount < end-off {
		end = off + maxCount
	}
	if maxBytes > 0 {
		totalBytes := 0
		for i := off; i < end; i++ {
			entryBytes := 21 + len(s.entries[i].Data)
			if i > off && entryBytes > maxBytes-totalBytes {
				end = i
				break
			}
			totalBytes += entryBytes
		}
	}
	entries = make([]LogEntry, end-off)
	copy(entries, s.entries[off:end])
	return false, SnapshotMeta{}, nil, prevTerm, entries, true
}

func (s *raftStorage) LastIndexOfTerm(term uint64) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := len(s.entries) - 1; i >= 0; i-- {
		if s.entries[i].Term == term {
			return s.entries[i].Index, true
		}
		if s.entries[i].Term < term {
			break
		}
	}
	if s.snapMeta.LastIncludedTerm == term && s.snapMeta.LastIncludedIndex > 0 {
		return s.snapMeta.LastIncludedIndex, true
	}
	return 0, false
}

func (s *raftStorage) SaveHardState(hs HardState) error {
	s.diskMu.Lock()
	defer s.diskMu.Unlock()
	if s.poisoned.Load() {
		return ErrRaftLogCorrupt
	}
	old := s.HardState()
	if hs.CurrentTerm < old.CurrentTerm || (hs.CurrentTerm == old.CurrentTerm && old.VotedFor != "" && old.VotedFor != hs.VotedFor) {
		return fmt.Errorf("%w: conflicting hard state for term %d after %d", ErrRaftLogCorrupt, hs.CurrentTerm, old.CurrentTerm)
	}
	if s.dir != "" {
		w := coord.BinWriter{B: make([]byte, 0, 24+len(hs.VotedFor))}
		w.U64(hs.CurrentTerm)
		w.Str(hs.VotedFor)
		if err := coord.WriteCRCFile(filepath.Join(s.dir, raftHardStateFile), w.B); err != nil {
			return err
		}
	}
	s.mu.Lock()
	s.hardState = hs
	s.mu.Unlock()
	return nil
}

func (s *raftStorage) loadHardState() error {
	payload, exists, err := coord.ReadCRCFile(filepath.Join(s.dir, raftHardStateFile), 12, ErrRaftLogCorrupt)
	if err != nil || !exists {
		return err
	}
	rd := coord.BinReader{B: payload}
	hs := HardState{CurrentTerm: rd.U64(), VotedFor: rd.Str()}
	if err := checkRaftRecord(&rd); err != nil {
		return err
	}
	s.hardState = hs
	return nil
}

func (s *raftStorage) AppendMem(entries []LogEntry) ([]byte, uint64) {
	s.mu.Lock()
	gen := s.logGen
	s.entries = append(s.entries, entries...)
	s.mu.Unlock()
	if s.dir == "" || len(entries) == 0 {
		return nil, gen
	}
	return encodeRaftWALAppend(entries), gen
}

func (s *raftStorage) WriteWALFrame(frame []byte, endIndex uint64) error {
	return s.WriteWALFrameGuarded(frame, 0, 0, endIndex, 0, nil)
}

// WriteWALFrameGuarded persists a pipelined leader AppendMem frame to raft.wal
// ONLY if the log generation has not been superseded by a higher-term truncation
// (preventing stale Term-T entries from overwriting committed Term-T+1 entries on
// restart), handles partial snapshot overlap without dropping trailing entries,
// and never rolls back below committed entries on disk failure.
func (s *raftStorage) WriteWALFrameGuarded(frame []byte, expectedGen, startIndex, endIndex, expectedTerm uint64, committedIdxFn func() uint64) error {
	if len(frame) == 0 || s.dir == "" {
		if s.poisoned.Load() {
			return ErrRaftLogCorrupt
		}
		return nil
	}
	s.diskMu.Lock()
	defer s.diskMu.Unlock()
	if s.poisoned.Load() {
		return ErrRaftLogCorrupt
	}
	toWrite := frame
	if startIndex > 0 {
		s.mu.Lock()
		if s.logGen != expectedGen {
			s.mu.Unlock()
			return errSupersededWALWrite
		}
		durableFloor := max(s.diskEnd, s.snapMeta.LastIncludedIndex)
		if endIndex < startIndex || endIndex > maxRaftLogIndex || startIndex > durableFloor+1 {
			s.mu.Unlock()
			return fmt.Errorf("%w: cannot flush %d..%d after %d", ErrRaftLogCorrupt, startIndex, endIndex, durableFloor)
		}
		writeFrom := max(startIndex, durableFloor+1)
		if writeFrom > endIndex {
			// Every entry in [startIndex..endIndex] is already durably persisted
			// (either compacted into the matching snapshot or flushed by AppendFromLeader/TruncateAndAppend).
			tEnd, okEnd := s.termLocked(endIndex)
			alreadyMatching := endIndex <= s.snapMeta.LastIncludedIndex || (okEnd && tEnd == expectedTerm)
			s.mu.Unlock()
			if alreadyMatching {
				return nil
			}
			return errSupersededWALWrite
		}
		t1, ok1 := s.termLocked(writeFrom)
		t2, ok2 := s.termLocked(endIndex)
		if !ok1 || !ok2 || t1 != expectedTerm || t2 != expectedTerm {
			s.mu.Unlock()
			return errSupersededWALWrite
		}
		if writeFrom > startIndex {
			// Partial overlap with concurrent SaveSnapshot or flush: re-encode only the unpersisted tail
			// so raft.wal remains strictly contiguous starting at durableFloor+1.
			offStart := int(writeFrom - s.snapMeta.LastIncludedIndex - 1)
			offEnd := int(endIndex - s.snapMeta.LastIncludedIndex)
			if offStart < 0 || offEnd > len(s.entries) || offStart >= offEnd {
				s.mu.Unlock()
				return errSupersededWALWrite
			}
			toWrite = encodeRaftWALAppend(s.entries[offStart:offEnd])
		}
		s.mu.Unlock()
	}
	if err := s.writeWALFrameLocked(toWrite); err != nil {
		// Roll back unpersisted in-memory tail ONLY if peers did not already advance
		// commitIndex past s.diskEnd; check under s.mu so rollback never races with readers/mutators.
		s.mu.Lock()
		committed := uint64(0)
		if committedIdxFn != nil {
			committed = committedIdxFn()
		}
		if committed > s.diskEnd {
			s.poisoned.Store(true)
			s.mu.Unlock()
			return err
		}
		if (startIndex == 0 || s.logGen == expectedGen) && s.diskEnd >= s.snapMeta.LastIncludedIndex {
			if keep := int(s.diskEnd - s.snapMeta.LastIncludedIndex); keep >= 0 && keep < len(s.entries) {
				s.entries = s.entries[:keep]
				s.logGen++
			}
		}
		s.mu.Unlock()
		return err
	}
	s.mu.Lock()
	s.diskEnd = max(s.diskEnd, endIndex)
	s.mu.Unlock()
	return nil
}

func (s *raftStorage) checkPrevLogLocked(prevIdx, prevTerm uint64) (matched bool, conflictIdx, conflictTerm uint64) {
	snapIdx := s.snapMeta.LastIncludedIndex
	if prevIdx < snapIdx {
		return false, snapIdx + 1, 0
	}
	lastIdx := snapIdx
	if n := len(s.entries); n > 0 {
		lastIdx = s.entries[n-1].Index
	}
	if prevIdx > lastIdx {
		return false, lastIdx + 1, 0
	}
	if gotTerm, ok := s.termLocked(prevIdx); !ok || gotTerm != prevTerm {
		firstOfTerm := prevIdx
		for i := len(s.entries) - 1; i >= 0; i-- {
			if e := s.entries[i]; e.Index <= prevIdx {
				if e.Term == gotTerm {
					firstOfTerm = e.Index
				} else if e.Term < gotTerm {
					break
				}
			}
		}
		return false, firstOfTerm, gotTerm
	}
	return true, 0, 0
}

func (s *raftStorage) persistWALTruncateAndAppendLocked(diskTruncate uint64, diskEntries []LogEntry) error {
	if s.dir == "" {
		return nil
	}
	var buf []byte
	if diskTruncate > 0 {
		w := coord.BinWriter{B: make([]byte, 0, 8)}
		w.U64(diskTruncate)
		buf = coord.WrapFrame(buf, raftWALMagic, raftWALVersion, raftWALOpTruncate, w.B)
	}
	if len(diskEntries) > 0 {
		buf = append(buf, encodeRaftWALAppend(diskEntries)...)
	}
	if len(buf) == 0 {
		return nil
	}
	return s.writeWALFrameLocked(buf)
}

func (s *raftStorage) AppendFromLeader(prevIdx, prevTerm uint64, entries []LogEntry) (matched bool, conflictIdx, conflictTerm, persistedEnd uint64, err error) {
	matched, _, conflictIdx, conflictTerm, persistedEnd, err = s.appendFromLeader(prevIdx, prevTerm, entries)
	return
}

// appendFromLeader atomically verifies PrevLogIndex/PrevLogTerm, resolves conflicts,
// flushes any matching in-memory unpersisted prefix so raft.wal never develops gaps
// or acknowledges unpersisted entries, persists truncations/appends to raft.wal, and
// updates in-memory entries while holding s.diskMu. Returns truncated=true whenever
// conflicting suffix entries were truncated.
func (s *raftStorage) appendFromLeader(prevIdx, prevTerm uint64, entries []LogEntry) (matched, truncated bool, conflictIdx, conflictTerm, persistedEnd uint64, err error) {
	// Fast path for empty heartbeats / commitIndex advances: when prevIdx is
	// already durably persisted (<= s.diskEnd), validate under s.mu without
	// blocking behind concurrent SaveSnapshot disk fsyncs on s.diskMu!
	if len(entries) == 0 {
		s.mu.Lock()
		if s.poisoned.Load() {
			s.mu.Unlock()
			return false, false, 0, 0, 0, ErrRaftLogCorrupt
		}
		if ok, cIdx, cTerm := s.checkPrevLogLocked(prevIdx, prevTerm); !ok {
			s.mu.Unlock()
			return false, false, cIdx, cTerm, 0, nil
		}
		if prevIdx <= s.diskEnd {
			persistedEnd = s.diskEnd
			s.mu.Unlock()
			return true, false, 0, 0, persistedEnd, nil
		}
		s.mu.Unlock()
	}
	s.diskMu.Lock()
	defer s.diskMu.Unlock()
	if s.poisoned.Load() {
		return false, false, 0, 0, 0, ErrRaftLogCorrupt
	}
	s.mu.Lock()
	if ok, cIdx, cTerm := s.checkPrevLogLocked(prevIdx, prevTerm); !ok {
		s.mu.Unlock()
		return false, false, cIdx, cTerm, 0, nil
	}
	snapIdx := s.snapMeta.LastIncludedIndex
	if err := checkRaftExtension(prevIdx, prevTerm, entries); err != nil {
		s.mu.Unlock()
		return false, false, 0, 0, 0, err
	}
	var truncateFrom uint64
	var toAppend []LogEntry
	for i, e := range entries {
		if e.Index <= snapIdx {
			continue
		}
		existingTerm, exists := s.termLocked(e.Index)
		if !exists {
			toAppend = entries[i:]
			break
		}
		if existingTerm != e.Term {
			truncateFrom = e.Index
			toAppend = entries[i:]
			break
		}
	}
	verifiedLast := prevIdx + uint64(len(entries))
	if truncateFrom == 0 && len(toAppend) == 0 && verifiedLast <= s.diskEnd {
		persistedEnd = s.diskEnd
		s.mu.Unlock()
		return true, false, 0, 0, persistedEnd, nil
	}
	var diskTruncate uint64
	diskCut := max(s.diskEnd, snapIdx)
	if truncateFrom > 0 && truncateFrom <= diskCut && truncateFrom > snapIdx {
		diskTruncate = truncateFrom
		diskCut = truncateFrom - 1
	}
	var diskEntries []LogEntry
	for _, e := range s.entries {
		if e.Index <= diskCut {
			continue
		}
		if truncateFrom > 0 && e.Index >= truncateFrom {
			break
		}
		diskEntries = append(diskEntries, e)
	}
	diskEntries = append(diskEntries, toAppend...)
	s.mu.Unlock()

	if err := s.persistWALTruncateAndAppendLocked(diskTruncate, diskEntries); err != nil {
		return false, false, 0, 0, 0, err
	}
	s.mu.Lock()
	if truncateFrom > 0 && truncateFrom > s.snapMeta.LastIncludedIndex {
		if cut := int(truncateFrom - s.snapMeta.LastIncludedIndex - 1); cut >= 0 && cut < len(s.entries) {
			s.entries = s.entries[:cut]
			s.logGen++
			truncated = true
		}
	}
	if len(toAppend) > 0 {
		expectedNext := s.snapMeta.LastIncludedIndex + 1 + uint64(len(s.entries))
		if toAppend[0].Index == expectedNext {
			s.entries = append(s.entries, toAppend...)
		} else if toAppend[0].Index < expectedNext {
			skip := int(expectedNext - toAppend[0].Index)
			if skip < len(toAppend) {
				s.entries = append(s.entries, toAppend[skip:]...)
			}
		}
	}
	s.diskEnd = diskCut + uint64(len(diskEntries))
	persistedEnd = s.diskEnd
	s.mu.Unlock()
	return true, truncated, 0, 0, persistedEnd, nil
}

func (s *raftStorage) Append(entries []LogEntry) error { return s.TruncateAndAppend(0, entries) }

func (s *raftStorage) TruncateAndAppend(truncateFrom uint64, entries []LogEntry) error {
	if truncateFrom == 0 && len(entries) == 0 {
		return nil
	}
	s.diskMu.Lock()
	defer s.diskMu.Unlock()
	if s.poisoned.Load() {
		return ErrRaftLogCorrupt
	}
	s.mu.Lock()
	snapIdx := s.snapMeta.LastIncludedIndex
	last, term := s.lastIndexAndTermLocked()
	if truncateFrom > 0 && truncateFrom <= snapIdx {
		s.mu.Unlock()
		return fmt.Errorf("%w: truncate %d covered by snapshot %d", ErrRaftLogCorrupt, truncateFrom, snapIdx)
	}
	doTrunc := truncateFrom > 0 && truncateFrom <= last
	if doTrunc {
		last = truncateFrom - 1
		term, _ = s.termLocked(last)
	}
	if err := checkRaftExtension(last, term, entries); err != nil {
		s.mu.Unlock()
		return err
	}
	var diskTruncate uint64
	diskCut := max(s.diskEnd, snapIdx)
	if doTrunc && truncateFrom <= diskCut {
		diskTruncate = truncateFrom
		diskCut = truncateFrom - 1
	}
	var diskEntries []LogEntry
	for _, e := range s.entries {
		if e.Index <= diskCut {
			continue
		}
		if doTrunc && e.Index >= truncateFrom {
			break
		}
		diskEntries = append(diskEntries, e)
	}
	diskEntries = append(diskEntries, entries...)
	s.mu.Unlock()
	if err := s.persistWALTruncateAndAppendLocked(diskTruncate, diskEntries); err != nil {
		return err
	}
	s.mu.Lock()
	if doTrunc && truncateFrom > s.snapMeta.LastIncludedIndex {
		if cut := int(truncateFrom - s.snapMeta.LastIncludedIndex - 1); cut >= 0 && cut < len(s.entries) {
			s.entries = s.entries[:cut]
			s.logGen++
		}
	}
	s.entries = append(s.entries, entries...)
	s.diskEnd = diskCut + uint64(len(diskEntries))
	s.mu.Unlock()
	return nil
}

// SaveSnapshot persists meta+data and compacts WAL (Raft Fig. 13 Rule 6: retain
// suffix ONLY when existing entry at LastIncludedIndex matches LastIncludedTerm).
func (s *raftStorage) SaveSnapshot(meta SnapshotMeta, data []byte) error {
	s.diskMu.Lock()
	defer s.diskMu.Unlock()
	if s.poisoned.Load() {
		return ErrRaftLogCorrupt
	}
	s.mu.Lock()
	if meta.LastIncludedIndex > maxRaftLogIndex ||
		(meta.LastIncludedIndex > s.snapMeta.LastIncludedIndex && (meta.LastIncludedTerm == 0 || meta.LastIncludedTerm < s.snapMeta.LastIncludedTerm)) ||
		(meta.LastIncludedIndex == s.snapMeta.LastIncludedIndex && meta.LastIncludedTerm != s.snapMeta.LastIncludedTerm) {
		s.mu.Unlock()
		return fmt.Errorf("%w: inconsistent snapshot at %d/%d", ErrRaftLogCorrupt, meta.LastIncludedIndex, meta.LastIncludedTerm)
	}
	if meta.LastIncludedIndex <= s.snapMeta.LastIncludedIndex {
		s.mu.Unlock()
		return nil
	}
	var diskSuffix []LogEntry
	if existingTerm, ok := s.termLocked(meta.LastIncludedIndex); ok && existingTerm == meta.LastIncludedTerm {
		if start := int(meta.LastIncludedIndex - s.snapMeta.LastIncludedIndex); start >= 0 && start < len(s.entries) {
			// Persist to compacted WAL ONLY entries already durably flushed on disk (Bug #26);
			// in-flight AppendMem entries beyond s.diskEnd will be written by their WriteWALFrame.
			for _, e := range s.entries[start:] {
				if e.Index <= s.diskEnd {
					diskSuffix = append(diskSuffix, e)
				}
			}
		}
	}
	s.mu.Unlock()
	snapCopy := append([]byte(nil), data...)
	if len(meta.Peers) > 0 {
		meta.Peers = append([]Peer(nil), meta.Peers...)
	}
	if s.dir != "" {
		w := coord.BinWriter{B: make([]byte, 0, 24+len(snapCopy))}
		w.U64(meta.LastIncludedIndex)
		w.U64(meta.LastIncludedTerm)
		w.Bytes(snapCopy)
		if len(meta.Peers) > 0 {
			writePeers(&w, meta.Peers)
		}
		if err := coord.WriteCRCFile(filepath.Join(s.dir, raftSnapshotFile), w.B); err != nil {
			return err
		}
		var newWAL []byte
		if len(diskSuffix) > 0 {
			newWAL = encodeRaftWALAppend(diskSuffix)
		}
		walPath := filepath.Join(s.dir, raftWALFile)
		if err := coord.AtomicWriteFile(walPath, newWAL); err != nil {
			// The snapshot is already durable. Until reopen reconciles it
			// with the old WAL, the old in-memory prefix cannot accept writes.
			s.poisoned.Store(true)
			return err
		}
		// Open replacement WAL file BEFORE closing the old FD so a transient
		// open error cannot leave s.walFile closed; if reopening fails after
		// raft.wal was already atomically replaced on disk, poison storage.
		f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			s.poisoned.Store(true)
			return err
		}
		if s.walFile != nil {
			_ = s.walFile.Close()
		}
		s.walFile, s.walPos, s.walCap = f, int64(len(newWAL)), int64(len(newWAL))
	}
	// Re-slice the LIVE s.entries after disk I/O so concurrent AppendMem entries
	// appended while s.mu was unlocked are never lost (Bug #26), while still honoring
	// Raft Fig. 13 Rule 6 when the snapshot diverges from our existing log.
	s.mu.Lock()
	var liveSuffix []LogEntry
	if existingTerm, ok := s.termLocked(meta.LastIncludedIndex); ok && existingTerm == meta.LastIncludedTerm {
		if start := int(meta.LastIncludedIndex - s.snapMeta.LastIncludedIndex); start >= 0 && start < len(s.entries) {
			liveSuffix = append([]LogEntry(nil), s.entries[start:]...)
		}
		s.diskEnd = max(s.diskEnd, meta.LastIncludedIndex)
	} else {
		s.diskEnd = meta.LastIncludedIndex
		s.logGen++
	}
	s.snapMeta, s.snapData, s.entries = meta, snapCopy, liveSuffix
	s.mu.Unlock()
	return nil
}

func (s *raftStorage) loadSnapshot() error {
	payload, exists, err := coord.ReadCRCFile(filepath.Join(s.dir, raftSnapshotFile), 20, ErrRaftLogCorrupt)
	if err != nil || !exists {
		return err
	}
	rd := coord.BinReader{B: payload}
	meta, data := SnapshotMeta{LastIncludedIndex: rd.U64(), LastIncludedTerm: rd.U64()}, rd.Bytes()
	if rd.Err == nil && rd.Pos < len(payload) {
		meta.Peers = readPeers(&rd)
	}
	if err := checkRaftRecord(&rd); err != nil {
		return err
	}
	if meta.LastIncludedIndex == 0 || meta.LastIncludedIndex > maxRaftLogIndex || meta.LastIncludedTerm == 0 {
		return fmt.Errorf("%w: invalid snapshot at %d/%d", ErrRaftLogCorrupt, meta.LastIncludedIndex, meta.LastIncludedTerm)
	}
	s.snapMeta, s.snapData = meta, data
	return nil
}

func (s *raftStorage) openAndReplayWAL() error {
	walPath := filepath.Join(s.dir, raftWALFile)
	_, statErr := os.Stat(walPath)
	existed := statErr == nil
	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	if !existed {
		coord.SyncDir(s.dir)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}
	fileSize, offset := info.Size(), int64(0)
	var header [coord.FrameHeaderSize]byte
	var replayed []LogEntry
	for offset < fileSize {
		if rem := fileSize - offset; rem < coord.FrameHeaderSize {
			partial := make([]byte, rem)
			if _, err := io.ReadFull(f, partial); err != nil {
				_ = f.Close()
				return err
			}
			if allZeros(partial) {
				break
			}
			if string(partial[:min(len(partial), len(raftWALMagic))]) != raftWALMagic[:min(len(partial), len(raftWALMagic))] {
				_ = f.Close()
				return fmt.Errorf("%w: invalid tail at %d", ErrRaftLogCorrupt, offset)
			}
			fileSize = offset
			break
		}
		if _, err := io.ReadFull(f, header[:]); err != nil {
			_ = f.Close()
			return err
		}
		if header[0] == 0 {
			if !allZeros(header[:]) || !remainingZeros(f, fileSize-offset-coord.FrameHeaderSize) {
				_ = f.Close()
				return fmt.Errorf("%w: non-zero bytes after zero header at %d", ErrRaftLogCorrupt, offset)
			}
			break
		}
		op, payloadLen, ok := coord.VerifyFrameHeader(header, raftWALMagic, raftWALVersion, raftWALMaxFrame)
		if !ok {
			// Detect torn header written into 256 KiB zero-preallocated tail: non-zero
			// prefix must match raftWALMagic, remaining bytes of header AND entire rest
			// of file must be all zeros (single-bit flips in committed headers have non-zero payload/CRC after!).
			nonZeroEnd := len(header)
			for nonZeroEnd > 0 && header[nonZeroEnd-1] == 0 {
				nonZeroEnd--
			}
			if nonZeroEnd > 0 && nonZeroEnd < len(header) &&
				string(header[:min(nonZeroEnd, len(raftWALMagic))]) == raftWALMagic[:min(nonZeroEnd, len(raftWALMagic))] &&
				remainingZeros(f, fileSize-offset-coord.FrameHeaderSize) {
				fileSize = offset
				break
			}
			_ = f.Close()
			return fmt.Errorf("%w: bad header at %d", ErrRaftLogCorrupt, offset)
		}
		frameBytes := int64(coord.FrameHeaderSize) + payloadLen + coord.FrameCRCSize
		if offset+frameBytes > fileSize {
			fileSize = offset
			break
		}
		body := make([]byte, payloadLen+coord.FrameCRCSize)
		if _, err := io.ReadFull(f, body); err != nil {
			_ = f.Close()
			return err
		}
		gotCRC := binary.BigEndian.Uint32(body[payloadLen:])
		if crc32.Update(crc32.ChecksumIEEE(header[:]), crc32.IEEETable, body[:payloadLen]) != gotCRC {
			// Detect torn payload write into preallocated zero space: trailer CRC never
			// reached disk (all-zero) and everything past this frame is zero-filled.
			if gotCRC == 0 && remainingZeros(f, fileSize-offset-frameBytes) {
				fileSize = offset
				break
			}
			_ = f.Close()
			return fmt.Errorf("%w: payload CRC mismatch at %d", ErrRaftLogCorrupt, offset)
		}
		rd := coord.BinReader{B: body[:payloadLen]}
		switch op {
		case raftWALOpAppend:
			entries := readEntries(&rd)
			if err := checkRaftRecord(&rd); err != nil {
				_ = f.Close()
				return err
			}
			replayed, err = replayRaftAppend(replayed, entries)
			if err != nil {
				_ = f.Close()
				return err
			}
		case raftWALOpTruncate:
			truncFrom := rd.U64()
			if err := checkRaftRecord(&rd); err != nil {
				_ = f.Close()
				return err
			}
			if truncFrom == 0 || len(replayed) == 0 || truncFrom < replayed[0].Index || truncFrom > replayed[len(replayed)-1].Index {
				_ = f.Close()
				return fmt.Errorf("%w: invalid truncate at %d", ErrRaftLogCorrupt, truncFrom)
			}
			replayed = replayed[:truncFrom-replayed[0].Index]
		default:
			_ = f.Close()
			return fmt.Errorf("%w: unknown op %d", ErrRaftLogCorrupt, op)
		}
		offset += frameBytes
	}

	// Reconcile replayed WAL entries against s.snapMeta enforcing Raft Fig. 13 Rule 6
	// even if a crash occurred between raft.snap.gz atomic rename and raft.wal replacement.
	if len(replayed) > 0 {
		snapIdx, snapTerm := s.snapMeta.LastIncludedIndex, s.snapMeta.LastIncludedTerm
		if snapIdx == 0 {
			if replayed[0].Index != 1 {
				_ = f.Close()
				return fmt.Errorf("%w: entry index gap %d", ErrRaftLogCorrupt, replayed[0].Index)
			}
			s.entries = replayed
		} else if replayed[0].Index == snapIdx+1 {
			// WAL was already compacted after this snapshot; verify no stale lower-term suffix.
			if replayed[0].Term >= snapTerm {
				s.entries = replayed
			} else {
				offset, fileSize = 0, 0
			}
		} else if replayed[0].Index <= snapIdx {
			pos := snapIdx - replayed[0].Index
			if pos < uint64(len(replayed)) && replayed[pos].Index == snapIdx && replayed[pos].Term == snapTerm {
				s.entries = append([]LogEntry(nil), replayed[pos+1:]...)
			} else {
				// Divergent pre-snapshot WAL left over from crash before WAL compaction: discard cleanly.
				offset, fileSize = 0, 0
			}
		} else {
			_ = f.Close()
			return fmt.Errorf("%w: entry index gap %d (snap=%d)", ErrRaftLogCorrupt, replayed[0].Index, snapIdx)
		}
	}
	// Defer tail repair until the entire retained prefix and snapshot agree.
	// No append may resume over discarded bytes before truncation is durable.
	if fileSize < info.Size() {
		if err := f.Truncate(fileSize); err != nil {
			_ = f.Close()
			return fmt.Errorf("coord raft: truncate recovered WAL: %w", err)
		}
		if err := coord.Fdatasync(f); err != nil {
			_ = f.Close()
			return fmt.Errorf("coord raft: sync recovered WAL: %w", err)
		}
	}
	s.walFile, s.walPos, s.walCap = f, offset, fileSize
	if n := len(s.entries); n > 0 {
		s.diskEnd = s.entries[n-1].Index
	} else {
		s.diskEnd = s.snapMeta.LastIncludedIndex
	}
	return nil
}

func allZeros(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

func remainingZeros(r io.Reader, rem int64) bool {
	buf := make([]byte, 32<<10)
	for rem > 0 {
		chunk := int(min(rem, int64(len(buf))))
		if _, err := io.ReadFull(r, buf[:chunk]); err != nil || !allZeros(buf[:chunk]) {
			return false
		}
		rem -= int64(chunk)
	}
	return true
}

func (s *raftStorage) ensureWALCapacityLocked(needEnd int64) error {
	if needEnd <= s.walCap || s.writeFn != nil {
		return nil
	}
	target := max(needEnd, s.walCap+raftWALPreallocChunk)
	for pos := s.walCap; pos < target; {
		n := int(min(target-pos, int64(len(zeroBlock64K))))
		if _, err := s.walFile.WriteAt(zeroBlock64K[:n], pos); err != nil {
			_ = s.walFile.Truncate(s.walCap)
			return err
		}
		pos += int64(n)
	}
	if err := s.walFile.Sync(); err != nil {
		_ = s.walFile.Truncate(s.walCap)
		return err
	}
	s.walCap = target
	return nil
}

func (s *raftStorage) writeWALFrameLocked(data []byte) error {
	prev := s.walPos
	if err := s.ensureWALCapacityLocked(prev + int64(len(data))); err != nil {
		return err
	}
	var n int
	var err error
	if s.writeFn != nil {
		n, err = s.writeFn(data)
	} else {
		n, err = s.walFile.WriteAt(data, prev)
	}
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	if err == nil {
		if s.syncFn != nil {
			err = s.syncFn()
		} else {
			err = coord.Fdatasync(s.walFile)
		}
	}
	if err != nil {
		if s.walFile != nil {
			if tErr := s.walFile.Truncate(prev); tErr != nil || coord.Fdatasync(s.walFile) != nil {
				s.poisoned.Store(true)
			} else {
				s.walCap = prev
			}
		}
		return err
	}
	s.walPos = prev + int64(len(data))
	s.walCap = max(s.walCap, s.walPos)
	return nil
}

// raftWALChunkBytes caps each individual raftWALOpAppend frame well below
// raftWALMaxFrame (64 MiB) so large SaveSnapshot suffixes or AppendFromLeader
// flushes never emit an unreadable >64 MiB frame that bricks node restarts.
const raftWALChunkBytes = 16 << 20

func encodeRaftWALAppend(entries []LogEntry) []byte {
	if len(entries) == 0 {
		return nil
	}
	var out []byte
	for start := 0; start < len(entries); {
		chunkBytes := 4
		end := start
		for end < len(entries) {
			entryBytes := 21 + len(entries[end].Data)
			if end > start && chunkBytes+entryBytes > raftWALChunkBytes {
				break
			}
			chunkBytes += entryBytes
			end++
		}
		w := coord.BinWriter{B: make([]byte, 0, chunkBytes)}
		writeEntries(&w, entries[start:end])
		out = coord.WrapFrame(out, raftWALMagic, raftWALVersion, raftWALOpAppend, w.B)
		start = end
	}
	return out
}
