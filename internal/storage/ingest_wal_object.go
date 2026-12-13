package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/identity"
	"go.opentelemetry.io/otel/attribute"
)

const (
	ingestWALMagic            = "GIWL"
	ingestWALFormatVersion    = uint16(1)
	ingestWALHeaderBytes      = 20
	ingestWALChecksumBytes    = 4
	ingestWALMaxPayload       = 64 * 1024 * 1024
	ingestWALFileExtension    = ".wal"
	ingestWALCheckpointObject = "checkpoint.wal"
	ingestWALLeaseObject      = "lease.json"
	IngestWALDurabilitySync   = "sync"
	IngestWALDurabilityObject = "object"
	IngestWALDurabilityOS     = "os"
	defaultObjectWALLeaseTTL  = 30 * time.Second
)

var (
	ErrIngestWALClosed               = errors.New("ingest WAL is closed")
	ErrIngestWALFull                 = errors.New("ingest WAL capacity limit reached")
	ErrIngestWALLocked               = errors.New("ingest WAL stream is locked by another active writer")
	ErrIngestWALCorrupt              = errors.New("ingest WAL object is corrupt")
	ErrIngestWALFailed               = errors.New("ingest WAL failed")
	ErrIngestWALRecordTooLarge       = errors.New("ingest WAL payload is too large")
	ErrIngestWALRecordExceedsSegment = errors.New("ingest WAL record exceeds segment size")
)

type IngestWALRecordType uint8

const (
	IngestWALAccepted IngestWALRecordType = iota + 1
	IngestWALPrepared
	IngestWALPublished
	IngestWALFinalized
	IngestWALFailed
	IngestWALCheckpointMeta
)

const ingestTerminalFrameBytes = 256

type IngestWALConfig struct {
	Objects             ObjectStore
	Prefix              string
	OwnerID             string
	Dir                 string // optional stream namespace alias (no local filesystem used)
	Durability          string
	BufferBytes         int
	FsyncInterval       time.Duration // Group-commit coalescing window on object storage
	MaxBytes            int64
	ControlReserveBytes int64
	SegmentBytes        int64
	AppendQueue         int
	LeaseTTL            time.Duration
	Observer            IngestObserver
	Logger              IngestLogger
}

func DefaultIngestWALConfig(streamNamespace string) IngestWALConfig {
	return IngestWALConfig{
		Dir:           streamNamespace,
		Durability:    IngestWALDurabilitySync,
		BufferBytes:   4 * 1024 * 1024,
		FsyncInterval: 15 * time.Millisecond,
		MaxBytes:      10 * 1024 * 1024 * 1024,
		SegmentBytes:  256 * 1024 * 1024,
		AppendQueue:   4096,
		LeaseTTL:      defaultObjectWALLeaseTTL,
	}
}

func (c IngestWALConfig) normalizedDurability() string {
	switch strings.ToLower(strings.TrimSpace(c.Durability)) {
	case "", IngestWALDurabilitySync, IngestWALDurabilityObject:
		return IngestWALDurabilitySync
	case IngestWALDurabilityOS:
		return IngestWALDurabilityOS
	default:
		return c.Durability
	}
}

func (c IngestWALConfig) validate() error {
	dur := c.normalizedDurability()
	if dur != IngestWALDurabilitySync && dur != IngestWALDurabilityOS {
		return fmt.Errorf("unsupported ingest WAL durability %q", c.Durability)
	}
	if c.BufferBytes <= 0 || c.FsyncInterval < 0 || c.MaxBytes <= 0 || c.SegmentBytes <= 0 || c.AppendQueue <= 0 {
		return fmt.Errorf("ingest WAL buffer, coalesce interval, capacity limits, and append queue must be valid")
	}
	if c.SegmentBytes > c.MaxBytes {
		return fmt.Errorf("ingest WAL segment size must not exceed the WAL capacity limit")
	}
	if c.ControlReserveBytes < 0 || c.ControlReserveBytes >= c.MaxBytes {
		return fmt.Errorf("ingest WAL control reserve must be non-negative and smaller than the WAL capacity limit")
	}
	return nil
}

func (c IngestWALConfig) controlReserveBytes() int64 {
	if c.ControlReserveBytes > 0 {
		return c.ControlReserveBytes
	}
	return 0
}

func (c IngestWALConfig) terminalReserveBytes() int64 {
	control := c.controlReserveBytes()
	return min(control, max(ingestTerminalFrameBytes, min(control/2, 4<<10)))
}

func defaultIngestWALControlReserve(c IngestWALConfig) int64 {
	reserve := c.MaxBytes / 10
	if reserve > c.SegmentBytes {
		reserve = c.SegmentBytes
	}
	reserve = max(reserve, int64(ingestWALHeaderBytes+ingestWALChecksumBytes+1))
	return min(reserve, c.MaxBytes-1)
}

func (c IngestWALConfig) Validate() error {
	return c.validate()
}

func (c IngestWALConfig) streamID() string {
	if dir := strings.TrimSpace(c.Dir); dir != "" {
		return identity.ObjectSegment(filepath.Base(filepath.Clean(dir)))
	}
	if id := strings.TrimSpace(c.OwnerID); id != "" {
		return identity.ObjectSegment(id)
	}
	return "default"
}

func (c IngestWALConfig) streamPrefix() string {
	base := strings.Trim(strings.TrimSpace(c.Prefix), "/")
	if base == "" {
		return path.Join("wal", "writers", c.streamID())
	}
	return path.Join(base, "wal", "writers", c.streamID())
}

type IngestWALRecord struct {
	Type    IngestWALRecordType
	LSN     uint64
	Payload []byte
	Segment string
	Offset  int64
}

type ingestWALAppendResult struct {
	LSN              uint64
	Durable          bool
	acceptedSequence uint64
}

type ingestWALAppendResponse struct {
	result ingestWALAppendResult
	err    error
}

type ingestWALBatchRecord struct {
	kind    IngestWALRecordType
	payload []byte
	id      string
}

type ingestWALAppendRequest struct {
	ctx        context.Context
	kind       IngestWALRecordType
	payload    []byte
	ids        []string
	headOfLine bool
	flushGroup bool
	queuedAt   time.Time
	respCh     chan ingestWALAppendResponse
}

type ingestWALPruneRequest struct {
	ctx        context.Context
	beforeLSN  uint64
	checkpoint bool
	generation uint64
	hasGen     bool
	respCh     chan error
}

type ingestWALFrameRef struct {
	kind    IngestWALRecordType
	lsn     uint64
	segment string
	offset  int64
}

type ingestWALLiveRecords map[string][]ingestWALFrameRef

func (l ingestWALLiveRecords) update(recordID string, ref ingestWALFrameRef) {
	if l == nil || recordID == "" {
		return
	}
	switch ref.kind {
	case IngestWALFinalized, IngestWALFailed:
		delete(l, recordID)
	case IngestWALAccepted:
		l[recordID] = []ingestWALFrameRef{ref}
	default:
		existing := l[recordID]
		if len(existing) == 0 {
			l[recordID] = []ingestWALFrameRef{ref}
			return
		}
		// Keep original ACCEPTED frame + latest intermediate state frame.
		if existing[0].kind == IngestWALAccepted {
			l[recordID] = []ingestWALFrameRef{existing[0], ref}
		} else {
			l[recordID] = []ingestWALFrameRef{ref}
		}
	}
}

type objectWALStreamLease struct {
	StreamID   string    `json:"stream_id"`
	Token      string    `json:"token"`
	FenceToken string    `json:"fence_token,omitempty"`
	FenceEpoch int64     `json:"fence_epoch,omitempty"`
	ExpiresAt  time.Time `json:"expires_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

type objectWALSegmentMeta struct {
	epoch    int64
	seq      uint64
	firstLSN uint64
	lastLSN  uint64
	key      string
	bytes    int64
}

// Keep prepared plans opaque during WAL framing and checkpointing. Only the
// recovery path needs to reconstruct commits and their arbitrary JSON fields.
type encodedWALPreparedBatch struct {
	Items []encodedWALPreparedItem `json:"items"`
}

type encodedWALPreparedItem struct {
	RecordID string          `json:"record_id"`
	Prepared json.RawMessage `json:"prepared"`
}

type objectWALLiveRecord struct {
	accepted *IngestWALRecord
	latest   *IngestWALRecord
}

var (
	fallbackObjectWALMu     sync.Mutex
	fallbackObjectWALStores = map[string]*MemoryStore{}
)

func resolveObjectWALStore(cfg IngestWALConfig) ObjectStore {
	if cfg.Objects != nil {
		return unwrapWriterObjectCache(cfg.Objects)
	}
	key := strings.TrimSpace(cfg.Dir)
	if key == "" {
		key = cfg.streamPrefix()
	}
	fallbackObjectWALMu.Lock()
	defer fallbackObjectWALMu.Unlock()
	store := fallbackObjectWALStores[key]
	if store == nil {
		store = NewMemoryStore()
		fallbackObjectWALStores[key] = store
	}
	return store
}

// IngestWAL is a pure object-storage Group-Commit WAL. Concurrent ingest batches
// are coalesced in memory within a micro-batch window and persisted as immutable
// CRC32-verified segment objects via conditional S3 PUT (If-None-Match: *).
type IngestWAL struct {
	config               IngestWALConfig
	objects              ObjectStore
	streamPrefix         string
	leaseKey             string
	walFenceNS           string
	leaseOwner           string
	leaseToken           string
	leaseEpoch           int64
	leaseMeta            ObjectMeta
	leaseExpiresAt       time.Time
	leaseDeadlineMono    time.Time // monotonic local deadline immune to wall-clock skew
	leaseMu              sync.Mutex
	renewMu              sync.Mutex
	checkpointKey        string
	checkpointGeneration atomic.Uint64
	hasCheckpoint        atomic.Bool

	appendCh chan ingestWALAppendRequest
	pruneCh  chan ingestWALPruneRequest
	bgCkptCh chan func(error)
	closeCh  chan struct{}
	doneCh   chan struct{}

	errMu      sync.RWMutex
	fatalErr   error
	closeOnce  sync.Once
	closeErr   error
	acceptSeq  atomic.Uint64
	leaseClose chan struct{}
	leaseWG    sync.WaitGroup
	lateWG     sync.WaitGroup
}

type objectWALCheckpointMeta struct {
	Epoch int64 `json:"epoch,omitempty"`
}

func decodeObjectWALCheckpointMeta(payload []byte) objectWALCheckpointMeta {
	var m objectWALCheckpointMeta
	if len(payload) > 0 {
		_ = json.Unmarshal(payload, &m)
	}
	return m
}

func encodeObjectWALCheckpointMeta(epoch int64) []byte {
	if epoch <= 0 {
		return []byte("{}")
	}
	b, err := json.Marshal(objectWALCheckpointMeta{Epoch: epoch})
	if err != nil {
		return []byte("{}")
	}
	return b
}

func openIngestWAL(cfg IngestWALConfig, replay func(IngestWALRecord) error, live ingestWALLiveRecords) (*IngestWAL, error) {
	cfg.Durability = cfg.normalizedDurability()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = defaultObjectWALLeaseTTL
	}
	objects := resolveObjectWALStore(cfg)
	streamPrefix := cfg.streamPrefix()
	token, err := identity.NewCommitID()
	if err != nil {
		token = fmt.Sprintf("%d", time.Now().UnixNano())
	}
	leaseKey := path.Join(streamPrefix, ingestWALLeaseObject)
	acquired, err := acquireObjectWALStreamLease(context.Background(), objects, leaseKey, cfg.streamID(), token, cfg.LeaseTTL)
	if err != nil {
		return nil, err
	}

	checkpointKey := path.Join(streamPrefix, ingestWALCheckpointObject)
	segmentsPrefix := path.Join(streamPrefix, "segments") + "/"

	w := &IngestWAL{
		config:        cfg,
		objects:       objects,
		streamPrefix:  streamPrefix,
		leaseKey:      leaseKey,
		checkpointKey: checkpointKey,
		appendCh:      make(chan ingestWALAppendRequest, max(64, cfg.AppendQueue)),
		pruneCh:       make(chan ingestWALPruneRequest, 16),
		bgCkptCh:      make(chan func(error), 16),
		closeCh:       make(chan struct{}),
		doneCh:        make(chan struct{}),
	}
	// A checkpoint probe or replay can outlast the initial lease. Keep ownership
	// through recovery and retire the latest ETag on any failed open.
	w.startLeaseRenewal(acquired)
	started := false
	defer func() {
		if !started && w.leaseClose != nil {
			w.stopLeaseRenewal()
			w.releaseLease()
		}
	}()

	observedMaxEpoch, err := probeObservedObjectWALEpoch(context.Background(), objects, checkpointKey, segmentsPrefix)
	if err != nil {
		return nil, err
	}
	if observedMaxEpoch >= acquired.epoch {
		// Serialize the epoch change with renewal, which can replace the CAS
		// token. The epoch helper releases the lease itself if the bump fails.
		w.stopLeaseRenewal()
		acquired.meta = w.leaseMeta
		acquired, err = ensureObjectWALLeaseAboveObservedEpochs(context.Background(), objects, leaseKey, cfg.streamID(), token, cfg.LeaseTTL, acquired, observedMaxEpoch)
		if err != nil {
			return nil, err
		}
		w.startLeaseRenewal(acquired)
	}

	liveState := make(map[string]*objectWALLiveRecord)
	applyAndTrack := func(rec IngestWALRecord) error {
		trackObjectWALLiveRecord(liveState, rec, "")
		if replay != nil {
			return replay(rec)
		}
		return nil
	}

	var (
		hasCheckpoint bool
		ckptHasLive   bool
		ckptBytes     int64
		ckptEpoch     int64
		ckptWatermark uint64
		highestLSN    uint64
		highestSeq    uint64
		segments      []objectWALSegmentMeta
		totalBytes    int64
	)

	ckptLSN, ckptSize, ckptFound, ckptErr := decodeObjectWALKey(context.Background(), objects, checkpointKey, func(rec IngestWALRecord) error {
		if rec.Type == IngestWALCheckpointMeta {
			meta := decodeObjectWALCheckpointMeta(rec.Payload)
			if meta.Epoch > ckptEpoch {
				ckptEpoch = meta.Epoch
			}
			ckptWatermark = max(ckptWatermark, rec.LSN)
			if !ckptHasLive {
				// Watermark-only checkpoint (0 live records): preserve epoch & LSN
				// watermark without surfacing a synthetic WAL record to callers.
				return nil
			}
		} else {
			ckptHasLive = true
		}
		return applyAndTrack(rec)
	})
	if ckptErr != nil {
		return nil, ckptErr
	}
	if ckptFound {
		hasCheckpoint = true
		ckptBytes = ckptSize
		totalBytes += ckptSize
		ckptWatermark = max(ckptWatermark, ckptLSN)
		highestLSN = max(highestLSN, ckptWatermark)
	}
	ckptMeta, ckptMetaErr := objectMeta(context.Background(), objects, checkpointKey)
	if ckptMetaErr != nil && !errors.Is(ckptMetaErr, ErrNotFound) {
		return nil, ckptMetaErr
	}

	listed, err := objects.List(context.Background(), segmentsPrefix)
	if err != nil {
		return nil, err
	}
	parsed, staleZombies, higherMinLSN, maxSegEpoch := filterAndSortObjectWALSegmentsWithWatermark(listed, ckptEpoch)
	if max(ckptEpoch, maxSegEpoch) >= acquired.epoch {
		return nil, fmt.Errorf("%w: WAL stream epoch %d exceeded acquired lease epoch %d", ErrIngestWALLocked, max(ckptEpoch, maxSegEpoch), acquired.epoch)
	}

	for _, seg := range parsed {
		var segLastLSN uint64
		var segBytes int64
		var segFound bool
		var decodeErr error
		if seg.epoch < maxSegEpoch {
			// Multi-epoch recovery: buffer older-epoch segment records so we can
			// discard the entire segment if any record spills into a higher epoch's LSN range.
			var segRecs []IngestWALRecord
			_, segBytes, segFound, decodeErr = decodeObjectWALKey(context.Background(), objects, seg.info.Key, func(rec IngestWALRecord) error {
				segLastLSN = max(segLastLSN, rec.LSN)
				rec.Payload = append([]byte(nil), rec.Payload...)
				segRecs = append(segRecs, rec)
				return nil
			})
			if decodeErr != nil {
				return nil, decodeErr
			}
			if !segFound {
				continue
			}
			if hiMin, hasHi := higherMinLSN[seg.epoch]; hasHi && segLastLSN >= hiMin {
				staleZombies = append(staleZombies, seg)
				continue
			}
			for _, rec := range segRecs {
				if rec.LSN <= ckptWatermark {
					continue
				}
				if applyErr := applyAndTrack(rec); applyErr != nil {
					return nil, applyErr
				}
			}
		} else {
			// Highest-epoch segment: stream directly without buffering payloads so
			// recovery memory stays strictly bounded even with 128 MiB terminal history.
			_, segBytes, segFound, decodeErr = decodeObjectWALKey(context.Background(), objects, seg.info.Key, func(rec IngestWALRecord) error {
				segLastLSN = max(segLastLSN, rec.LSN)
				if rec.LSN <= ckptWatermark {
					return nil
				}
				return applyAndTrack(rec)
			})
			if decodeErr != nil {
				return nil, decodeErr
			}
			if !segFound {
				continue
			}
		}
		if segLastLSN == 0 {
			segLastLSN = seg.firstLSN
		}
		highestLSN = max(highestLSN, segLastLSN)
		highestSeq = max(highestSeq, seg.seq)
		totalBytes += segBytes
		segments = append(segments, objectWALSegmentMeta{
			epoch:    seg.epoch,
			seq:      seg.seq,
			firstLSN: seg.firstLSN,
			lastLSN:  segLastLSN,
			key:      seg.info.Key,
			bytes:    segBytes,
		})
	}
	w.hasCheckpoint.Store(hasCheckpoint)

	state := &objectWALWriterState{
		wal:            w,
		segmentsPrefix: segmentsPrefix,
		segments:       segments,
		live:           liveState,
		ckptMeta:       ckptMeta,
		ckptEpoch:      ckptEpoch,
		ckptBytes:      ckptBytes,
		ckptHasLive:    ckptHasLive,
		totalBytes:     totalBytes,
		nextLSN:        highestLSN + 1,
		nextSeq:        highestSeq + 1,
		writtenLSN:     highestLSN,
		durableLSN:     highestLSN,
	}
	if err := state.ensureLeaseBeforeMutation(); err != nil {
		return nil, err
	}
	if len(staleZombies) > 0 {
		zombieKeys := make([]string, len(staleZombies))
		for i, z := range staleZombies {
			zombieKeys[i] = z.info.Key
		}
		_ = deleteObjectBatch(context.Background(), objects, zombieKeys)
	}

	state.observeState(0)
	started = true
	go state.run()
	return w, nil
}

type parsedObjectWALSegment struct {
	epoch    int64
	seq      uint64
	firstLSN uint64
	info     ObjectInfo
}

func probeObservedObjectWALEpoch(ctx context.Context, objects ObjectStore, checkpointKey, segmentsPrefix string) (int64, error) {
	var maxEpoch int64
	_, _, _, ckptErr := decodeObjectWALKey(ctx, objects, checkpointKey, func(rec IngestWALRecord) error {
		if rec.Type == IngestWALCheckpointMeta {
			if meta := decodeObjectWALCheckpointMeta(rec.Payload); meta.Epoch > maxEpoch {
				maxEpoch = meta.Epoch
			}
		}
		return nil
	})
	if ckptErr != nil {
		return 0, ckptErr
	}
	listed, err := objects.List(ctx, segmentsPrefix)
	if err != nil {
		return 0, err
	}
	for _, item := range listed {
		if epoch, _, _, ok := parseObjectWALSegmentName(path.Base(item.Key)); ok && epoch > maxEpoch {
			maxEpoch = epoch
		}
	}
	return maxEpoch, nil
}

// ensureObjectWALLeaseAboveObservedEpochs guarantees acquired.epoch > observedMaxEpoch.
// On error, it releases acquired before returning.
func ensureObjectWALLeaseAboveObservedEpochs(
	ctx context.Context,
	objects ObjectStore,
	leaseKey string,
	streamID string,
	ownerToken string,
	ttl time.Duration,
	acquired acquiredWALStreamLease,
	observedMaxEpoch int64,
) (acquiredWALStreamLease, error) {
	if observedMaxEpoch < acquired.epoch {
		return acquired, nil
	}
	if cs := FindCoordinatedObjectStore(objects); cs != nil && acquired.fenceNS != "" {
		if setter, ok := cs.Coord().(coord.EpochWatermarkSetter); ok {
			if bumpErr := setter.EnsureMinEpoch(ctx, acquired.fenceNS, observedMaxEpoch); bumpErr != nil {
				_ = releaseObjectWALStreamLease(ctx, objects, leaseKey, acquired)
				return acquiredWALStreamLease{}, translateCoordErr(bumpErr)
			}
		}
		_ = releaseObjectWALStreamLease(ctx, objects, leaseKey, acquired)
		reacquired, reErr := acquireObjectWALStreamLease(ctx, objects, leaseKey, streamID, ownerToken, ttl)
		if reErr != nil {
			return acquiredWALStreamLease{}, reErr
		}
		return reacquired, nil
	}
	bumped := acquired
	bumped.epoch = observedMaxEpoch + 1
	renewed, rErr := renewObjectWALStreamLease(ctx, objects, leaseKey, streamID, bumped, ttl)
	if rErr != nil {
		_ = releaseObjectWALStreamLease(ctx, objects, leaseKey, acquired)
		return acquiredWALStreamLease{}, rErr
	}
	return renewed, nil
}

// filterAndSortObjectWALSegments parses epoch-fenced and legacy segment names,
// sorts them by (epoch, firstLSN, seq), and filters out provably post-takeover
// late zombie segments: any segment from epoch e < E whose firstLSN >= minFirstLSN(E)
// could only have been uploaded after writer E had already taken over (note: we
// shadow strictly on monotonic firstLSN rather than seq, because checkpoints
// preserve highestLSN while nextSeq can reset after pruning all segments — Bug #24).
func filterAndSortObjectWALSegments(listed []ObjectInfo) (valid []parsedObjectWALSegment, staleZombies []parsedObjectWALSegment) {
	valid, staleZombies, _, _ = filterAndSortObjectWALSegmentsWithWatermark(listed, 0)
	return valid, staleZombies
}

func filterAndSortObjectWALSegmentsWithWatermark(listed []ObjectInfo, minEpoch int64) (valid []parsedObjectWALSegment, staleZombies []parsedObjectWALSegment, higherMinLSN map[int64]uint64, maxEpoch int64) {
	parsed := make([]parsedObjectWALSegment, 0, len(listed))
	for _, item := range listed {
		if epoch, seq, firstLSN, ok := parseObjectWALSegmentName(path.Base(item.Key)); ok {
			seg := parsedObjectWALSegment{epoch: epoch, seq: seq, firstLSN: firstLSN, info: item}
			if minEpoch > 0 && epoch < minEpoch {
				staleZombies = append(staleZombies, seg)
				continue
			}
			parsed = append(parsed, seg)
			if epoch > maxEpoch {
				maxEpoch = epoch
			}
		}
	}
	sort.Slice(parsed, func(i, j int) bool {
		if parsed[i].epoch != parsed[j].epoch {
			return parsed[i].epoch < parsed[j].epoch
		}
		if parsed[i].firstLSN != parsed[j].firstLSN {
			return parsed[i].firstLSN < parsed[j].firstLSN
		}
		if parsed[i].seq != parsed[j].seq {
			return parsed[i].seq < parsed[j].seq
		}
		return parsed[i].info.Key < parsed[j].info.Key
	})
	if len(parsed) <= 1 {
		return parsed, staleZombies, nil, maxEpoch
	}
	var epochs []int64
	minLSNByEpoch := make(map[int64]uint64)
	for _, seg := range parsed {
		if prev, ok := minLSNByEpoch[seg.epoch]; !ok {
			epochs = append(epochs, seg.epoch)
			minLSNByEpoch[seg.epoch] = seg.firstLSN
		} else if seg.firstLSN < prev {
			minLSNByEpoch[seg.epoch] = seg.firstLSN
		}
	}
	if len(epochs) <= 1 {
		return parsed, staleZombies, nil, maxEpoch
	}
	higherMinLSN = make(map[int64]uint64, len(epochs))
	hasHigher := make(map[int64]bool, len(epochs))
	var curMinLSN uint64
	for i := len(epochs) - 1; i >= 0; i-- {
		ep := epochs[i]
		if i < len(epochs)-1 {
			hasHigher[ep] = true
			higherMinLSN[ep] = curMinLSN
		}
		if i == len(epochs)-1 || minLSNByEpoch[ep] < curMinLSN {
			curMinLSN = minLSNByEpoch[ep]
		}
	}
	valid = make([]parsedObjectWALSegment, 0, len(parsed))
	for _, seg := range parsed {
		if hasHigher[seg.epoch] && seg.firstLSN >= higherMinLSN[seg.epoch] {
			staleZombies = append(staleZombies, seg)
			continue
		}
		valid = append(valid, seg)
	}
	return valid, staleZombies, higherMinLSN, maxEpoch
}

func decodeObjectWALKey(ctx context.Context, objects ObjectStore, key string, visit func(IngestWALRecord) error) (uint64, int64, bool, error) {
	reader, err := openFileReader(ctx, objects, key)
	if errors.Is(err, ErrNotFound) {
		return 0, 0, false, nil
	}
	if err != nil {
		return 0, 0, false, err
	}
	defer reader.Close()
	size, err := reader.Seek(0, io.SeekEnd)
	if err != nil {
		return 0, 0, false, err
	}
	lastLSN, decodedBytes, err := decodeIngestWALReader(io.NewSectionReader(reader, 0, size), path.Base(key), visit)
	if err != nil {
		return 0, decodedBytes, true, err
	}
	return lastLSN, decodedBytes, true, nil
}

type acquiredWALStreamLease struct {
	fenceNS       string
	ownerID       string
	fenceToken    string
	epoch         int64
	meta          ObjectMeta
	expiresAt     time.Time
	localDeadline time.Time
}

func (a acquiredWALStreamLease) fencedContext(ctx context.Context) context.Context {
	if a.fenceNS == "" || a.ownerID == "" || a.fenceToken == "" || a.epoch <= 0 {
		return ctx
	}
	return coord.WithFenceCheck(ctx, coord.FenceCheck{
		Namespace:  a.fenceNS,
		OwnerID:    a.ownerID,
		FenceToken: a.fenceToken,
		FenceEpoch: a.epoch,
	})
}

func (w *IngestWAL) fencedContext(ctx context.Context) context.Context {
	if w.walFenceNS == "" || w.leaseOwner == "" || w.leaseToken == "" || w.leaseEpoch <= 0 {
		return ctx
	}
	return coord.WithFenceCheck(ctx, coord.FenceCheck{
		Namespace:  w.walFenceNS,
		OwnerID:    w.leaseOwner,
		FenceToken: w.leaseToken,
		FenceEpoch: w.leaseEpoch,
	})
}

func (w *IngestWAL) leaseExpiredError() error {
	w.leaseMu.Lock()
	deadline := w.leaseDeadlineMono
	exp := w.leaseExpiresAt
	w.leaseMu.Unlock()
	if !deadline.IsZero() {
		if !time.Now().Before(deadline) {
			return fmt.Errorf("%w: object WAL stream lease expired (local monotonic deadline reached)", ErrIngestWALFailed)
		}
		return nil
	}
	if !exp.IsZero() && !time.Now().UTC().Before(exp) {
		return fmt.Errorf("%w: object WAL stream lease expired at %s", ErrIngestWALFailed, exp.Format(time.RFC3339))
	}
	return nil
}

func renewObjectWALStreamLease(ctx context.Context, objects ObjectStore, leaseKey, streamID string, cur acquiredWALStreamLease, ttl time.Duration) (acquiredWALStreamLease, error) {
	reqStart := time.Now()
	if cs := FindCoordinatedObjectStore(objects); cs != nil && cur.fenceNS != "" {
		l, err := cs.Coord().RenewLease(ctx, cur.fenceNS, cur.ownerID, cur.fenceToken, cur.epoch, ttl)
		if err != nil {
			return acquiredWALStreamLease{}, translateCoordErr(err)
		}
		cur.meta = ObjectMeta{Key: leaseKey, ETag: formatLeaseETag(l), LastModified: l.UpdatedAt, Exists: true}
		cur.expiresAt = l.ExpiresAt
		cur.localDeadline = reqStart.Add(ttl)
		return cur, nil
	}
	now := time.Now().UTC()
	nextExpiresAt := now.Add(ttl)
	next := objectWALStreamLease{
		StreamID:   streamID,
		Token:      cur.ownerID,
		FenceToken: cur.fenceToken,
		FenceEpoch: cur.epoch,
		UpdatedAt:  now,
		ExpiresAt:  nextExpiresAt,
	}
	payload, err := json.Marshal(next)
	if err != nil {
		return acquiredWALStreamLease{}, err
	}
	written, err := objects.PutConditional(ctx, leaseKey, payload, PutCondition{IfMatch: cur.meta.ETag})
	if err != nil {
		return acquiredWALStreamLease{}, err
	}
	cur.meta = written
	cur.expiresAt = nextExpiresAt
	cur.localDeadline = reqStart.Add(ttl)
	return cur, nil
}

func acquireObjectWALStreamLease(ctx context.Context, objects ObjectStore, key string, streamID string, ownerToken string, ttl time.Duration) (acquiredWALStreamLease, error) {
	if cs := FindCoordinatedObjectStore(objects); cs != nil {
		reqStart := time.Now()
		ns := coord.WALLeaseNamespace(cs.prefix, streamID)
		l, err := cs.Coord().AcquireLease(ctx, ns, ownerToken, ttl)
		if err != nil {
			if errors.Is(err, coord.ErrLeaseHeld) {
				return acquiredWALStreamLease{}, fmt.Errorf("%w: %v", ErrIngestWALLocked, err)
			}
			return acquiredWALStreamLease{}, translateCoordErr(err)
		}
		return acquiredWALStreamLease{
			fenceNS:       ns,
			ownerID:       l.OwnerID,
			fenceToken:    l.FenceToken,
			epoch:         l.FenceEpoch,
			meta:          ObjectMeta{Key: key, ETag: formatLeaseETag(l), LastModified: l.UpdatedAt, Exists: true},
			expiresAt:     l.ExpiresAt,
			localDeadline: reqStart.Add(ttl),
		}, nil
	}
	for attempt := 0; attempt < 3; attempt++ {
		reqStart := time.Now()
		now := reqStart.UTC()
		expiresAt := now.Add(ttl)
		next := objectWALStreamLease{
			StreamID:   streamID,
			Token:      ownerToken,
			FenceToken: ownerToken,
			FenceEpoch: 1,
			UpdatedAt:  now,
			ExpiresAt:  expiresAt,
		}
		raw, meta, err := objects.GetWithMeta(ctx, key)
		if errors.Is(err, ErrNotFound) {
			// Defense-in-depth: even if lease.json was absent, never pick an epoch
			// at or below any pre-existing WAL segment epoch under this stream.
			segPrefix := path.Join(path.Dir(key), "segments") + "/"
			if existingSegs, listErr := objects.List(ctx, segPrefix); listErr == nil {
				for _, seg := range existingSegs {
					if ep, _, _, ok := parseObjectWALSegmentName(path.Base(seg.Key)); ok && ep >= next.FenceEpoch {
						next.FenceEpoch = ep + 1
					}
				}
			}
			payload, err := json.Marshal(next)
			if err != nil {
				return acquiredWALStreamLease{}, err
			}
			written, putErr := objects.PutConditional(ctx, key, payload, PutCondition{IfNoneMatch: true})
			if putErr == nil {
				return acquiredWALStreamLease{
					ownerID: ownerToken, fenceToken: ownerToken, epoch: next.FenceEpoch,
					meta: written, expiresAt: expiresAt, localDeadline: reqStart.Add(ttl),
				}, nil
			}
			if errors.Is(putErr, ErrConflict) {
				continue
			}
			return acquiredWALStreamLease{}, putErr
		}
		if err != nil {
			return acquiredWALStreamLease{}, err
		}
		var current objectWALStreamLease
		if json.Unmarshal(raw, &current) == nil {
			if current.Token != "" && current.Token != ownerToken && !current.ExpiresAt.IsZero() && now.Before(current.ExpiresAt) {
				return acquiredWALStreamLease{}, fmt.Errorf("%w: stream %q is owned until %s", ErrIngestWALLocked, streamID, current.ExpiresAt.Format(time.RFC3339))
			}
			if current.Token == ownerToken && current.FenceEpoch > 0 && !current.ExpiresAt.IsZero() && now.Before(current.ExpiresAt) {
				next.FenceEpoch = current.FenceEpoch
			} else if current.FenceEpoch >= next.FenceEpoch {
				next.FenceEpoch = current.FenceEpoch + 1
			}
		}
		payload, err := json.Marshal(next)
		if err != nil {
			return acquiredWALStreamLease{}, err
		}
		written, putErr := objects.PutConditional(ctx, key, payload, PutCondition{IfMatch: meta.ETag})
		if putErr == nil {
			return acquiredWALStreamLease{
				ownerID: ownerToken, fenceToken: ownerToken, epoch: next.FenceEpoch,
				meta: written, expiresAt: expiresAt, localDeadline: reqStart.Add(ttl),
			}, nil
		}
		if !errors.Is(putErr, ErrConflict) {
			return acquiredWALStreamLease{}, putErr
		}
	}
	return acquiredWALStreamLease{}, ErrIngestWALLocked
}

func releaseObjectWALStreamLease(ctx context.Context, objects ObjectStore, key string, lease acquiredWALStreamLease) error {
	if cs := FindCoordinatedObjectStore(objects); cs != nil && lease.fenceNS != "" {
		err := cs.Coord().ReleaseLease(ctx, lease.fenceNS, lease.ownerID, lease.fenceToken, lease.epoch)
		if err == nil || errors.Is(err, coord.ErrNotFound) || errors.Is(err, coord.ErrLeaseFenced) {
			return nil
		}
		return translateCoordErr(err)
	}
	now := time.Now().UTC()
	retired := objectWALStreamLease{
		StreamID:   path.Base(path.Dir(key)),
		Token:      "",
		FenceEpoch: lease.epoch,
		UpdatedAt:  now,
		ExpiresAt:  now.Add(-time.Nanosecond),
	}
	payload, err := json.Marshal(retired)
	if err != nil {
		return err
	}
	if lease.meta.ETag != "" {
		_, putErr := objects.PutConditional(ctx, key, payload, PutCondition{IfMatch: lease.meta.ETag})
		if putErr == nil || errors.Is(putErr, ErrConflict) || errors.Is(putErr, ErrNotFound) {
			return nil
		}
	}
	return nil
}

func (w *IngestWAL) startLeaseRenewal(lease acquiredWALStreamLease) {
	w.walFenceNS = lease.fenceNS
	w.leaseOwner = lease.ownerID
	w.leaseToken = lease.fenceToken
	w.leaseEpoch = lease.epoch
	w.leaseMeta = lease.meta
	w.leaseExpiresAt = lease.expiresAt
	w.leaseDeadlineMono = lease.localDeadline
	w.leaseClose = make(chan struct{})
	w.leaseWG.Add(1)
	go w.runLeaseRenewal()
}

func (w *IngestWAL) stopLeaseRenewal() {
	close(w.leaseClose)
	w.leaseWG.Wait()
	w.leaseClose = nil
}

func (w *IngestWAL) runLeaseRenewal() {
	defer w.leaseWG.Done()
	interval := w.config.LeaseTTL / 3
	if interval < 50*time.Millisecond {
		interval = 50 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-w.leaseClose:
			return
		case <-ticker.C:
			w.renewLease()
		}
	}
}

func (w *IngestWAL) renewLease() bool {
	w.renewMu.Lock()
	defer w.renewMu.Unlock()

	w.leaseMu.Lock()
	meta := w.leaseMeta
	prevDeadline := w.leaseDeadlineMono
	w.leaseMu.Unlock()

	reqStart := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), min(5*time.Second, w.config.LeaseTTL))
	defer cancel()

	if cs := FindCoordinatedObjectStore(w.objects); cs != nil && w.walFenceNS != "" {
		l, err := cs.Coord().RenewLease(ctx, w.walFenceNS, w.leaseOwner, w.leaseToken, w.leaseEpoch, w.config.LeaseTTL)
		if err == nil {
			nextDeadline := reqStart.Add(w.config.LeaseTTL)
			w.leaseMu.Lock()
			w.leaseMeta = ObjectMeta{Key: w.leaseKey, ETag: formatLeaseETag(l), LastModified: l.UpdatedAt, Exists: true}
			w.leaseExpiresAt = l.ExpiresAt
			if nextDeadline.After(w.leaseDeadlineMono) {
				w.leaseDeadlineMono = nextDeadline
			}
			w.leaseMu.Unlock()
			return true
		}
		if errors.Is(err, coord.ErrLeaseFenced) || errors.Is(err, coord.ErrLeaseHeld) {
			w.recordError(fmt.Errorf("%w: object WAL stream lease was taken over by another writer", ErrIngestWALFailed))
			return false
		}
		if !prevDeadline.IsZero() && !time.Now().Before(prevDeadline) {
			w.recordError(fmt.Errorf("%w: object WAL stream lease expired before renewal succeeded: %v", ErrIngestWALFailed, err))
		}
		return false
	}

	now := reqStart.UTC()
	nextExpiresAt := now.Add(w.config.LeaseTTL)
	next := objectWALStreamLease{
		StreamID:   w.config.streamID(),
		Token:      w.leaseOwner,
		FenceToken: w.leaseToken,
		FenceEpoch: w.leaseEpoch,
		UpdatedAt:  now,
		ExpiresAt:  nextExpiresAt,
	}
	payload, err := json.Marshal(next)
	if err != nil {
		return false
	}
	written, err := w.objects.PutConditional(ctx, w.leaseKey, payload, PutCondition{IfMatch: meta.ETag})
	if err == nil {
		nextDeadline := reqStart.Add(w.config.LeaseTTL)
		w.leaseMu.Lock()
		w.leaseMeta = written
		w.leaseExpiresAt = nextExpiresAt
		if nextDeadline.After(w.leaseDeadlineMono) {
			w.leaseDeadlineMono = nextDeadline
		}
		w.leaseMu.Unlock()
		return true
	}
	if errors.Is(err, ErrConflict) {
		w.recordError(fmt.Errorf("%w: object WAL stream lease was taken over by another writer", ErrIngestWALFailed))
		return false
	}
	if !prevDeadline.IsZero() && !time.Now().Before(prevDeadline) {
		w.recordError(fmt.Errorf("%w: object WAL stream lease expired before renewal succeeded: %v", ErrIngestWALFailed, err))
	}
	return false
}

func (w *IngestWAL) recordError(err error) {
	if err == nil {
		return
	}
	w.errMu.Lock()
	if w.fatalErr == nil {
		w.fatalErr = err
	}
	w.errMu.Unlock()
}

func (w *IngestWAL) currentError() error {
	w.errMu.RLock()
	defer w.errMu.RUnlock()
	return w.fatalErr
}

func (w *IngestWAL) Append(ctx context.Context, kind IngestWALRecordType, payload []byte) (ingestWALAppendResult, error) {
	return w.append(ctx, kind, payload, nil)
}

func (w *IngestWAL) append(ctx context.Context, kind IngestWALRecordType, payload []byte, ids []string) (ingestWALAppendResult, error) {
	// Append may return on cancellation while the writer still needs the
	// payload. Leave oversized requests to appendInternal for error reporting
	// without copying bytes that cannot enter the queue.
	if len(payload) <= ingestWALMaxPayload {
		payload = bytes.Clone(payload)
	}
	return w.appendInternal(ctx, kind, payload, ids, false, nil)
}

func (w *IngestWAL) appendAccepted(ctx context.Context, payload []byte, ids []string, onLateSuccess func(ingestWALAppendResult)) (ingestWALAppendResult, error) {
	return w.appendInternal(ctx, IngestWALAccepted, payload, ids, false, onLateSuccess)
}

func (w *IngestWAL) appendWithLate(ctx context.Context, kind IngestWALRecordType, payload []byte, ids []string, headOfLine bool, onLateSuccess func(ingestWALAppendResult)) (ingestWALAppendResult, error) {
	return w.appendInternal(ctx, kind, payload, ids, headOfLine, onLateSuccess)
}

func (w *IngestWAL) WaitLateCallbacks(ctx context.Context) error {
	if w == nil {
		return nil
	}
	done := make(chan struct{})
	go func() {
		w.lateWG.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *IngestWAL) appendInternal(ctx context.Context, kind IngestWALRecordType, payload []byte, ids []string, headOfLine bool, onLateSuccess func(ingestWALAppendResult)) (result ingestWALAppendResult, err error) {
	started := time.Now()
	typeName := ingestWALRecordTypeName(kind)
	ctx, span := startStorageSpan(ctx, "graphdb.storage.ingest_wal.append",
		attribute.String("graphdb.ingest.wal.record_type", typeName),
		attribute.Int("graphdb.ingest.wal.payload_bytes", len(payload)),
	)
	defer func() {
		status := "ok"
		if err != nil {
			status = "error"
		} else {
			span.SetAttributes(
				attribute.Int64("graphdb.ingest.wal.lsn", int64(result.LSN)),
				attribute.Bool("graphdb.ingest.wal.durable", result.Durable),
			)
		}
		if w.config.Observer != nil {
			w.config.Observer.RecordIngestWALAppend(typeName, status, len(payload), time.Since(started))
		}
		endStorageSpan(span, err)
	}()

	if len(payload) > ingestWALMaxPayload {
		return ingestWALAppendResult{}, ErrIngestWALRecordTooLarge
	}
	if fatal := w.currentError(); fatal != nil {
		return ingestWALAppendResult{}, fatal
	}
	req := ingestWALAppendRequest{
		ctx:        ctx,
		kind:       kind,
		payload:    payload,
		ids:        ids,
		headOfLine: headOfLine,
		flushGroup: kind == IngestWALPrepared,
		queuedAt:   started,
		respCh:     make(chan ingestWALAppendResponse, 1),
	}
	select {
	case <-w.closeCh:
		return ingestWALAppendResult{}, ErrIngestWALClosed
	case <-ctx.Done():
		return ingestWALAppendResult{}, ctx.Err()
	case w.appendCh <- req:
	}
	select {
	case resp := <-req.respCh:
		return resp.result, resp.err
	case <-w.doneCh:
		return ingestWALAppendResult{}, ErrIngestWALClosed
	case <-ctx.Done():
		if onLateSuccess != nil {
			w.lateWG.Add(1)
			go func() {
				defer w.lateWG.Done()
				select {
				case resp := <-req.respCh:
					if resp.err == nil {
						onLateSuccess(resp.result)
					}
				case <-w.doneCh:
				}
			}()
		}
		return ingestWALAppendResult{}, ctx.Err()
	}
}

func (w *IngestWAL) appendBatch(ctx context.Context, records []ingestWALBatchRecord) []ingestWALAppendResponse {
	responses := make([]ingestWALAppendResponse, len(records))
	if len(records) == 0 {
		return responses
	}
	requests := make([]ingestWALAppendRequest, len(records))
	queued := make([]bool, len(records))
	started := time.Now()
	for i, rec := range records {
		if len(rec.payload) > ingestWALMaxPayload {
			responses[i] = ingestWALAppendResponse{err: ErrIngestWALRecordTooLarge}
			continue
		}
		if fatal := w.currentError(); fatal != nil {
			responses[i] = ingestWALAppendResponse{err: fatal}
			continue
		}
		req := ingestWALAppendRequest{
			ctx:        ctx,
			kind:       rec.kind,
			payload:    rec.payload,
			ids:        []string{rec.id},
			flushGroup: i == len(records)-1,
			queuedAt:   started,
			respCh:     make(chan ingestWALAppendResponse, 1),
		}
		select {
		case <-w.closeCh:
			responses[i] = ingestWALAppendResponse{err: ErrIngestWALClosed}
		case <-ctx.Done():
			responses[i] = ingestWALAppendResponse{err: ctx.Err()}
		case w.appendCh <- req:
			requests[i] = req
			queued[i] = true
		}
	}
	for i, ok := range queued {
		if !ok {
			continue
		}
		select {
		case responses[i] = <-requests[i].respCh:
		case <-w.doneCh:
			responses[i] = ingestWALAppendResponse{err: ErrIngestWALClosed}
		case <-ctx.Done():
			responses[i] = ingestWALAppendResponse{err: ctx.Err()}
		}
	}
	return responses
}

func (w *IngestWAL) Prune(ctx context.Context, beforeLSN uint64) error {
	return w.prune(ctx, beforeLSN, false)
}

func (w *IngestWAL) prune(ctx context.Context, beforeLSN uint64, checkpoint bool, generation ...uint64) error {
	req := ingestWALPruneRequest{
		ctx:        ctx,
		beforeLSN:  beforeLSN,
		checkpoint: checkpoint,
		respCh:     make(chan error, 1),
	}
	if len(generation) > 0 {
		req.generation = generation[0]
		req.hasGen = true
	}
	select {
	case <-w.closeCh:
		return ErrIngestWALClosed
	case <-w.doneCh:
		return ErrIngestWALClosed
	case <-ctx.Done():
		return ctx.Err()
	case w.pruneCh <- req:
	}
	select {
	case err := <-req.respCh:
		return err
	case <-w.doneCh:
		return ErrIngestWALClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *IngestWAL) requestCheckpoint(callback func(error)) {
	select {
	case w.bgCkptCh <- callback:
	default:
	}
}

func (w *IngestWAL) releaseLease() {
	w.leaseMu.Lock()
	meta := w.leaseMeta
	exp := w.leaseExpiresAt
	w.leaseMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = releaseObjectWALStreamLease(ctx, w.objects, w.leaseKey, acquiredWALStreamLease{
		fenceNS:    w.walFenceNS,
		ownerID:    w.leaseOwner,
		fenceToken: w.leaseToken,
		epoch:      w.leaseEpoch,
		meta:       meta,
		expiresAt:  exp,
	})
}

func (w *IngestWAL) Close() error {
	w.closeOnce.Do(func() {
		w.stopLeaseRenewal()
		close(w.closeCh)
		<-w.doneCh
		w.releaseLease()
		if fatal := w.currentError(); fatal != nil && !errors.Is(fatal, ErrIngestWALClosed) {
			w.closeErr = fatal
		}
	})
	return w.closeErr
}

type objectWALWriterState struct {
	wal             *IngestWAL
	segmentsPrefix  string
	segments        []objectWALSegmentMeta
	live            map[string]*objectWALLiveRecord
	ckptMeta        ObjectMeta
	ckptEpoch       int64
	ckptBytes       int64
	ckptHasLive     bool
	totalBytes      int64
	nextLSN         uint64
	nextSeq         uint64
	writtenLSN      uint64
	durableLSN      uint64
	lastAccepts     int
	lastAcceptAck   time.Time
	headProgressID  string
	headTerminalIDs map[string]struct{}
	coalesceTimer   *time.Timer
}

func (s *objectWALWriterState) run() {
	defer func() {
		if s.coalesceTimer != nil {
			s.coalesceTimer.Stop()
		}
		close(s.wal.doneCh)
	}()
	for {
		// Priority 1: drain prune/checkpoint requests when present.
		select {
		case req := <-s.wal.pruneCh:
			req.respCh <- s.handlePrune(req)
			continue
		case cb := <-s.wal.bgCkptCh:
			err := s.wal.currentError()
			if err == nil {
				err = s.wal.leaseExpiredError()
			}
			if err == nil {
				err = s.writeCheckpointAndPrune(context.Background())
			}
			if cb != nil {
				cb(err)
			}
			continue
		default:
		}

		select {
		case first := <-s.wal.appendCh:
			s.handleAppendGroup(first)
		case req := <-s.wal.pruneCh:
			req.respCh <- s.handlePrune(req)
		case cb := <-s.wal.bgCkptCh:
			err := s.wal.currentError()
			if err == nil {
				err = s.wal.leaseExpiredError()
			}
			if err == nil {
				err = s.writeCheckpointAndPrune(context.Background())
			}
			if cb != nil {
				cb(err)
			}
		case <-s.wal.closeCh:
			s.drainRemainingOnClose()
			return
		}
	}
}

func (s *objectWALWriterState) drainRemainingOnClose() {
	for {
		select {
		case first := <-s.wal.appendCh:
			s.handleAppendGroup(first)
		case req := <-s.wal.pruneCh:
			req.respCh <- s.handlePrune(req)
		default:
			return
		}
	}
}

func (s *objectWALWriterState) handleAppendGroup(first ingestWALAppendRequest) {
	requests := []ingestWALAppendRequest{first}
	payloadBytes := len(first.payload) + ingestWALHeaderBytes + ingestWALChecksumBytes
	flush := first.flushGroup

	// Drain any immediately queued concurrent requests up to BufferBytes.
drainReady:
	for payloadBytes < s.wal.config.BufferBytes && int64(payloadBytes) < s.wal.config.SegmentBytes {
		select {
		case next := <-s.wal.appendCh:
			nextBytes := len(next.payload) + ingestWALHeaderBytes + ingestWALChecksumBytes
			if int64(payloadBytes+nextBytes) > s.wal.config.SegmentBytes && len(requests) > 0 {
				// Re-handle oversized boundary in next segment group.
				s.flushGroup(requests)
				requests = []ingestWALAppendRequest{next}
				payloadBytes = nextBytes
				flush = next.flushGroup
				continue
			}
			requests = append(requests, next)
			payloadBytes += nextBytes
			flush = flush || next.flushGroup
		default:
			break drainReady
		}
	}

	// A prepared cohort or the last terminal frame already completes a batch.
	// Accepts queued behind an earlier PUT have spent part of their window.
	if !flush && s.wal.config.FsyncInterval > 0 && payloadBytes < s.wal.config.BufferBytes {
		waitWindow := min(s.wal.config.FsyncInterval, 10*time.Millisecond)
		if s.lastAccepts < 2 && len(s.wal.appendCh) == 0 {
			// A single sender immediately following its own acknowledgement
			// cannot join the previous PUT. Probe again after an idle gap or
			// when an arrival overlaps a PUT, and always drain ready peers.
			gap := requests[0].queuedAt.Sub(s.lastAcceptAck)
			if len(requests) == 1 && requests[0].kind == IngestWALAccepted && gap >= 0 && gap < waitWindow {
				waitWindow = 0
			} else {
				waitWindow = min(waitWindow, 500*time.Microsecond)
			}
		}
		waitWindow -= time.Since(requests[0].queuedAt)
		if waitWindow > 0 {
			if s.coalesceTimer == nil {
				s.coalesceTimer = time.NewTimer(waitWindow)
			} else {
				s.coalesceTimer.Reset(waitWindow)
			}
		coalesceLoop:
			for payloadBytes < s.wal.config.BufferBytes {
				select {
				case next := <-s.wal.appendCh:
					nextBytes := len(next.payload) + ingestWALHeaderBytes + ingestWALChecksumBytes
					if int64(payloadBytes+nextBytes) > s.wal.config.SegmentBytes {
						s.flushGroup(requests)
						requests = []ingestWALAppendRequest{next}
						payloadBytes = nextBytes
						break coalesceLoop
					}
					requests = append(requests, next)
					payloadBytes += nextBytes
					if next.flushGroup {
						break coalesceLoop
					}
				case <-s.coalesceTimer.C:
					break coalesceLoop
				case <-s.wal.closeCh:
					break coalesceLoop
				}
			}
			s.coalesceTimer.Stop()
		}
	}

	s.flushGroup(requests)
}

func (s *objectWALWriterState) flushGroup(requests []ingestWALAppendRequest) {
	if len(requests) == 0 {
		return
	}
	if fatal := s.wal.currentError(); fatal != nil {
		for _, req := range requests {
			req.respCh <- ingestWALAppendResponse{err: fatal}
		}
		return
	}
	if expErr := s.wal.leaseExpiredError(); expErr != nil {
		s.wal.recordError(expErr)
		for _, req := range requests {
			req.respCh <- ingestWALAppendResponse{err: expErr}
		}
		return
	}

	estimatedBytes := 0
	for i := range requests {
		estimatedBytes += len(requests[i].payload) + ingestWALHeaderBytes + ingestWALChecksumBytes
	}
	var buf bytes.Buffer
	buf.Grow(estimatedBytes)
	admitted := requests[:0]

	runningBytes := s.totalBytes
	for _, req := range requests {
		if err := req.ctx.Err(); err != nil {
			req.respCh <- ingestWALAppendResponse{err: err}
			continue
		}
		frameBytes := int64(len(req.payload) + ingestWALHeaderBytes + ingestWALChecksumBytes)
		if frameBytes > s.wal.config.SegmentBytes {
			req.respCh <- ingestWALAppendResponse{
				err: fmt.Errorf("%w: frame requires %d bytes, segment limit is %d", ErrIngestWALRecordExceedsSegment, frameBytes, s.wal.config.SegmentBytes),
			}
			continue
		}
		limit := s.wal.config.MaxBytes
		var retirementID string
		allowHeadPrepare := false
		switch req.kind {
		case IngestWALAccepted:
			limit -= s.wal.config.controlReserveBytes()
		case IngestWALPrepared, IngestWALPublished:
			limit -= s.wal.config.terminalReserveBytes()
			if req.headOfLine && len(req.ids) == 1 && req.ids[0] != "" &&
				(s.headProgressID == "" || s.headProgressID == req.ids[0]) {
				allowHeadPrepare = true
			}
		case IngestWALFinalized, IngestWALFailed:
			var recordID string
			if len(req.ids) == 1 && req.ids[0] != "" {
				recordID = req.ids[0]
			} else {
				var marker walPendingStateEnvelope
				if json.Unmarshal(req.payload, &marker) == nil {
					recordID = marker.RecordID
				}
			}
			if recordID != "" {
				if recordID == s.headProgressID {
					s.headProgressID = ""
				}
				if len(s.headTerminalIDs) > 0 && frameBytes <= ingestTerminalFrameBytes {
					if _, ok := s.headTerminalIDs[recordID]; ok {
						retirementID = recordID
						delete(s.headTerminalIDs, recordID)
					}
				}
			}
		}
		if runningBytes+int64(buf.Len())+frameBytes > limit && retirementID == "" && !allowHeadPrepare {
			req.respCh <- ingestWALAppendResponse{err: ErrIngestWALFull}
			continue
		}
		if runningBytes+int64(buf.Len())+frameBytes > limit && allowHeadPrepare {
			s.headProgressID = req.ids[0]
			if s.headTerminalIDs == nil {
				s.headTerminalIDs = make(map[string]struct{}, 1)
			}
			s.headTerminalIDs[req.ids[0]] = struct{}{}
		}
		lsn := s.nextLSN + uint64(len(admitted))
		if err := encodeIngestWALFrame(&buf, req.kind, lsn, req.payload); err != nil {
			req.respCh <- ingestWALAppendResponse{err: err}
			continue
		}
		admitted = append(admitted, req)
	}

	if len(admitted) == 0 {
		return
	}

	segBytes := buf.Bytes()
	firstLSN := s.nextLSN
	lastLSN := firstLSN + uint64(len(admitted)) - 1
	segName := formatObjectWALSegmentName(s.wal.leaseEpoch, s.nextSeq, firstLSN)
	segKey := s.segmentsPrefix + segName

	groupSpan := startIngestWALGroupSpan(admitted, len(segBytes), s.wal.config.Durability)
	groupSpan.SetAttributes(
		attribute.Int64("graphdb.ingest.wal.first_lsn", int64(firstLSN)),
		attribute.Int64("graphdb.ingest.wal.last_lsn", int64(lastLSN)),
		attribute.String("graphdb.ingest.wal.object_key", segKey),
	)

	syncStarted := time.Now()
	putCtx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	_, putErr := s.wal.objects.PutConditional(putCtx, segKey, segBytes, PutCondition{IfNoneMatch: true})
	cancel()
	syncDuration := time.Since(syncStarted)
	endStorageSpan(groupSpan, putErr)

	if putErr != nil {
		if s.wal.config.Observer != nil {
			s.wal.config.Observer.RecordIngestWALSync("error", len(admitted), len(segBytes), syncDuration)
		}
		if s.wal.config.Logger != nil {
			s.wal.config.Logger.Error("ingest_wal_object_put_failed", map[string]any{
				"key":     segKey,
				"records": len(admitted),
				"bytes":   len(segBytes),
				"error":   putErr.Error(),
			})
		}
		if errors.Is(putErr, ErrConflict) {
			// Advance sequence number if an interrupted attempt already used segName.
			s.nextSeq++
		}
		fatalErr := fmt.Errorf("%w: %v", ErrIngestWALFailed, putErr)
		s.wal.recordError(fatalErr)
		for _, req := range admitted {
			req.respCh <- ingestWALAppendResponse{err: fatalErr}
		}
		return
	}

	// Post-PUT fencing verification: WAL segment keys are data-plane objects, so
	// if lease expired or renewal failed while PutConditional was in flight, we
	// MUST NOT acknowledge Durable: true for a zombie segment that recovery will drop.
	postErr := s.wal.currentError()
	if postErr == nil {
		postErr = s.wal.leaseExpiredError()
		if postErr != nil || syncDuration >= s.wal.config.LeaseTTL/2 {
			if !s.wal.renewLease() {
				postErr = s.wal.currentError()
				if postErr == nil {
					postErr = s.wal.leaseExpiredError()
				}
				if postErr == nil {
					postErr = fmt.Errorf("%w: failed to verify WAL stream lease after slow segment upload", ErrIngestWALFailed)
				}
			} else {
				postErr = s.wal.currentError()
			}
		}
	}
	if postErr != nil {
		s.wal.recordError(postErr)
		for _, req := range admitted {
			req.respCh <- ingestWALAppendResponse{err: postErr}
		}
		return
	}

	s.nextSeq++
	s.nextLSN = lastLSN + 1
	s.writtenLSN = lastLSN
	s.durableLSN = lastLSN
	s.totalBytes += int64(len(segBytes))
	s.segments = append(s.segments, objectWALSegmentMeta{
		epoch:    s.wal.leaseEpoch,
		seq:      s.nextSeq - 1,
		firstLSN: firstLSN,
		lastLSN:  lastLSN,
		key:      segKey,
		bytes:    int64(len(segBytes)),
	})
	for i, req := range admitted {
		var id string
		if len(req.ids) == 1 {
			id = req.ids[0]
		}
		trackObjectWALLiveRecordOwned(s.live, IngestWALRecord{
			Type: req.kind, LSN: firstLSN + uint64(i), Payload: req.payload,
		}, id)
	}

	if s.wal.config.Observer != nil {
		s.wal.config.Observer.RecordIngestWALSync("ok", len(admitted), len(segBytes), syncDuration)
	}
	s.observeState(0)

	durable := s.wal.config.Durability == IngestWALDurabilitySync
	// A single flush can emit many terminal records without any concurrent
	// clients. Only accepted requests predict demand for a longer window.
	s.lastAccepts = 0
	for idx, req := range admitted {
		var seq uint64
		if req.kind == IngestWALAccepted {
			s.lastAcceptAck = time.Now()
			s.lastAccepts++
			seq = s.wal.acceptSeq.Add(1)
		}
		req.respCh <- ingestWALAppendResponse{
			result: ingestWALAppendResult{
				LSN:              firstLSN + uint64(idx),
				Durable:          durable,
				acceptedSequence: seq,
			},
		}
	}
}

func (s *objectWALWriterState) handlePrune(req ingestWALPruneRequest) error {
	if fatal := s.wal.currentError(); fatal != nil {
		return fatal
	}
	if expErr := s.wal.leaseExpiredError(); expErr != nil {
		s.wal.recordError(expErr)
		return expErr
	}
	if req.hasGen && s.wal.checkpointGeneration.Load() > req.generation {
		// Another concurrent checkpoint cycle already folded older segments.
		return nil
	}
	if req.checkpoint {
		return s.writeCheckpointAndPrune(req.ctx)
	}
	return s.pruneBeforeLSN(req.ctx, req.beforeLSN)
}

func (s *objectWALWriterState) ensureLeaseBeforeMutation() error {
	if err := s.wal.currentError(); err != nil {
		return err
	}
	if err := s.wal.leaseExpiredError(); err != nil {
		s.wal.recordError(err)
		return err
	}
	s.wal.leaseMu.Lock()
	remaining := time.Until(s.wal.leaseDeadlineMono)
	s.wal.leaseMu.Unlock()
	if remaining <= s.wal.config.LeaseTTL/3 {
		if !s.wal.renewLease() {
			err := s.wal.currentError()
			if err == nil {
				err = s.wal.leaseExpiredError()
			}
			if err == nil {
				err = fmt.Errorf("%w: WAL stream lease lost before checkpoint/prune", ErrIngestWALFailed)
			}
			s.wal.recordError(err)
			return err
		}
	}
	return s.wal.currentError()
}

func (s *objectWALWriterState) putCheckpointFenced(ctx context.Context, ckptData []byte) error {
	cond := PutCondition{}
	if s.ckptMeta.Exists {
		cond.IfMatch = s.ckptMeta.ETag
	} else {
		cond.IfNoneMatch = true
	}
	started := time.Now()
	nextMeta, err := s.wal.objects.PutConditional(ctx, s.wal.checkpointKey, ckptData, cond)
	if err != nil {
		if errors.Is(err, ErrConflict) || errors.Is(err, ErrLeaseHeld) {
			s.wal.recordError(fmt.Errorf("%w: %v", ErrIngestWALFailed, err))
		}
		return err
	}
	// Verify lease after slow checkpoint upload before allowing segment deletion.
	if err := s.wal.leaseExpiredError(); err != nil || time.Since(started) >= s.wal.config.LeaseTTL/2 {
		if !s.wal.renewLease() {
			postErr := s.wal.currentError()
			if postErr == nil {
				postErr = s.wal.leaseExpiredError()
			}
			if postErr == nil {
				postErr = fmt.Errorf("%w: WAL stream lease lost after checkpoint upload", ErrIngestWALFailed)
			}
			s.wal.recordError(postErr)
			return postErr
		}
	}
	s.ckptMeta = nextMeta
	s.ckptEpoch = s.wal.leaseEpoch
	return nil
}

func (s *objectWALWriterState) pruneBeforeLSN(ctx context.Context, beforeLSN uint64) error {
	if err := s.ensureLeaseBeforeMutation(); err != nil {
		return err
	}
	if len(s.segments) == 0 && !s.wal.hasCheckpoint.Load() {
		return nil
	}
	// Never prune any segment that still contains a live record in s.live
	// (e.g., a late-adopted accepted record not yet visible to IngestService.prune).
	effectiveBeforeLSN := beforeLSN
	for _, entry := range s.live {
		if entry.accepted != nil && entry.accepted.LSN < effectiveBeforeLSN {
			effectiveBeforeLSN = entry.accepted.LSN
		}
		if entry.latest != nil && entry.latest.LSN < effectiveBeforeLSN {
			effectiveBeforeLSN = entry.latest.LSN
		}
	}
	var toDelete []string
	var maxPrunedLSN uint64
	kept := make([]objectWALSegmentMeta, 0, len(s.segments))
	var keptBytes int64
	for _, seg := range s.segments {
		if seg.lastLSN < effectiveBeforeLSN {
			toDelete = append(toDelete, seg.key)
			maxPrunedLSN = max(maxPrunedLSN, seg.lastLSN)
			continue
		}
		kept = append(kept, seg)
		keptBytes += seg.bytes
	}
	// Always rewrite checkpoint.wal before deleting segments whenever checkpoint.wal
	// contains live records (even at the same leaseEpoch!), because segments being
	// deleted may carry FINALIZED/FAILED tombstones for records still in checkpoint.wal;
	// deleting those segments without rewriting checkpoint.wal would resurrect finalized
	// records on restart (P1-R7-15).
	if len(toDelete) > 0 && len(s.live) > 0 && s.ckptHasLive {
		return s.writeCheckpointAndPrune(ctx)
	}
	flushWatermarkCkpt := (len(s.live) == 0 && (len(toDelete) > 0 || s.ckptHasLive)) ||
		(len(toDelete) > 0 && !s.ckptHasLive)
	if len(toDelete) == 0 && !flushWatermarkCkpt {
		return nil
	}
	delCtx := s.wal.fencedContext(context.WithoutCancel(ctx))
	deletedCount := 0
	if flushWatermarkCkpt {
		watermarkLSN := maxPrunedLSN
		if len(s.live) == 0 {
			watermarkLSN = max(s.writtenLSN, maxPrunedLSN)
		}
		watermarkPayload := encodeObjectWALCheckpointMeta(s.wal.leaseEpoch)
		var buf bytes.Buffer
		if err := encodeIngestWALFrame(&buf, IngestWALCheckpointMeta, watermarkLSN, watermarkPayload); err != nil {
			return err
		}
		ckptData := buf.Bytes()
		if err := s.putCheckpointFenced(delCtx, ckptData); err != nil {
			return err
		}
		s.ckptBytes = int64(len(ckptData))
		s.ckptHasLive = false
		s.wal.hasCheckpoint.Store(true)
	}
	if len(toDelete) > 0 {
		if err := s.ensureLeaseBeforeMutation(); err != nil {
			return err
		}
		if err := deleteObjectBatch(delCtx, s.wal.objects, toDelete); err != nil {
			if errors.Is(err, ErrLeaseHeld) {
				s.wal.recordError(fmt.Errorf("%w: %v", ErrIngestWALFailed, err))
			}
			s.totalBytes = s.ckptBytes
			for _, seg := range s.segments {
				s.totalBytes += seg.bytes
			}
			s.observeState(0)
			return err
		}
		deletedCount += len(toDelete)
	}
	s.segments = kept
	s.totalBytes = s.ckptBytes + keptBytes
	s.wal.checkpointGeneration.Add(1)
	s.observeState(0)
	if s.wal.config.Logger != nil {
		s.wal.config.Logger.Info("ingest_wal_segments_pruned", map[string]any{
			"deleted_objects": deletedCount,
			"remaining_bytes": s.totalBytes,
		})
	}
	return nil
}

func (s *objectWALWriterState) writeCheckpointAndPrune(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.ensureLeaseBeforeMutation(); err != nil {
		return err
	}
	var ordered []IngestWALRecord
	for _, entry := range s.live {
		if entry.accepted != nil {
			ordered = append(ordered, *entry.accepted)
		}
		if entry.latest != nil {
			ordered = append(ordered, *entry.latest)
		}
	}
	sort.Slice(ordered, func(i, j int) bool {
		return ordered[i].LSN < ordered[j].LSN
	})

	if len(ordered) == 0 {
		// Nothing live remains: write watermark checkpoint & delete all segments!
		return s.pruneBeforeLSN(ctx, s.nextLSN)
	}

	watermarkLSN := s.writtenLSN
	for _, rec := range ordered {
		if rec.LSN > watermarkLSN {
			watermarkLSN = rec.LSN
		}
	}
	watermarkPayload := encodeObjectWALCheckpointMeta(s.wal.leaseEpoch)

	ckptEstimated := len(watermarkPayload) + ingestWALHeaderBytes + ingestWALChecksumBytes
	for _, rec := range ordered {
		ckptEstimated += len(rec.Payload) + ingestWALHeaderBytes + ingestWALChecksumBytes
	}
	var buf bytes.Buffer
	buf.Grow(ckptEstimated)
	for _, rec := range ordered {
		if err := encodeIngestWALFrame(&buf, rec.Type, rec.LSN, rec.Payload); err != nil {
			return err
		}
	}
	// Record the folded writtenLSN & epoch watermark so surviving pre-checkpoint segments
	// and late older-epoch zombies after a crash mid-prune are skipped cleanly.
	if err := encodeIngestWALFrame(&buf, IngestWALCheckpointMeta, watermarkLSN, watermarkPayload); err != nil {
		return err
	}
	ckptPayload := buf.Bytes()
	ckptCtx := s.wal.fencedContext(context.WithoutCancel(ctx))
	if err := s.putCheckpointFenced(ckptCtx, ckptPayload); err != nil {
		return err
	}
	s.wal.hasCheckpoint.Store(true)
	s.ckptHasLive = true
	s.ckptBytes = int64(len(ckptPayload))

	var toDelete []string
	for _, seg := range s.segments {
		toDelete = append(toDelete, seg.key)
	}
	if len(toDelete) > 0 {
		if err := s.ensureLeaseBeforeMutation(); err != nil {
			return err
		}
		if err := deleteObjectBatch(ckptCtx, s.wal.objects, toDelete); err != nil {
			if errors.Is(err, ErrLeaseHeld) {
				s.wal.recordError(fmt.Errorf("%w: %v", ErrIngestWALFailed, err))
			}
			// Keep s.segments intact so failed deletions are retried on the next prune cycle.
			s.totalBytes = s.ckptBytes
			for _, seg := range s.segments {
				s.totalBytes += seg.bytes
			}
			s.observeState(0)
			return err
		}
	}
	s.segments = nil
	s.totalBytes = s.ckptBytes
	s.wal.checkpointGeneration.Add(1)
	s.observeState(0)
	return nil
}

func (s *objectWALWriterState) observeState(bufferBytes int) {
	if s.wal.config.Observer != nil {
		s.wal.config.Observer.RecordIngestWALState(bufferBytes, s.totalBytes, s.writtenLSN, s.durableLSN)
	}
}

func trackObjectWALLiveRecord(live map[string]*objectWALLiveRecord, rec IngestWALRecord, knownRecordID string) {
	if rec.Type != IngestWALFinalized && rec.Type != IngestWALFailed && rec.Type != IngestWALPrepared {
		rec.Payload = append([]byte(nil), rec.Payload...)
	}
	trackObjectWALLiveRecordOwned(live, rec, knownRecordID)
}

func trackObjectWALLiveRecordOwned(live map[string]*objectWALLiveRecord, rec IngestWALRecord, knownRecordID string) {
	if rec.Type == IngestWALCheckpointMeta {
		return
	}
	// A service-provided singleton already has exactly the checkpoint format.
	if rec.Type == IngestWALPrepared && knownRecordID == "" {
		var batch encodedWALPreparedBatch
		if err := json.Unmarshal(rec.Payload, &batch); err == nil && len(batch.Items) > 0 {
			for _, item := range batch.Items {
				if item.RecordID == "" || len(item.Prepared) == 0 || bytes.Equal(item.Prepared, []byte("null")) {
					continue
				}
				entry := live[item.RecordID]
				if entry == nil {
					continue
				}
				singlePayload, err := json.Marshal(encodedWALPreparedBatch{Items: []encodedWALPreparedItem{item}})
				if err != nil {
					continue
				}
				cloned := IngestWALRecord{
					Type:    IngestWALPrepared,
					LSN:     rec.LSN,
					Payload: singlePayload,
				}
				entry.latest = &cloned
			}
			return
		}
	}
	recordID := knownRecordID
	if recordID == "" {
		var env struct {
			RecordID string `json:"record_id"`
		}
		if err := json.Unmarshal(rec.Payload, &env); err != nil || env.RecordID == "" {
			return
		}
		recordID = env.RecordID
	}
	switch rec.Type {
	case IngestWALFinalized, IngestWALFailed:
		delete(live, recordID)
	case IngestWALAccepted:
		owned := IngestWALRecord{
			Type:    rec.Type,
			LSN:     rec.LSN,
			Payload: rec.Payload,
		}
		live[recordID] = &objectWALLiveRecord{accepted: &owned}
	case IngestWALPrepared, IngestWALPublished:
		if entry := live[recordID]; entry != nil {
			owned := IngestWALRecord{
				Type:    rec.Type,
				LSN:     rec.LSN,
				Payload: rec.Payload,
			}
			entry.latest = &owned
		}
	}
}

func encodeIngestWALFrame(w io.Writer, kind IngestWALRecordType, lsn uint64, payload []byte) error {
	var header [ingestWALHeaderBytes]byte
	copy(header[0:4], ingestWALMagic)
	binary.BigEndian.PutUint16(header[4:6], ingestWALFormatVersion)
	header[6] = byte(kind)
	header[7] = 0
	binary.BigEndian.PutUint64(header[8:16], lsn)
	binary.BigEndian.PutUint32(header[16:20], uint32(len(payload)))

	crc := crc32.ChecksumIEEE(header[:])
	crc = crc32.Update(crc, crc32.IEEETable, payload)
	var trailer [ingestWALChecksumBytes]byte
	binary.BigEndian.PutUint32(trailer[:], crc)

	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	if _, err := w.Write(payload); err != nil {
		return err
	}
	_, err := w.Write(trailer[:])
	return err
}

func decodeIngestWALFrames(data []byte, segment string, visit func(IngestWALRecord) error) (uint64, error) {
	lastLSN, _, err := decodeIngestWALReader(bytes.NewReader(data), segment, visit)
	return lastLSN, err
}

func decodeIngestWALReader(r io.Reader, segment string, visit func(IngestWALRecord) error) (uint64, int64, error) {
	var (
		offset  int64
		lastLSN uint64
		header  [ingestWALHeaderBytes]byte
		trailer [ingestWALChecksumBytes]byte
	)
	for {
		n, err := io.ReadFull(r, header[:])
		if errors.Is(err, io.EOF) && n == 0 {
			return lastLSN, offset, nil
		}
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return 0, offset, fmt.Errorf("%w: truncated frame header in %q at offset %d", ErrIngestWALCorrupt, segment, offset)
			}
			return 0, offset, err
		}
		if string(header[0:4]) != ingestWALMagic {
			return 0, offset, fmt.Errorf("%w: invalid WAL magic in %q at offset %d", ErrIngestWALCorrupt, segment, offset)
		}
		version := binary.BigEndian.Uint16(header[4:6])
		if version != ingestWALFormatVersion {
			return 0, offset, fmt.Errorf("%w: unsupported WAL format version %d in %q", ErrIngestWALCorrupt, version, segment)
		}
		kind := IngestWALRecordType(header[6])
		lsn := binary.BigEndian.Uint64(header[8:16])
		payloadLen := int64(binary.BigEndian.Uint32(header[16:20]))
		if payloadLen < 0 || payloadLen > ingestWALMaxPayload {
			return 0, offset, fmt.Errorf("%w: invalid WAL payload size %d in %q", ErrIngestWALCorrupt, payloadLen, segment)
		}
		payload := make([]byte, payloadLen)
		if _, err := io.ReadFull(r, payload); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return 0, offset, fmt.Errorf("%w: truncated frame payload in %q at offset %d", ErrIngestWALCorrupt, segment, offset)
			}
			return 0, offset, err
		}
		if _, err := io.ReadFull(r, trailer[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return 0, offset, fmt.Errorf("%w: truncated frame checksum in %q at offset %d", ErrIngestWALCorrupt, segment, offset)
			}
			return 0, offset, err
		}
		expectedCRC := binary.BigEndian.Uint32(trailer[:])
		crc := crc32.ChecksumIEEE(header[:])
		crc = crc32.Update(crc, crc32.IEEETable, payload)
		if crc != expectedCRC {
			return 0, offset, fmt.Errorf("%w: CRC mismatch in %q at LSN %d", ErrIngestWALCorrupt, segment, lsn)
		}
		rec := IngestWALRecord{
			Type:    kind,
			LSN:     lsn,
			Payload: payload,
			Segment: segment,
			Offset:  offset,
		}
		if err := visit(rec); err != nil {
			return 0, offset, err
		}
		lastLSN = max(lastLSN, lsn)
		offset += ingestWALHeaderBytes + payloadLen + ingestWALChecksumBytes
	}
}

func formatObjectWALSegmentName(epoch int64, seq uint64, firstLSN uint64) string {
	if epoch > 0 {
		return fmt.Sprintf("e%020d-%020d-%020d%s", epoch, seq, firstLSN, ingestWALFileExtension)
	}
	return fmt.Sprintf("%020d-%020d%s", seq, firstLSN, ingestWALFileExtension)
}

func parseObjectWALSegmentName(name string) (int64, uint64, uint64, bool) {
	if !strings.HasSuffix(name, ingestWALFileExtension) {
		return 0, 0, 0, false
	}
	trimmed := strings.TrimSuffix(name, ingestWALFileExtension)
	if strings.HasPrefix(trimmed, "e") {
		parts := strings.Split(trimmed, "-")
		if len(parts) != 3 || len(parts[0]) <= 1 || len(parts[1]) == 0 || len(parts[2]) == 0 {
			return 0, 0, 0, false
		}
		ep, err0 := strconv.ParseInt(parts[0][1:], 10, 64)
		seq, err1 := strconv.ParseUint(parts[1], 10, 64)
		lsn, err2 := strconv.ParseUint(parts[2], 10, 64)
		if err0 != nil || ep <= 0 || err1 != nil || err2 != nil {
			return 0, 0, 0, false
		}
		return ep, seq, lsn, true
	}
	left, right, ok := strings.Cut(trimmed, "-")
	if !ok || len(left) == 0 || len(right) == 0 {
		return 0, 0, 0, false
	}
	seq, err1 := strconv.ParseUint(left, 10, 64)
	lsn, err2 := strconv.ParseUint(right, 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, 0, false
	}
	return 0, seq, lsn, true
}

func ingestWALRecordTypeName(kind IngestWALRecordType) string {
	switch kind {
	case IngestWALAccepted:
		return "accepted"
	case IngestWALPrepared:
		return "prepared"
	case IngestWALPublished:
		return "published"
	case IngestWALFinalized:
		return "finalized"
	case IngestWALFailed:
		return "failed"
	case IngestWALCheckpointMeta:
		return "checkpoint_meta"
	default:
		return "unknown"
	}
}
