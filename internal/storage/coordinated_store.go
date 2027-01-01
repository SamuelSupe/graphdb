package storage

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/backend"
)

type skipControlArchiveCtxKey struct{}

func withSkipControlArchive(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, skipControlArchiveCtxKey{}, true)
}

func shouldSkipControlArchive(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(skipControlArchiveCtxKey{}).(bool)
	return v
}

const (
	defaultCoordBlobThresholdBytes = int64(64 << 10)
	coordKVPrefix                  = "/kv/"
	coordETagPrefix                = "rev-"
	readerHeartbeatCoordTTL        = 2 * readerHeartbeatDefaultMaxAge
)

var coordBlobPointerMagic = []byte("GCRDPTR1")

type coordBlobPointer struct {
	BlobKey string `json:"blob_key"`
	Size    int64  `json:"size"`
	SHA256  string `json:"sha256"`
}

type checkpointArchiveError struct {
	meta  ObjectMeta
	cause error
}

func (e *checkpointArchiveError) Error() string { return "archive WAL checkpoint: " + e.cause.Error() }
func (e *checkpointArchiveError) Unwrap() error { return e.cause }

type CoordinatedStoreConfig struct {
	Blobs               ObjectStore
	Coord               coord.Store
	Prefix              string
	BlobThresholdBytes  int64
	SyncArchive         bool
	EphemeralControlTTL time.Duration
	ArchiveBundleMax    int
	ArchiveWorkers      int
	ArchiveMaxQueue     int
	ArchiveMaxAttempts  int
}

type CoordinatedObjectStore struct {
	blobs               ObjectStore
	coord               coord.Store
	prefix              string
	blobThresholdBytes  int64
	ephemeralControlTTL time.Duration
	archiver            *controlArchiver
	gcOwnerID           string
	gcMu                sync.Mutex
	statusMu            sync.RWMutex
	lastStatus          CoordinatorStatus
	hasLastStatus       bool
}

type ControlPlaneTierStats struct {
	Revision       uint64            `json:"revision"`
	KeyCount       int               `json:"key_count"`
	ActiveLeases   int               `json:"active_leases"`
	TrackedEpochs  int               `json:"tracked_epochs"`
	ActiveWatchers int               `json:"active_watchers"`
	StorageMode    string            `json:"storage_mode,omitempty"`
	Archive        CoordArchiveStats `json:"archive"`
}

func NewCoordinatedObjectStore(cfg CoordinatedStoreConfig) (*CoordinatedObjectStore, error) {
	if cfg.Blobs == nil || cfg.Coord == nil {
		return nil, fmt.Errorf("coordinated store: Blobs and Coord are required")
	}
	threshold := cfg.BlobThresholdBytes
	if threshold <= 0 {
		threshold = defaultCoordBlobThresholdBytes
	}
	prefix := cleanPrefix(cfg.Prefix)
	var ownerRand [8]byte
	_, _ = rand.Read(ownerRand[:])
	return &CoordinatedObjectStore{
		blobs: cfg.Blobs, coord: cfg.Coord, prefix: prefix, blobThresholdBytes: threshold,
		ephemeralControlTTL: cfg.EphemeralControlTTL,
		gcOwnerID:           "coord-gc-" + hex.EncodeToString(ownerRand[:]),
		archiver: newControlArchiver(controlArchiverConfig{
			Blobs:            cfg.Blobs,
			Prefix:           prefix,
			Workers:          cfg.ArchiveWorkers,
			MaxQueue:         cfg.ArchiveMaxQueue,
			MaxAttempts:      cfg.ArchiveMaxAttempts,
			SyncMode:         cfg.SyncArchive,
			BundleMaxEntries: cfg.ArchiveBundleMax,
		}),
	}, nil
}

func (s *CoordinatedObjectStore) ControlPlaneTierStats(ctx context.Context) (ControlPlaneTierStats, error) {
	var out ControlPlaneTierStats
	if s == nil {
		return out, nil
	}
	out.Archive = s.ArchiveStats()
	if insp, ok := s.coord.(coord.Inspector); ok {
		st, err := insp.Stats(ctx)
		if err != nil {
			return out, translateCoordErr(err)
		}
		out.Revision = st.Revision
		out.KeyCount = st.KeyCount
		out.ActiveLeases = st.ActiveLeases
		out.TrackedEpochs = st.TrackedEpochs
		out.ActiveWatchers = st.ActiveWatchers
		out.StorageMode = st.StorageMode
	}
	return out, nil
}

func (s *CoordinatedObjectStore) UnwrapObjectStore() ObjectStore { return s.blobs }
func (s *CoordinatedObjectStore) Blobs() ObjectStore             { return s.blobs }
func (s *CoordinatedObjectStore) Coord() coord.Store             { return s.coord }
func (s *CoordinatedObjectStore) StoreCapabilities() StoreCapabilities {
	if s == nil {
		return StoreCapabilities{}
	}
	caps := ResolveStoreCapabilities(s.blobs)
	caps.ConditionalWrites = true
	caps.ConditionalGet = false
	caps.DelimiterListing = false
	caps.ReceiptDirectories = false
	return caps
}
func (s *CoordinatedObjectStore) FlushArchive(ctx context.Context) error {
	if s == nil || s.archiver == nil {
		return nil
	}
	return s.archiver.Flush(ctx)
}
func (s *CoordinatedObjectStore) CloseArchive(ctx context.Context) error {
	if s == nil || s.archiver == nil {
		return nil
	}
	return s.archiver.Close(ctx)
}
func (s *CoordinatedObjectStore) ArchiveStats() CoordArchiveStats {
	if s == nil || s.archiver == nil {
		return CoordArchiveStats{}
	}
	return s.archiver.Stats()
}
func (s *TenantStore) FlushCoordArchive(ctx context.Context) error {
	if cs := FindCoordinatedObjectStore(s.Objects); cs != nil {
		return cs.FlushArchive(ctx)
	}
	return nil
}
func (s *TenantStore) CloseCoordArchive(ctx context.Context) error {
	if cs := FindCoordinatedObjectStore(s.Objects); cs != nil {
		return cs.CloseArchive(ctx)
	}
	return nil
}
func (s *TenantStore) coordStore() coord.Store {
	if cs := FindCoordinatedObjectStore(s.Objects); cs != nil {
		return cs.Coord()
	}
	return nil
}

func FindCoordinatedObjectStore(objects ObjectStore) *CoordinatedObjectStore {
	for objects != nil {
		if cs, ok := objects.(*CoordinatedObjectStore); ok {
			return cs
		}
		u, ok := objects.(objectStoreUnwrapper)
		if !ok {
			return nil
		}
		next := u.UnwrapObjectStore()
		if next == nil || next == objects {
			return nil
		}
		objects = next
	}
	return nil
}

func formatCoordETag(rev uint64) string { return fmt.Sprintf("%s%020d", coordETagPrefix, rev) }
func formatLeaseETag(l coord.Lease) string {
	return fmt.Sprintf("lease-%020d-%s", l.FenceEpoch, l.FenceToken)
}
func coordKVKey(objectKey string) string { return coordKVPrefix + objectKey }

func parseCoordETag(etag string) (uint64, bool) {
	if !strings.HasPrefix(etag, coordETagPrefix) {
		return 0, false
	}
	rev, err := strconv.ParseUint(strings.TrimPrefix(etag, coordETagPrefix), 10, 64)
	return rev, err == nil && rev > 0
}

func translateCoordErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, coord.ErrNotFound):
		return ErrNotFound
	case errors.Is(err, coord.ErrCASConflict), errors.Is(err, coord.ErrKeyExists):
		return fmt.Errorf("%w: %v", ErrConflict, err)
	case errors.Is(err, coord.ErrLeaseFenced):
		return fmt.Errorf("%w: %w", ErrLeaseHeld, err)
	case errors.Is(err, coord.ErrLeaseHeld):
		return fmt.Errorf("%w: %v", ErrLeaseHeld, err)
	case errors.Is(err, coord.ErrUnavailable), errors.Is(err, coord.ErrNotLeader):
		return fmt.Errorf("%w: %v", ErrObjectStoreUnavailable, err)
	default:
		return err
	}
}

func (s *CoordinatedObjectStore) relKey(key string) (string, bool) {
	if s.prefix == "" {
		return key, true
	}
	if want := s.prefix + "/"; strings.HasPrefix(key, want) {
		return strings.TrimPrefix(key, want), true
	}
	return key, false
}

func (s *CoordinatedObjectStore) tenantFromKey(key string) (string, string, bool) {
	rel, ok := s.relKey(key)
	if !ok || !strings.HasPrefix(rel, "tenants/") {
		return "", "", false
	}
	tid, rest, ok := strings.Cut(strings.TrimPrefix(rel, "tenants/"), "/")
	return tid, rest, ok && tid != ""
}

func (s *CoordinatedObjectStore) walStreamFromKey(key string) (string, string, bool) {
	rel, ok := s.relKey(key)
	if !ok || !strings.HasPrefix(rel, "wal/writers/") {
		return "", "", false
	}
	sid, sub, ok := strings.Cut(strings.TrimPrefix(rel, "wal/writers/"), "/")
	return sid, sub, ok && sid != ""
}

// leaseTarget maps writer-lease.parquet and wal/writers/<stream>/lease.json to
// their native coord.Lease namespace.
func (s *CoordinatedObjectStore) leaseTarget(key string) (ns, id string, isWAL, ok bool) {
	if tid, rest, tok := s.tenantFromKey(key); tok && rest == "control/writer-lease.parquet" {
		return coord.TenantLeaseNamespace(s.prefix, tid), tid, false, true
	}
	if sid, sub, sok := s.walStreamFromKey(key); sok && sub == ingestWALLeaseObject {
		return coord.WALLeaseNamespace(s.prefix, sid), sid, true, true
	}
	return "", "", false, false
}

func (s *CoordinatedObjectStore) isReaderHeartbeatKey(key string) bool {
	_, rest, ok := s.tenantFromKey(key)
	return ok && strings.HasPrefix(rest, "control/readers/")
}

var dataPlaneSubtrees = []string{
	"commits/", "snapshots/", "manifests/", "metadata-snapshots/", "control-archives/",
	"indexes/parquet/versions/", "indexes/fields/", "indexes/edges/",
	"indexes/entities/pages/", "indexes/entities/by-id/",
	"extensions/v1.1/reverse-index/v", "tasks/results/", "tasks/imports/", "imports/", "backups/",
}
var controlPlaneSubtrees = []string{
	"control/", "config/", "indexes/tasks/", "indexes/running/",
	"tasks/", "idempotency/", "ingest/", "queries/",
}
var controlPlaneExact = map[string]bool{
	"manifest.parquet": true, "metadata.parquet": true,
	"indexes/catalog.parquet": true, "indexes/definitions.parquet": true,
	"extensions/v1.1/relation-schemas.json": true, "extensions/v1.1/reverse-index/catalog.json": true,
}

func hasAnyPrefix(s string, prefixes []string) bool {
	for _, p := range prefixes {
		if strings.HasPrefix(s, p) {
			return true
		}
	}
	return false
}

func (s *CoordinatedObjectStore) isControlPlaneKey(key string) bool {
	rel, ok := s.relKey(key)
	if !ok {
		return false
	}
	if rel == "coordination/mode.json" || rel == "tenants/_registry.parquet" || strings.HasPrefix(rel, "control/") {
		return true
	}
	if strings.HasPrefix(rel, "coord/") {
		return false
	}
	if strings.HasPrefix(rel, "wal/writers/") {
		_, sub, ok := strings.Cut(strings.TrimPrefix(rel, "wal/writers/"), "/")
		return ok && (sub == ingestWALLeaseObject || sub == ingestWALCheckpointObject)
	}
	_, rest, ok := s.tenantFromKey(key)
	return ok && !hasAnyPrefix(rest, dataPlaneSubtrees) && (controlPlaneExact[rest] || hasAnyPrefix(rest, controlPlaneSubtrees))
}

type planeTarget uint8

const (
	planeBoth planeTarget = iota
	planeDataOnly
	planeControlOnly
)

func (s *CoordinatedObjectStore) classifyListPrefix(listPrefix string) planeTarget {
	rel, ok := s.relKey(listPrefix)
	if !ok {
		if listPrefix == "" || strings.HasPrefix(s.prefix+"/", listPrefix) {
			return planeBoth
		}
		return planeDataOnly
	}
	if strings.HasPrefix(rel, "control/") || strings.HasPrefix(rel, "coordination/") {
		return planeControlOnly
	}
	if strings.HasPrefix(rel, "coord/") {
		return planeDataOnly
	}
	if strings.HasPrefix(rel, "wal/writers/") {
		if _, sub, ok := strings.Cut(strings.TrimPrefix(rel, "wal/writers/"), "/"); ok &&
			(strings.HasPrefix(sub, "segments/") || strings.HasPrefix(sub, "checkpoints/")) {
			return planeDataOnly
		}
		return planeBoth
	}
	if _, rest, ok := s.tenantFromKey(listPrefix); ok && rest != "" {
		if hasAnyPrefix(rest, dataPlaneSubtrees) || strings.HasPrefix(rest, "indexes/entities/") {
			return planeDataOnly
		}
		if hasAnyPrefix(rest, controlPlaneSubtrees) && !strings.HasPrefix(rest, "tasks/") {
			return planeControlOnly
		}
	}
	return planeBoth
}

func encodeBlobPointer(ptr coordBlobPointer) ([]byte, error) {
	raw, err := json.Marshal(ptr)
	if err != nil {
		return nil, err
	}
	return append(append([]byte(nil), coordBlobPointerMagic...), raw...), nil
}

func decodeBlobPointer(val []byte) (coordBlobPointer, bool, error) {
	if !bytes.HasPrefix(val, coordBlobPointerMagic) {
		return coordBlobPointer{}, false, nil
	}
	var ptr coordBlobPointer
	if err := json.Unmarshal(val[len(coordBlobPointerMagic):], &ptr); err != nil {
		return ptr, true, err
	}
	if ptr.BlobKey == "" || ptr.Size < 0 {
		return ptr, true, fmt.Errorf("invalid coordinator blob pointer")
	}
	return ptr, true, nil
}

// A pointer names immutable content. An absent blob is a broken reference,
// not an absent coordination key that a caller can safely recreate.
func readCoordBlob(ctx context.Context, objects ObjectStore, ptr coordBlobPointer) ([]byte, error) {
	data, err := objects.Get(ctx, ptr.BlobKey)
	if errors.Is(err, ErrNotFound) {
		return nil, fmt.Errorf("missing coordinator blob %q", ptr.BlobKey)
	}
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != ptr.Size {
		return nil, fmt.Errorf("coordinator blob %q size mismatch", ptr.BlobKey)
	}
	if ptr.SHA256 != "" {
		sum := sha256.Sum256(data)
		if hex.EncodeToString(sum[:]) != ptr.SHA256 {
			return nil, fmt.Errorf("coordinator blob %q checksum mismatch", ptr.BlobKey)
		}
	}
	return data, nil
}

func (s *CoordinatedObjectStore) spillIfLarge(ctx context.Context, key string, data []byte) ([]byte, error) {
	if int64(len(data)) <= s.blobThresholdBytes {
		return data, nil
	}
	sum := sha256.Sum256(data)
	hashHex := hex.EncodeToString(sum[:])
	var nonce [8]byte
	_, _ = rand.Read(nonce[:])
	blobKey := path.Join(s.prefix, "coord", "blobs", hashHex+"-"+hex.EncodeToString(nonce[:])+".bin")
	if rel, ok := s.relKey(key); ok && strings.HasPrefix(rel, "wal/writers/") && strings.HasSuffix(rel, "/"+ingestWALCheckpointObject) {
		blobKey = path.Join(path.Dir(key), "checkpoints", fmt.Sprintf("%020d-%s-%s.wal", time.Now().UTC().UnixNano(), hashHex[:16], hex.EncodeToString(nonce[:4])))
	}
	if err := s.blobs.Put(ctx, blobKey, data); err != nil {
		return nil, fmt.Errorf("spill control object %q to %q: %w", key, blobKey, err)
	}
	return encodeBlobPointer(coordBlobPointer{BlobKey: blobKey, Size: int64(len(data)), SHA256: hashHex})
}

// fencedTenantForControlKey returns the tenant ID whose writer fence is atomically
// verified by the coordinator on mutations to key (covering both per-tenant keys and
// root control/tenant-purges/<tid>.parquet + control/tenant-generations/<tid>.json).
func (s *CoordinatedObjectStore) fencedTenantForControlKey(key string) (string, bool) {
	if tid, rest, ok := s.tenantFromKey(key); ok && rest != "control/writer-lease.parquet" && s.isControlPlaneKey(key) {
		return tid, true
	}
	rel, ok := s.relKey(key)
	if !ok {
		return "", false
	}
	if strings.HasPrefix(rel, "control/tenant-purges/") && strings.HasSuffix(rel, ".parquet") {
		tid := strings.TrimSuffix(strings.TrimPrefix(rel, "control/tenant-purges/"), ".parquet")
		if tid != "" && !strings.Contains(tid, "/") {
			return tid, true
		}
	}
	if strings.HasPrefix(rel, "control/tenant-generations/") && strings.HasSuffix(rel, ".json") {
		tid := strings.TrimSuffix(strings.TrimPrefix(rel, "control/tenant-generations/"), ".json")
		if tid != "" && !strings.Contains(tid, "/") {
			return tid, true
		}
	}
	return "", false
}

func (s *CoordinatedObjectStore) fenceForControlKey(ctx context.Context, key string) *coord.FenceCheck {
	fc, ok := coord.FenceCheckFromContext(ctx)
	if !ok || fc == nil {
		return nil
	}
	if tid, ok := s.fencedTenantForControlKey(key); ok && coord.TenantLeaseNamespace(s.prefix, tid) == fc.Namespace {
		return fc
	}
	if sid, sub, ok := s.walStreamFromKey(key); ok && sub == ingestWALCheckpointObject && coord.WALLeaseNamespace(s.prefix, sid) == fc.Namespace {
		return fc
	}
	return nil
}

func (s *CoordinatedObjectStore) putNativeLease(ctx context.Context, key, ns, ownerID string, epoch int64, expiresAt time.Time, defaultTTL time.Duration, condition PutCondition) (ObjectMeta, error) {
	cur, getErr := s.coord.GetLease(ctx, ns)
	exists := getErr == nil
	if getErr != nil && !errors.Is(getErr, coord.ErrNotFound) {
		return ObjectMeta{Key: key}, translateCoordErr(getErr)
	}
	if (condition.IfNoneMatch && exists) || (condition.IfMatch != "" && (!exists || formatLeaseETag(cur) != condition.IfMatch)) {
		return ObjectMeta{Key: key}, ErrConflict
	}
	now := time.Now().UTC()
	if ownerID == "" {
		released := false
		if exists && cur.OwnerID != "" {
			if err := s.coord.ReleaseLease(ctx, ns, cur.OwnerID, cur.FenceToken, cur.FenceEpoch); err != nil {
				if errors.Is(err, coord.ErrLeaseFenced) && condition.IfMatch != "" {
					return ObjectMeta{Key: key}, ErrConflict
				}
				return ObjectMeta{Key: key}, translateCoordErr(err)
			}
			released = true
		}
		// Only bump min-epoch watermark when we unconditionally retired or atomically
		// released the exact matched lease; never run EnsureMinEpoch on a stale IfMatch
		// where another writer may have concurrently acquired an active lease.
		if epoch > 0 && (released || (condition.IfMatch == "" && !condition.IfNoneMatch)) {
			if setter, ok := s.coord.(coord.EpochWatermarkSetter); ok {
				if err := setter.EnsureMinEpoch(ctx, ns, epoch); err != nil {
					return ObjectMeta{Key: key}, translateCoordErr(err)
				}
			}
		}
		l, _ := s.coord.GetLease(ctx, ns)
		return ObjectMeta{Key: key, ETag: formatLeaseETag(l), LastModified: l.UpdatedAt, Exists: true}, nil
	}
	ttl := time.Until(expiresAt)
	if ttl <= 0 {
		ttl = defaultTTL
	}
	// Atomic fenced renewal for same-owner conditional updates so a stale IfMatch
	// can never silently renew or clobber a lease that rotated after GetLease.
	if exists && cur.Active(now) && cur.OwnerID == ownerID && condition.IfMatch != "" {
		l, err := s.coord.RenewLease(ctx, ns, cur.OwnerID, cur.FenceToken, cur.FenceEpoch, ttl)
		if err != nil {
			if errors.Is(err, coord.ErrLeaseFenced) {
				return ObjectMeta{Key: key}, ErrConflict
			}
			return ObjectMeta{Key: key}, translateCoordErr(err)
		}
		return ObjectMeta{Key: key, ETag: formatLeaseETag(l), LastModified: l.UpdatedAt, Exists: true}, nil
	}
	// Acquire atomically via coord.AcquireLease WITHOUT calling EnsureMinEpoch first
	// (calling EnsureMinEpoch before AcquireLease creates a TOCTOU window that revokes
	// an active lease concurrently acquired by another writer).
	l, err := s.coord.AcquireLease(ctx, ns, ownerID, ttl)
	if err != nil {
		return ObjectMeta{Key: key}, translateCoordErr(err)
	}
	return ObjectMeta{Key: key, ETag: formatLeaseETag(l), LastModified: l.UpdatedAt, Exists: true}, nil
}

func (s *CoordinatedObjectStore) setCachedCoordinatorStatus(st CoordinatorStatus) {
	s.statusMu.Lock()
	s.lastStatus = st
	s.hasLastStatus = true
	s.statusMu.Unlock()
}

func (s *CoordinatedObjectStore) cachedCoordinatorStatus() (CoordinatorStatus, bool) {
	s.statusMu.RLock()
	st, ok := s.lastStatus, s.hasLastStatus
	s.statusMu.RUnlock()
	return st, ok
}

// ProbeCoord performs a quorum-verified coordinator check (executing ReadIndex
// on Raft backends instead of reading stale local Stats).
func (s *CoordinatedObjectStore) ProbeCoord(ctx context.Context) error {
	if err := objectContextErr(ctx); err != nil {
		return err
	}
	if rc, ok := s.coord.(coord.ReadyChecker); ok {
		return translateCoordErr(rc.Ready(ctx))
	}
	_, err := s.coord.Get(ctx, coordKVKey("__probe__"))
	if errors.Is(err, coord.ErrNotFound) {
		return nil
	}
	return translateCoordErr(err)
}

func (s *CoordinatedObjectStore) Probe(ctx context.Context) error {
	if err := objectContextErr(ctx); err != nil {
		return err
	}
	if prober, ok := s.blobs.(interface{ Probe(context.Context) error }); ok {
		if err := prober.Probe(ctx); err != nil {
			return err
		}
	}
	return s.ProbeCoord(ctx)
}

func (s *CoordinatedObjectStore) Get(ctx context.Context, key string) ([]byte, error) {
	data, _, err := s.GetWithMeta(ctx, key)
	return data, err
}

func (s *CoordinatedObjectStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	if err := objectContextErr(ctx); err != nil {
		return nil, ObjectMeta{Key: key}, err
	}
	if ns, id, isWAL, ok := s.leaseTarget(key); ok {
		l, err := s.coord.GetLease(ctx, ns)
		if err != nil {
			return nil, ObjectMeta{Key: key}, translateCoordErr(err)
		}
		var data []byte
		if isWAL {
			data, err = json.Marshal(objectWALStreamLease{
				StreamID: id, Token: l.OwnerID, FenceToken: l.FenceToken,
				FenceEpoch: l.FenceEpoch, ExpiresAt: l.ExpiresAt, UpdatedAt: l.UpdatedAt,
			})
		} else {
			data, err = marshalParquetWriterLease(ctx, writerLeaseFromCoord(id, l))
		}
		if err != nil {
			return nil, ObjectMeta{Key: key}, err
		}
		return data, ObjectMeta{Key: key, ETag: formatLeaseETag(l), LastModified: l.UpdatedAt, Exists: true}, nil
	}
	if !s.isControlPlaneKey(key) {
		return s.blobs.GetWithMeta(ctx, key)
	}
	entry, err := s.coord.Get(ctx, coordKVKey(key))
	if err != nil {
		return nil, ObjectMeta{Key: key}, translateCoordErr(err)
	}
	data := entry.Value
	if ptr, isPtr, err := decodeBlobPointer(data); err != nil {
		return nil, ObjectMeta{Key: key}, err
	} else if isPtr {
		if data, err = readCoordBlob(ctx, s.blobs, ptr); err != nil {
			return nil, ObjectMeta{Key: key}, err
		}
	}
	return data, ObjectMeta{Key: key, ETag: formatCoordETag(entry.Revision), LastModified: entry.UpdatedAt, Exists: true}, nil
}

func (s *CoordinatedObjectStore) Head(ctx context.Context, key string) (ObjectMeta, error) {
	if err := objectContextErr(ctx); err != nil {
		return ObjectMeta{Key: key}, err
	}
	if ns, _, _, ok := s.leaseTarget(key); ok {
		l, err := s.coord.GetLease(ctx, ns)
		if err != nil {
			return ObjectMeta{Key: key}, translateCoordErr(err)
		}
		return ObjectMeta{Key: key, ETag: formatLeaseETag(l), LastModified: l.UpdatedAt, Exists: true}, nil
	}
	if !s.isControlPlaneKey(key) {
		return objectMeta(ctx, s.blobs, key)
	}
	entry, err := s.coord.Get(ctx, coordKVKey(key))
	if err != nil {
		return ObjectMeta{Key: key}, translateCoordErr(err)
	}
	return ObjectMeta{Key: key, ETag: formatCoordETag(entry.Revision), LastModified: entry.UpdatedAt, Exists: true}, nil
}

func (s *CoordinatedObjectStore) Exists(ctx context.Context, key string) (bool, error) {
	meta, err := s.Head(ctx, key)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return meta.Exists, err
}

func (s *CoordinatedObjectStore) Put(ctx context.Context, key string, data []byte) error {
	if err := objectContextErr(ctx); err != nil {
		return err
	}
	if !s.isControlPlaneKey(key) {
		return s.blobs.Put(ctx, key, data)
	}
	_, err := s.PutConditional(ctx, key, data, PutCondition{})
	return err
}

func (s *CoordinatedObjectStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	if err := objectContextErr(ctx); err != nil {
		return ObjectMeta{Key: key}, err
	}
	if ns, _, isWAL, ok := s.leaseTarget(key); ok {
		if isWAL {
			var wl objectWALStreamLease
			if err := json.Unmarshal(data, &wl); err != nil {
				return ObjectMeta{Key: key}, err
			}
			return s.putNativeLease(ctx, key, ns, wl.Token, wl.FenceEpoch, wl.ExpiresAt, defaultObjectWALLeaseTTL, condition)
		}
		wl, err := decodeParquetWriterLease(ctx, data)
		if err != nil {
			return ObjectMeta{Key: key}, err
		}
		leaseCtx := ctx
		if wl.OwnerEndpoint != "" {
			leaseCtx = coord.WithLeaseOwnerEndpoint(ctx, wl.OwnerEndpoint)
		}
		return s.putNativeLease(leaseCtx, key, ns, wl.OwnerID, wl.FenceEpoch, wl.ExpiresAt, DefaultWriterLeaseTTL, condition)
	}
	if !s.isControlPlaneKey(key) {
		return s.blobs.PutConditional(ctx, key, data, condition)
	}
	if condition.IfNoneMatch && condition.IfMatch != "" {
		return ObjectMeta{Key: key}, ErrConflict
	}
	ephemeral := s.isReaderHeartbeatKey(key)
	casCond := coord.CASCondition{MustNotExist: condition.IfNoneMatch, RequireFence: s.fenceForControlKey(ctx, key), Ephemeral: ephemeral}
	if condition.IfMatch != "" {
		rev, ok := parseCoordETag(condition.IfMatch)
		if !ok {
			return ObjectMeta{Key: key}, ErrConflict
		}
		casCond.MustExist, casCond.ExpectedRevision = true, rev
	}
	storedValue, err := s.spillIfLarge(ctx, key, data)
	if err != nil {
		return ObjectMeta{Key: key}, err
	}
	var ttl time.Duration
	if ephemeral {
		ttl = readerHeartbeatCoordTTL
		if s.ephemeralControlTTL > 0 && s.ephemeralControlTTL < ttl {
			ttl = s.ephemeralControlTTL
		}
	}
	entry, err := s.coord.CompareAndSwap(ctx, coordKVKey(key), storedValue, ttl, casCond)
	if err != nil {
		if errors.Is(err, coord.ErrNotFound) && condition.IfMatch != "" {
			return ObjectMeta{Key: key}, ErrConflict
		}
		return ObjectMeta{Key: key}, translateCoordErr(err)
	}
	meta := ObjectMeta{Key: key, ETag: formatCoordETag(entry.Revision), LastModified: entry.UpdatedAt, Exists: true}
	if !ephemeral && s.archiver != nil {
		// Only a revision-named archive is discoverable by archive-only DR.
		// Never permit segment retirement on admission to the async queue.
		if _, sub, ok := s.walStreamFromKey(key); ok && sub == ingestWALCheckpointObject {
			job, valid := s.archiver.buildJob(key, data, entry.Revision, false)
			if !valid {
				return meta, &checkpointArchiveError{meta, fmt.Errorf("invalid checkpoint key %q", key)}
			}
			if err := s.archiver.writeArchive(ctx, job); err != nil {
				return meta, &checkpointArchiveError{meta, err}
			}
		} else if err := s.archiver.Enqueue(ctx, key, data, entry.Revision, false); err != nil {
			return ObjectMeta{Key: key}, err
		}
	}
	return meta, nil
}

func (s *CoordinatedObjectStore) Delete(ctx context.Context, key string) error {
	return s.DeleteConditional(ctx, key, PutCondition{})
}

func (s *CoordinatedObjectStore) DeleteConditional(ctx context.Context, key string, condition PutCondition) error {
	if err := objectContextErr(ctx); err != nil {
		return err
	}
	if !s.isControlPlaneKey(key) {
		if condition.IfNoneMatch || condition.IfMatch != "" {
			return s.blobs.DeleteConditional(ctx, key, condition)
		}
		return s.blobs.Delete(ctx, key)
	}
	if err := backend.CheckDeleteGuard(ctx, key); err != nil {
		return err
	}
	if ns, _, _, ok := s.leaseTarget(key); ok {
		cur, err := s.coord.GetLease(ctx, ns)
		if errors.Is(err, coord.ErrNotFound) {
			if condition.IfMatch != "" {
				return ErrConflict
			}
			return nil
		}
		if err != nil {
			return translateCoordErr(err)
		}
		if condition.IfMatch != "" && formatLeaseETag(cur) != condition.IfMatch {
			return ErrConflict
		}
		if cur.OwnerID != "" {
			return translateCoordErr(s.coord.ReleaseLease(ctx, ns, cur.OwnerID, cur.FenceToken, cur.FenceEpoch))
		}
		return nil
	}
	if condition.IfNoneMatch && condition.IfMatch != "" {
		return ErrConflict
	}
	casCond := coord.CASCondition{MustNotExist: condition.IfNoneMatch, RequireFence: s.fenceForControlKey(ctx, key), Ephemeral: s.isReaderHeartbeatKey(key)}
	if condition.IfMatch != "" {
		rev, ok := parseCoordETag(condition.IfMatch)
		if !ok {
			return ErrConflict
		}
		casCond.MustExist, casCond.ExpectedRevision = true, rev
	}
	var (
		deleted bool
		delRev  uint64
		err     error
	)
	if vd, ok := s.coord.(coord.VersionedDeleter); ok {
		deleted, delRev, err = vd.DeleteIfWithRev(ctx, coordKVKey(key), casCond)
	} else {
		err = s.coord.DeleteIf(ctx, coordKVKey(key), casCond)
		deleted = err == nil
		if deleted {
			if insp, ok := s.coord.(coord.Inspector); ok {
				if st, stErr := insp.Stats(ctx); stErr == nil {
					delRev = st.Revision
				}
			}
		}
	}
	if errors.Is(err, coord.ErrNotFound) && condition.IfMatch != "" {
		return ErrConflict
	}
	if err == nil && deleted && delRev > 0 && !casCond.Ephemeral && s.archiver != nil && !shouldSkipControlArchive(ctx) {
		if archErr := s.archiver.Enqueue(ctx, key, nil, delRev, true); archErr != nil && s.archiver.syncMode {
			return archErr
		}
	}
	return translateCoordErr(err)
}

func (s *CoordinatedObjectStore) DeleteBatch(ctx context.Context, keys []string) error {
	if err := objectContextErr(ctx); err != nil {
		return err
	}
	var dataKeys []string
	for _, k := range keys {
		if s.isControlPlaneKey(k) {
			if err := s.Delete(ctx, k); err != nil {
				return err
			}
		} else {
			dataKeys = append(dataKeys, k)
		}
	}
	if len(dataKeys) > 0 {
		return deleteObjectBatch(ctx, s.blobs, dataKeys)
	}
	return nil
}

// coordListPageSize caps each single coord.ListPrefix RPC page so inline 64 KiB
// control values stay well under rpc.Client's 32 MiB frame limit (256 * 64 KiB = 16 MiB).
const coordListPageSize = 256

func (s *CoordinatedObjectStore) listAllControlEntries(ctx context.Context, kvPrefix, kvAfter string) ([]coord.Entry, error) {
	var all []coord.Entry
	cursor := kvAfter
	for {
		if err := objectContextErr(ctx); err != nil {
			return nil, err
		}
		page, next, err := s.coord.ListPrefix(ctx, kvPrefix, cursor, coordListPageSize)
		if err != nil {
			return nil, translateCoordErr(err)
		}
		all = append(all, page...)
		if next == "" || len(page) == 0 || next == cursor {
			return all, nil
		}
		cursor = next
	}
}

func (s *CoordinatedObjectStore) listControlObjects(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, string, error) {
	kvAfter := ""
	if after != "" {
		kvAfter = coordKVKey(after)
	}
	var (
		entries []coord.Entry
		nextKV  string
		err     error
	)
	if limit <= 0 {
		entries, err = s.listAllControlEntries(ctx, coordKVKey(prefix), kvAfter)
	} else {
		// Paginate internally in <= coordListPageSize chunks (also cooperating with
		// rpc.Server's 16 MiB opList response cap) so callers requesting limit=1000
		// never fail with "response exceeded 33554432 bytes" over remote RPC.
		cursor := kvAfter
		for len(entries) < limit {
			if err = objectContextErr(ctx); err != nil {
				break
			}
			want := min(limit-len(entries), coordListPageSize)
			var page []coord.Entry
			var next string
			page, next, err = s.coord.ListPrefix(ctx, coordKVKey(prefix), cursor, want)
			if err != nil {
				err = translateCoordErr(err)
				break
			}
			entries = append(entries, page...)
			nextKV = next
			if next == "" || len(page) == 0 || next == cursor {
				break
			}
			cursor = next
		}
	}
	if err != nil {
		return nil, "", err
	}
	out := make([]ObjectInfo, 0, len(entries))
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Key, coordKVPrefix) {
			continue
		}
		size := int64(len(entry.Value))
		if ptr, isPtr, err := decodeBlobPointer(entry.Value); err == nil && isPtr {
			size = ptr.Size
		}
		out = append(out, ObjectInfo{Key: strings.TrimPrefix(entry.Key, coordKVPrefix), Size: size, ETag: formatCoordETag(entry.Revision), LastModified: entry.UpdatedAt})
	}
	nextKey := strings.TrimPrefix(nextKV, coordKVPrefix)
	writersRoot := path.Join(s.prefix, "wal", "writers") + "/"
	if insp, ok := s.coord.(coord.Inspector); ok && (strings.HasPrefix(prefix, writersRoot) || strings.HasPrefix(writersRoot, prefix)) {
		nsPrefix := coord.WALLeaseNamespace(s.prefix, "")
		leases, err := insp.ListLeases(ctx, nsPrefix)
		if err != nil {
			return nil, "", translateCoordErr(err)
		}
		if len(leases) > 0 {
			var synth []ObjectInfo
			for _, l := range leases {
				if sid := strings.TrimPrefix(l.Namespace, nsPrefix); sid != "" {
					if lk := path.Join(s.prefix, "wal", "writers", sid, ingestWALLeaseObject); strings.HasPrefix(lk, prefix) && (after == "" || lk > after) {
						synth = append(synth, ObjectInfo{Key: lk, ETag: formatLeaseETag(l), LastModified: l.UpdatedAt})
					}
				}
			}
			if len(synth) > 0 {
				sort.Slice(synth, func(i, j int) bool { return synth[i].Key < synth[j].Key })
				out = mergeObjectInfos(out, synth)
				if limit > 0 && len(out) > limit {
					out, nextKey = out[:limit], out[limit-1].Key
				}
			}
		}
	}
	return out, nextKey, nil
}

func (s *CoordinatedObjectStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	if err := objectContextErr(ctx); err != nil {
		return nil, err
	}
	switch s.classifyListPrefix(prefix) {
	case planeDataOnly:
		return s.blobs.List(ctx, prefix)
	case planeControlOnly:
		items, _, err := s.listControlObjects(ctx, prefix, "", 0)
		return items, err
	default:
		dataItems, err := s.blobs.List(ctx, prefix)
		if err != nil {
			return nil, err
		}
		ctrlItems, _, err := s.listControlObjects(ctx, prefix, "", 0)
		if err != nil {
			return nil, err
		}
		return mergeObjectInfos(dataItems, ctrlItems), nil
	}
}

func (s *CoordinatedObjectStore) ListPage(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, string, error) {
	if err := objectContextErr(ctx); err != nil {
		return nil, "", err
	}
	if limit <= 0 {
		items, err := s.List(ctx, prefix)
		if err != nil {
			return nil, "", err
		}
		if after != "" {
			items = items[sort.Search(len(items), func(i int) bool { return items[i].Key > after }):]
		}
		return items, "", nil
	}
	switch s.classifyListPrefix(prefix) {
	case planeDataOnly:
		return listObjectPage(ctx, s.blobs, prefix, after, limit)
	case planeControlOnly:
		return s.listControlObjects(ctx, prefix, after, limit)
	default:
		dataItems, dataNext, err := listObjectPage(ctx, s.blobs, prefix, after, limit+1)
		if err != nil {
			return nil, "", err
		}
		ctrlItems, ctrlNext, err := s.listControlObjects(ctx, prefix, after, limit+1)
		if err != nil {
			return nil, "", err
		}
		merged := mergeObjectInfos(dataItems, ctrlItems)
		hasMore := dataNext != "" || ctrlNext != "" || len(merged) > limit
		if len(merged) > limit {
			merged = merged[:limit]
		}
		next := ""
		if hasMore && len(merged) > 0 {
			next = merged[len(merged)-1].Key
		}
		return merged, next, nil
	}
}

func mergeObjectInfos(dataItems, ctrlItems []ObjectInfo) []ObjectInfo {
	if len(ctrlItems) == 0 {
		return dataItems
	}
	if len(dataItems) == 0 {
		return ctrlItems
	}
	out := make([]ObjectInfo, 0, len(dataItems)+len(ctrlItems))
	i, j := 0, 0
	for i < len(dataItems) && j < len(ctrlItems) {
		switch {
		case dataItems[i].Key < ctrlItems[j].Key:
			out = append(out, dataItems[i])
			i++
		case ctrlItems[j].Key < dataItems[i].Key:
			out = append(out, ctrlItems[j])
			j++
		default:
			out = append(out, ctrlItems[j])
			i++
			j++
		}
	}
	return append(append(out, dataItems[i:]...), ctrlItems[j:]...)
}

func (s *CoordinatedObjectStore) OpenReader(ctx context.Context, key string) (fileReader, error) {
	return s.OpenReaderWithSize(ctx, key, objectSizeHintFromContext(ctx, key))
}

func (s *CoordinatedObjectStore) OpenReaderWithSize(ctx context.Context, key string, knownSize int64) (fileReader, error) {
	if err := objectContextErr(ctx); err != nil {
		return nil, err
	}
	if !s.isControlPlaneKey(key) {
		return openFileReaderWithSize(ctx, s.blobs, key, knownSize)
	}
	data, meta, err := s.GetWithMeta(ctx, key)
	if err != nil {
		return nil, err
	}
	return &managedFileReader{ReaderAtSeeker: bytes.NewReader(data), ctx: ctx, etag: meta.ETag, close: func() error { return nil }}, nil
}

func NewCoordBlobBackupAdapter(blobs ObjectStore) engine.BlobBackupStore {
	if blobs == nil {
		return nil
	}
	return coordBlobBackupAdapter{blobs: blobs}
}

type coordBlobBackupAdapter struct{ blobs ObjectStore }

func (a coordBlobBackupAdapter) Put(ctx context.Context, k string, d []byte) error {
	return a.blobs.Put(ctx, k, d)
}
func (a coordBlobBackupAdapter) Get(ctx context.Context, k string) ([]byte, error) {
	return a.blobs.Get(ctx, k)
}
func (a coordBlobBackupAdapter) Delete(ctx context.Context, k string) error {
	return a.blobs.Delete(ctx, k)
}
func (a coordBlobBackupAdapter) List(ctx context.Context, prefix string) ([]engine.BlobBackupInfo, error) {
	items, err := a.blobs.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	out := make([]engine.BlobBackupInfo, len(items))
	for i, item := range items {
		out[i] = engine.BlobBackupInfo{Key: item.Key, Size: item.Size, LastModified: item.LastModified}
	}
	return out, nil
}

type CoordBlobGCReport struct {
	Scanned        int      `json:"scanned"`
	Referenced     int      `json:"referenced"`
	DeferredRecent int      `json:"deferred_recent"`
	Deleted        int      `json:"deleted"`
	DeletedKeys    []string `json:"deleted_keys,omitempty"`
}

// A malformed pointer can hide an in-use blob. Complete the reference scan
// before beginning retirement, even for a dry run.
func collectCoordBlobRefs(entries []coord.Entry, referenced map[string]struct{}) error {
	for _, entry := range entries {
		ptr, isPtr, err := decodeBlobPointer(entry.Value)
		if err != nil {
			return fmt.Errorf("coord blob gc: invalid pointer at %q: %w", entry.Key, err)
		}
		if isPtr && referenced != nil {
			referenced[ptr.BlobKey] = struct{}{}
		}
	}
	return nil
}

func decodeCoordSnapshotAt(key string, raw []byte) (engine.DecodedSnapshot, error) {
	decoded, err := engine.DecodeSnapshot(raw)
	if err != nil {
		return engine.DecodedSnapshot{}, err
	}
	if rev, ok := parseS3CoordSnapshotRev(path.Base(key)); !ok || rev != decoded.Revision {
		return engine.DecodedSnapshot{}, fmt.Errorf("snapshot %q does not match revision %d", key, decoded.Revision)
	}
	return decoded, nil
}

func (s *CoordinatedObjectStore) CleanupCoordBlobs(ctx context.Context, minAge time.Duration, dryRun bool) (CoordBlobGCReport, error) {
	var report CoordBlobGCReport
	if err := objectContextErr(ctx); err != nil {
		return report, err
	}
	if minAge < 0 {
		return report, fmt.Errorf("%w: negative coordinator GC grace period", ErrInvalidArgument)
	}
	checkLease := func() error { return ctx.Err() }
	// Serialize coordinator blob/archive GC across multi-writer fleets with a
	// dedicated coordinator singleton lease so concurrent pods never clobber
	// coord/blob-gc-candidates.json or double-scan snapshots.
	if !dryRun && s.coord != nil {
		// AcquireLease by the same owner renews the existing token.
		if !s.gcMu.TryLock() {
			return report, nil
		}
		defer s.gcMu.Unlock()
		gcNS := coord.CoordMaintenanceLeaseNamespace(s.prefix, "coord-blob-gc")
		ownerID := s.gcOwnerID
		if ownerID == "" {
			ownerID = "coord-gc"
		}
		const leaseTTL = 2 * time.Minute
		renewAt := time.Now().Add(leaseTTL / 2)
		gcLease, err := s.coord.AcquireLease(ctx, gcNS, ownerID, leaseTTL)
		if err != nil {
			if errors.Is(err, coord.ErrLeaseHeld) {
				return report, nil
			}
			return report, translateCoordErr(err)
		}
		checkLease = func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if time.Now().Before(renewAt) {
				return nil
			}
			renewAt = time.Now().Add(leaseTTL / 2)
			_, err := s.coord.RenewLease(ctx, gcNS, ownerID, gcLease.FenceToken, gcLease.FenceEpoch, leaseTTL)
			return translateCoordErr(err)
		}
		defer func() {
			relCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = s.coord.ReleaseLease(relCtx, gcNS, ownerID, gcLease.FenceToken, gcLease.FenceEpoch)
		}()
	}

	blobInfos, err := s.blobs.List(ctx, path.Join(s.prefix, "coord", "blobs")+"/")
	if err != nil {
		return report, err
	}
	walItems, err := s.blobs.List(ctx, path.Join(s.prefix, "wal", "writers")+"/")
	if err != nil {
		return report, err
	}
	var walCkptBlobs []ObjectInfo
	walCkptArchivesByStream := make(map[string][]archiveMember)
	walWritersPrefix := path.Join(s.prefix, "wal", "writers") + "/"
	for _, info := range walItems {
		rel := strings.TrimPrefix(info.Key, walWritersPrefix)
		streamID, sub, ok := strings.Cut(rel, "/")
		if !ok || streamID == "" || !strings.HasPrefix(sub, "checkpoints/") {
			continue
		}
		base := strings.TrimPrefix(sub, "checkpoints/")
		if rev, del, parsed := parseWALCheckpointArchive(base); parsed {
			walCkptArchivesByStream[streamID] = append(walCkptArchivesByStream[streamID], archiveMember{info, rev, del})
		} else if isWALCheckpointSpill(base) {
			walCkptBlobs = append(walCkptBlobs, info)
		}
	}
	rootArchivePrefix := path.Join(s.prefix, controlArchivesDirName, rootControlArchivesSubdir) + "/"
	rootArchiveItems, err := s.blobs.List(ctx, rootArchivePrefix)
	if err != nil {
		return report, err
	}
	bundleArchivePrefix := path.Join(s.prefix, controlArchivesDirName, controlArchiveBundlesSubdir) + "/"
	bundleArchiveItems, err := s.blobs.List(ctx, bundleArchivePrefix)
	if err != nil {
		return report, err
	}
	if len(blobInfos) == 0 && len(walCkptBlobs) == 0 && len(walCkptArchivesByStream) == 0 && len(rootArchiveItems) == 0 && len(bundleArchiveItems) == 0 {
		return report, nil
	}

	referenced := make(map[string]struct{})
	liveEntries, err := s.listAllControlEntries(ctx, coordKVPrefix, "")
	if err != nil {
		return report, err
	}
	if err := collectCoordBlobRefs(liveEntries, referenced); err != nil {
		return report, err
	}
	snapItems, err := s.blobs.List(ctx, engine.S3SnapshotPrefix(s.prefix))
	if err != nil {
		return report, fmt.Errorf("coord blob gc: list coordinator snapshots: %w", err)
	}
	var latestSnapRev uint64
	for _, snap := range directArchiveChildren(snapItems, engine.S3SnapshotPrefix(s.prefix)) {
		if !strings.HasSuffix(path.Base(snap.Key), ".snap.gz") {
			continue
		}
		raw, err := s.blobs.Get(ctx, snap.Key)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return report, fmt.Errorf("coord blob gc: read coordinator snapshot %q: %w", snap.Key, err)
		}
		decoded, err := decodeCoordSnapshotAt(snap.Key, raw)
		if err != nil {
			return report, fmt.Errorf("coord blob gc: decode coordinator snapshot %q: %w", snap.Key, err)
		}
		if err := collectCoordBlobRefs(decoded.Entries, referenced); err != nil {
			return report, err
		}
		latestSnapRev = max(latestSnapRev, decoded.Revision)
	}

	now := time.Now().UTC()
	candKey := path.Join(s.prefix, "coord", "blob-gc-candidates.json")
	candidates := make(map[string]time.Time)
	var candMeta ObjectMeta
	if minAge > 0 {
		raw, meta, err := s.blobs.GetWithMeta(ctx, candKey)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return report, fmt.Errorf("coord blob gc: read retirement times: %w", err)
		}
		if err == nil {
			candMeta = meta
			if err := json.Unmarshal(raw, &candidates); err != nil {
				// A partially decoded map is not evidence of a grace period.
				// Restart all clocks and replace the damaged record together.
				candidates = nil
			}
		}
	}
	nextCandidates := make(map[string]time.Time)

	// First plan the sweep without changing durable state. This also keeps
	// the dry-run and applying paths on the same retention decisions.
	var plan []string
	retire := func(info ObjectInfo) bool {
		if _, ok := referenced[info.Key]; ok {
			report.Referenced++
			return false
		}
		if minAge > 0 {
			first := candidates[info.Key]
			if first.IsZero() || first.After(now) || info.LastModified.After(first) {
				first = now
			}
			if now.Sub(first) < minAge || gcObjectWithinGracePeriod(info.LastModified, now, minAge) {
				nextCandidates[info.Key] = first
				report.DeferredRecent++
				return false
			}
		}
		plan = append(plan, info.Key)
		return true
	}
	for _, objects := range [][]ObjectInfo{blobInfos, walCkptBlobs} {
		report.Scanned += len(objects)
		for _, info := range objects {
			if err := ctx.Err(); err != nil {
				return report, err
			}
			retire(info)
		}
	}
	for _, items := range walCkptArchivesByStream {
		planArchiveGroup(items, latestSnapRev, &report, retire)
	}

	rootGroups := make(map[string][]archiveMember)
	for _, info := range rootArchiveItems {
		dir, name, ok := strings.Cut(strings.TrimPrefix(info.Key, rootArchivePrefix), "/")
		if !ok || dir == "" {
			continue
		}
		if rev, del, valid := parseControlArchiveName(name); valid {
			rootGroups[dir] = append(rootGroups[dir], archiveMember{info, rev, del})
		}
	}
	for _, items := range rootGroups {
		planArchiveGroup(items, latestSnapRev, &report, retire)
	}

	report.Scanned += len(bundleArchiveItems)
	for _, info := range bundleArchiveItems {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		maxRev, ok := parseControlArchiveBundleMaxRev(strings.TrimPrefix(info.Key, bundleArchivePrefix))
		if !ok || maxRev > latestSnapRev {
			report.Referenced++
			continue
		}
		// Read each eligible bundle once, only after its grace period.
		if !retire(info) {
			continue
		}
		raw, err := s.blobs.Get(ctx, info.Key)
		if errors.Is(err, ErrNotFound) {
			plan = plan[:len(plan)-1]
			continue
		}
		if err == nil {
			_, err = decodeNamedControlBundle(raw, maxRev)
		}
		if err != nil {
			return report, fmt.Errorf("coord blob gc: verify bundle %q: %w", info.Key, err)
		}
	}
	if err := checkLease(); err != nil {
		return report, err
	}
	if dryRun {
		report.DeletedKeys = plan
		report.Deleted = len(plan)
		return report, nil
	}
	if minAge > 0 && (candMeta.Exists || len(nextCandidates) != 0) {
		if err := s.saveRetirementTimes(ctx, candKey, candMeta, nextCandidates); err != nil {
			return report, fmt.Errorf("coord blob gc: save retirement times: %w", err)
		}
	}
	// If interrupted after the marker update, surviving objects must earn
	// their grace period again. A prefix never removes a tombstone first.
	for _, key := range plan {
		if err := checkLease(); err != nil {
			return report, err
		}
		if err := s.blobs.Delete(ctx, key); err != nil && !errors.Is(err, ErrNotFound) {
			return report, err
		}
		report.Deleted++
		report.DeletedKeys = plan[:report.Deleted]
	}
	return report, nil
}

func (s *TenantStore) CleanupCoordBlobs(ctx context.Context, minAge time.Duration, dryRun bool) (CoordBlobGCReport, error) {
	if cs := FindCoordinatedObjectStore(s.Objects); cs != nil {
		return cs.CleanupCoordBlobs(ctx, minAge, dryRun)
	}
	return CoordBlobGCReport{}, nil
}
