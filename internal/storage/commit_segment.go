package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/codec"
)

const (
	commitSegmentCodecParquet           = "commit-segment-arrow-parquet-v1"
	commitSegmentTargetCount            = 64
	defaultCommitSegmentLoadConcurrency = 8
)

type storedCommitSegment struct {
	LayoutVersion int       `json:"layout_version,omitempty"`
	Kind          string    `json:"kind"`
	Codec         string    `json:"codec"`
	TenantID      string    `json:"tenant_id"`
	FirstVersion  int64     `json:"first_version"`
	LastVersion   int64     `json:"last_version"`
	Count         int       `json:"count"`
	ContentHash   string    `json:"content_hash"`
	PayloadBytes  int       `json:"payload_bytes"`
	CreatedAt     time.Time `json:"created_at"`
}

type commitSegmentItem struct {
	Key    string       `json:"key"`
	Commit graph.Commit `json:"commit"`
}

type commitSegmentObject struct {
	Ref   CommitSegmentRef
	Items []commitSegmentItem
}

type preparedCommitSegment struct {
	ref  CommitSegmentRef
	data []byte
}

func manifestCommitTailLength(manifest Manifest) int {
	total := len(manifest.CommitKeys)
	for _, segment := range manifest.CommitSegments {
		total += segment.Count
	}
	return total
}

func ManifestCommitTailLength(manifest Manifest) int {
	return manifestCommitTailLength(manifest)
}

func (s *TenantStore) segmentCommitTailIfNeeded(
	ctx context.Context,
	tenantID string,
	manifest *Manifest,
	tail *commitTailCache,
) error {
	if len(manifest.CommitKeys) < commitSegmentTargetCount {
		return nil
	}
	var (
		ref CommitSegmentRef
		err error
	)
	if tail != nil && tail.matches(manifest.CommitKeys) {
		ref, err = s.putNormalizedCommitSegment(
			ctx, tenantID, tail.items,
		)
	} else {
		ref, err = s.putCommitSegmentFromKeys(
			ctx, tenantID, manifest.CommitKeys,
		)
	}
	if err != nil {
		return err
	}
	manifest.CommitSegments = append(append([]CommitSegmentRef(nil), manifest.CommitSegments...), ref)
	manifest.CommitKeys = nil
	if tail != nil {
		*tail = emptyCommitTailCache()
	}
	return nil
}

func (s *TenantStore) putCommitSegmentFromKeys(ctx context.Context, tenantID string, keys []string) (CommitSegmentRef, error) {
	items := make([]commitSegmentItem, 0, len(keys))
	for _, key := range keys {
		commit, err := s.loadTenantCommit(ctx, tenantID, key)
		if err != nil {
			return CommitSegmentRef{}, err
		}
		items = append(items, commitSegmentItem{Key: key, Commit: commit})
	}
	return s.putCommitSegment(ctx, tenantID, items)
}

func (s *TenantStore) putCommitSegment(ctx context.Context, tenantID string, items []commitSegmentItem) (CommitSegmentRef, error) {
	return s.putCommitSegmentWithNormalization(
		ctx, tenantID, items, true,
	)
}

func (s *TenantStore) putNormalizedCommitSegment(
	ctx context.Context,
	tenantID string,
	items []commitSegmentItem,
) (CommitSegmentRef, error) {
	return s.putCommitSegmentWithNormalization(
		ctx, tenantID, items, false,
	)
}

func (s *TenantStore) putCommitSegmentWithNormalization(
	ctx context.Context,
	tenantID string,
	items []commitSegmentItem,
	normalize bool,
) (CommitSegmentRef, error) {
	prepared, err := s.prepareCommitSegment(ctx, tenantID, items, normalize)
	if err != nil {
		return CommitSegmentRef{}, err
	}
	return s.putPreparedCommitSegment(ctx, tenantID, prepared)
}

func (s *TenantStore) prepareCommitSegment(
	ctx context.Context,
	tenantID string,
	items []commitSegmentItem,
	normalize bool,
) (preparedCommitSegment, error) {
	if err := validateCommitSegmentVersions(items); err != nil {
		return preparedCommitSegment{}, err
	}
	hash, err := commitSegmentPayloadHash(items)
	if err != nil {
		return preparedCommitSegment{}, err
	}
	first, last := items[0].Commit.Version, items[len(items)-1].Commit.Version
	key := s.commitSegmentKey(tenantID, first, last, hash)
	compact := s.s3IngestOptimizations && !hasExplicitMutationTime(ctx)
	data, err := encodeParquetCommitSegment(ctx, tenantID, items, normalize, compact)
	if err != nil {
		return preparedCommitSegment{}, err
	}
	return preparedCommitSegment{
		ref: CommitSegmentRef{
			Key: key, Codec: commitSegmentCodecParquet, FirstVersion: first,
			LastVersion: last, Count: len(items), ContentHash: hash,
			Size: int64(len(data)),
		},
		data: data,
	}, nil
}

func (s *TenantStore) putPreparedCommitSegment(
	ctx context.Context,
	tenantID string,
	prepared preparedCommitSegment,
) (CommitSegmentRef, error) {
	ref := prepared.ref
	if ref.Key == "" || len(prepared.data) == 0 {
		return CommitSegmentRef{}, fmt.Errorf("empty prepared commit segment")
	}
	createCtx := ctx
	if s.s3IngestOptimizations {
		createCtx = s.retryFencedCreate(ctx, tenantID, ref.Key)
	}
	if _, err := s.Objects.PutConditional(createCtx, ref.Key, prepared.data, PutCondition{IfNoneMatch: true}); err != nil {
		if !errors.Is(err, ErrConflict) {
			return CommitSegmentRef{}, err
		}
		// A retry after a binary or encoding change may find the same
		// immutable payload with a different physical size. Verify the full
		// logical identity and publish the size of the object that actually won.
		existing, size, loadErr := s.loadSizedCommitSegment(ctx, tenantID, ref)
		if loadErr != nil || len(existing) != ref.Count {
			return CommitSegmentRef{}, err
		}
		ref.Size = size
	}
	return ref, nil
}

func (s *TenantStore) loadCommitSegment(ctx context.Context, tenantID string, ref CommitSegmentRef) ([]commitSegmentItem, error) {
	items, _, err := s.loadSizedCommitSegment(ctx, tenantID, ref)
	return items, err
}

func (s *TenantStore) loadSizedCommitSegment(ctx context.Context, tenantID string, ref CommitSegmentRef) ([]commitSegmentItem, int64, error) {
	if err := s.validateTenantObjectKey(tenantID, ref.Key); err != nil {
		return nil, 0, err
	}
	data, err := s.Objects.Get(withObjectSizeHint(ctx, ref.Key, ref.Size), ref.Key)
	if err != nil {
		return nil, 0, err
	}
	_, items, err := decodeCommitSegmentObject(ctx, data, tenantID, ref, s)
	return items, int64(len(data)), err
}

func (s *TenantStore) loadCommitSegmentObjects(
	ctx context.Context,
	tenantID string,
	referenced map[string]struct{},
	afterVersion int64,
) ([]commitSegmentObject, []string, error) {
	out := make([]commitSegmentObject, 0)
	invalid := []string{}
	err := scanObjectPrefixFresh(
		ctx,
		s.Objects,
		s.commitSegmentPrefix(tenantID),
		func(objects []ObjectInfo) error {
			for _, object := range objects {
				if _, ok := referenced[object.Key]; ok || !directObjectChild(s.commitSegmentPrefix(tenantID), object.Key) {
					continue
				}
				first, last, ok := commitSegmentIdentityFromKey(object.Key)
				if !ok || first <= 0 {
					invalid = append(invalid, object.Key)
					continue
				}
				if afterVersion > 0 && last <= afterVersion {
					continue
				}
				data, err := s.Objects.Get(ctx, object.Key)
				if errors.Is(err, ErrNotFound) {
					continue
				}
				if err != nil {
					return err
				}
				segment, items, err := decodeCommitSegmentObject(
					ctx,
					data,
					tenantID,
					CommitSegmentRef{Key: object.Key},
					s,
				)
				if err != nil {
					invalid = append(invalid, object.Key)
					continue
				}
				out = append(out, commitSegmentObject{
					Ref:   commitSegmentRefFromObject(object.Key, segment),
					Items: items,
				})
			}
			return nil
		},
	)
	if err != nil {
		return nil, nil, err
	}
	sortCommitSegmentObjects(out)
	sort.Strings(invalid)
	return out, invalid, nil
}

func decodeCommitSegmentObject(ctx context.Context, data []byte, tenantID string, ref CommitSegmentRef, store *TenantStore) (storedCommitSegment, []commitSegmentItem, error) {
	if !isParquetBytes(data) {
		return storedCommitSegment{}, nil, fmt.Errorf("unsupported commit segment object: only parquet segments are readable")
	}
	segment, items, err := decodeParquetCommitSegmentObject(ctx, data, tenantID, ref)
	if err != nil {
		return storedCommitSegment{}, nil, err
	}
	return validateCommitSegmentObject(segment, items, tenantID, ref, store, true)
}

func validateCommitSegmentObject(object storedCommitSegment, items []commitSegmentItem, tenantID string, ref CommitSegmentRef, store *TenantStore, hashVerified bool) (storedCommitSegment, []commitSegmentItem, error) {
	if _, err := codec.ReadableLayoutVersion("commit segment", object.LayoutVersion); err != nil {
		return storedCommitSegment{}, nil, err
	}
	if object.Kind != "commit-segment" {
		return storedCommitSegment{}, nil, fmt.Errorf("unsupported commit segment object")
	}
	if object.Codec != commitSegmentCodecParquet {
		return storedCommitSegment{}, nil, fmt.Errorf("unsupported commit segment object")
	}
	if object.TenantID != tenantID {
		return storedCommitSegment{}, nil, fmt.Errorf("commit segment tenant mismatch: key tenant %q contains tenant %q", tenantID, object.TenantID)
	}
	if ref.Codec != "" && ref.Codec != object.Codec {
		return storedCommitSegment{}, nil, fmt.Errorf("commit segment codec mismatch")
	}
	if hashVerified {
		if object.ContentHash == "" || (ref.ContentHash != "" && ref.ContentHash != object.ContentHash) {
			return storedCommitSegment{}, nil, fmt.Errorf("commit segment content hash mismatch")
		}
	} else {
		hash, err := commitSegmentPayloadHash(items)
		if err != nil {
			return storedCommitSegment{}, nil, err
		}
		if object.ContentHash == "" || object.ContentHash != hash || (ref.ContentHash != "" && ref.ContentHash != hash) {
			return storedCommitSegment{}, nil, fmt.Errorf("commit segment content hash mismatch")
		}
	}
	if object.Count != len(items) || (ref.Count > 0 && ref.Count != len(items)) {
		return storedCommitSegment{}, nil, fmt.Errorf("commit segment count mismatch")
	}
	if err := validateCommitSegmentVersions(items); err != nil {
		return storedCommitSegment{}, nil, err
	}
	if first, last, ok := commitSegmentIdentityFromKey(ref.Key); ok && (first != object.FirstVersion || last != object.LastVersion) {
		return storedCommitSegment{}, nil, fmt.Errorf("commit segment key %q does not match its version range", ref.Key)
	}
	if object.FirstVersion != items[0].Commit.Version || object.LastVersion != items[len(items)-1].Commit.Version {
		return storedCommitSegment{}, nil, fmt.Errorf("commit segment version range mismatch")
	}
	if ref.FirstVersion > 0 && ref.FirstVersion != object.FirstVersion {
		return storedCommitSegment{}, nil, fmt.Errorf("commit segment first version mismatch")
	}
	if ref.LastVersion > 0 && ref.LastVersion != object.LastVersion {
		return storedCommitSegment{}, nil, fmt.Errorf("commit segment last version mismatch")
	}
	for _, item := range items {
		if store != nil {
			if err := store.validateTenantObjectKey(tenantID, item.Key); err != nil {
				return storedCommitSegment{}, nil, err
			}
		}
		if item.Commit.TenantID != tenantID {
			return storedCommitSegment{}, nil, errTenantCommitMismatch(tenantID, item.Key, item.Commit.TenantID)
		}
		if err := validateCommitObjectIdentity(item.Key, item.Commit); err != nil {
			return storedCommitSegment{}, nil, err
		}
	}
	return object, items, nil
}

// A segment can overlap a compacted base. Within the segment itself
// versions still form a single positive, contiguous interval.
func validateCommitSegmentVersions(items []commitSegmentItem) error {
	if len(items) == 0 {
		return fmt.Errorf("empty commit segment")
	}
	for i := range items {
		v := items[i].Commit.Version
		if v <= 0 || i > 0 && v-1 != items[i-1].Commit.Version {
			return fmt.Errorf("invalid commit segment version %d at position %d", v, i)
		}
	}
	return nil
}

// IDs alone cannot establish that a loose object and a segment carry the
// same mutations. Compare the canonical payload only for actual duplicates.
// This intentionally excludes optional Parquet-only read hints.
func sameRetainedCommit(a, b graph.Commit) bool {
	if a.Version != b.Version || a.ID != b.ID || a.TenantID != b.TenantID {
		return false
	}
	left, err := codec.CommitPayloadJSON(a)
	if err != nil {
		return false
	}
	right, err := codec.CommitPayloadJSON(b)
	return err == nil && bytes.Equal(left, right)
}

func commitSegmentPayloadHash(items []commitSegmentItem) (string, error) {
	h := sha256.New()
	enc := json.NewEncoder(h)
	for _, item := range items {
		item.Commit.LayoutVersion = CurrentObjectLayoutVersion
		item.Commit.CreatedAt = item.Commit.CreatedAt.UTC()
		item.Commit.Mutations = codec.MutationTimesUTC(item.Commit.Mutations)
		if err := enc.Encode(item); err != nil {
			return "", err
		}
	}
	var sum [sha256.Size]byte
	return hex.EncodeToString(h.Sum(sum[:0])), nil
}

func commitSegmentsEqual(left []CommitSegmentRef, right []CommitSegmentRef) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		a, b := left[i], right[i]
		a.Size, b.Size = 0, 0
		if a != b {
			return false
		}
	}
	return true
}

func commitSegmentRefFromObject(key string, object storedCommitSegment) CommitSegmentRef {
	return CommitSegmentRef{
		Key:          key,
		Codec:        object.Codec,
		FirstVersion: object.FirstVersion,
		LastVersion:  object.LastVersion,
		Count:        object.Count,
		ContentHash:  object.ContentHash,
	}
}

func sortCommitSegmentObjects(items []commitSegmentObject) {
	sort.Slice(items, func(i, j int) bool {
		if items[i].Ref.FirstVersion == items[j].Ref.FirstVersion {
			return items[i].Ref.Key < items[j].Ref.Key
		}
		return items[i].Ref.FirstVersion < items[j].Ref.FirstVersion
	})
}

func (s *TenantStore) commitSegmentLoadConcurrency() int {
	if s.SegmentLoadConcurrency <= 0 {
		return defaultCommitSegmentLoadConcurrency
	}
	return s.SegmentLoadConcurrency
}
