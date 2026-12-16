package storage

import (
	"context"
	"hash/maphash"
	"slices"
	"strings"
	"time"
)

// A complete listing or the open interval before the next ordered key
// can prove absence under an exclusive writer. Keep this separate from
// ordinary List caching: it cannot enumerate objects or supply metadata.
const (
	// One page per probe window. Stop before a 32 KiB filter would
	// exceed roughly 2.4% false positives at four hashes per key.
	receiptDirectoryPage     = 1000
	receiptDirectoryMaxPages = 32
	receiptDirectoryBytes    = 32 << 10
	maxReceiptDirectories    = 64
)

type receiptDirectory struct {
	// The first source page also covers failure keys if it passes their
	// whole range. Any observed failure or uncertain mutation voids this
	// observation, including one racing the initial listing.
	noFailuresSince time.Time
	failuresScanned bool
	expiredProbes   int
	nextFailureScan time.Time
	through         string
	gaps            [maxReceiptGaps]receiptGap
	seeks           int
	lastBatchPrefix uint64
	tailOnly        bool
	occupied        int
	fence           writerFenceRef
	lastUsed        time.Time
	retryAt         time.Time
	ready           bool
	loading         bool
	after           string
	pages           int
	// A Bloom filter is monotone even for DELETE, uncertain writes and
	// overlapping completions. Collisions only cause normal per-key probes.
	bits [receiptDirectoryBytes / 8]uint64
}

func (d *receiptDirectory) record(hash uint64, add bool) bool {
	lo, step := uint32(hash), uint32(hash>>32)|1
	for range 4 {
		word := &d.bits[(lo>>6)%uint32(len(d.bits))]
		mask := uint64(1) << (lo & 63)
		if *word&mask == 0 {
			if !add {
				return false
			}
			d.occupied++
			*word |= mask
		}
		lo += step
	}
	return true
}

func receiptDirectoryKey(prefix, key string) bool {
	name, ok := strings.CutPrefix(key, prefix)
	return ok && (strings.HasPrefix(name, "batches/") || strings.HasPrefix(name, "idempotency/"))
}

func (s *WriterObjectCache) receiptDirectoryBytesLocked() int64 {
	return int64(len(s.receiptDirs)) * (receiptDirectoryCharge)
}

func (s *WriterObjectCache) noteReceiptLocked(key string) {
	if len(s.receiptDirs) == 0 || !strings.Contains(key, "/ingest/") {
		return
	}
	for _, prefix := range writerObjectListPrefixes(key) {
		if d := s.receiptDirs[prefix]; d != nil {
			d.observe(s.seed, prefix, key)
		}
	}
}

func (d *receiptDirectory) observe(seed maphash.Seed, prefix, key string) {
	if receiptDirectoryKey(prefix, key) {
		d.record(maphash.String(seed, key), true)
	} else if strings.HasPrefix(key, prefix+"attempt-failures/") {
		d.noFailuresSince = time.Time{}
	}
}

func (s *TenantStore) receiptWriter(ctx context.Context, tenantID string) (*WriterObjectCache, writerFenceRef) {
	bound, ok := s.writerFenceFromContext(ctx, tenantID)
	if !ok || bound.fence.token == "" || s.coordStore() != nil || ctx.Err() != nil {
		return nil, writerFenceRef{}
	}
	lease, _, ok := s.getCachedWriterLease(tenantID)
	if !ok || !writerLeaseMatchesFence(lease, bound.fence) {
		return nil, writerFenceRef{}
	}
	return FindWriterObjectCache(s.Objects), bound.fence
}

// Batch and alias keys, including legacy layouts, share the same source.
// A single complete page normally covers both. For longer histories use
// at most one page per window and probe uncovered keys individually.
func (s *TenantStore) prepareReceiptDirectory(ctx context.Context, tenantID string, request IngestRequest) {
	cache, fence := s.receiptWriter(ctx, tenantID)
	if cache == nil || cache.maxKeys == 0 {
		return
	}
	prefix := s.receiptSourcePrefix(tenantID, request.Source)
	d, seek := cache.beginReceiptDirectory(prefix, fence, request.BatchID, func() []ingestRecordLookupCandidate {
		return s.ingestReceiptCandidates(tenantID, request)
	})
	if d == nil {
		return
	}
	after, limit := d.after, receiptDirectoryPage
	if seek != "" {
		after, limit = seek, 1
	}
	items, next, err := listProofPage(ctx, s.Objects, prefix, after, limit)
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.receiptDirs[prefix] != d {
		return
	}
	d.loading = false
	if err != nil || ctx.Err() != nil {
		d.retryAt = time.Now().Add(time.Minute)
		return
	}
	d.pages++
	if seek != "" {
		d.rememberReceiptGap(prefix, seek, items, next)
		return
	}
	for _, item := range items {
		if item.Key <= d.after || !strings.HasPrefix(item.Key, prefix) || len(item.Key) > maxReceiptGapKey {
			d.pages = receiptDirectoryMaxPages
			return
		}
		d.after = item.Key
		d.observe(cache.seed, prefix, item.Key)
	}
	if next == "" {
		// Exactly full pages need an explicit end probe. Some compatible
		// stores omit the cursor at the page boundary.
		d.ready = len(items) < receiptDirectoryPage
	} else if len(items) == 0 || next != d.after {
		d.pages = receiptDirectoryMaxPages
		return
	}
	// Only certify a partial prefix once another ordered page has
	// confirmed the cursor. A provider ignoring StartAfter cannot do so.
	d.through = after
	// Never walk page after page of attempts, dead letters or collectors.
	// These strict lower bounds precede every legacy and current receipt in
	// their range. Only those two ranges may use the completed proof.
	if !d.ready && d.after != "" && d.after < prefix+"idempotency/" {
		if d.after < prefix+"batches/" {
			d.noFailuresSince = time.Time{}
			d.after = prefix + "batches/"
		} else if !strings.HasPrefix(d.after, prefix+"batches/") {
			d.after = prefix + "idempotency/"
		}
	}
	d.failuresScanned = d.ready || d.through >= prefix+"batches/"
}

// Charge directories, including range keys, against both the ordinary
// cache and a smaller allowance of 1/32 of the configured byte budget.
func (s *WriterObjectCache) beginReceiptDirectory(prefix string, fence writerFenceRef, batchID string, candidates func() []ingestRecordLookupCandidate) (*receiptDirectory, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if d := s.receiptDirs[prefix]; d != nil {
		if d.fence == fence {
			d.lastUsed = now
			if d.loading || now.Before(d.retryAt) {
				return nil, ""
			}
			if d.occupied >= receiptDirectoryBytes*4 {
				d.restartReceiptTail()
			}
			if d.ready || d.pages >= receiptDirectoryMaxPages || (d.tailOnly && d.seeks >= len(d.gaps)) {
				return nil, ""
			}
			// A seek into a random stream rarely serves the next key. Use
			// prefix locality to choose LIST size, never as evidence of absence.
			sample := maphash.String(s.seed, batchID[:(len(batchID)+1)/2]) | 1
			nearby := sample == d.lastBatchPrefix
			d.lastBatchPrefix = sample
			var seek string
			// A cursor at a directory boundary skipped unrelated keys.
			// Read the first page there before deciding this history is large.
			if d.tailOnly || (d.pages >= 2 && !strings.HasSuffix(d.after, "/")) {
				// Pause the broad scan while the proven ranges cover this stream.
				key := d.uncoveredReceiptKey(candidates())
				if key == "" {
					return nil, ""
				}
				if (nearby || d.tailOnly) && d.seeks < len(d.gaps) {
					seek = strings.TrimSuffix(key, ".parquet")
					d.seeks++
				}
			}
			d.loading = true
			return d, seek
		}
		delete(s.receiptDirs, prefix)
	}
	limit := int64(maxReceiptDirectories)
	if s.maxBytes > 0 {
		limit = min(limit, s.maxBytes/32/receiptDirectoryCharge)
	}
	if limit == 0 {
		return nil, ""
	}
	// One-shot sources need no LIST and must not evict a hot directory.
	// A hash collision here can only admit a full inventory a little early.
	hash := maphash.String(s.seed, prefix) | 1
	i := slices.Index(s.recentSources[:], hash)
	if i < 0 {
		s.recentSources[s.recentNext] = hash
		s.recentNext = (s.recentNext + 1) % len(s.recentSources)
		return nil, ""
	}
	s.recentSources[i] = 0
	if int64(len(s.receiptDirs)) >= limit {
		var oldest string
		for key, d := range s.receiptDirs {
			if oldest == "" || d.lastUsed.Before(s.receiptDirs[oldest].lastUsed) {
				oldest = key
			}
		}
		delete(s.receiptDirs, oldest)
	}
	if s.receiptDirs == nil {
		s.receiptDirs = make(map[string]*receiptDirectory)
	}
	d := &receiptDirectory{fence: fence, lastUsed: now, loading: true, noFailuresSince: now}
	s.receiptDirs[prefix] = d
	s.evictObjectsLocked()
	s.evictListsLocked()
	return d, ""
}

func (s *TenantStore) filterIngestReceiptCandidates(ctx context.Context, tenantID string, request IngestRequest, candidates []ingestRecordLookupCandidate) []ingestRecordLookupCandidate {
	cache, fence := s.receiptWriter(ctx, tenantID)
	if cache == nil {
		return candidates
	}
	prefix := s.receiptSourcePrefix(tenantID, request.Source)
	cache.mu.Lock()
	defer cache.mu.Unlock()
	d := cache.receiptDirs[prefix]
	keep := candidates[:0]
	for _, c := range candidates {
		if d != nil && d.fence == fence && receiptDirectoryKey(prefix, c.key) &&
			d.covers(c.key) && !d.record(maphash.String(cache.seed, c.key), false) {
			continue
		}
		keep = append(keep, c)
	}
	return keep
}
