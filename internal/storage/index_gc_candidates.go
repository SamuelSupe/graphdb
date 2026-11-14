package storage

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	maxIndexGCCandidates          = 163840
	maxIndexGCCandidatesPerTenant = 20480
	maxIndexGCCandidateBytes      = 320 << 20
	indexGCCandidateBatchSize     = 128
)

// Candidates are bounded, process-local hints, never deletion authorization.
// Overflow/restart only loses an optimization: the ordinary index sweep still
// finds these objects. No per-object tasks or persistent small files are made.
type indexGCCandidateQueue struct {
	mu      sync.Mutex
	wake    chan struct{}
	tenants map[string]*indexGCTenantQueue
	count   int
	bytes   int
	serial  uint64
	dropped uint64
}

func (q *indexGCCandidateQueue) initLocked() {
	if q.wake == nil {
		q.wake = make(chan struct{}, 1)
		q.tenants = make(map[string]*indexGCTenantQueue)
	}
}

func (s *TenantStore) indexCandidateGCEnabled(ctx context.Context) bool {
	files := s.localFileStore()
	return files != nil && !s.ReplicationMode && !IsReplicatedContext(ctx) && !files.replicatedWrites.Load()
}

// enqueueObsoleteIndexObjects is called only after the mutable catalog CAS
// succeeds. Use complete physical keys: one pack may serve several logical
// shards, and an untouched old-version object may remain in the new catalog.
func (s *TenantStore) enqueueObsoleteIndexObjects(ctx context.Context, tenant string, previous, current IndexCatalog) {
	if !s.indexCandidateGCEnabled(ctx) || ValidateTenantID(tenant) != nil {
		return
	}
	// Heartbeats usually replace only one page and a few field shards. First
	// collect changes within corresponding logical specs, then remove every
	// still-referenced physical key. This avoids a full-catalog keep map on
	// every foreground publication, including large catalogs of cold pages.
	candidates := make(map[string]struct{})
	var omitted uint64
	collect := func(old, next []IndexObject) {
		for i, object := range old {
			if i < len(next) && object.Key == next[i].Key {
				continue
			}
			version, ok := s.parquetVersionFromKey(tenant, object.Key)
			if !ok || version > current.Version || !strings.HasSuffix(object.Key, ".parquet") {
				continue
			}
			if _, duplicate := candidates[object.Key]; duplicate {
				continue
			}
			if len(candidates) >= maxIndexGCCandidatesPerTenant {
				omitted++
				continue
			}
			candidates[object.Key] = struct{}{}
		}
	}
	for i, spec := range previous.EntityPages {
		var next []IndexObject
		if i < len(current.EntityPages) && current.EntityPages[i].Shard == spec.Shard {
			next = current.EntityPages[i].Objects
		} else {
			// Published catalogs sort entity specs by shard. A malformed or
			// legacy unsorted catalog only yields extra hints; the complete
			// physical-reference pass below still prevents false retirement.
			j := sort.Search(len(current.EntityPages), func(j int) bool {
				return current.EntityPages[j].Shard >= spec.Shard
			})
			if j < len(current.EntityPages) && current.EntityPages[j].Shard == spec.Shard {
				next = current.EntityPages[j].Objects
			}
		}
		collect(spec.Objects, next)
	}
	for i, spec := range previous.Indexes {
		var next []IndexObject
		if i < len(current.Indexes) && current.Indexes[i].Name == spec.Name &&
			current.Indexes[i].Kind == spec.Kind && current.Indexes[i].Field == spec.Field {
			next = current.Indexes[i].Objects
		} else {
			for _, other := range current.Indexes {
				if other.Name == spec.Name && other.Kind == spec.Kind && other.Field == spec.Field {
					next = other.Objects
					break
				}
			}
		}
		collect(spec.Objects, next)
	}
	for _, spec := range current.EntityPages {
		for _, object := range spec.Objects {
			delete(candidates, object.Key)
		}
	}
	for _, spec := range current.Indexes {
		for _, object := range spec.Objects {
			delete(candidates, object.Key)
		}
	}
	for _, spec := range current.EdgeShards {
		for _, object := range spec.Objects {
			delete(candidates, object.Key)
		}
	}
	for key := range candidates {
		s.indexGCCandidates.add(tenant, key)
	}
	// Publication may unblock an existing version/root waiter even when no
	// new obsolete object was produced. Notification does not scan the queue.
	s.indexGCCandidates.published(tenant, current.Version)
	if omitted > 0 {
		q := &s.indexGCCandidates
		q.mu.Lock()
		q.dropped += omitted
		q.mu.Unlock()
	}
}

func (s *TenantStore) IndexCandidateGCWake() <-chan struct{} {
	q := &s.indexGCCandidates
	q.mu.Lock()
	defer q.mu.Unlock()
	q.initLocked()
	return q.wake
}

func (s *TenantStore) PendingIndexGCTenants() []string {
	if !s.indexCandidateGCEnabled(context.Background()) {
		return nil
	}
	q := &s.indexGCCandidates
	q.mu.Lock()
	defer q.mu.Unlock()
	tenants := make([]string, 0, len(q.tenants))
	for tenant := range q.tenants {
		tenants = append(tenants, tenant)
	}
	sort.Strings(tenants)
	return tenants
}

func (q *indexGCCandidateQueue) stats(tenant string) (pending int, dropped uint64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if t := q.tenants[tenant]; t != nil {
		pending = len(t.keys)
	}
	return pending, q.dropped
}

// IndexCandidateGCReport describes one bounded, directory-scan-free pass.
// Pending includes deferred and unvisited hints. Dropped is the process-wide
// cumulative number of hints rejected by the queue's capacity limits.
type IndexCandidateGCReport struct {
	GCReport
	Pending             int
	Dropped             uint64
	Ready               bool
	Deferred            int
	NextRetryAt         time.Time
	CandidateErrors     int
	CandidateErrorsOnly bool
}

const indexCandidateGCBudget = 250 * time.Millisecond
