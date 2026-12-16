package storage

import (
	"container/list"
	"strings"
	"sync"
	"time"
)

const (
	ingestReceiptHintMaxBytes     = 32 << 20
	ingestReceiptHintMaxEntries   = 65536
	ingestReceiptHintMaxPerTenant = 4096
)

// Hints can only retain receipts, never authorize deletion. Pending loads count
// against every limit too; the entry pointer is a lease invalidated by removal.
// No readers, descriptors, Arrow objects or receipt payloads are retained.
type ingestReceiptHintCache struct {
	mu      sync.Mutex
	entries map[string]*ingestReceiptHint
	tenants map[string]*list.List
	lru     list.List
	bytes   int
	// Zero values select the production limits; smaller limits aid tests.
	maxBytes, maxEntries, maxPerTenant int
}

type ingestReceiptHint struct {
	key, prefix, etag string
	finished          time.Time
	size              int
	global, tenant    *list.Element
}

// Seed only successful creates. Like a decoded footer this can retain an
// object, never make it eligible for a delete. Matching the LIST ETag lets
// the cheap hint outlive the writer's much larger cached Parquet payload.
func (s *TenantStore) rememberPublishedReceipt(tenantID, key string, meta ObjectMeta, finished time.Time) {
	if !s.s3IngestOptimizations || meta.ETag == "" || finished.IsZero() {
		return
	}
	hints := &s.ingestReceiptHints
	if lease, hit := hints.acquire(s.tenantObjectPrefix(tenantID), key, meta.ETag, finished); !hit {
		hints.finish(lease, finished.UTC().Round(0))
	}
}

func (c *ingestReceiptHintCache) acquire(prefix, key, etag string, cutoff time.Time) (*ingestReceiptHint, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e := c.entries[key]; e != nil {
		if e.etag == etag && !e.finished.IsZero() && !e.finished.Before(cutoff) {
			c.lru.MoveToFront(e.global)
			c.tenants[e.prefix].MoveToFront(e.tenant)
			return nil, true
		}
		if e.etag == etag && e.finished.IsZero() {
			return e, false
		}
		// TTL changes are applied immediately, without extending FinishedAt.
		c.remove(e)
	}
	maxBytes, maxEntries, maxTenant := c.maxBytes, c.maxEntries, c.maxPerTenant
	if maxBytes == 0 {
		maxBytes = ingestReceiptHintMaxBytes
	}
	if maxEntries == 0 {
		maxEntries = ingestReceiptHintMaxEntries
	}
	if maxTenant == 0 {
		maxTenant = ingestReceiptHintMaxPerTenant
	}
	// Conservative allowance for two LRU nodes, maps and the entry itself.
	size := 512 + len(key) + len(etag) + 2*len(prefix)
	if size > maxBytes || maxEntries < 1 || maxTenant < 1 {
		return nil, false
	}
	if c.entries == nil {
		c.entries = make(map[string]*ingestReceiptHint)
		c.tenants = make(map[string]*list.List)
	}
	if q := c.tenants[prefix]; q != nil && q.Len() >= maxTenant {
		c.remove(q.Back().Value.(*ingestReceiptHint))
	}
	for len(c.entries) >= maxEntries || c.bytes+size > maxBytes {
		c.remove(c.lru.Back().Value.(*ingestReceiptHint))
	}
	q := c.tenants[prefix]
	if q == nil {
		q = list.New()
		c.tenants[strings.Clone(prefix)] = q
	}
	e := &ingestReceiptHint{key: strings.Clone(key), prefix: strings.Clone(prefix), etag: strings.Clone(etag), size: size}
	e.global, e.tenant = c.lru.PushFront(e), q.PushFront(e)
	c.entries[e.key] = e
	c.bytes += size
	return e, false
}

func (c *ingestReceiptHintCache) finish(e *ingestReceiptHint, finished time.Time) {
	if e == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries[e.key] != e {
		// Mutation, eviction or lifecycle change invalidated this load.
		return
	}
	if finished.IsZero() {
		if e.finished.IsZero() {
			c.remove(e)
		}
		return
	}
	e.finished = finished
}

func (c *ingestReceiptHintCache) remove(e *ingestReceiptHint) {
	delete(c.entries, e.key)
	c.lru.Remove(e.global)
	q := c.tenants[e.prefix]
	q.Remove(e.tenant)
	if q.Len() == 0 {
		delete(c.tenants, e.prefix)
	}
	c.bytes -= e.size
}

func (c *ingestReceiptHintCache) invalidate(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e := c.entries[key]; e != nil {
		c.remove(e)
	}
}

func (c *ingestReceiptHintCache) invalidatePrefix(prefix string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, e := range c.entries {
		if strings.HasPrefix(e.key, prefix) {
			c.remove(e)
		}
	}
	if len(c.entries) == 0 {
		// Release the high-water map allocation at Close/purge too.
		c.entries, c.tenants = nil, nil
	}
}
