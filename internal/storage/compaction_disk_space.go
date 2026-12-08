package storage

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"go.opentelemetry.io/otel/attribute"
)

// Covers both snapshot catalogs/schema/record, common parent directories,
// manifest/task/lease publication and their temporary atomic-write files.
const compactionFixedInodes int64 = 32

// Compaction must be able to consume the inode admission reserve to make old
// objects collectible. Keep the normal byte reserve, plus the same terminal
// inode floor as accepted WAL work, and budget all overlapping compactions.
// Reservations live on FileStore so TenantStores sharing it cannot overbook.
// They are conservative estimates, not filesystem quotas: unrelated writers
// can still consume space, and actual I/O failures must remain fatal to a build.
func (s *FileStore) admitCompactionDiskSpace(ctx context.Context, bytes, inodes int64, reserve bool) (func(), error) {
	if IsReplicatedContext(ctx) || !s.diskPolicy.enabled() {
		return func() {}, nil
	}
	s.compactionDiskMu.Lock()
	defer s.compactionDiskMu.Unlock()
	status, err := s.DiskSpace(ctx)
	if err != nil {
		if reason, ok := objectStoreUnavailableBackpressureReason(err); ok {
			return nil, &BackpressureError{RetryAfter: 2 * time.Second, Reasons: []BackpressureReason{reason}}
		}
		return nil, err
	}
	floor := max(int64(1), min(status.MinimumFreeInodes, 64))
	if inodes < 0 || s.compactionInodes > math.MaxInt64-floor || inodes > math.MaxInt64-floor-s.compactionInodes {
		return nil, fmt.Errorf("invalid compaction inode estimate")
	}
	status.MinimumFreeInodes = floor + s.compactionInodes + inodes
	if err := checkAvailableDiskSpace(status, bytes, false); err != nil {
		return nil, err
	}
	if !reserve || !status.InodesKnown {
		return func() {}, nil
	}
	s.compactionInodes += inodes
	return sync.OnceFunc(func() {
		s.compactionDiskMu.Lock()
		s.compactionInodes -= inodes
		s.compactionDiskMu.Unlock()
	}), nil
}

// Estimate from the immutable input, not historical objects that compaction
// does not copy. Called after memory/build admission, immediately before any
// snapshot writes, so queueing cannot leave us using a stale disk-space check.
// Hold the reservation through publication, including failure/cancellation.
func (s *TenantStore) reserveCompactionDiskSpace(ctx context.Context, tenantID string, g *graph.Graph) (release func(), err error) {
	files := s.localFileStore()
	if IsReplicatedContext(ctx) || files == nil || !files.diskPolicy.enabled() {
		return func() {}, nil
	}
	ctx, span := startStorageSpan(ctx, "graphdb.storage.compact.disk_space_check", tenantTraceAttr(tenantID))
	defer func() { endStorageSpan(span, err) }()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	_, logicalBytes, err := g.ContentHashWithLogicalSize()
	if err != nil {
		return nil, err
	}
	bytes := writeCacheBytesForGraph(g, logicalBytes)
	if bytes > math.MaxInt64/2 || logicalBytes > math.MaxInt64/16 {
		return nil, fmt.Errorf("compaction disk space estimate is too large")
	}
	estimate := max(8<<20, max(bytes*2, logicalBytes*16))
	// putShardedSnapshot emits one file per entity page and per edge shard.
	// Allow a temporary file for every output and, conservatively, a separate
	// relation directory for every edge shard. Do not allocate encoded pages.
	pages, shards := int64(len(entityPageCounts(g))), int64(len(edgeShardCounts(g)))
	if pages > (math.MaxInt64-compactionFixedInodes)/2 || shards > (math.MaxInt64-compactionFixedInodes-pages*2)/3 {
		return nil, fmt.Errorf("compaction inode estimate is too large")
	}
	inodes := compactionFixedInodes + pages*2 + shards*3
	span.SetAttributes(
		attribute.Int64("graphdb.compact.version", g.Version),
		attribute.Int64("graphdb.compact.logical_bytes", logicalBytes),
		attribute.Int64("graphdb.compact.estimated_disk_bytes", estimate),
		attribute.Int64("graphdb.compact.estimated_inodes", inodes),
	)
	return files.admitCompactionDiskSpace(ctx, estimate, inodes, true)
}
