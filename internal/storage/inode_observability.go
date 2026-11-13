package storage

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// These labels are deliberately independent of tenant, version, field name and
// object key. Counters describe observed mutations, not an inventory of the
// filesystem, and do not require extra stat/list calls on the write path.
var inodeKinds = [...]string{
	"other", "index_field", "index_entity_page", "index_edge", "index_catalog", "index_other",
	"snapshot", "commit", "ingest", "task", "control",
}

func inodeObjectKind(key string) int {
	key = logicalParquetObjectKey(key)
	switch {
	case strings.Contains(key, "/indexes/"):
		switch {
		case strings.Contains(key, "/fields/"):
			return 1
		case strings.Contains(key, "/entities/pages/"):
			return 2
		case strings.Contains(key, "/edges/") || strings.Contains(key, "/adjacency/") || strings.Contains(key, "/reverse/"):
			return 3
		case strings.Contains(key, "/catalogs/") || strings.HasSuffix(key, "/catalog.parquet") || strings.HasSuffix(key, "/catalog.json"):
			return 4
		default:
			return 5
		}
	case strings.Contains(key, "/snapshots/"):
		return 6
	case strings.Contains(key, "/commits/"):
		return 7
	case strings.Contains(key, "/ingest/") || strings.Contains(key, "/idempotency/"):
		return 8
	case strings.Contains(key, "/tasks/"):
		return 9
	case strings.Contains(key, "/control/") || strings.Contains(key, "/config/") ||
		strings.HasSuffix(key, "/manifest.parquet") || strings.HasSuffix(key, "/metadata.parquet") || strings.HasSuffix(key, "/_registry.parquet"):
		return 10
	default:
		return 0
	}
}

const (
	inodeCreated = iota
	inodeReplaced
	inodeDeleted
	inodeLinked
)

var inodeOperations = [...]string{"created", "replaced", "deleted", "linked"}
var pruneOutcomes = [...]string{"completed", "busy", "budget", "canceled", "error"}
var tempOutcomes = [...]string{"created", "published", "removed", "cleanup_failed"}

type inodeMetrics struct {
	emptyDirectories emptyDirectoryMetrics
	objectBytes      objectByteMetrics
	files            [len(inodeKinds)][len(inodeOperations)]atomic.Uint64
	directories      [len(inodeKinds)][len(inodeOperations)]atomic.Uint64
	temp             [len(tempOutcomes)]atomic.Uint64
	prune            [len(pruneOutcomes)]atomic.Uint64
	pruneDropped     atomic.Uint64
	gcObjects        [len(inodeKinds)][len(gcObjectOutcomes)]atomic.Uint64
	gcRuns           [4]atomic.Uint64 // completed, paused, error, dry_run
}

type gcFileChangesKey struct{}
type gcFileChanges struct {
	files, directories atomic.Uint64
}

// FileChanges records successful unlink/rmdir calls even if a later durability
// barrier fails. A deletion of an already absent object is not counted.
type GCFileChanges struct {
	DeletedFiles       uint64 `json:"deleted_files"`
	DeletedDirectories uint64 `json:"deleted_directories"`
}

func (s *FileStore) recordFileChange(ctx context.Context, key string, operation int) {
	s.inodes.files[inodeObjectKind(key)][operation].Add(1)
	if operation == inodeDeleted {
		if delta, ok := ctx.Value(gcFileChangesKey{}).(*gcFileChanges); ok {
			delta.files.Add(1)
		}
	}
	span := trace.SpanFromContext(ctx)
	if span.IsRecording() {
		span.SetAttributes(attribute.String("graphdb.file.change", inodeOperations[operation]),
			attribute.String("graphdb.file.kind", inodeKinds[inodeObjectKind(key)]))
	}
}

func (s *FileStore) recordDirectoryChange(ctx context.Context, path string, operation int) {
	key, err := filepath.Rel(s.root, path)
	if err != nil {
		key = ""
	}
	s.inodes.directories[inodeObjectKind(filepath.ToSlash(key)+"/")][operation].Add(1)
	if operation == inodeDeleted {
		if delta, ok := ctx.Value(gcFileChangesKey{}).(*gcFileChanges); ok {
			delta.directories.Add(1)
		}
	}
}

type filePublicationKey struct{}
type filePublication struct {
	files    *FileStore
	key      string
	exists   bool
	previous os.FileInfo
}

type localReadView struct {
	started time.Time
	span    trace.SpanContext
}

type GCReadViewDiagnostics struct {
	Active           int     `json:"active"`
	RetiredKeys      int     `json:"retired_keys"`
	OldestAgeSeconds float64 `json:"oldest_age_seconds"`
	OldestTraceID    string  `json:"oldest_trace_id,omitempty"`
	OldestSpanID     string  `json:"oldest_span_id,omitempty"`
}

// Caller holds runtime.mu; only in-memory view metadata is inspected.
func readViewDiagnostics(g *localViewGate, now time.Time) GCReadViewDiagnostics {
	var out GCReadViewDiagnostics
	if g == nil {
		return out
	}
	out.Active, out.RetiredKeys = len(g.active), len(g.retired)
	var oldest localReadView
	for _, view := range g.active {
		if oldest.started.IsZero() || view.started.Before(oldest.started) {
			oldest = view
		}
	}
	if !oldest.started.IsZero() {
		out.OldestAgeSeconds = max(0, now.Sub(oldest.started).Seconds())
		if oldest.span.IsValid() {
			out.OldestTraceID, out.OldestSpanID = oldest.span.TraceID().String(), oldest.span.SpanID().String()
		}
	}
	return out
}

func (s *TenantStore) gcReadViewDiagnostics(tenant string) GCReadViewDiagnostics {
	files := s.localFileStore()
	if files == nil || files.runtime == nil {
		return GCReadViewDiagnostics{}
	}
	files.runtime.mu.Lock()
	defer files.runtime.mu.Unlock()
	return readViewDiagnostics(files.runtime.views[s.tenantObjectPrefix(tenant)], time.Now())
}

// WriteInodeMetrics exposes bounded process-local counters and active view
// metadata. It must not acquire directory IO permits or enumerate disk files.
func (s *TenantStore) WriteInodeMetrics(w io.Writer) {
	files := s.localFileStore()
	if files == nil {
		return
	}
	m := &files.inodes
	m.emptyDirectories.write(w)
	m.objectBytes.write(w)
	fmt.Fprint(w, "# HELP graphdb_local_entries_total Observed object-file publications, links, replacements, unlinks and directory mkdir/rmdir calls; not an on-disk inventory.\n# TYPE graphdb_local_entries_total counter\n")
	for k, kind := range inodeKinds {
		for o, op := range inodeOperations {
			fmt.Fprintf(w, "graphdb_local_entries_total{entry=\"file\",kind=%q,operation=%q} %d\n", kind, op, m.files[k][o].Load())
			if o == inodeCreated || o == inodeDeleted {
				fmt.Fprintf(w, "graphdb_local_entries_total{entry=\"directory\",kind=%q,operation=%q} %d\n", kind, op, m.directories[k][o].Load())
			}
		}
	}
	fmt.Fprint(w, "# HELP graphdb_local_temp_files_total Temporary file lifecycle events in object-store publications.\n# TYPE graphdb_local_temp_files_total counter\n")
	for i, outcome := range tempOutcomes {
		fmt.Fprintf(w, "graphdb_local_temp_files_total{outcome=%q} %d\n", outcome, m.temp[i].Load())
	}
	fmt.Fprint(w, "# HELP graphdb_local_parent_prune_total Bounded empty-parent cleanup runs by outcome.\n# TYPE graphdb_local_parent_prune_total counter\n")
	for i, outcome := range pruneOutcomes {
		fmt.Fprintf(w, "graphdb_local_parent_prune_total{outcome=%q} %d\n", outcome, m.prune[i].Load())
	}
	fmt.Fprintf(w, "# HELP graphdb_local_parent_prune_dropped_total Parent-cleanup enqueue attempts discarded because the bounded retry set was full; not unique directories.\n# TYPE graphdb_local_parent_prune_dropped_total counter\ngraphdb_local_parent_prune_dropped_total %d\n", m.pruneDropped.Load())
	var active, retired, pending int
	var oldest float64
	if r := files.runtime; r != nil {
		r.mu.Lock()
		pending = len(r.pendingPrunes)
		now := time.Now()
		for _, gate := range r.views {
			view := readViewDiagnostics(gate, now)
			active += view.Active
			retired += view.RetiredKeys
			oldest = max(oldest, view.OldestAgeSeconds)
		}
		r.mu.Unlock()
	}
	for _, metric := range []struct {
		name, help string
		value      float64
	}{
		{"local_parent_prune_pending", "Parent directories in the bounded retry set; excludes currently executing cleanup and untracked historical leftovers.", float64(pending)},
		{"local_read_views_active", "Active local read-view pins, including pins retained by shared/background work.", float64(active)},
		{"local_read_view_oldest_seconds", "Age of the oldest active local read-view pin; zero when none.", oldest},
		{"local_read_view_retired_keys", "Keys in bounded local retirement-proof tables; not a full count of pinned files.", float64(retired)},
	} {
		fmt.Fprintf(w, "# HELP graphdb_%s %s\n# TYPE graphdb_%s gauge\ngraphdb_%s %g\n", metric.name, metric.help, metric.name, metric.name, metric.value)
	}
	fmt.Fprint(w, "# HELP graphdb_gc_objects_total GC object observations by kind and outcome; repeated visits/deferrals are counted again, not a unique backlog.\n# TYPE graphdb_gc_objects_total counter\n")
	for k, kind := range inodeKinds {
		for o, outcome := range gcObjectOutcomes {
			fmt.Fprintf(w, "graphdb_gc_objects_total{kind=%q,outcome=%q} %d\n", kind, outcome, m.gcObjects[k][o].Load())
		}
	}
	fmt.Fprint(w, "# HELP graphdb_gc_runs_total GC invocations by final outcome; paused is resumable progress, not failure.\n# TYPE graphdb_gc_runs_total counter\n")
	for i, status := range []string{"completed", "paused", "error", "dry_run"} {
		fmt.Fprintf(w, "graphdb_gc_runs_total{outcome=%q} %d\n", status, m.gcRuns[i].Load())
	}
}
