package storage

import (
	"context"
	"net/url"
	"strings"
	"sync/atomic"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/identity"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

var (
	defaultStorageTracerProvider trace.TracerProvider
	storageTracerProviderChanged atomic.Bool
)

func init() {
	tp := otel.GetTracerProvider()
	_, probe := tp.Tracer("graphdb/storage").Start(context.Background(), "")
	if !probe.IsRecording() {
		defaultStorageTracerProvider = tp
	}
}

func storageTracingActive() bool {
	tp := otel.GetTracerProvider()
	if !storageTracerProviderChanged.Load() && defaultStorageTracerProvider != nil && tp == defaultStorageTracerProvider {
		return false
	}
	if tp != defaultStorageTracerProvider {
		storageTracerProviderChanged.Store(true)
	}
	_, isNoop := tp.(noop.TracerProvider)
	return !isNoop
}

func startStorageSpan(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	if ctx == nil {
		ctx = context.Background()
	}
	if !storageTracingActive() {
		return ctx, noop.Span{}
	}
	return otel.Tracer("graphdb/storage").Start(ctx, name, trace.WithAttributes(attrs...))
}

func endStorageSpan(span trace.Span, err error) {
	if span == nil || !span.IsRecording() {
		return
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

func tenantTraceAttr(tenantID string) attribute.KeyValue {
	return attribute.String("graphdb.tenant", tenantID)
}

func commitOptionTraceAttrs(opts CommitOptions) []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.Bool("graphdb.commit.expected_version_present", opts.ExpectedVersion != nil),
		attribute.Bool("graphdb.commit.idempotency_key_present", opts.IdempotencyKey != ""),
		attribute.Bool("graphdb.commit.write_backpressure_checked", opts.WriteBackpressureChecked),
	}
	if opts.ExpectedVersion != nil {
		attrs = append(attrs, attribute.Int64("graphdb.commit.expected_version", *opts.ExpectedVersion))
	}
	return attrs
}

func mutationTraceAttrs(mutations graph.Mutations) []attribute.KeyValue {
	total := len(mutations.UpsertCITypes) +
		len(mutations.DeleteCITypes) +
		len(mutations.UpsertRelationTypes) +
		len(mutations.DeleteRelationTypes) +
		len(mutations.UpsertEntities) +
		len(mutations.ConditionalEntities) +
		len(mutations.DeleteEntities) +
		len(mutations.DeleteEntityRequests) +
		len(mutations.MarkSourceStale) +
		len(mutations.UpsertEdges) +
		len(mutations.DeleteEdges) +
		len(mutations.DeleteEdgeRequests) +
		len(mutations.MergeEntities) +
		len(mutations.SplitEntities)
	return []attribute.KeyValue{
		attribute.Int("graphdb.mutations.total", total),
		attribute.Int("graphdb.mutations.upsert_ci_types", len(mutations.UpsertCITypes)),
		attribute.Int("graphdb.mutations.delete_ci_types", len(mutations.DeleteCITypes)),
		attribute.Int("graphdb.mutations.upsert_relation_types", len(mutations.UpsertRelationTypes)),
		attribute.Int("graphdb.mutations.delete_relation_types", len(mutations.DeleteRelationTypes)),
		attribute.Int("graphdb.mutations.upsert_entities", len(mutations.UpsertEntities)),
		attribute.Int("graphdb.mutations.conditional_entities", len(mutations.ConditionalEntities)),
		attribute.Int("graphdb.mutations.delete_entities", len(mutations.DeleteEntities)),
		attribute.Int("graphdb.mutations.delete_entity_requests", len(mutations.DeleteEntityRequests)),
		attribute.Int("graphdb.mutations.mark_source_stale", len(mutations.MarkSourceStale)),
		attribute.Int("graphdb.mutations.upsert_edges", len(mutations.UpsertEdges)),
		attribute.Int("graphdb.mutations.delete_edges", len(mutations.DeleteEdges)),
		attribute.Int("graphdb.mutations.delete_edge_requests", len(mutations.DeleteEdgeRequests)),
		attribute.Int("graphdb.mutations.merge_entities", len(mutations.MergeEntities)),
		attribute.Int("graphdb.mutations.split_entities", len(mutations.SplitEntities)),
	}
}

func manifestTraceAttrs(prefix string, manifest Manifest) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.Int64(prefix+".version", manifest.Version),
		attribute.Int64(prefix+".snapshot_version", manifest.SnapshotVersion),
		attribute.Bool(prefix+".snapshot_present", manifest.SnapshotKey != "" || manifest.SnapshotCatalogKey != ""),
		attribute.Bool(prefix+".snapshot_catalog_present", manifest.SnapshotCatalogKey != ""),
		attribute.Int(prefix+".commit_keys", len(manifest.CommitKeys)),
		attribute.Int(prefix+".commit_segments", len(manifest.CommitSegments)),
		attribute.Int(prefix+".commit_tail_length", manifestCommitTailLength(manifest)),
	}
}

func graphTraceAttrs(prefix string, g *graph.Graph) []attribute.KeyValue {
	if g == nil {
		return []attribute.KeyValue{
			attribute.Int(prefix+".entities", 0),
			attribute.Int(prefix+".edges", 0),
		}
	}
	return []attribute.KeyValue{
		attribute.Int64(prefix+".version", g.Version),
		attribute.Int(prefix+".entities", g.Entities.Len()),
		attribute.Int(prefix+".edges", g.Edges.Len()),
		attribute.Int(prefix+".ci_types", len(g.CITypes)),
		attribute.Int(prefix+".relation_types", len(g.RelationTypes)),
	}
}

func objectKeyKind(key string) string {
	switch {
	case key == "":
		return "unknown"
	case strings.Contains(key, "/ingest/") && strings.Contains(key, "/idempotency/"):
		return "ingest_idempotency"
	case strings.Contains(key, "/idempotency/"):
		return "idempotency"
	case strings.Contains(key, "/commits/segments/"):
		return "commit_segment"
	case strings.Contains(key, "/commits/"):
		return "commit"
	case strings.Contains(key, "/snapshots/sharded/") && strings.HasSuffix(key, "/catalog.parquet"):
		return "snapshot_catalog"
	case strings.Contains(key, "/snapshots/sharded/") && strings.Contains(key, "/entities/pages/"):
		return "snapshot_entity_page"
	case strings.Contains(key, "/snapshots/sharded/") && strings.Contains(key, "/edges/"):
		return "snapshot_edge_shard"
	case strings.Contains(key, "/snapshots/"):
		return "snapshot"
	case strings.Contains(key, "/backups/"):
		return "backup"
	case strings.HasSuffix(key, "/manifest.parquet"):
		return "manifest"
	case strings.HasSuffix(key, "/tenants/_registry.parquet"):
		return "tenant_registry"
	case strings.Contains(key, "/control/tenant-purges/"):
		return "tenant_purge"
	case strings.HasSuffix(key, "/control/writer-lease.parquet"):
		return "writer_lease"
	case strings.Contains(key, "/control/readers/"):
		return "reader_heartbeat"
	case strings.HasSuffix(key, "/metadata.parquet"):
		return "tenant_metadata"
	case strings.Contains(key, "/ingest/") && strings.Contains(key, "/deadletters/"):
		return "deadletter"
	case strings.Contains(key, "/ingest/") && strings.Contains(key, "/collectors/"):
		return "collector_status"
	case strings.Contains(key, "/ingest/") && strings.Contains(key, "/batches/"):
		return "ingest_batch"
	case strings.Contains(key, "/indexes/"):
		return "index"
	case strings.Contains(key, "/tasks/"):
		return "task"
	case strings.Contains(key, "/queries/"):
		return "saved_query"
	case strings.Contains(key, "/config/"):
		return "config"
	default:
		return "other"
	}
}

func unescapeTenantSegment(seg string) (string, bool) {
	if seg == "" {
		return "", false
	}
	if strings.IndexByte(seg, '%') >= 0 {
		unescaped, err := url.PathUnescape(seg)
		if err != nil {
			return "", false
		}
		seg = unescaped
	}
	if !identity.IsValidTenantID(seg) {
		return "", false
	}
	return seg, true
}

func findLastSegmentAfter(trimmed, marker string, trimParquetSuffix bool) string {
	end := len(trimmed)
	nextStart := end
	nextEnd := end
	hasNext := false
	for end > 0 {
		slash := strings.LastIndexByte(trimmed[:end], '/')
		segStart := slash + 1
		seg := trimmed[segStart:end]
		if hasNext && seg == marker {
			cand := trimmed[nextStart:nextEnd]
			if trimParquetSuffix {
				cand = strings.TrimSuffix(cand, ".parquet")
			}
			if tid, ok := unescapeTenantSegment(cand); ok {
				return tid
			}
		}
		nextStart = segStart
		nextEnd = end
		hasNext = true
		if slash < 0 {
			break
		}
		end = slash
	}
	return ""
}

func objectKeyTenant(key string) string {
	trimmed := strings.Trim(key, "/")
	if trimmed == "" {
		return ""
	}
	if tid := findLastSegmentAfter(trimmed, "tenants", false); tid != "" {
		return tid
	}
	return findLastSegmentAfter(trimmed, "tenant-purges", true)
}
