package storage

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

type ObjectOperationObserver interface {
	RecordObjectStoreOperation(operation string, status string, duration time.Duration)
	RecordObjectStoreWrite(tenantID string, objectKind string, status string)
}

type MeteredObjectStore struct {
	Inner       ObjectStore
	Pressure    *WritePressure
	Observer    ObjectOperationObserver
	CostTracker *TenantCostTracker
	LatencyOnly bool
}

type objectStoreUnwrapper interface {
	UnwrapObjectStore() ObjectStore
}

type expectedObjectNotFoundContextKey struct{}

// withExpectedObjectNotFound marks an object lookup whose absence is a normal
// control-flow result. The object store still returns ErrNotFound and records a
// "not_found" metric status, but its low-level span is not marked as an error.
func withExpectedObjectNotFound(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, expectedObjectNotFoundContextKey{}, true)
}

func expectedObjectNotFound(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	expected, _ := ctx.Value(expectedObjectNotFoundContextKey{}).(bool)
	return expected
}

func NewMeteredObjectStore(inner ObjectStore, pressure *WritePressure, observer ObjectOperationObserver) *MeteredObjectStore {
	return &MeteredObjectStore{Inner: inner, Pressure: pressure, Observer: observer, CostTracker: NewTenantCostTracker()}
}

func FindMeteredObjectStore(objects ObjectStore) *MeteredObjectStore {
	for objects != nil {
		if metered, ok := objects.(*MeteredObjectStore); ok {
			return metered
		}
		unwrapper, ok := objects.(objectStoreUnwrapper)
		if !ok {
			return nil
		}
		next := unwrapper.UnwrapObjectStore()
		if next == objects {
			return nil
		}
		objects = next
	}
	return nil
}

func (s *MeteredObjectStore) Get(ctx context.Context, key string) (data []byte, err error) {
	ctx, done := s.start(ctx, "get", key, -1)
	defer func() {
		if s.CostTracker != nil {
			var readBytes int64
			if err == nil {
				readBytes = int64(len(data))
			}
			s.CostTracker.RecordObjectOp("get", key, readBytes, 0)
		}
		done(err)
	}()
	return s.Inner.Get(ctx, key)
}

func (s *MeteredObjectStore) GetWithMeta(ctx context.Context, key string) (data []byte, meta ObjectMeta, err error) {
	ctx, done := s.start(ctx, "get_with_meta", key, -1)
	defer func() {
		if s.CostTracker != nil {
			var readBytes int64
			if err == nil {
				readBytes = int64(len(data))
			}
			s.CostTracker.RecordObjectOp("get_with_meta", key, readBytes, 0)
		}
		if err == errManifestNotModified {
			done(nil)
		} else {
			done(err)
		}
	}()
	return s.Inner.GetWithMeta(ctx, key)
}

func (s *MeteredObjectStore) Head(ctx context.Context, key string) (meta ObjectMeta, err error) {
	ctx, done := s.start(ctx, "head", key, -1)
	defer func() { done(err) }()
	if head, ok := s.Inner.(objectHeadStore); ok {
		return head.Head(ctx, key)
	}
	_, meta, err = s.Inner.GetWithMeta(ctx, key)
	return meta, err
}

func (s *MeteredObjectStore) Put(ctx context.Context, key string, data []byte) (err error) {
	ctx, done := s.start(ctx, "put", key, len(data))
	defer func() { done(err) }()
	return s.Inner.Put(ctx, key, data)
}

func (s *MeteredObjectStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (meta ObjectMeta, err error) {
	ctx, done := s.start(ctx, "put_conditional", key, len(data))
	defer func() { done(err) }()
	return s.Inner.PutConditional(ctx, key, data, condition)
}

func (s *MeteredObjectStore) Delete(ctx context.Context, key string) (err error) {
	ctx, done := s.start(ctx, "delete", key, -1)
	defer func() { done(err) }()
	return s.Inner.Delete(ctx, key)
}

func (s *MeteredObjectStore) DeleteConditional(ctx context.Context, key string, condition PutCondition) (err error) {
	ctx, done := s.start(ctx, "delete_conditional", key, -1)
	defer func() { done(err) }()
	return s.Inner.DeleteConditional(ctx, key, condition)
}

func (s *MeteredObjectStore) DeleteBatch(ctx context.Context, keys []string) (err error) {
	if len(keys) == 0 {
		return nil
	}
	ctx, done := s.start(ctx, "delete_batch", keys[0], -1)
	defer func() {
		if s.CostTracker != nil {
			firstTenant := objectKeyTenant(keys[0])
			s.CostTracker.RecordObjectOp("delete_batch", keys[0], 0, 0)
			var seen map[string]struct{}
			for _, k := range keys[1:] {
				tid := objectKeyTenant(k)
				if tid == firstTenant {
					continue
				}
				if seen == nil {
					seen = map[string]struct{}{firstTenant: {}}
				}
				if _, ok := seen[tid]; !ok {
					seen[tid] = struct{}{}
					s.CostTracker.RecordObjectOp("delete_batch", k, 0, 0)
				}
			}
		}
		done(err)
	}()
	return deleteObjectBatch(ctx, s.Inner, keys)
}

func (s *MeteredObjectStore) List(ctx context.Context, prefix string) (items []ObjectInfo, err error) {
	ctx, done := s.start(ctx, "list", prefix, -1)
	defer func() { done(err) }()
	return s.Inner.List(ctx, prefix)
}

func (s *MeteredObjectStore) start(ctx context.Context, operation string, key string, bytes int) (context.Context, func(error)) {
	start := time.Now()
	objectKind := objectKeyKind(key)
	tenantID := objectKeyTenant(key)
	notFoundExpected := expectedObjectNotFound(ctx)
	// Local enumeration includes sorting/stat loops, and read_file spans cover
	// the reader's entire decoding lifetime. Neither is a single I/O latency
	// sample. Keep their metrics and real errors, without making a successful
	// maintenance scan reject unrelated foreground writes.
	sampleLatency := operation != "list" && operation != "list_page" && operation != "read_file"
	attrs := []attribute.KeyValue{
		attribute.String("graphdb.object.operation", operation),
		attribute.String("graphdb.object.kind", objectKind),
		attribute.Bool("graphdb.object.write_pressure_latency_sampled", s.Pressure != nil && sampleLatency),
	}
	if tenantID != "" {
		attrs = append(attrs, tenantTraceAttr(tenantID))
	}
	if bytes >= 0 {
		attrs = append(attrs, attribute.Int("graphdb.object.bytes", bytes))
	}
	if notFoundExpected {
		attrs = append(attrs, attribute.Bool("graphdb.object.not_found_expected", true))
	}
	ctx, span := startStorageSpan(ctx, "graphdb.object_store."+operation, attrs...)
	return ctx, func(err error) {
		duration := time.Since(start)
		status := objectOperationStatus(err)
		if s.Pressure != nil {
			pressureDuration := duration
			if !sampleLatency {
				pressureDuration = 0
			}
			// One expired post-rebuild budget can cancel many concurrent reads.
			// Keep their operation metrics and latency, without treating local
			// cleanup cancellation as a burst of independent storage failures.
			pressureErr := err
			if errors.Is(err, context.DeadlineExceeded) && context.Cause(ctx) == errIndexCleanupBudget && !errors.Is(err, ErrObjectStoreUnavailable) {
				pressureErr = nil
			}
			s.Pressure.RecordObjectOperation(pressureDuration, pressureErr)
		}
		if s.CostTracker != nil && operation != "get" && operation != "get_with_meta" && operation != "delete_batch" {
			var written int64
			if err == nil && (operation == "put" || operation == "put_conditional") && bytes > 0 {
				written = int64(bytes)
			}
			s.CostTracker.RecordObjectOp(operation, key, 0, written)
		}
		if s.Observer != nil {
			s.Observer.RecordObjectStoreOperation(operation, status, duration)
			if operation == "put" || operation == "put_conditional" {
				s.Observer.RecordObjectStoreWrite(tenantID, objectKind, status)
			}
		}
		span.SetAttributes(attribute.String("graphdb.object.status", status))
		spanErr := err
		if notFoundExpected && errors.Is(err, ErrNotFound) {
			spanErr = nil
		}
		endStorageSpan(span, spanErr)
	}
}

func objectOperationStatus(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, ErrConditionalDeleteUnsupported):
		return "unsupported"
	case errors.Is(err, ErrConflict):
		return "conflict"
	case errors.Is(err, ErrNotFound):
		return "not_found"
	default:
		return "error"
	}
}
