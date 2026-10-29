package storage

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type tenantMetadataOperationKey struct{}

func withTenantMetadataOperation(ctx context.Context, operation string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, tenantMetadataOperationKey{}, operation)
}

// Lifecycle events contain identities and outcomes, never metadata values,
// configuration contents or writer fence tokens.
func (s *TenantStore) logTenantMetadata(ctx context.Context, event, tenantID string, fields map[string]any, err error) {
	if s.TaskLogger == nil {
		return
	}
	record := make(map[string]any, len(fields)+6)
	for key, value := range fields {
		record[key] = value
	}
	fields = record
	fields["tenant"] = tenantID
	fields["instance_id"] = s.InstanceID
	fields["metadata_key"] = s.tenantMetadataKey(tenantID)
	fields["staging"] = s.tenantMetadataStaging
	if operation, ok := ctx.Value(tenantMetadataOperationKey{}).(string); ok {
		fields["operation"] = operation
	}
	if err != nil {
		fields["error"] = err.Error()
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			s.TaskLogger.ErrorContext(ctx, event, fields)
			return
		}
	}
	s.TaskLogger.InfoContext(ctx, event, fields)
}

func (s *TenantStore) startTenantLifecyclePhase(ctx context.Context, tenantID, phase string, fields map[string]any) (context.Context, func(error)) {
	attrs := []attribute.KeyValue{tenantTraceAttr(tenantID), attribute.Bool("graphdb.tenant.staging", s.tenantMetadataStaging), attribute.String("graphdb.tenant.metadata.key", s.tenantMetadataKey(tenantID))}
	ctx, span := startStorageSpan(ctx, "graphdb.storage.tenant."+phase, attrs...)
	started := time.Now()
	fields["phase"] = phase
	s.logTenantMetadata(ctx, "tenant_lifecycle_phase_started", tenantID, fields, nil)
	return ctx, func(err error) {
		fields["duration_ms"] = float64(time.Since(started).Microseconds()) / 1000
		fields["success"] = err == nil
		if ctx.Err() != nil {
			fields["context_error"] = ctx.Err().Error()
		}
		for key, value := range fields {
			switch value := value.(type) {
			case string:
				span.SetAttributes(attribute.String("graphdb.tenant."+key, value))
			case bool:
				span.SetAttributes(attribute.Bool("graphdb.tenant."+key, value))
			case int64:
				span.SetAttributes(attribute.Int64("graphdb.tenant."+key, value))
			case float64:
				span.SetAttributes(attribute.Float64("graphdb.tenant."+key, value))
			}
		}
		s.logTenantMetadata(ctx, "tenant_lifecycle_phase", tenantID, fields, err)
		endStorageSpan(span, err)
	}
}

func (s *TenantStore) logTenantCreateState(ctx context.Context, tenantID string, metadata TenantMetadata, configured bool, manifest Manifest, manifestMeta ObjectMeta) {
	reason := "new"
	if manifestMeta.Exists {
		reason = "unmanaged_existing"
	}
	if configured {
		reason = "reactivate"
	}
	trace.SpanFromContext(ctx).SetAttributes(
		attribute.String("graphdb.tenant.create.reason", reason),
		attribute.Bool("graphdb.tenant.metadata.exists", configured),
		attribute.Bool("graphdb.tenant.manifest.exists", manifestMeta.Exists),
		attribute.Int64("graphdb.tenant.manifest.version", manifest.Version),
	)
	s.logTenantMetadata(ctx, "tenant_create_state", tenantID, map[string]any{
		"reason": reason, "metadata_exists": configured, "metadata_status": metadata.Status,
		"manifest_exists": manifestMeta.Exists, "manifest_version": manifest.Version,
		"local": s.localFileStore() != nil,
	}, nil)
}
