package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"go.opentelemetry.io/otel/trace"
)

func TestLoggerContextAddsTraceID(t *testing.T) {
	traceID, err := trace.TraceIDFromHex("99a153b268f158faf1a58241898f8c17")
	if err != nil {
		t.Fatalf("parse trace ID: %v", err)
	}
	spanID, err := trace.SpanIDFromHex("cc7d5b840fec3d46")
	if err != nil {
		t.Fatalf("parse span ID: %v", err)
	}
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID,
		SpanID:  spanID,
	}))

	var out bytes.Buffer
	NewLogger(&out).InfoContext(ctx, "query_completed", map[string]any{"tenant": "tenant-a"})

	var record map[string]any
	if err := json.Unmarshal(out.Bytes(), &record); err != nil {
		t.Fatalf("decode log: %v", err)
	}
	if got := record["trace_id"]; got != traceID.String() {
		t.Fatalf("trace_id = %v, want %s", got, traceID)
	}
}

func TestLoggerContextOmitsInvalidTraceID(t *testing.T) {
	var out bytes.Buffer
	NewLogger(&out).ErrorContext(context.Background(), "query_failed", map[string]any{"error": "failed"})

	var record map[string]any
	if err := json.Unmarshal(out.Bytes(), &record); err != nil {
		t.Fatalf("decode log: %v", err)
	}
	if _, ok := record["trace_id"]; ok {
		t.Fatalf("unexpected trace_id in log: %v", record)
	}
}
