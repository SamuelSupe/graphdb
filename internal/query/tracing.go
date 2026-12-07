package query

import (
	"context"
	"strings"
	"sync/atomic"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

var (
	defaultQueryTracerProvider trace.TracerProvider
	queryTracerProviderChanged atomic.Bool
)

func init() {
	tp := otel.GetTracerProvider()
	_, probe := tp.Tracer("graphdb/query").Start(context.Background(), "")
	if !probe.IsRecording() {
		defaultQueryTracerProvider = tp
	}
}

func queryTracingActive() bool {
	tp := otel.GetTracerProvider()
	if !queryTracerProviderChanged.Load() && defaultQueryTracerProvider != nil && tp == defaultQueryTracerProvider {
		return false
	}
	if tp != defaultQueryTracerProvider {
		queryTracerProviderChanged.Store(true)
	}
	_, isNoop := tp.(noop.TracerProvider)
	return !isNoop
}

func startQueryOperatorSpan(ctx context.Context, name string, detail string, cost int) (context.Context, trace.Span) {
	if ctx == nil {
		ctx = context.Background()
	}
	if !queryTracingActive() {
		return ctx, nil
	}
	ctx, span := otel.Tracer("graphdb/query").Start(ctx, "graphdb.query.operator")
	if !span.IsRecording() {
		return ctx, nil
	}
	span.SetName("graphdb.query.operator." + strings.ReplaceAll(name, "-", "_"))
	if detail != "" {
		span.SetAttributes(
			attribute.String("graphdb.query.operator", name),
			attribute.Int("graphdb.query.operator.estimated_cost", cost),
			attribute.String("graphdb.query.operator.detail", detail),
		)
	} else {
		span.SetAttributes(
			attribute.String("graphdb.query.operator", name),
			attribute.Int("graphdb.query.operator.estimated_cost", cost),
		)
	}
	return ctx, span
}

func endQueryOperatorSpan(span trace.Span, err error) {
	if span == nil {
		return
	}
	if err != nil && span.IsRecording() {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}
