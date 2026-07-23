package observability

import (
	"context"
	"encoding/json"
	"io"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"
)

type Logger struct {
	mu  sync.Mutex
	out io.Writer
}

func NewLogger(out io.Writer) *Logger {
	return &Logger{out: out}
}

func (l *Logger) Info(event string, fields map[string]any) {
	l.write(nil, "info", event, fields)
}

func (l *Logger) InfoContext(ctx context.Context, event string, fields map[string]any) {
	l.write(ctx, "info", event, fields)
}

func (l *Logger) Error(event string, fields map[string]any) {
	l.write(nil, "error", event, fields)
}

func (l *Logger) ErrorContext(ctx context.Context, event string, fields map[string]any) {
	l.write(ctx, "error", event, fields)
}

func (l *Logger) write(ctx context.Context, level string, event string, fields map[string]any) {
	if l == nil || l.out == nil {
		return
	}
	record := map[string]any{
		"ts":    time.Now().UTC().Format(time.RFC3339Nano),
		"level": level,
		"event": event,
	}
	for key, value := range fields {
		record[key] = value
	}
	if ctx != nil {
		spanContext := trace.SpanContextFromContext(ctx)
		if spanContext.HasTraceID() {
			record["trace_id"] = spanContext.TraceID().String()
		}
	}
	data, err := json.Marshal(record)
	if err != nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	_, _ = l.out.Write(append(data, '\n'))
}
