package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math"
	"strconv"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"
)

type Logger struct {
	mu  sync.Mutex
	out io.Writer
}

var logBufferPool = sync.Pool{
	New: func() any {
		return bytes.NewBuffer(make([]byte, 0, 256))
	},
}

func NewLogger(out io.Writer) *Logger {
	return &Logger{out: out}
}

func (l *Logger) Enabled() bool {
	return l != nil && l.out != nil && l.out != io.Discard
}

func (l *Logger) Info(event string, fields map[string]any) {
	l.write(nil, "info", event, fields)
}

func (l *Logger) Error(event string, fields map[string]any) {
	l.write(nil, "error", event, fields)
}

func (l *Logger) write(ctx context.Context, level string, event string, fields map[string]any) {
	if l == nil || l.out == nil || l.out == io.Discard {
		return
	}
	buf := logBufferPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer func() {
		if buf.Cap() <= 16<<10 {
			logBufferPool.Put(buf)
		}
	}()

	var enc *json.Encoder
	writeField := func(first *bool, key string, val any) error {
		if !*first {
			buf.WriteByte(',')
		}
		*first = false
		appendJSONKey(buf, key)
		switch v := val.(type) {
		case string:
			appendJSONString(buf, v)
		case int:
			buf.Write(strconv.AppendInt(buf.AvailableBuffer(), int64(v), 10))
		case int64:
			buf.Write(strconv.AppendInt(buf.AvailableBuffer(), v, 10))
		case uint64:
			buf.Write(strconv.AppendUint(buf.AvailableBuffer(), v, 10))
		case float64:
			if !math.IsNaN(v) && !math.IsInf(v, 0) {
				buf.Write(strconv.AppendFloat(buf.AvailableBuffer(), v, 'g', -1, 64))
				return nil
			}
			if enc == nil {
				enc = json.NewEncoder(buf)
				enc.SetEscapeHTML(true)
			}
			return enc.Encode(v)
		case bool:
			buf.Write(strconv.AppendBool(buf.AvailableBuffer(), v))
		default:
			if enc == nil {
				enc = json.NewEncoder(buf)
				enc.SetEscapeHTML(true)
			}
			if err := enc.Encode(val); err != nil {
				return err
			}
			// json.Encoder.Encode appends a trailing newline; strip it.
			b := buf.Bytes()
			if len(b) > 0 && b[len(b)-1] == '\n' {
				buf.Truncate(len(b) - 1)
			}
		}
		return nil
	}

	buf.WriteByte('{')
	first := true
	if _, override := fields["ts"]; !override {
		first = false
		buf.WriteString(`"ts":"`)
		var tsBuf [40]byte
		buf.Write(time.Now().UTC().AppendFormat(tsBuf[:0], time.RFC3339Nano))
		buf.WriteByte('"')
	}
	if _, override := fields["level"]; !override {
		if !first {
			buf.WriteByte(',')
		}
		first = false
		buf.WriteString(`"level":`)
		appendJSONString(buf, level)
	}
	if _, override := fields["event"]; !override {
		if !first {
			buf.WriteByte(',')
		}
		first = false
		buf.WriteString(`"event":`)
		appendJSONString(buf, event)
	}
	for key, value := range fields {
		if err := writeField(&first, key, value); err != nil {
			return
		}
	}
	if _, set := fields["trace_id"]; !set && ctx != nil {
		if span := trace.SpanContextFromContext(ctx); span.HasTraceID() {
			if err := writeField(&first, "trace_id", span.TraceID().String()); err != nil {
				return
			}
		}
	}
	buf.WriteString("}\n")

	l.mu.Lock()
	_, _ = l.out.Write(buf.Bytes())
	l.mu.Unlock()
}

func appendJSONKey(buf *bytes.Buffer, key string) {
	appendJSONString(buf, key)
	buf.WriteByte(':')
}

func appendJSONString(buf *bytes.Buffer, s string) {
	// Fast path for clean ASCII strings (almost all log keys/events/tenants).
	clean := true
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' || c >= 0x80 {
			clean = false
			break
		}
	}
	if clean {
		buf.WriteByte('"')
		buf.WriteString(s)
		buf.WriteByte('"')
		return
	}
	data, _ := json.Marshal(s)
	buf.Write(data)
}

func (l *Logger) InfoContext(ctx context.Context, event string, fields map[string]any) {
	l.write(ctx, "info", event, fields)
}

func (l *Logger) ErrorContext(ctx context.Context, event string, fields map[string]any) {
	l.write(ctx, "error", event, fields)
}
