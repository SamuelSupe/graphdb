package observability

import (
	"bufio"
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

// BufferedLogWriter wraps an io.Writer (such as os.Stdout) with a 64 KiB
// buffer and periodic background flush so high-QPS request logging does not
// issue one write syscall per HTTP request.
type BufferedLogWriter struct {
	mu     sync.Mutex
	bw     *bufio.Writer
	closed bool
	stopCh chan struct{}
	doneCh chan struct{}
}

func NewBufferedLogWriter(out io.Writer, flushInterval time.Duration) *BufferedLogWriter {
	if flushInterval <= 0 {
		flushInterval = 50 * time.Millisecond
	}
	w := &BufferedLogWriter{
		bw:     bufio.NewWriterSize(out, 64<<10),
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
	go func() {
		defer close(w.doneCh)
		ticker := time.NewTicker(flushInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				w.Flush()
			case <-w.stopCh:
				w.Flush()
				return
			}
		}
	}()
	return w
}

func (w *BufferedLogWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n, err := w.bw.Write(p)
	if err == nil && w.closed {
		err = w.bw.Flush()
	}
	return n, err
}

func (w *BufferedLogWriter) Flush() {
	w.mu.Lock()
	if w.bw.Buffered() > 0 {
		_ = w.bw.Flush()
	}
	w.mu.Unlock()
}

func (w *BufferedLogWriter) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	close(w.stopCh)
	w.mu.Unlock()
	<-w.doneCh
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.bw.Buffered() > 0 {
		return w.bw.Flush()
	}
	return nil
}

type Logger struct {
	mu  sync.Mutex
	out io.Writer
}

// LogHTTPRequest writes a structured http_request log entry directly without
// allocating an intermediate map[string]any per request.
func (l *Logger) LogHTTPRequest(ctx context.Context, tenant, method, path, route string, interrupted bool, status int, durationMS float64) {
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
	buf.WriteString(`{"ts":"`)
	var tsBuf [40]byte
	buf.Write(time.Now().UTC().AppendFormat(tsBuf[:0], time.RFC3339Nano))
	buf.WriteString(`","level":"info","event":"http_request","tenant":`)
	appendJSONString(buf, tenant)
	buf.WriteString(`,"method":`)
	appendJSONString(buf, method)
	buf.WriteString(`,"path":`)
	appendJSONString(buf, path)
	buf.WriteString(`,"route":`)
	appendJSONString(buf, route)
	buf.WriteString(`,"interrupted":`)
	if interrupted {
		buf.WriteString("true")
	} else {
		buf.WriteString("false")
	}
	buf.WriteString(`,"status":`)
	buf.Write(strconv.AppendInt(buf.AvailableBuffer(), int64(status), 10))
	buf.WriteString(`,"duration_ms":`)
	buf.Write(strconv.AppendFloat(buf.AvailableBuffer(), durationMS, 'g', -1, 64))
	if span := trace.SpanContextFromContext(ctx); span.HasTraceID() {
		buf.WriteString(`,"trace_id":`)
		appendJSONString(buf, span.TraceID().String())
	}
	buf.WriteString("}\n")

	l.writeRaw(buf.Bytes())
}

// LogQueryCompleted writes a structured query_completed or slow_query log line
// without allocating a map[string]any on every query.
func (l *Logger) LogQueryCompleted(
	ctx context.Context,
	slow bool,
	tenant, op, status string,
	durationMS float64,
	version int64,
	scanned, visited, returned, cost int,
	truncated bool,
	errMsg string,
) {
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
	buf.WriteString(`{"ts":"`)
	var tsBuf [40]byte
	buf.Write(time.Now().UTC().AppendFormat(tsBuf[:0], time.RFC3339Nano))
	if slow {
		buf.WriteString(`","level":"info","event":"slow_query","tenant":`)
	} else {
		buf.WriteString(`","level":"info","event":"query_completed","tenant":`)
	}
	appendJSONString(buf, tenant)
	buf.WriteString(`,"op":`)
	appendJSONString(buf, op)
	buf.WriteString(`,"status":`)
	appendJSONString(buf, status)
	buf.WriteString(`,"duration_ms":`)
	buf.Write(strconv.AppendFloat(buf.AvailableBuffer(), durationMS, 'g', -1, 64))
	buf.WriteString(`,"version":`)
	buf.Write(strconv.AppendInt(buf.AvailableBuffer(), version, 10))
	buf.WriteString(`,"scanned":`)
	buf.Write(strconv.AppendInt(buf.AvailableBuffer(), int64(scanned), 10))
	buf.WriteString(`,"visited":`)
	buf.Write(strconv.AppendInt(buf.AvailableBuffer(), int64(visited), 10))
	buf.WriteString(`,"returned":`)
	buf.Write(strconv.AppendInt(buf.AvailableBuffer(), int64(returned), 10))
	buf.WriteString(`,"cost":`)
	buf.Write(strconv.AppendInt(buf.AvailableBuffer(), int64(cost), 10))
	buf.WriteString(`,"truncated":`)
	if truncated {
		buf.WriteString("true")
	} else {
		buf.WriteString("false")
	}
	if errMsg != "" {
		buf.WriteString(`,"error":`)
		appendJSONString(buf, errMsg)
	}
	if ctx != nil {
		if span := trace.SpanContextFromContext(ctx); span.HasTraceID() {
			buf.WriteString(`,"trace_id":`)
			appendJSONString(buf, span.TraceID().String())
		}
	}
	buf.WriteString("}\n")

	l.writeRaw(buf.Bytes())
}

func (l *Logger) writeRaw(line []byte) {
	if bw, ok := l.out.(*BufferedLogWriter); ok {
		_, _ = bw.Write(line)
		return
	}
	l.mu.Lock()
	_, _ = l.out.Write(line)
	l.mu.Unlock()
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

	l.writeRaw(buf.Bytes())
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
