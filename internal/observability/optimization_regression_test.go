package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestForgetTenantPreventsStaleSeriesAndHandlesUnseenTenant(t *testing.T) {
	m := NewMetrics()

	// Calling forgetTenant on a tenant not yet in tenantLabels must still advance
	// forgetEpoch and never leave stale state behind.
	beforeEpoch := m.forgetEpoch.Load()
	m.forgetTenant("never-seen")
	if m.forgetEpoch.Load() != beforeEpoch+1 {
		t.Fatalf("expected forgetEpoch to advance for unseen tenant")
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					m.RecordQuery("ephemeral", "match", "ok", time.Millisecond, false)
					m.RecordCommitTail("ephemeral", 1)
				}
			}
		}()
	}
	for range 50 {
		m.forgetTenant("ephemeral")
	}
	close(stop)
	wg.Wait()
	m.forgetTenant("ephemeral")

	prom := string(m.SnapshotPrometheus())
	if strings.Contains(prom, `tenant="ephemeral"`) {
		t.Fatalf("forgotten tenant still present in prometheus output:\n%s", prom)
	}
}

func TestOperationMetricsStartFinishIsIdempotent(t *testing.T) {
	m := NewOperationMetrics()
	finish := m.Start("sync_op")
	finish(nil)
	finish(context.Canceled)
	finish(context.DeadlineExceeded)

	var out bytes.Buffer
	m.WritePrometheus(&out, "graphdb_test")
	text := out.String()
	if !strings.Contains(text, `graphdb_test_operations_inflight{operation="sync_op"} 0`) {
		t.Fatalf("expected inflight gauge to be 0 after duplicate finish calls, got:\n%s", text)
	}
	if !strings.Contains(text, `graphdb_test_operation_seconds_count{operation="sync_op",status="ok"} 1`) {
		t.Fatalf("expected exactly one completed observation, got:\n%s", text)
	}
	if strings.Contains(text, `status="canceled"`) || strings.Contains(text, `status="timeout"`) {
		t.Fatalf("duplicate finish calls should not record extra statuses:\n%s", text)
	}
}

func TestLoggerEnabledAndJSONEscaping(t *testing.T) {
	var nilLogger *Logger
	if nilLogger.Enabled() {
		t.Fatalf("nil logger must not be enabled")
	}
	if NewLogger(nil).Enabled() {
		t.Fatalf("logger with nil writer must not be enabled")
	}
	if NewLogger(io.Discard).Enabled() {
		t.Fatalf("discard logger must not be enabled")
	}

	var out bytes.Buffer
	logger := NewLogger(&out)
	if !logger.Enabled() {
		t.Fatalf("buffer logger must be enabled")
	}
	logger.Info("special_event", map[string]any{
		"quoted":  `a"b\c<tag>&more` + "\nline2",
		"unicode": "测试",
		"count":   42,
		"ok":      true,
		"nested":  map[string]int{"x": 1},
	})
	var decoded map[string]any
	if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
		t.Fatalf("logger emitted invalid JSON: %v\nraw: %s", err, out.String())
	}
	if decoded["event"] != "special_event" || decoded["level"] != "info" || decoded["unicode"] != "测试" {
		t.Fatalf("unexpected decoded log fields: %+v", decoded)
	}
	if decoded["quoted"] != "a\"b\\c<tag>&more\nline2" {
		t.Fatalf("escaped string round-trip mismatch: %q", decoded["quoted"])
	}
}
