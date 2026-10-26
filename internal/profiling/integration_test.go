package profiling

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/pprof/profile"
	"gopkg.in/DataDog/dd-trace-go.v1/profiler"
)

type uploadEvent struct {
	Attachments []string `json:"attachments"`
	Tags        string   `json:"tags_profiler"`
}

// Verify the pinned SDK's real wire format, including retry hooks. A mocked
// Start cannot catch loss of the second batch or a regression to delta heap.
func TestProfilerUploadsTwoBatchesAndRestarts(t *testing.T) {
	clearEnv(t)
	for key, value := range map[string]string{
		"DD_INSTRUMENTATION_TELEMETRY_ENABLED": "false",
		"DD_PROFILING_EXECUTION_TRACE_ENABLED": "false",
		"DD_PROFILING_AGENTLESS":               "false",
		"DD_PROFILING_OUTPUT_DIR":              "",
		"DD_PROFILING_UPLOAD_TIMEOUT":          "1s",
		"DD_PROFILING_DELTA":                   "true", // must be overridden by WithDeltaProfiles(false)
		"DD_ENV":                               "test", "DD_VERSION": "test-version", "DD_TAGS": "site:local",
	} {
		t.Setenv(key, value)
	}

	for _, status := range []int{http.StatusOK, http.StatusNotFound, http.StatusServiceUnavailable} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			var mu sync.Mutex
			var received []uploadEvent
			agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/profiling/v1/input" || r.Method != "POST" {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusNotFound)
					return
				}
				evt, err := readUpload(r)
				if err != nil {
					t.Error(err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				mu.Lock()
				received = append(received, evt)
				count := len(received)
				mu.Unlock()
				// Let a third batch queue before the second upload finishes. The
				// transport must still prevent a third request from being sent.
				if status == http.StatusOK && count%2 == 0 {
					time.Sleep(600 * time.Millisecond)
				}
				w.WriteHeader(status)
			}))
			defer agent.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			sdk := backend{
				start: func(opts ...profiler.Option) error {
					return profiler.Start(append(opts,
						profiler.WithPeriod(100*time.Millisecond), profiler.CPUDuration(100*time.Millisecond),
					)...)
				},
				stop: profiler.Stop,
			}
			defer profiler.Stop()
			cfg := config{service: "test-graphdb", agentAddr: agent.Listener.Addr().String()}
			for cycle := 1; cycle <= 2; cycle++ {
				runWindow(ctx, cfg, &testLogger{}, sdk)
				if ctx.Err() != nil {
					t.Fatalf("window did not terminate: %v", ctx.Err())
				}
				time.Sleep(250 * time.Millisecond) // no uploads in the idle phase
				mu.Lock()
				events := slices.Clone(received)
				mu.Unlock()
				attempts := 2 * cycle
				if status == http.StatusServiceUnavailable {
					attempts *= 2
				}
				if len(events) != attempts {
					t.Fatalf("received %d HTTP attempts, want %d", len(events), attempts)
				}
				for _, evt := range events {
					for _, name := range []string{"cpu.pprof", "heap.pprof", "goroutines.pprof"} {
						if !slices.Contains(evt.Attachments, name) {
							t.Fatalf("missing %s from %v", name, evt.Attachments)
						}
					}
					for _, name := range evt.Attachments {
						if !slices.Contains([]string{"cpu.pprof", "heap.pprof", "goroutines.pprof", "metrics.json"}, name) {
							t.Fatalf("unexpected attachment: %s", name)
						}
					}
					for _, tag := range []string{"service:test-graphdb", "env:test", "version:test-version", "site:local"} {
						if !strings.Contains(evt.Tags, tag) {
							t.Fatalf("missing tag %s in %s", tag, evt.Tags)
						}
					}
				}
			}
		})
	}
}

func readUpload(r *http.Request) (uploadEvent, error) {
	var evt uploadEvent
	reader, err := r.MultipartReader()
	if err != nil {
		return evt, err
	}
	for {
		part, err := reader.NextPart()
		if err == io.EOF {
			return evt, nil
		}
		if err != nil {
			return evt, err
		}
		data, err := io.ReadAll(part)
		_ = part.Close()
		if err != nil {
			return evt, err
		}
		if part.FormName() == "event" {
			if err := json.Unmarshal(data, &evt); err != nil {
				return evt, err
			}
		} else if strings.HasSuffix(part.FileName(), ".pprof") {
			p, err := profile.ParseData(data)
			if err != nil {
				return evt, fmt.Errorf("parse %s: %w", part.FileName(), err)
			}
			if err := p.CheckValid(); err != nil {
				return evt, err
			}
		}
	}
}
