package profiling

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"gopkg.in/DataDog/dd-trace-go.v1/profiler"
)

type testLogger struct {
	mu     sync.Mutex
	events []string
}

func (l *testLogger) Info(event string, _ map[string]any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, event)
}
func (l *testLogger) Error(event string, fields map[string]any) { l.Info(event, fields) }

func TestScheduleCadenceAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		start := time.Now()
		var windows []time.Duration
		done := make(chan struct{})
		go func() {
			defer close(done)
			runSchedule(ctx, cycleInterval, func(context.Context) {
				windows = append(windows, time.Since(start))
				time.Sleep(2 * profilePeriod) // uploading takes part of each cycle
			})
		}()
		time.Sleep(33 * time.Minute)
		cancel()
		<-done
		want := []time.Duration{0, 15 * time.Minute, 30 * time.Minute}
		if !reflect.DeepEqual(windows, want) {
			t.Fatalf("windows = %v, want %v", windows, want)
		}
		time.Sleep(time.Hour)
		if len(windows) != 3 {
			t.Fatal("profiling restarted after cancellation")
		}
	})
}

func TestWindowTimeoutStopsSDK(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, stopped := false, false
		logger := &testLogger{}
		start := time.Now()
		runWindow(context.Background(), config{}, logger, backend{
			start: func(...profiler.Option) error { started = true; return nil },
			stop:  func() { stopped = true },
		})
		if !started || !stopped || time.Since(start) != windowTimeout {
			t.Fatalf("start %t stop %t duration %s", started, stopped, time.Since(start))
		}
		if !reflect.DeepEqual(logger.events, []string{"profiling_window_timeout"}) {
			t.Fatal(logger.events)
		}
	})
}

func TestWindowStartFailureDoesNotStopUnownedProfiler(t *testing.T) {
	logger := &testLogger{}
	runWindow(context.Background(), config{}, logger, backend{
		start: func(...profiler.Option) error { return errors.New("invalid SDK config") },
		stop:  func() { t.Fatal("stopped SDK after failed start") },
	})
	if !reflect.DeepEqual(logger.events, []string{"profiling_start_failed"}) {
		t.Fatal(logger.events)
	}
}

func TestWindowCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	stopped := false
	runWindow(ctx, config{}, &testLogger{}, backend{
		start: func(...profiler.Option) error { cancel(); return nil },
		stop:  func() { stopped = true },
	})
	if !stopped {
		t.Fatal("did not stop the profiler on shutdown")
	}
}

func TestStartDisabledAndCanceled(t *testing.T) {
	clearEnv(t)
	t.Setenv("DD_PROFILING_ENABLED", "false")
	stop := Start(context.Background(), "graphdb", &testLogger{})
	stop()
	stop()
	t.Setenv("DD_PROFILING_ENABLED", "true")
	for _, key := range []string{"DD_PROFILING_EXECUTION_TRACE_ENABLED", "DD_INSTRUMENTATION_TELEMETRY_ENABLED"} {
		t.Setenv(key, "false")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stop = Start(ctx, "graphdb", &testLogger{})
	stop()
	stop()
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestTransportRejectsThirdBatch(t *testing.T) {
	done := make(chan struct{})
	close(done)
	transport := &windowTransport{context.Background(), done, roundTripperFunc(func(*http.Request) (*http.Response, error) {
		t.Fatal("third batch reached network")
		return nil, nil
	})}
	req, _ := http.NewRequest("POST", "http://collector/profiling/v1/input", nil)
	if _, err := transport.RoundTrip(req); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v", err)
	}
}

func TestTransportCancelsInFlightUpload(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := &windowTransport{ctx, make(chan struct{}), roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		cancel()
		<-r.Context().Done()
		return nil, r.Context().Err()
	})}
	req, _ := http.NewRequest("POST", "http://collector/profiling/v1/input", nil)
	if _, err := transport.RoundTrip(req); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v", err)
	}
}
