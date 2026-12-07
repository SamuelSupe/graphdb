// Package profiling owns GraphDB's process-wide dd-trace-go profiler.
// It does not initialize the Datadog tracer or change OpenTelemetry providers.
package profiling

import (
	"context"
	"io"
	"net/http"
	"sync"
	"time"

	"gopkg.in/DataDog/dd-trace-go.v1/profiler"
)

type Logger interface {
	Info(string, map[string]any)
	Error(string, map[string]any)
}

type backend struct {
	start func(...profiler.Option) error
	stop  func()
}

// Start begins a two-batch window immediately, and repeats every 15 minutes.
// service is the resolved GRAPHDB_SERVICE_NAME. Only serve calls this function;
// offline commands never start background profiling. The returned stop function
// is idempotent and waits for collection and uploads to release their resources.
func Start(ctx context.Context, service string, logger Logger) func() {
	cfg, err := configFromEnv(service)
	if err == nil && cfg.enabled {
		err = setSDKDefaults()
	}
	if err != nil {
		logger.Error("profiling_start_failed", map[string]any{"error": err.Error()})
		return func() {}
	}
	if !cfg.enabled {
		return func() {}
	}
	logger.Info("profiling_enabled", map[string]any{
		"service": cfg.service, "agent_addr": cfg.agentAddr,
		"cycle_interval": cycleInterval.String(), "profile_period": profilePeriod.String(),
		"batches_per_cycle": batchesPerCycle, "profile_types": []string{"cpu", "heap", "goroutine"},
		"delta_profiles": false,
	})
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		runSchedule(ctx, cycleInterval, func(ctx context.Context) {
			runWindow(ctx, cfg, logger, backend{profiler.Start, profiler.Stop})
		})
	}()
	var once sync.Once
	return func() {
		once.Do(cancel)
		<-done
	}
}

func runSchedule(ctx context.Context, interval time.Duration, window func(context.Context)) {
	// Anchor the cadence to startup, not upload completion. Slow uploads cannot
	// overlap windows; a canceled process never starts the next window.
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		window(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func runWindow(ctx context.Context, cfg config, logger Logger, sdk backend) {
	ctx, cancel := context.WithTimeout(ctx, windowTimeout)
	defer cancel()
	observer := newUploadObserver(logger)
	transport := http.DefaultTransport.(*http.Transport).Clone()
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: &windowTransport{ctx, observer.done, transport}}
	err := sdk.start(
		profiler.WithService(cfg.service), profiler.WithAgentAddr(cfg.agentAddr),
		profiler.WithProfileTypes(profiler.CPUProfile, profiler.HeapProfile, profiler.GoroutineProfile),
		profiler.WithDeltaProfiles(false),
		profiler.WithPeriod(profilePeriod), profiler.CPUDuration(profilePeriod),
		profiler.WithUploadTimeout(uploadTimeout), profiler.WithHTTPClient(client),
		profiler.WithStatsd(observer), profiler.WithLogStartup(false),
	)
	if err != nil {
		logger.Error("profiling_start_failed", map[string]any{"error": err.Error()})
		return
	}
	// Stop cancels in-flight collection/upload. Wait for actual completion of
	// both batches instead of racing the second upload with a two-minute timer.
	select {
	case <-observer.done:
	case <-ctx.Done():
		if ctx.Err() == context.DeadlineExceeded {
			logger.Error("profiling_window_timeout", map[string]any{"timeout": windowTimeout.String()})
		}
	}
	cancel()
	sdk.stop()
}

// windowTransport prevents a queued third batch from reaching the collector
// after two terminal upload outcomes, even if the scheduler is delayed. It
// also cancels in-flight requests when the window ends.
type windowTransport struct {
	ctx  context.Context
	done <-chan struct{}
	base http.RoundTripper
}

func (t *windowTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	select {
	case <-t.done:
		return nil, context.Canceled
	default:
	}
	if err := t.ctx.Err(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(req.Context())
	stop := context.AfterFunc(t.ctx, cancel)
	cleanup := func() { stop(); cancel() }
	resp, err := t.base.RoundTrip(req.Clone(ctx))
	if err != nil {
		cleanup()
		return resp, err
	}
	resp.Body = &responseBody{ReadCloser: resp.Body, cleanup: cleanup}
	return resp, nil
}

type responseBody struct {
	io.ReadCloser
	cleanup func()
}

func (b *responseBody) Close() error {
	defer b.cleanup()
	return b.ReadCloser.Close()
}
