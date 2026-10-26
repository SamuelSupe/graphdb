package profiling

import (
	"sync"
	"time"
)

// GuanceCloud dd-trace-go v0.0.1 invokes these hooks from the uploader. Never
// call profiler.Stop here: Stop joins that goroutine. The pinned SDK makes two
// HTTP attempts per batch and omits upload_error when both are retryable errors.
// Count the second upload_retry as the terminal failure for that batch.
type uploadObserver struct {
	mu        sync.Mutex
	completed int
	retries   int64
	done      chan struct{}
	logger    Logger
}

func newUploadObserver(logger Logger) *uploadObserver {
	return &uploadObserver{done: make(chan struct{}), logger: logger}
}

func (o *uploadObserver) Count(event string, count int64, tags []string, _ float64) error {
	if event == "datadog.profiling.go.collect_error" {
		o.logger.Error("profiling_collect_failed", map[string]any{"tags": tags})
		return nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.completed >= batchesPerCycle {
		return nil
	}
	status := "error"
	switch event {
	case "datadog.profiling.go.upload_success":
		status = "ok"
	case "datadog.profiling.go.upload_error":
	case "datadog.profiling.go.upload_retry":
		o.retries += count
		if o.retries < 2 {
			return nil
		}
	default:
		return nil
	}
	o.retries = 0
	o.completed++
	fields := map[string]any{"batch": o.completed, "status": status}
	if status == "ok" {
		o.logger.Info("profiling_upload_completed", fields)
	} else {
		o.logger.Error("profiling_upload_completed", fields)
	}
	if o.completed == batchesPerCycle {
		close(o.done)
	}
	return nil
}

func (*uploadObserver) Timing(string, time.Duration, []string, float64) error { return nil }
