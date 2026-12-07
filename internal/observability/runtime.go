package observability

import (
	"bytes"
	"io"
	"runtime"
	"runtime/metrics"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/buildinfo"
)

var processStarted = time.Now()

var runtimeMetricDefinitions = [...]struct{ source, name, help, kind string }{
	{"/memory/classes/heap/objects:bytes", "graphdb_go_heap_objects_bytes", "Bytes occupied by live or unswept heap objects.", "gauge"},
	{"/memory/classes/total:bytes", "graphdb_go_memory_reserved_bytes", "Memory mapped by the Go runtime; not process RSS.", "gauge"},
	{"/gc/heap/objects:objects", "graphdb_go_heap_objects", "Live or unswept heap object count.", "gauge"},
	{"/gc/heap/allocs:bytes", "graphdb_go_heap_allocated_bytes_total", "Cumulative bytes allocated on the Go heap.", "counter"},
	{"/gc/cycles/total:gc-cycles", "graphdb_go_gc_cycles_total", "Completed garbage collection cycles.", "counter"},
	{"/cpu/classes/gc/total:cpu-seconds", "graphdb_go_gc_cpu_seconds_total", "Estimated cumulative CPU seconds spent in garbage collection.", "counter"},
}

func WriteRuntimeMetrics(w io.Writer) {
	var b bytes.Buffer
	b.Grow(2048)
	build := buildinfo.Current()
	writeMetricHeader(&b, "graphdb_build_info", "Binary identity of the process serving this endpoint.", "gauge")
	b.WriteString("graphdb_build_info")
	writePromLabels(&b, []string{"version", "commit", "go_version"}, []string{build.Version, build.Commit, build.GoVersion})
	b.WriteString(" 1\n")
	writeScalar(&b, "graphdb_process_start_time_seconds", "Process instrumentation start time as Unix seconds.", "gauge", float64(processStarted.UnixNano())/1e9)
	writeScalar(&b, "graphdb_go_goroutines", "Current Go goroutines.", "gauge", float64(runtime.NumGoroutine()))

	var samples [len(runtimeMetricDefinitions)]metrics.Sample
	for i, definition := range runtimeMetricDefinitions {
		samples[i].Name = definition.source
	}
	metrics.Read(samples[:])
	for i, sample := range samples {
		var value float64
		switch sample.Value.Kind() {
		case metrics.KindUint64:
			value = float64(sample.Value.Uint64())
		case metrics.KindFloat64:
			value = sample.Value.Float64()
		default:
			continue
		}
		d := runtimeMetricDefinitions[i]
		writeScalar(&b, d.name, d.help, d.kind, value)
	}
	_, _ = w.Write(b.Bytes())
}
