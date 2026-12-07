package main

import (
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"sort"
	"sync"
	"time"
)

const maxLatencySamples = 65536

type registry struct {
	mu   sync.Mutex
	data map[string]*metric
}

type metric struct {
	count      int
	errors     int
	statuses   map[int]int
	latency    []time.Duration
	maxLatency time.Duration
}

type metricReport struct {
	P50US    int64       `json:"p50_us"`
	P95US    int64       `json:"p95_us"`
	P99US    int64       `json:"p99_us"`
	Name     string      `json:"name"`
	Count    int         `json:"count"`
	Errors   int         `json:"errors"`
	Statuses map[int]int `json:"statuses,omitempty"`
	P50MS    int64       `json:"p50_ms"`
	P95MS    int64       `json:"p95_ms"`
	P99MS    int64       `json:"p99_ms"`
	MaxMS    int64       `json:"max_ms"`
}

func newRegistry() *registry {
	return &registry{data: map[string]*metric{}}
}

func (r *registry) add(name string, latency time.Duration, status int, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m := r.data[name]
	if m == nil {
		m = &metric{statuses: map[int]int{}}
		r.data[name] = m
	}
	m.count++
	if err != nil {
		m.errors++
	}
	if status != 0 {
		m.statuses[status]++
	}
	if latency > m.maxLatency {
		m.maxLatency = latency
	}
	if len(m.latency) < maxLatencySamples {
		m.latency = append(m.latency, latency)
	} else if idx := rand.IntN(m.count); idx < maxLatencySamples {
		m.latency[idx] = latency
	}
}

func (r *registry) hasErrors() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, m := range r.data {
		if m.errors > 0 {
			return true
		}
	}
	return false
}

func (r *registry) print(w io.Writer) {
	for _, report := range r.snapshot() {
		fmt.Fprintf(w, "%-16s count=%-5d errors=%-4d p50=%-8s p95=%-8s p99=%-8s max=%-8s statuses=%v\n",
			report.Name, report.Count, report.Errors,
			time.Duration(report.P50MS)*time.Millisecond,
			time.Duration(report.P95MS)*time.Millisecond,
			time.Duration(report.P99MS)*time.Millisecond,
			time.Duration(report.MaxMS)*time.Millisecond,
			report.Statuses)
	}
}

func (r *registry) snapshot() []metricReport {
	type rawSnapshot struct {
		name       string
		count      int
		errors     int
		statuses   map[int]int
		latency    []time.Duration
		maxLatency time.Duration
	}
	r.mu.Lock()
	names := make([]string, 0, len(r.data))
	for name := range r.data {
		names = append(names, name)
	}
	sort.Strings(names)
	raw := make([]rawSnapshot, 0, len(names))
	for _, name := range names {
		m := r.data[name]
		statuses := make(map[int]int, len(m.statuses))
		for status, count := range m.statuses {
			statuses[status] = count
		}
		raw = append(raw, rawSnapshot{
			name:       name,
			count:      m.count,
			errors:     m.errors,
			statuses:   statuses,
			latency:    append([]time.Duration(nil), m.latency...),
			maxLatency: m.maxLatency,
		})
	}
	r.mu.Unlock()
	reports := make([]metricReport, 0, len(raw))
	for _, item := range raw {
		slices.Sort(item.latency)
		p50 := pct(item.latency, 50)
		p95 := pct(item.latency, 95)
		p99 := pct(item.latency, 99)
		reports = append(reports, metricReport{
			Name:     item.name,
			P50US:    p50.Microseconds(),
			P95US:    p95.Microseconds(),
			P99US:    p99.Microseconds(),
			Count:    item.count,
			Errors:   item.errors,
			Statuses: item.statuses,
			P50MS:    p50.Milliseconds(),
			P95MS:    p95.Milliseconds(),
			P99MS:    p99.Milliseconds(),
			MaxMS:    item.maxLatency.Milliseconds(),
		})
	}
	return reports
}

func pct(values []time.Duration, percentile int) time.Duration {
	if len(values) == 0 {
		return 0
	}
	if percentile >= 100 {
		return values[len(values)-1]
	}
	index := (len(values)*percentile + 99) / 100
	if index < 1 {
		index = 1
	}
	return values[index-1]
}
