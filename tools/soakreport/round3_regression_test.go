package main

import (
	"testing"
	"time"
)

func TestReportIgnoresZeroTimestamps(t *testing.T) {
	r := newReport(config{})
	t1 := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 5, 1, 10, 5, 0, 0, time.UTC)

	r.add(event{Kind: "note"}) // zero timestamp before any real event
	r.add(event{Kind: "note", At: t1})
	r.add(event{Kind: "note"}) // zero timestamp after real event
	r.add(event{Kind: "note", At: t2})

	if !r.firstAt.Equal(t1) || !r.lastAt.Equal(t2) {
		t.Fatalf("expected firstAt=%v lastAt=%v, got firstAt=%v lastAt=%v", t1, t2, r.firstAt, r.lastAt)
	}
}
