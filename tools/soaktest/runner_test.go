package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/graph"
	"github.com/SamuelSupe/graphdb/v2/internal/query"
)

func TestStartupContainmentQueriesBeforeFirstWrite(t *testing.T) {
	g := graph.New()
	if err := g.ApplyCommit(graph.Commit{Version: 1, Mutations: schemaMutations()}); err != nil {
		t.Fatal(err)
	}
	roots := map[string]bool{}
	for round := int64(0); round < 3; round++ {
		for _, item := range queryCases(0, round, 1) {
			if item.request.Op != "traverse" || !strings.HasPrefix(item.request.ID, "environment:") {
				continue
			}
			if _, err := query.Execute(g, item.request); err != nil {
				t.Fatalf("startup traversal %s before any writer: %v", item.request.ID, err)
			}
			roots[item.request.ID] = true
		}
	}
	if len(roots) != 3 {
		t.Fatalf("startup environment coverage: %v", roots)
	}
}

func TestMaintenancePreservesFailuresAndIgnoresRunCancellation(t *testing.T) {
	for _, test := range []struct {
		name        string
		cancel      bool
		err         error
		wantFailure bool
	}{
		{"run_cancel", true, context.Canceled, false},
		{"request_deadline", false, context.DeadlineExceeded, true},
		{"failure_at_shutdown", true, errors.New("invalid catalog"), true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var output bytes.Buffer
			runner := &soakRunner{events: newEventWriter(&output)}
			var wg sync.WaitGroup
			wg.Add(1)
			calls := 0
			runner.periodic(ctx, &wg, "gc", time.Millisecond, func(context.Context, *registry) error {
				calls++
				if test.cancel || calls > 1 {
					cancel()
				}
				if calls > 1 {
					return context.Canceled
				}
				return test.err
			})
			wg.Wait()
			if calls == 0 || bytes.Contains(output.Bytes(), []byte(`"event":"gc_error"`)) != test.wantFailure {
				t.Fatalf("maintenance failure classification: calls=%d output=%s", calls, output.String())
			}
		})
	}
}

func TestSnapshotExportThrottle(t *testing.T) {
	runner := newSoakRunner(config{snapshotExportInterval: 5 * time.Minute}, nil, nil, nil, nil, nil, 0)
	now := time.Unix(100, 0)
	if !runner.tryStartSnapshotExport(now) {
		t.Fatal("first export was throttled")
	}
	if runner.tryStartSnapshotExport(now.Add(time.Second)) {
		t.Fatal("concurrent export was allowed")
	}
	runner.snapshotExportRunning.Store(false)
	if runner.tryStartSnapshotExport(now.Add(time.Minute)) {
		t.Fatal("export inside cooldown was allowed")
	}
	if !runner.tryStartSnapshotExport(now.Add(5 * time.Minute)) {
		t.Fatal("export after cooldown was throttled")
	}
}

func TestSnapshotExportThrottleConcurrentRace(t *testing.T) {
	runner := newSoakRunner(config{snapshotExportInterval: time.Hour}, nil, nil, nil, nil, nil, 0)
	now := time.Unix(1000, 0)
	var started sync.WaitGroup
	var wg sync.WaitGroup
	wins := make(chan struct{}, 32)
	gate := make(chan struct{})
	for i := 0; i < 32; i++ {
		started.Add(1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			started.Done()
			<-gate
			if runner.tryStartSnapshotExport(now) {
				wins <- struct{}{}
				runner.snapshotExportRunning.Store(false)
			}
		}()
	}
	started.Wait()
	close(gate)
	wg.Wait()
	close(wins)
	if len(wins) != 1 {
		t.Fatalf("concurrent snapshot export wins = %d, want 1", len(wins))
	}
}
