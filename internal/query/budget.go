package query

import (
	"context"
	"fmt"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"go.opentelemetry.io/otel/attribute"
)

const (
	defaultQueryCostLimit = 100000
	maxQueryCostLimit     = 1000000
)

type budget struct {
	ctx                   context.Context
	done                  <-chan struct{}
	cancel                context.CancelFunc
	limit                 int
	cost                  int
	scanned               int
	visited               int
	returned              int
	truncated             bool
	timedOut              bool
	profiler              *profiler
	lookup                IndexLookup
	entities              EntityLookup
	planner               PlannerStats
	authoritativeEntities bool
	borrowReadOnlyResults bool
	matchRows             *matchCandidateBuffer
	entityPredicate       func(graph.Entity) bool
	materializeReady      bool
	materializeFields     []string
	cachedQueryHash       string
}

func (b *budget) queryHash(request Request) string {
	if b != nil && b.cachedQueryHash != "" {
		return b.cachedQueryHash
	}
	hash := cursorQueryHash(request)
	if b != nil {
		b.cachedQueryHash = hash
	}
	return hash
}

func newBudget(parent context.Context, request Request, profiler *profiler, lookup IndexLookup, entities EntityLookup, planner PlannerStats) (*budget, context.CancelFunc) {
	ctx := parent
	if ctx == nil {
		ctx = context.Background()
	}
	cancel := func() {}
	if request.TimeoutMS > 0 {
		ctx, cancel = context.WithTimeout(ctx, time.Duration(request.TimeoutMS)*time.Millisecond)
	}
	limit := normalizedCostLimit(request.CostLimit)
	b := &budget{
		ctx: ctx, done: ctx.Done(), cancel: cancel, limit: limit, profiler: profiler,
		lookup: lookup, entities: entities, planner: planner,
	}
	if lookup != nil {
		b.ctx = context.WithValue(ctx, indexScanCostKey{}, func(cost int) error {
			b.scanned += cost
			return b.add(cost)
		})
	}
	return b, cancel
}

type indexScanCostKey struct{}

// ConsumeIndexScanCost charges candidates discarded inside an index iterator,
// before the query's result callback can account for them. Call synchronously.
func ConsumeIndexScanCost(ctx context.Context, cost int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if consume, ok := ctx.Value(indexScanCostKey{}).(func(int) error); ok {
		return consume(cost)
	}
	return nil
}

func normalizedCostLimit(limit int) int {
	if limit <= 0 {
		return ActiveLimits().DefaultCostLimit
	}
	return limit
}

func (b *budget) add(cost int) error {
	b.cost += cost
	if b.cost > b.limit {
		return fmt.Errorf("%w: cost %d exceeds limit %d", ErrLimitExceeded, b.cost, b.limit)
	}
	if b.done != nil && (b.cost == cost || (b.cost&63) == 0 || cost > 1) {
		select {
		case <-b.done:
			b.timedOut = true
			return b.ctx.Err()
		default:
		}
	}
	return nil
}

func (b *budget) check() error {
	if b.done == nil {
		return nil
	}
	select {
	case <-b.done:
		b.timedOut = true
		return b.ctx.Err()
	default:
	}
	return nil
}

func (b *budget) checkAdditionalCost(cost int) error {
	if err := b.check(); err != nil {
		return err
	}
	if cost <= 0 {
		return nil
	}
	remaining := b.limit - b.cost
	if remaining < 0 || cost > remaining {
		return fmt.Errorf(
			"%w: additional cost %d exceeds remaining limit %d",
			ErrLimitExceeded,
			cost,
			max(remaining, 0),
		)
	}
	return nil
}

func admitQuery(plan Plan, budget *budget) error {
	if plan.EstimatedCost > budget.limit {
		return fmt.Errorf("%w: estimated cost %d exceeds admission limit %d", ErrLimitExceeded, plan.EstimatedCost, budget.limit)
	}
	return budget.check()
}

func (b *budget) measure(name string, detail string, cost int, fn func() (int, error)) (err error) {
	ctx, span := startQueryOperatorSpan(b.ctx, name, detail, cost)
	if span == nil {
		if b.profiler == nil {
			_, err = fn()
			return err
		}
		return b.profiler.measure(name, detail, cost, fn)
	}
	previousCtx := b.ctx
	previousDone := b.done
	b.ctx = ctx
	b.done = ctx.Done()
	beforeScanned := b.scanned
	beforeVisited := b.visited
	beforeCost := b.cost
	rows := 0
	defer func() {
		b.ctx = previousCtx
		b.done = previousDone
		if span.IsRecording() {
			span.SetAttributes(
				attribute.Int("graphdb.query.operator.rows", rows),
				attribute.Int("graphdb.query.operator.scanned", b.scanned-beforeScanned),
				attribute.Int("graphdb.query.operator.visited", b.visited-beforeVisited),
				attribute.Int("graphdb.query.operator.cost", b.cost-beforeCost),
			)
		}
		endQueryOperatorSpan(span, err)
	}()
	err = b.profiler.measure(name, detail, cost, func() (int, error) {
		var measureErr error
		rows, measureErr = fn()
		return rows, measureErr
	})
	return err
}

func (b *budget) profile() []OperatorStat {
	return b.profiler.snapshot()
}

func (b *budget) stats() Stats {
	return Stats{
		Scanned:   b.scanned,
		Visited:   b.visited,
		Returned:  b.returned,
		Cost:      b.cost,
		TimedOut:  b.timedOut,
		Truncated: b.truncated,
	}
}
