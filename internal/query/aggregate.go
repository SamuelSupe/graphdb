package query

import (
	"fmt"
	"math"
	"strconv"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

const maxAggregateBuckets = 10000
const maxAggregateKeyBytes = 4 << 10
const maxAggregateTotalKeyBytes = 32 << 20

func aggregateResults(results []Result, specs []Aggregation) (map[string]any, error) {
	if len(specs) == 0 {
		return nil, nil
	}
	acc := newAggregateAccumulator(specs)
	for _, result := range results {
		if err := acc.add(result); err != nil {
			return nil, err
		}
	}
	return acc.results(), nil
}

type aggregateAccumulator struct {
	specs          []Aggregation
	states         []aggregateState
	remaining      *int
	remainingBytes *int
}

type aggregateState struct {
	count  int
	counts map[string]int
	sum    float64
	mean   float64
	min    float64
	max    float64
}

func newAggregateAccumulator(specs []Aggregation) *aggregateAccumulator {
	if len(specs) == 0 {
		return nil
	}
	limits := ActiveLimits()
	remaining := limits.MaxAggregateBuckets
	remainingBytes := limits.MaxAggregateTotalKeyBytes
	return newAggregateAccumulatorWithLimits(specs, &remaining, &remainingBytes)
}

func newAggregateAccumulatorWithLimits(specs []Aggregation, remaining, remainingBytes *int) *aggregateAccumulator {
	if len(specs) == 0 {
		return nil
	}
	return &aggregateAccumulator{
		specs:          specs,
		states:         make([]aggregateState, len(specs)),
		remaining:      remaining,
		remainingBytes: remainingBytes,
	}
}

func (a *aggregateAccumulator) add(result Result) error {
	return a.addRow(nil, &result)
}

func (a *aggregateAccumulator) addEntity(entity *graph.Entity) error {
	return a.addRow(entity, nil)
}

func (a *aggregateAccumulator) addRow(entity *graph.Entity, result *Result) error {
	if a == nil {
		return nil
	}
	for i, spec := range a.specs {
		state := &a.states[i]
		switch spec.Op {
		case "count":
			state.count++
		case "count_by":
			if state.counts == nil {
				state.counts = map[string]int{}
			}
			var raw any
			if entity != nil {
				raw = entityValue(entity, spec.Field)
			} else {
				raw = resultValue(*result, spec.Field)
			}
			key, err := formatAggregateKey(raw)
			if err != nil {
				return err
			}
			if _, exists := state.counts[key]; !exists {
				limits := ActiveLimits()
				if *a.remaining == 0 {
					return fmt.Errorf("%w: aggregate supports at most %d buckets", ErrLimitExceeded, limits.MaxAggregateBuckets)
				}
				if a.remainingBytes != nil {
					if *a.remainingBytes < len(key) {
						return fmt.Errorf("%w: aggregate key memory exceeds %d bytes", ErrLimitExceeded, limits.MaxAggregateTotalKeyBytes)
					}
					*a.remainingBytes -= len(key)
				}
				*a.remaining--
			}
			state.counts[key]++
		case "sum", "avg", "min", "max":
			var raw any
			if entity != nil {
				raw = entityValue(entity, spec.Field)
			} else {
				raw = resultValue(*result, spec.Field)
			}
			value, ok := asFloat(raw)
			if !ok {
				continue
			}
			if math.IsNaN(value) || math.IsInf(value, 0) {
				return fmt.Errorf("%w: aggregate %q requires finite numbers", ErrInvalid, aggregateName(spec))
			}
			if state.count == 0 || value < state.min {
				state.min = value
			}
			if state.count == 0 || value > state.max {
				state.max = value
			}
			state.count++
			switch spec.Op {
			case "sum":
				state.sum += value
				if math.IsInf(state.sum, 0) {
					return fmt.Errorf("%w: aggregate %q exceeds the numeric range", ErrLimitExceeded, aggregateName(spec))
				}
			case "avg":
				if state.count == 1 {
					state.mean = value
				} else if math.Signbit(state.mean) == math.Signbit(value) {
					state.mean += (value - state.mean) / float64(state.count)
				} else {
					// Opposite signs can overflow the subtraction above; each
					// weighted term here stays within the input's finite range.
					n := float64(state.count)
					state.mean = state.mean*((n-1)/n) + value/n
				}
			}
		}
	}
	return nil
}

func (a *aggregateAccumulator) results() map[string]any {
	if a == nil {
		return nil
	}
	out := map[string]any{}
	for i, spec := range a.specs {
		out[aggregateName(spec)] = a.states[i].value(spec)
	}
	return out
}

func (s aggregateState) value(spec Aggregation) any {
	switch spec.Op {
	case "count":
		return s.count
	case "count_by":
		if s.counts == nil {
			return map[string]int{}
		}
		return s.counts
	case "sum":
		return s.sum
	case "avg":
		if s.count == 0 {
			return nil
		}
		return s.mean
	case "min":
		if s.count == 0 {
			return nil
		}
		return s.min
	case "max":
		if s.count == 0 {
			return nil
		}
		return s.max
	default:
		return nil
	}
}

func formatAggregateKey(raw any) (string, error) {
	var key string
	switch v := graph.EqualityValue(raw).(type) {
	case string:
		key = v
	case nil:
		key = "<nil>"
	case bool:
		if v {
			key = "true"
		} else {
			key = "false"
		}
	case int:
		key = strconv.Itoa(v)
	case int64:
		key = strconv.FormatInt(v, 10)
	case float64:
		key = strconv.FormatFloat(v, 'g', -1, 64)
	default:
		key = fmt.Sprint(v)
	}
	maxKeyBytes := ActiveLimits().MaxAggregateKeyBytes
	if len(key) > maxKeyBytes {
		return "", fmt.Errorf("%w: count_by key exceeds %d bytes", ErrLimitExceeded, maxKeyBytes)
	}
	return key, nil
}

func aggregateName(spec Aggregation) string {
	if spec.Name != "" {
		return spec.Name
	}
	name := spec.Op
	if spec.Field != "" {
		name += "_" + spec.Field
	}
	return name
}
