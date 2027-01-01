package query

import (
	"fmt"
	"sync/atomic"
)

// LimitsConfig defines process-level defaults and ceilings for query execution.
// Zero fields fall back to DefaultLimitsConfig().
type LimitsConfig struct {
	DefaultLimit               int
	MaxLimit                   int
	MaxDepth                   int
	DefaultImpactDepth         int
	MaxPatternSteps            int
	DefaultCostLimit           int
	MaxCostLimit               int
	MaxTraverseFrontier        int
	MaxAggregateBuckets        int
	MaxAggregateKeyBytes       int
	MaxAggregateTotalKeyBytes  int
	MaxDistinctNeighborParents int
	MaxDistinctNeighborOffset  int
	MaxInFilterValues          int
	MaxTextQueryBytes          int
	// RangeScanSelectivity scales range/prefix index-scan estimates in (0, 1].
	// Default 1.0 preserves conservative full-kind admission estimates.
	RangeScanSelectivity float64
	// SortCostModel controls sort cost estimation: "linear" (default) or "nlogn".
	SortCostModel string
	// ClampOversizedRequests preserves legacy silent clamping of limit, depth,
	// and path.max_paths when true (default). When false, exceeding limits
	// returns ErrInvalid explicitly.
	ClampOversizedRequests *bool
}

func DefaultLimitsConfig() LimitsConfig {
	clamp := true
	return LimitsConfig{
		DefaultLimit:               defaultQueryLimit,
		MaxLimit:                   maxQueryLimit,
		MaxDepth:                   16,
		DefaultImpactDepth:         4,
		MaxPatternSteps:            8,
		DefaultCostLimit:           defaultQueryCostLimit,
		MaxCostLimit:               maxQueryCostLimit,
		MaxTraverseFrontier:        maxTraverseFrontier,
		MaxAggregateBuckets:        maxAggregateBuckets,
		MaxAggregateKeyBytes:       maxAggregateKeyBytes,
		MaxAggregateTotalKeyBytes:  maxAggregateTotalKeyBytes,
		MaxDistinctNeighborParents: 200,
		MaxDistinctNeighborOffset:  10000000,
		MaxInFilterValues:          maxInFilterValues,
		MaxTextQueryBytes:          maxTextQueryBytes,
		RangeScanSelectivity:       1.0,
		SortCostModel:              "linear",
		ClampOversizedRequests:     &clamp,
	}
}

func (c LimitsConfig) normalized() LimitsConfig {
	d := DefaultLimitsConfig()
	if c.DefaultLimit <= 0 {
		c.DefaultLimit = d.DefaultLimit
	}
	if c.MaxLimit <= 0 {
		c.MaxLimit = d.MaxLimit
	}
	if c.DefaultLimit > c.MaxLimit {
		c.DefaultLimit = c.MaxLimit
	}
	if c.MaxDepth <= 0 {
		c.MaxDepth = d.MaxDepth
	}
	if c.DefaultImpactDepth <= 0 {
		c.DefaultImpactDepth = d.DefaultImpactDepth
	}
	if c.DefaultImpactDepth > c.MaxDepth {
		c.DefaultImpactDepth = c.MaxDepth
	}
	if c.MaxPatternSteps <= 0 {
		c.MaxPatternSteps = d.MaxPatternSteps
	}
	if c.DefaultCostLimit <= 0 {
		c.DefaultCostLimit = d.DefaultCostLimit
	}
	if c.MaxCostLimit <= 0 {
		c.MaxCostLimit = d.MaxCostLimit
	}
	if c.DefaultCostLimit > c.MaxCostLimit {
		c.DefaultCostLimit = c.MaxCostLimit
	}
	if c.MaxTraverseFrontier <= 0 {
		c.MaxTraverseFrontier = d.MaxTraverseFrontier
	}
	if c.MaxAggregateBuckets <= 0 {
		c.MaxAggregateBuckets = d.MaxAggregateBuckets
	}
	if c.MaxAggregateKeyBytes <= 0 {
		c.MaxAggregateKeyBytes = d.MaxAggregateKeyBytes
	}
	if c.MaxAggregateTotalKeyBytes <= 0 {
		c.MaxAggregateTotalKeyBytes = d.MaxAggregateTotalKeyBytes
	}
	if c.MaxDistinctNeighborParents <= 0 {
		c.MaxDistinctNeighborParents = d.MaxDistinctNeighborParents
	}
	if c.MaxDistinctNeighborOffset <= 0 {
		c.MaxDistinctNeighborOffset = d.MaxDistinctNeighborOffset
	}
	if c.MaxInFilterValues <= 0 {
		c.MaxInFilterValues = d.MaxInFilterValues
	}
	if c.MaxTextQueryBytes <= 0 {
		c.MaxTextQueryBytes = d.MaxTextQueryBytes
	}
	if c.RangeScanSelectivity <= 0 || c.RangeScanSelectivity > 1 {
		c.RangeScanSelectivity = d.RangeScanSelectivity
	}
	if c.SortCostModel != "linear" && c.SortCostModel != "nlogn" {
		c.SortCostModel = d.SortCostModel
	}
	if c.ClampOversizedRequests == nil {
		clamp := true
		c.ClampOversizedRequests = &clamp
	}
	return c
}

func (c LimitsConfig) Validate() error {
	if c.RangeScanSelectivity != 0 && (c.RangeScanSelectivity < 0 || c.RangeScanSelectivity > 1) {
		return fmt.Errorf("range_scan_selectivity must be within (0, 1]")
	}
	if c.SortCostModel != "" && c.SortCostModel != "linear" && c.SortCostModel != "nlogn" {
		return fmt.Errorf("unsupported sort_cost_model %q", c.SortCostModel)
	}
	return nil
}

func (c LimitsConfig) clampOversized() bool {
	return c.ClampOversizedRequests == nil || *c.ClampOversizedRequests
}

var activeQueryLimits atomic.Pointer[LimitsConfig]

func init() {
	cfg := DefaultLimitsConfig()
	activeQueryLimits.Store(&cfg)
}

// ActiveLimits returns the currently configured process-wide query limits.
func ActiveLimits() LimitsConfig {
	if cfg := activeQueryLimits.Load(); cfg != nil {
		return *cfg
	}
	return DefaultLimitsConfig()
}

// ConfigureLimits updates process-wide query limits, filling zero values with defaults.
func ConfigureLimits(cfg LimitsConfig) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	normalized := cfg.normalized()
	activeQueryLimits.Store(&normalized)
	return nil
}

// ResetLimits restores default query limits (primarily for tests).
func ResetLimits() {
	cfg := DefaultLimitsConfig()
	activeQueryLimits.Store(&cfg)
}
