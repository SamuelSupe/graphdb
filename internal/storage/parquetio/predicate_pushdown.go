package parquetio

import (
	"bytes"
	"context"
	"sort"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

// PruneRowGroupsByteArrayInSet returns the sorted ordinals of row groups in
// reader whose column colIdx statistics could overlap ANY value in targets.
// Row groups lacking valid min/max statistics are conservatively retained
// (never false-pruned). When targets is empty, returns an empty non-nil slice.
func PruneRowGroupsByteArrayInSet(reader *pqfile.Reader, colIdx int, targets []string) []int {
	if reader == nil || colIdx < 0 {
		return nil
	}
	numRG := reader.NumRowGroups()
	if numRG == 0 || len(targets) == 0 {
		return []int{}
	}
	sorted := append([]string(nil), targets...)
	sort.Strings(sorted)
	// Deduplicate sorted targets.
	unique := sorted[:0]
	for _, s := range sorted {
		if len(unique) == 0 || unique[len(unique)-1] != s {
			unique = append(unique, s)
		}
	}

	selected := make([]int, 0, numRG)
	for rg := 0; rg < numRG; rg++ {
		minB, maxB, hasMin, hasMax, allNull := byteArrayRowGroupBounds(reader, rg, colIdx)
		if allNull {
			continue
		}
		if !hasMin && !hasMax {
			selected = append(selected, rg)
			continue
		}
		if byteArrayRangeMatchesAnyTarget(minB, maxB, hasMin, hasMax, unique) {
			selected = append(selected, rg)
		}
	}
	return selected
}

func byteArrayRangeMatchesAnyTarget(minB, maxB []byte, hasMin, hasMax bool, sortedTargets []string) bool {
	// Binary search for the first target >= minB (when hasMin).
	start := 0
	if hasMin {
		minStr := string(minB)
		start = sort.SearchStrings(sortedTargets, minStr)
	}
	if start >= len(sortedTargets) {
		return false
	}
	if !hasMax {
		return true
	}
	return bytes.Compare([]byte(sortedTargets[start]), maxB) <= 0
}

// PruneRowGroupsStringRange returns the sorted ordinals of row groups in reader
// whose byte-array/string column colIdx overlaps the interval bounded by
// optional lower/upper strings. Passing nil bounds leaves that side unbounded.
func PruneRowGroupsStringRange(
	reader *pqfile.Reader,
	colIdx int,
	lower *string,
	lowerInclusive bool,
	upper *string,
	upperInclusive bool,
) []int {
	if reader == nil || colIdx < 0 {
		return nil
	}
	numRG := reader.NumRowGroups()
	if numRG == 0 {
		return []int{}
	}
	if lower != nil && upper != nil {
		cmp := bytes.Compare([]byte(*lower), []byte(*upper))
		if cmp > 0 || (cmp == 0 && (!lowerInclusive || !upperInclusive)) {
			return []int{}
		}
	}
	selected := make([]int, 0, numRG)
	for rg := 0; rg < numRG; rg++ {
		minB, maxB, hasMin, hasMax, allNull := byteArrayRowGroupBounds(reader, rg, colIdx)
		if allNull {
			continue
		}
		if lower != nil && hasMax {
			cmp := bytes.Compare(maxB, []byte(*lower))
			if cmp < 0 || (cmp == 0 && !lowerInclusive) {
				continue
			}
		}
		if upper != nil && hasMin {
			cmp := bytes.Compare(minB, []byte(*upper))
			if cmp > 0 || (cmp == 0 && !upperInclusive) {
				continue
			}
		}
		selected = append(selected, rg)
	}
	return selected
}

// PruneRowGroupsStringPrefix prunes row groups for STARTS_WITH / prefix scans
// using the exact byte-lexicographic range [prefix, nextLexPrefix(prefix)).
func PruneRowGroupsStringPrefix(reader *pqfile.Reader, colIdx int, prefix string) []int {
	if reader == nil || colIdx < 0 {
		return nil
	}
	if prefix == "" {
		out := make([]int, reader.NumRowGroups())
		for i := range out {
			out[i] = i
		}
		return out
	}
	lower := prefix
	upper, hasUpper := nextLexicographicPrefix(prefix)
	if !hasUpper {
		return PruneRowGroupsStringRange(reader, colIdx, &lower, true, nil, false)
	}
	return PruneRowGroupsStringRange(reader, colIdx, &lower, true, &upper, false)
}

func nextLexicographicPrefix(prefix string) (string, bool) {
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xFF {
			b[i]++
			return string(b[:i+1]), true
		}
	}
	return "", false
}

// PruneRowGroupsInt64Range returns the sorted ordinals of row groups whose
// int64 column colIdx overlaps [minVal, maxVal] (nil leaves that side open).
func PruneRowGroupsInt64Range(reader *pqfile.Reader, colIdx int, minVal, maxVal *int64) []int {
	if reader == nil || colIdx < 0 {
		return nil
	}
	numRG := reader.NumRowGroups()
	if numRG == 0 {
		return []int{}
	}
	if minVal != nil && maxVal != nil && *minVal > *maxVal {
		return []int{}
	}
	selected := make([]int, 0, numRG)
	for rg := 0; rg < numRG; rg++ {
		rgMeta := reader.MetaData().RowGroup(rg)
		if colIdx >= rgMeta.NumColumns() {
			selected = append(selected, rg)
			continue
		}
		colMeta, err := rgMeta.ColumnChunk(colIdx)
		if err != nil {
			selected = append(selected, rg)
			continue
		}
		set, err := colMeta.StatsSet()
		if err != nil || !set {
			selected = append(selected, rg)
			continue
		}
		stats, err := colMeta.Statistics()
		if err != nil || stats == nil {
			selected = append(selected, rg)
			continue
		}
		if stats.HasNullCount() && rgMeta.NumRows() > 0 && stats.NullCount() >= rgMeta.NumRows() {
			continue
		}
		if !stats.HasMinMax() {
			selected = append(selected, rg)
			continue
		}
		intStats, ok := stats.(*metadata.Int64Statistics)
		if !ok {
			selected = append(selected, rg)
			continue
		}
		if minVal != nil && intStats.Max() < *minVal {
			continue
		}
		if maxVal != nil && intStats.Min() > *maxVal {
			continue
		}
		selected = append(selected, rg)
	}
	return selected
}

// byteArrayRowGroupBounds safely extracts min/max bounds for a BYTE_ARRAY /
// UTF8 column chunk, accounting for arrow-go's DefaultMaxStatsSize truncation
// hazard where Max() may be dropped when a value exceeds 4096 bytes.
func byteArrayRowGroupBounds(reader *pqfile.Reader, rg int, colIdx int) (minB, maxB []byte, hasMin, hasMax, allNull bool) {
	rgMeta := reader.MetaData().RowGroup(rg)
	if colIdx >= rgMeta.NumColumns() {
		return nil, nil, false, false, false
	}
	colMeta, err := rgMeta.ColumnChunk(colIdx)
	if err != nil {
		return nil, nil, false, false, false
	}
	set, err := colMeta.StatsSet()
	if err != nil || !set {
		return nil, nil, false, false, false
	}
	stats, err := colMeta.Statistics()
	if err != nil || stats == nil {
		return nil, nil, false, false, false
	}
	if stats.HasNullCount() && rgMeta.NumRows() > 0 && stats.NullCount() >= rgMeta.NumRows() {
		return nil, nil, false, false, true
	}
	if !stats.HasMinMax() {
		return nil, nil, false, false, false
	}
	bs, ok := stats.(*metadata.ByteArrayStatistics)
	if !ok {
		return nil, nil, false, false, false
	}
	rawMin := bs.Min()
	rawMax := bs.Max()
	// Arrow-go only populates Min/Max when value length <= DefaultMaxStatsSize.
	// If Max is empty, only trust it as an exact upper bound when the whole
	// uncompressed column chunk is smaller than DefaultMaxStatsSize.
	smallChunk := colMeta.TotalUncompressedSize() < parquet.DefaultMaxStatsSize
	if len(rawMin) > 0 || smallChunk {
		minB = rawMin
		hasMin = true
	}
	if len(rawMax) > 0 || smallChunk {
		maxB = rawMax
		hasMax = true
	}
	return minB, maxB, hasMin, hasMax, false
}

// ReadPreparedTableRowGroups reads only the selected columns and rowGroups from
// an already-admitted Parquet reader, skipping pruned row groups completely.
func ReadPreparedTableRowGroups(ctx context.Context, reader *pqfile.Reader, cols []int, rowGroups []int) (arrow.Table, error) {
	if err := ValidateParquetRowBudget(reader, rowGroups); err != nil {
		return nil, err
	}
	if err := prepareParquetPageIndexes(ctx, reader, rowGroups); err != nil {
		return nil, err
	}
	arrowReader, err := pqarrow.NewFileReader(reader, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		return nil, err
	}
	return arrowReader.ReadRowGroups(ctx, cols, rowGroups)
}
