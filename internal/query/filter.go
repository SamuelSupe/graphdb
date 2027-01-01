package query

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

func requestFilters(request Request) []Filter {
	filters := make([]Filter, len(request.Where), len(request.Where)+len(request.Filters))
	copy(filters, request.Where)
	if len(request.Filters) == 0 {
		return filters
	}
	if len(request.Filters) == 1 {
		for field, value := range request.Filters {
			filters = append(filters, Filter{Field: field, Op: "eq", Value: value})
		}
		return filters
	}
	keys := make([]string, 0, len(request.Filters))
	for field := range request.Filters {
		keys = append(keys, field)
	}
	slices.Sort(keys)
	for _, field := range keys {
		filters = append(filters, Filter{Field: field, Op: "eq", Value: request.Filters[field]})
	}
	return filters
}

func requestIndexFilters(request Request) []Filter {
	filters := requestFilters(request)
	if request.WhereExpr != nil {
		filters = appendTopLevelAndFilters(filters, request.WhereExpr)
	}
	return filters
}

func appendTopLevelAndFilters(filters []Filter, expr *FilterExpr) []Filter {
	if expr == nil {
		return filters
	}
	op := strings.ToLower(strings.TrimSpace(expr.Op))
	if expr.Field != "" {
		filters = append(filters, Filter{Field: expr.Field, Op: op, Value: expr.Value})
		return filters
	}
	if op == "and" {
		for i := range expr.Children {
			filters = appendTopLevelAndFilters(filters, &expr.Children[i])
		}
	}
	return filters
}

func requestEntityMatches(request *Request, entity *graph.Entity) bool {
	if request.Kind != "" && entity.Kind != request.Kind {
		return false
	}
	if !entityMatches(entity, request.Where) {
		return false
	}
	for field, expected := range request.Filters {
		actual, exists := entityFilterValue(entity, field)
		if !exists || !valuesEqual(actual, expected) {
			return false
		}
	}
	return entityExprMatches(entity, request.WhereExpr)
}

func indexedField(field string) (string, bool) {
	switch field {
	case "", "id", "kind", "version", "labels", "source", "external_id", "confidence", "source_priority", "created_at", "updated_at":
		return "", false
	}
	if strings.HasPrefix(field, "identity.") {
		return "", false
	}
	if strings.HasPrefix(field, "fields.") {
		name := strings.TrimPrefix(field, "fields.")
		return name, name != ""
	}
	return field, true
}

func entityMatches(entity *graph.Entity, filters []Filter) bool {
	for _, filter := range filters {
		actual, exists := entityFilterValue(entity, filter.Field)
		if !filterMatches(actual, exists, filter) {
			return false
		}
	}
	return true
}

func entityExprMatches(entity *graph.Entity, expr *FilterExpr) bool {
	if expr == nil {
		return true
	}
	return filterExprMatches(expr, func(filter Filter) bool {
		actual, exists := entityFilterValue(entity, filter.Field)
		return filterMatches(actual, exists, filter)
	})
}

func edgeMatches(edge graph.Edge, filters []Filter) bool {
	for _, filter := range filters {
		actual, exists := edgeFilterValue(edge, filter.Field)
		if !filterMatches(actual, exists, filter) {
			return false
		}
	}
	return true
}

func requestEdgeMatches(request Request, edge graph.Edge) bool {
	if !edgeMatches(edge, request.EdgeWhere) {
		return false
	}
	return edgeExprMatches(edge, request.EdgeWhereExpr)
}

func edgeExprMatches(edge graph.Edge, expr *FilterExpr) bool {
	if expr == nil {
		return true
	}
	return filterExprMatches(expr, func(filter Filter) bool {
		actual, exists := edgeFilterValue(edge, filter.Field)
		return filterMatches(actual, exists, filter)
	})
}

func filterExprMatches(expr *FilterExpr, leaf func(Filter) bool) bool {
	if expr == nil {
		return true
	}
	op := strings.ToLower(expr.Op)
	if op == "" && expr.Field != "" {
		op = "eq"
	}
	switch op {
	case "and":
		for i := range expr.Children {
			if !filterExprMatches(&expr.Children[i], leaf) {
				return false
			}
		}
		return true
	case "or":
		for i := range expr.Children {
			if filterExprMatches(&expr.Children[i], leaf) {
				return true
			}
		}
		return false
	case "not":
		if len(expr.Children) == 0 {
			return true
		}
		return !filterExprMatches(&expr.Children[0], leaf)
	default:
		return leaf(Filter{Field: expr.Field, Op: op, Value: expr.Value})
	}
}

func filterMatches(actual any, exists bool, filter Filter) bool {
	op := filter.Op
	if op == "" {
		op = "eq"
	}
	if op == "exists" {
		want, ok := filter.Value.(bool)
		if !ok {
			want = true
		}
		return exists == want
	}
	if !exists {
		return false
	}
	if timestamp, ok := actual.(time.Time); ok {
		switch op {
		case "eq", "neq", "in", "gt", "gte", "lt", "lte":
			return timestampFilterMatches(timestamp, filter.Value, op)
		}
		actual = timestamp.UTC().Format(timeSortLayout)
	}
	switch op {
	case "eq":
		return valuesEqual(actual, filter.Value)
	case "neq":
		return !valuesEqual(actual, filter.Value)
	case "in":
		if actualStr, ok := actual.(string); ok {
			switch values := filter.Value.(type) {
			case []string:
				for _, value := range values {
					if actualStr == value {
						return true
					}
				}
				return false
			case []any:
				for _, value := range values {
					if s, ok := value.(string); ok {
						if actualStr == s {
							return true
						}
						continue
					}
					if valuesEqual(actual, value) {
						return true
					}
				}
				return false
			}
		}
		for _, value := range anySlice(filter.Value) {
			if valuesEqual(actual, value) {
				return true
			}
		}
		return false
	case "gt", "gte", "lt", "lte":
		return compareFilter(actual, filter.Value, op)
	case "prefix":
		return strings.HasPrefix(canonicalScalarText(actual), canonicalScalarText(filter.Value))
	case "contains":
		if actualStr, ok := actual.(string); ok {
			if wantStr, ok := filter.Value.(string); ok {
				return containsFold(actualStr, wantStr)
			}
			return containsFold(actualStr, canonicalScalarText(filter.Value))
		}
		if values, ok := actual.([]any); ok {
			for _, value := range values {
				if valuesEqual(value, filter.Value) {
					return true
				}
			}
			return false
		}
		if values, ok := actual.([]string); ok {
			if wantStr, ok := filter.Value.(string); ok {
				for _, value := range values {
					if value == wantStr {
						return true
					}
				}
				return false
			}
			for _, value := range values {
				if valuesEqual(value, filter.Value) {
					return true
				}
			}
			return false
		}
		if values, ok := reflectSlice(actual); ok {
			for _, value := range values {
				if valuesEqual(value, filter.Value) {
					return true
				}
			}
			return false
		}
		return containsFold(canonicalScalarText(actual), canonicalScalarText(filter.Value))
	case "fuzzy":
		return fuzzyMatch(canonicalScalarText(actual), canonicalScalarText(filter.Value))
	default:
		return false
	}
}

func timestampFilterMatches(actual time.Time, expected any, op string) bool {
	if op == "in" {
		for _, value := range anySlice(expected) {
			if timestampFilterMatches(actual, value, "eq") {
				return true
			}
		}
		return false
	}
	right, err := parseTimestampFilterValue(expected)
	if err != nil {
		return false
	}
	comparison := actual.Compare(right)
	switch op {
	case "eq":
		return comparison == 0
	case "neq":
		return comparison != 0
	case "gt":
		return comparison > 0
	case "gte":
		return comparison >= 0
	case "lt":
		return comparison < 0
	case "lte":
		return comparison <= 0
	}
	return false
}

// Date literals represent UTC midnight; numeric literals are Unix milliseconds.
func parseTimestampFilterValue(value any) (time.Time, error) {
	if timestamp, ok := value.(time.Time); ok {
		return timestamp, nil
	}
	if number, ok := asFloat(value); ok {
		if math.IsNaN(number) || math.IsInf(number, 0) || number < -62135596800000 || number >= 253402300800000 || math.Trunc(number) != number {
			return time.Time{}, fmt.Errorf("invalid Unix millisecond timestamp")
		}
		return time.UnixMilli(int64(number)).UTC(), nil
	}
	if text, ok := value.(string); ok {
		if timestamp, err := time.Parse(time.RFC3339Nano, text); err == nil {
			return timestamp, nil
		}
		if timestamp, err := time.Parse("2006-01-02", text); err == nil {
			return timestamp, nil
		}
	}
	return time.Time{}, fmt.Errorf("timestamp must be RFC3339, YYYY-MM-DD, or integer Unix milliseconds")
}

func edgeFilterValue(edge graph.Edge, field string) (any, bool) {
	switch field {
	case "", "id":
		return edge.ID, true
	case "type", "relation_type":
		return edge.Type, true
	case "from":
		return edge.From, true
	case "to":
		return edge.To, true
	case "source":
		return edge.Source, true
	case "external_id":
		return edge.ExternalID, true
	case "confidence":
		return edge.Confidence, true
	case "source_priority":
		return edge.SourceRank, true
	case "created_at":
		return edge.CreatedAt, true
	case "updated_at":
		return edge.UpdatedAt, true
	}
	if strings.HasPrefix(field, "fields.") {
		name := strings.TrimPrefix(field, "fields.")
		if name == "" {
			return nil, false
		}
		value, ok := edge.Fields[name]
		return value, ok
	}
	value, ok := edge.Fields[field]
	return value, ok
}

func entityFilterValue(entity *graph.Entity, field string) (any, bool) {
	if field == "labels" {
		if value, ok := entity.Fields[graph.ReservedLabelsField]; ok {
			return value, true
		}
	}
	switch field {
	case "", "id":
		return entity.ID, true
	case "kind":
		return entity.Kind, true
	case "version":
		return entity.Version, true
	case "source":
		return entity.Source, true
	case "external_id":
		return entity.ExternalID, true
	case "confidence":
		return entity.Confidence, true
	case "source_priority":
		return entity.SourceRank, true
	case "created_at":
		return entity.CreatedAt, true
	case "updated_at":
		return entity.UpdatedAt, true
	}
	if strings.HasPrefix(field, "identity.") {
		name := strings.TrimPrefix(field, "identity.")
		if name == "" {
			return nil, false
		}
		value, ok := entity.Identity[name]
		return value, ok
	}
	if strings.HasPrefix(field, "fields.") {
		name := strings.TrimPrefix(field, "fields.")
		if name == "" {
			return nil, false
		}
		value, ok := entity.Fields[name]
		return value, ok
	}
	value, ok := entity.Fields[field]
	return value, ok
}

func entityValue(entity *graph.Entity, field string) any {
	if field == "labels" {
		if value, ok := entity.Fields[graph.ReservedLabelsField]; ok {
			return value
		}
	}
	switch field {
	case "", "id":
		return entity.ID
	case "kind":
		return entity.Kind
	case "source":
		return entity.Source
	case "external_id":
		return entity.ExternalID
	case "confidence":
		return entity.Confidence
	case "source_priority":
		return entity.SourceRank
	case "created_at":
		return entity.CreatedAt.UTC().Format(timeSortLayout)
	case "updated_at":
		return entity.UpdatedAt.UTC().Format(timeSortLayout)
	}
	if strings.HasPrefix(field, "identity.") {
		name := strings.TrimPrefix(field, "identity.")
		if name == "" {
			return nil
		}
		return entity.Identity[name]
	}
	if strings.HasPrefix(field, "fields.") {
		name := strings.TrimPrefix(field, "fields.")
		if name == "" {
			return nil
		}
		return entity.Fields[name]
	}
	return entity.Fields[field]
}

func compareFilter(actual any, expected any, op string) bool {
	left, leftOK := asFloat(actual)
	right, rightOK := asFloat(expected)
	if leftOK && rightOK {
		return compareFloat(left, right, op)
	}
	leftText := canonicalScalarText(actual)
	rightText := canonicalScalarText(expected)
	switch op {
	case "gt":
		return leftText > rightText
	case "gte":
		return leftText >= rightText
	case "lt":
		return leftText < rightText
	case "lte":
		return leftText <= rightText
	default:
		return false
	}
}

func valuesEqual(left any, right any) bool {
	if left == nil || right == nil {
		return left == right
	}
	if timestamp, ok := left.(time.Time); ok {
		return timestampFilterMatches(timestamp, right, "eq")
	}
	if text, ok := left.(string); ok {
		other, ok := right.(string)
		return ok && text == other
	}
	leftNumber, leftOK := asFloat(left)
	rightNumber, rightOK := asFloat(right)
	if leftOK && rightOK {
		return leftNumber == rightNumber
	}
	if isSliceValue(left) && isSliceValue(right) {
		leftSlice := anySlice(left)
		rightSlice := anySlice(right)
		if len(leftSlice) != len(rightSlice) {
			return false
		}
		for i := range leftSlice {
			if !valuesEqual(leftSlice[i], rightSlice[i]) {
				return false
			}
		}
		return true
	}
	if leftMap, ok := asStringMap(left); ok {
		rightMap, ok := asStringMap(right)
		if !ok || len(leftMap) != len(rightMap) {
			return false
		}
		for k, lv := range leftMap {
			rv, exists := rightMap[k]
			if !exists || !valuesEqual(lv, rv) {
				return false
			}
		}
		return true
	}
	return reflect.DeepEqual(left, right)
}

func asStringMap(v any) (map[string]any, bool) {
	switch m := v.(type) {
	case map[string]any:
		return m, true
	case graph.Fields:
		return map[string]any(m), true
	default:
		return nil, false
	}
}

func isSliceValue(v any) bool {
	if v == nil {
		return false
	}
	switch v.(type) {
	case []any, []string, []int, []int64, []float64, []bool:
		return true
	default:
		return reflect.TypeOf(v).Kind() == reflect.Slice
	}
}

func compareFloat(left, right float64, op string) bool {
	switch op {
	case "gt":
		return left > right
	case "gte":
		return left >= right
	case "lt":
		return left < right
	case "lte":
		return left <= right
	default:
		return false
	}
}

func anySlice(value any) []any {
	switch typed := value.(type) {
	case []any:
		return typed
	case []string:
		out := make([]any, len(typed))
		for i, value := range typed {
			out[i] = value
		}
		return out
	default:
		if reflectedSlice, ok := reflectSlice(value); ok {
			return reflectedSlice
		}
		return []any{value}
	}
}

func reflectSlice(value any) ([]any, bool) {
	if value == nil {
		return nil, false
	}
	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Slice, reflect.Array:
	default:
		return nil, false
	}
	out := make([]any, reflected.Len())
	for i := 0; i < reflected.Len(); i++ {
		out[i] = reflected.Index(i).Interface()
	}
	return out, true
}

func indexableFilterValues(values []any) bool {
	for _, value := range values {
		if !indexableFilterValue(value) {
			return false
		}
	}
	return true
}

func indexableFilterValue(value any) bool {
	switch value.(type) {
	case nil, string, bool, float64, int, int64, json.Number:
		return true
	default:
		return false
	}
}

func canonicalScalarText(value any) string {
	switch typed := value.(type) {
	case string:
		return typed
	case float64:
		if !math.IsNaN(typed) && !math.IsInf(typed, 0) && math.Trunc(typed) == typed && math.Abs(typed) <= 1e20 {
			if typed == 0 {
				return "0"
			}
			return strconv.FormatFloat(typed, 'f', -1, 64)
		}
		return strconv.FormatFloat(typed, 'g', -1, 64)
	case float32:
		f := float64(typed)
		if !math.IsNaN(f) && !math.IsInf(f, 0) && math.Trunc(f) == f && math.Abs(f) <= 1e20 {
			if f == 0 {
				return "0"
			}
			return strconv.FormatFloat(f, 'f', -1, 32)
		}
		return strconv.FormatFloat(f, 'g', -1, 32)
	case int:
		return strconv.Itoa(typed)
	case int64:
		return strconv.FormatInt(typed, 10)
	case int32:
		return strconv.FormatInt(int64(typed), 10)
	case json.Number:
		if f, err := typed.Float64(); err == nil {
			return canonicalScalarText(f)
		}
		return typed.String()
	default:
		return fmt.Sprint(value)
	}
}

func asFloat(value any) (float64, bool) {
	switch typed := value.(type) {
	case float64:
		return typed, true
	case float32:
		return float64(typed), true
	case int:
		return float64(typed), true
	case int64:
		return float64(typed), true
	case int32:
		return float64(typed), true
	case int16:
		return float64(typed), true
	case int8:
		return float64(typed), true
	case uint:
		return float64(typed), true
	case uint64:
		return float64(typed), true
	case uint32:
		return float64(typed), true
	case uint16:
		return float64(typed), true
	case uint8:
		return float64(typed), true
	case json.Number:
		value, err := typed.Float64()
		return value, err == nil
	default:
		return 0, false
	}
}

func fuzzyMatch(text, pattern string) bool {
	if pattern == "" {
		return true
	}
	patternOffset := 0
	want, size := utf8.DecodeRuneInString(pattern)
	want = unicode.ToLower(want)
	for _, ch := range text {
		if unicode.ToLower(ch) != want {
			continue
		}
		patternOffset += size
		if patternOffset == len(pattern) {
			return true
		}
		want, size = utf8.DecodeRuneInString(pattern[patternOffset:])
		want = unicode.ToLower(want)
	}
	return false
}

func containsFold(s, substr string) bool {
	if substr == "" {
		return true
	}
	if isASCIIString(s) && isASCIIString(substr) {
		if len(substr) > len(s) {
			return false
		}
		// Keep zero-alloc naive scan only for short needles; longer needles use
		// linear-time strings.Contains over ASCII-lowercased copies to prevent
		// quadratic O(N*M) CPU DoS bypassing query timeout/cost budgets.
		if len(substr) <= 32 {
			first := asciiLower(substr[0])
			limit := len(s) - len(substr)
			for i := 0; i <= limit; i++ {
				if asciiLower(s[i]) != first {
					continue
				}
				matched := true
				for j := 1; j < len(substr); j++ {
					if asciiLower(s[i+j]) != asciiLower(substr[j]) {
						matched = false
						break
					}
				}
				if matched {
					return true
				}
			}
			return false
		}
		return strings.Contains(asciiLowerString(s), asciiLowerString(substr))
	}
	return strings.Contains(strings.ToLower(s), strings.ToLower(substr))
}

func asciiLowerString(s string) string {
	var b []byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			if b == nil {
				b = make([]byte, len(s))
				copy(b, s[:i])
			}
			b[i] = c + ('a' - 'A')
		} else if b != nil {
			b[i] = c
		}
	}
	if b == nil {
		return s
	}
	return string(b)
}

func isASCIIString(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

func asciiLower(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

func filterText(value any) string {
	if text, ok := value.(string); ok {
		return text
	}
	return fmt.Sprint(value)
}
