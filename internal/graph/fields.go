package graph

import (
	"encoding/json"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
)

var smallNumericIndexKeys = func() [128]string {
	var table [128]string
	for i := range table {
		table[i] = "n:" + strconv.Itoa(i)
	}
	return table
}()

// ScalarIndexKey uses the same float64 representation as persisted numeric
// fields so integer query literals address the same index entries.
func ScalarIndexKey(value any) (string, bool) {
	switch v := value.(type) {
	case nil:
		return "null", true
	case string:
		return "s:" + v, true
	case bool:
		if v {
			return "b:true", true
		}
		return "b:false", true
	case float64:
		return numericIndexKey(v), true
	case float32:
		return numericIndexKey(float64(v)), true
	case int:
		return numericIndexKey(float64(v)), true
	case int64:
		return numericIndexKey(float64(v)), true
	case int32:
		return numericIndexKey(float64(v)), true
	case int16:
		return numericIndexKey(float64(v)), true
	case int8:
		return numericIndexKey(float64(v)), true
	case uint:
		return numericIndexKey(float64(v)), true
	case uint64:
		return numericIndexKey(float64(v)), true
	case uint32:
		return numericIndexKey(float64(v)), true
	case uint16:
		return numericIndexKey(float64(v)), true
	case uint8:
		return numericIndexKey(float64(v)), true
	case json.Number:
		value, err := v.Float64()
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
			return "", false
		}
		return numericIndexKey(value), true
	default:
		return "", false
	}
}

func numericIndexKey(value float64) string {
	if value == 0 {
		return "n:0"
	}
	if value >= 0 && value < float64(len(smallNumericIndexKeys)) {
		i := int(value)
		if float64(i) == value {
			return smallNumericIndexKeys[i]
		}
	}
	var buf [32]byte
	buf[0] = 'n'
	buf[1] = ':'
	return string(strconv.AppendFloat(buf[:2], value, 'g', -1, 64))
}

func validFieldType(fieldType string) bool {
	switch fieldType {
	case "any", "string", "number", "bool", "object", "array":
		return true
	default:
		return false
	}
}

func valueMatchesType(value any, fieldType string) bool {
	if fieldType == "" || fieldType == "any" {
		return true
	}
	switch fieldType {
	case "string":
		_, ok := value.(string)
		return ok
	case "number":
		switch typed := value.(type) {
		case float64:
			return !math.IsNaN(typed) && !math.IsInf(typed, 0)
		case float32:
			f := float64(typed)
			return !math.IsNaN(f) && !math.IsInf(f, 0)
		case int, int64, int32, int16, int8, uint, uint64, uint32, uint16, uint8:
			return true
		case json.Number:
			f, err := typed.Float64()
			return err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
		default:
			return false
		}
	case "bool":
		_, ok := value.(bool)
		return ok
	case "object":
		_, ok := value.(map[string]any)
		if ok {
			return true
		}
		_, ok = value.(Fields)
		return ok
	case "array":
		_, ok := value.([]any)
		return ok
	default:
		return false
	}
}

func valueInEnum(value any, enum []any) bool {
	for _, allowed := range enum {
		if fieldValuesEqual(value, allowed) {
			return true
		}
	}
	return false
}

func fieldValuesEqual(left any, right any) bool {
	if left == nil && right == nil {
		return true
	}
	if ls, ok := left.(string); ok {
		rs, ok := right.(string)
		return ok && ls == rs
	}
	if lb, ok := left.(bool); ok {
		rb, ok := right.(bool)
		return ok && lb == rb
	}
	if lf, ok := left.(float64); ok {
		if rf, ok := right.(float64); ok {
			return lf == rf
		}
	}
	leftKey, leftOK := ScalarIndexKey(left)
	rightKey, rightOK := ScalarIndexKey(right)
	if leftOK && rightOK {
		return leftKey == rightKey
	}
	return reflect.DeepEqual(left, right)
}

// EqualityValue returns a read-only view of a normalized JSON field for grouping
// and uniqueness. Numeric equality ignores the sign of zero, including inside
// arrays and objects. Storage and content hashes must keep the original bits.
func EqualityValue(value any) any {
	out, _ := coalesceSignedZeros(value)
	return out
}

func coalesceSignedZeros(value any) (any, bool) {
	switch v := value.(type) {
	case float64:
		if v == 0 && math.Signbit(v) {
			return float64(0), true
		}
	case float32:
		if v == 0 && math.Signbit(float64(v)) {
			return float32(0), true
		}
	case []any:
		var out []any
		for i, item := range v {
			if normalized, changed := coalesceSignedZeros(item); changed {
				if out == nil {
					out = slices.Clone(v)
				}
				out[i] = normalized
			}
		}
		if out != nil {
			return out, true
		}
	case Fields:
		return coalesceSignedZeros(map[string]any(v))
	case map[string]any:
		var out map[string]any
		for key, item := range v {
			if normalized, changed := coalesceSignedZeros(item); changed {
				if out == nil {
					out = maps.Clone(v)
				}
				out[key] = normalized
			}
		}
		if out != nil {
			return out, true
		}
	}
	return value, false
}
