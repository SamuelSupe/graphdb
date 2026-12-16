package graph

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
)

func validateFiniteSchemaValue(value any, depth int) error {
	if depth > fastFieldNormalizeMaxDepth {
		return fmt.Errorf("schema value nesting depth exceeded")
	}
	switch typed := value.(type) {
	case nil, string, bool, int, int64, int32, int16, int8, uint, uint64, uint32, uint16, uint8:
		return nil
	case float64:
		if math.IsNaN(typed) || math.IsInf(typed, 0) {
			return fmt.Errorf("non-finite floating point value")
		}
	case float32:
		if math.IsNaN(float64(typed)) || math.IsInf(float64(typed), 0) {
			return fmt.Errorf("non-finite floating point value")
		}
	case json.Number:
		v, err := typed.Float64()
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			return fmt.Errorf("invalid numeric value %q", typed)
		}
	case []any:
		for _, item := range typed {
			if err := validateFiniteSchemaValue(item, depth+1); err != nil {
				return err
			}
		}
	case []string, []bool, []int, []int64, []int32, []int16, []int8, []uint, []uint64, []uint32, []uint16, []uint8:
		return nil
	case []float64:
		for _, item := range typed {
			if math.IsNaN(item) || math.IsInf(item, 0) {
				return fmt.Errorf("non-finite floating point value")
			}
		}
	case []float32:
		for _, item := range typed {
			if math.IsNaN(float64(item)) || math.IsInf(float64(item), 0) {
				return fmt.Errorf("non-finite floating point value")
			}
		}
	case map[string]any:
		for _, item := range typed {
			if err := validateFiniteSchemaValue(item, depth+1); err != nil {
				return err
			}
		}
	case Fields:
		for _, item := range typed {
			if err := validateFiniteSchemaValue(item, depth+1); err != nil {
				return err
			}
		}
	default:
		if _, err := json.Marshal(value); err != nil {
			return fmt.Errorf("unsupported schema value: %w", err)
		}
	}
	return nil
}

// A default and the same explicitly supplied value must compare equally after
// storage. Preserve scalar integer defaults for Go callers. Composite values,
// including named maps and typed slices, need the same JSON shape as fields.
func normalizeSchemaValue(value any) (any, error) {
	if err := validateFiniteSchemaValue(value, 0); err != nil {
		return nil, err
	}
	switch value.(type) {
	case int, int64, int32, int16, int8, uint, uint64, uint32, uint16, uint8:
		return value, nil
	}
	if normalized, ok := normalizeJSONValueFast(value, 0); ok {
		return normalized, nil
	}
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	var decoded any
	if err := json.Unmarshal(data, &decoded); err != nil {
		return nil, err
	}
	return decoded, validateFiniteSchemaValue(decoded, 0)
}

const (
	FieldMergeReplace      = "replace"
	FieldMergeAppendUnique = "append_unique"
)

func normalizeCIType(ciType CIType) (CIType, error) {
	ciType.Name = strings.TrimSpace(ciType.Name)
	if ciType.Name == "" {
		return CIType{}, fmt.Errorf("ci type name is required")
	}
	ciType.Extends = append([]string(nil), ciType.Extends...)
	for i := range ciType.Extends {
		ciType.Extends[i] = strings.TrimSpace(ciType.Extends[i])
		if ciType.Extends[i] == "" {
			return CIType{}, fmt.Errorf("ci type %q has empty extends entry", ciType.Name)
		}
	}
	if ciType.Fields == nil {
		ciType.Fields = map[string]FieldSpec{}
	}
	fields, err := normalizeFieldSpecs(ciType.Name, ciType.Fields)
	if err != nil {
		return CIType{}, err
	}
	ciType.Fields = fields
	ciType.IdentityKeys = append([]IdentityKey(nil), ciType.IdentityKeys...)
	if err := normalizeIdentityKeys(ciType); err != nil {
		return CIType{}, err
	}
	return ciType, nil
}

func normalizeFieldSpecs(ciTypeName string, specs map[string]FieldSpec) (map[string]FieldSpec, error) {
	return normalizeNamedFieldSpecs("ci type", ciTypeName, specs)
}

// NormalizePropertyFieldSpecs validates and copies reusable property schema fields.
func NormalizePropertyFieldSpecs(schemaName string, specs map[string]FieldSpec) (map[string]FieldSpec, error) {
	return normalizeNamedFieldSpecs("property schema", schemaName, specs)
}

func normalizeNamedFieldSpecs(resourceKind string, resourceName string, specs map[string]FieldSpec) (map[string]FieldSpec, error) {
	fields := make(map[string]FieldSpec, len(specs))
	for name, spec := range specs {
		fieldName := strings.TrimSpace(name)
		if fieldName == "" {
			return nil, fmt.Errorf("%s %q has empty field name", resourceKind, resourceName)
		}
		if _, exists := fields[fieldName]; exists {
			return nil, fmt.Errorf("%s %q has duplicate field %q after normalization", resourceKind, resourceName, fieldName)
		}
		if spec.Type == "" {
			spec.Type = "any"
		}
		if !validFieldType(spec.Type) {
			return nil, fmt.Errorf("%s %q field %q has unsupported type %q", resourceKind, resourceName, fieldName, spec.Type)
		}
		spec.MergeStrategy = strings.TrimSpace(spec.MergeStrategy)
		if spec.MergeStrategy != "" && spec.MergeStrategy != FieldMergeReplace && spec.MergeStrategy != FieldMergeAppendUnique {
			return nil, fmt.Errorf("%s %q field %q has unsupported merge_strategy %q", resourceKind, resourceName, fieldName, spec.MergeStrategy)
		}
		if spec.MergeStrategy == FieldMergeAppendUnique && spec.Type != "array" {
			return nil, fmt.Errorf("%s %q field %q append_unique merge_strategy requires array type", resourceKind, resourceName, fieldName)
		}
		if spec.Default != nil {
			var err error
			spec.Default, err = normalizeSchemaValue(spec.Default)
			if err != nil {
				return nil, fmt.Errorf("%s %q field %q invalid default: %w", resourceKind, resourceName, fieldName, err)
			}
			if !valueMatchesType(spec.Default, spec.Type) {
				return nil, fmt.Errorf("%s %q field %q default does not match type %q", resourceKind, resourceName, fieldName, spec.Type)
			}
		}
		values := spec.Enum
		if values != nil {
			spec.Enum = make([]any, len(values))
		}
		for i, original := range values {
			value, err := normalizeSchemaValue(original)
			if err != nil {
				return nil, fmt.Errorf("%s %q field %q invalid enum value: %w", resourceKind, resourceName, fieldName, err)
			}
			if !valueMatchesType(value, spec.Type) {
				return nil, fmt.Errorf("%s %q field %q enum value does not match type %q", resourceKind, resourceName, fieldName, spec.Type)
			}
			spec.Enum[i] = value
		}
		fields[fieldName] = spec
	}
	return fields, nil
}

func normalizeIdentityKeys(ciType CIType) error {
	for i, key := range ciType.IdentityKeys {
		key.Name = strings.TrimSpace(key.Name)
		if key.Name == "" {
			key.Name = fmt.Sprintf("identity_%d", i+1)
		}
		if invalidConfidence(key.ConfidenceThreshold) {
			return fmt.Errorf("ci type %q identity key %q confidence threshold must be between 0 and 1", ciType.Name, key.Name)
		}
		if key.Strategy == "" {
			key.Strategy = "merge"
		}
		if key.Strategy != "merge" && key.Strategy != "reject" {
			return fmt.Errorf("ci type %q identity key %q has unsupported strategy %q", ciType.Name, key.Name, key.Strategy)
		}
		if len(key.Fields) == 0 {
			return fmt.Errorf("ci type %q identity key %q requires fields", ciType.Name, key.Name)
		}
		key.Fields = append([]string(nil), key.Fields...)
		for j := range key.Fields {
			key.Fields[j] = strings.TrimSpace(key.Fields[j])
			if key.Fields[j] == "" {
				return fmt.Errorf("ci type %q identity key %q has empty field", ciType.Name, key.Name)
			}
		}
		ciType.IdentityKeys[i] = key
	}
	return nil
}
