package graph

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"
)

const (
	maxEntityConditionDepth = 32
	maxEntityConditionNodes = 256
)

func normalizeConditionalEntityMutation(mutation ConditionalEntityMutation) (ConditionalEntityMutation, error) {
	mutation.ID = strings.TrimSpace(mutation.ID)
	mutation.Kind = strings.TrimSpace(mutation.Kind)
	mutation.Source = strings.TrimSpace(mutation.Source)
	if mutation.ID == "" {
		return ConditionalEntityMutation{}, fmt.Errorf("conditional entity id is required")
	}
	if math.IsNaN(mutation.Confidence) || math.IsInf(mutation.Confidence, 0) || mutation.Confidence < 0 || mutation.Confidence > 1 {
		return ConditionalEntityMutation{}, fmt.Errorf("conditional entity %q confidence must be between 0 and 1", mutation.ID)
	}
	if mutation.Condition == nil {
		return ConditionalEntityMutation{}, fmt.Errorf("conditional entity %q condition is required", mutation.ID)
	}
	nodes := 0
	condition, err := normalizeEntityCondition(*mutation.Condition, 0, &nodes)
	if err != nil {
		return ConditionalEntityMutation{}, fmt.Errorf("conditional entity %q condition: %w", mutation.ID, err)
	}
	mutation.Condition = &condition
	mutation.SetFields, err = normalizeFields(mutation.SetFields)
	if err != nil {
		return ConditionalEntityMutation{}, fmt.Errorf("conditional entity %q set_fields: %w", mutation.ID, err)
	}
	mutation.UnsetFields, err = normalizeUnsetFields(mutation.UnsetFields, mutation.SetFields)
	if err != nil {
		return ConditionalEntityMutation{}, fmt.Errorf("conditional entity %q unset_fields: %w", mutation.ID, err)
	}
	hasPatch := len(mutation.SetFields) > 0 || len(mutation.UnsetFields) > 0
	if mutation.Delete == hasPatch {
		return ConditionalEntityMutation{}, fmt.Errorf("conditional entity %q requires exactly one action: delete or field patch", mutation.ID)
	}
	return mutation, nil
}

func normalizeUnsetFields(fields []string, setFields Fields) ([]string, error) {
	if len(fields) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(fields))
	seen := make(map[string]struct{}, len(fields))
	for _, field := range fields {
		field = strings.TrimSpace(field)
		if field == "" {
			return nil, fmt.Errorf("field name is required")
		}
		if _, ok := setFields[field]; ok {
			return nil, fmt.Errorf("field %q is also present in set_fields", field)
		}
		if _, ok := seen[field]; ok {
			continue
		}
		seen[field] = struct{}{}
		out = append(out, field)
	}
	return out, nil
}

func normalizeEntityCondition(condition EntityCondition, depth int, nodes *int) (EntityCondition, error) {
	if depth > maxEntityConditionDepth {
		return EntityCondition{}, fmt.Errorf("expression exceeds maximum depth %d", maxEntityConditionDepth)
	}
	(*nodes)++
	if *nodes > maxEntityConditionNodes {
		return EntityCondition{}, fmt.Errorf("expression exceeds maximum size %d", maxEntityConditionNodes)
	}
	condition.Op = strings.ToLower(strings.TrimSpace(condition.Op))
	condition.Field = strings.TrimSpace(condition.Field)
	if condition.Op == "" && condition.Field != "" {
		condition.Op = "eq"
	}
	switch condition.Op {
	case "and", "or":
		if condition.Field != "" || condition.Value != nil || len(condition.Children) == 0 {
			return EntityCondition{}, fmt.Errorf("%s requires children and does not accept field or value", condition.Op)
		}
	case "not":
		if condition.Field != "" || condition.Value != nil || len(condition.Children) != 1 {
			return EntityCondition{}, fmt.Errorf("not requires exactly one child and does not accept field or value")
		}
	case "eq", "neq", "gt", "gte", "lt", "lte", "in", "exists":
		if condition.Field == "" {
			return EntityCondition{}, fmt.Errorf("%s requires field", condition.Op)
		}
		if len(condition.Children) != 0 {
			return EntityCondition{}, fmt.Errorf("%s does not accept children", condition.Op)
		}
		value, err := normalizeConditionValue(condition.Value)
		if err != nil {
			return EntityCondition{}, err
		}
		condition.Value = value
		if condition.Op == "exists" && condition.Value != nil {
			if _, ok := condition.Value.(bool); !ok {
				return EntityCondition{}, fmt.Errorf("exists value must be boolean")
			}
		}
		if condition.Op == "in" {
			if _, ok := condition.Value.([]any); !ok {
				return EntityCondition{}, fmt.Errorf("in value must be an array")
			}
		}
	default:
		return EntityCondition{}, fmt.Errorf("unsupported operator %q", condition.Op)
	}
	if len(condition.Children) > 0 {
		children := make([]EntityCondition, len(condition.Children))
		for i := range condition.Children {
			child, err := normalizeEntityCondition(condition.Children[i], depth+1, nodes)
			if err != nil {
				return EntityCondition{}, err
			}
			children[i] = child
		}
		condition.Children = children
	}
	return condition, nil
}

func normalizeConditionValue(value any) (any, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("value: %w", err)
	}
	var normalized any
	if err := json.Unmarshal(data, &normalized); err != nil {
		return nil, fmt.Errorf("value: %w", err)
	}
	return normalized, nil
}

func entityConditionMatches(entity Entity, condition *EntityCondition) bool {
	if condition == nil {
		return false
	}
	switch condition.Op {
	case "and":
		for i := range condition.Children {
			if !entityConditionMatches(entity, &condition.Children[i]) {
				return false
			}
		}
		return true
	case "or":
		for i := range condition.Children {
			if entityConditionMatches(entity, &condition.Children[i]) {
				return true
			}
		}
		return false
	case "not":
		return len(condition.Children) == 1 && !entityConditionMatches(entity, &condition.Children[0])
	}
	actual, exists := conditionalEntityFieldValue(entity, condition.Field)
	return entityConditionLeafMatches(actual, exists, *condition)
}

func conditionalEntityFieldValue(entity Entity, field string) (any, bool) {
	switch field {
	case "", "id":
		return entity.ID, true
	case "kind":
		return entity.Kind, true
	case "source":
		return entity.Source, true
	case "external_id":
		return entity.ExternalID, true
	case "confidence":
		return entity.Confidence, true
	case "source_priority":
		return entity.SourceRank, true
	case "version":
		return entity.Version, true
	case "created_at":
		return entity.CreatedAt.Format(time.RFC3339Nano), true
	case "updated_at":
		return entity.UpdatedAt.Format(time.RFC3339Nano), true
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
		field = strings.TrimPrefix(field, "fields.")
		if field == "" {
			return nil, false
		}
	}
	value, ok := entity.Fields[field]
	return value, ok
}

func entityConditionLeafMatches(actual any, exists bool, condition EntityCondition) bool {
	if condition.Op == "exists" {
		want, ok := condition.Value.(bool)
		if !ok {
			want = true
		}
		return exists == want
	}
	if !exists {
		return false
	}
	switch condition.Op {
	case "eq":
		return conditionalValuesEqual(actual, condition.Value)
	case "neq":
		return !conditionalValuesEqual(actual, condition.Value)
	case "in":
		values, _ := condition.Value.([]any)
		for _, value := range values {
			if conditionalValuesEqual(actual, value) {
				return true
			}
		}
		return false
	case "gt", "gte", "lt", "lte":
		return compareConditionalValues(actual, condition.Value, condition.Op)
	default:
		return false
	}
}

func conditionalValuesEqual(left any, right any) bool {
	if leftInt, leftOK := conditionalInt64(left); leftOK {
		if rightInt, rightOK := conditionalInt64(right); rightOK {
			return leftInt == rightInt
		}
	}
	leftNumber, leftOK := conditionalFloat(left)
	rightNumber, rightOK := conditionalFloat(right)
	if leftOK && rightOK {
		return leftNumber == rightNumber
	}
	if leftTime, rightTime, ok := conditionalTimestamps(left, right); ok {
		return leftTime.Equal(rightTime)
	}
	return reflect.DeepEqual(left, right)
}

func compareConditionalValues(left any, right any, op string) bool {
	if leftInt, leftOK := conditionalInt64(left); leftOK {
		if rightInt, rightOK := conditionalInt64(right); rightOK {
			switch op {
			case "gt":
				return leftInt > rightInt
			case "gte":
				return leftInt >= rightInt
			case "lt":
				return leftInt < rightInt
			case "lte":
				return leftInt <= rightInt
			}
		}
	}
	leftNumber, leftOK := conditionalFloat(left)
	rightNumber, rightOK := conditionalFloat(right)
	if leftOK && rightOK {
		switch op {
		case "gt":
			return leftNumber > rightNumber
		case "gte":
			return leftNumber >= rightNumber
		case "lt":
			return leftNumber < rightNumber
		case "lte":
			return leftNumber <= rightNumber
		}
	}
	if leftTime, rightTime, ok := conditionalTimestamps(left, right); ok {
		switch op {
		case "gt":
			return leftTime.After(rightTime)
		case "gte":
			return leftTime.After(rightTime) || leftTime.Equal(rightTime)
		case "lt":
			return leftTime.Before(rightTime)
		case "lte":
			return leftTime.Before(rightTime) || leftTime.Equal(rightTime)
		}
	}
	leftText, leftStr := left.(string)
	rightText, rightStr := right.(string)
	if !leftStr || !rightStr {
		return false
	}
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

func conditionalTimestamps(left, right any) (time.Time, time.Time, bool) {
	leftStr, ok1 := left.(string)
	rightStr, ok2 := right.(string)
	if !ok1 || !ok2 {
		return time.Time{}, time.Time{}, false
	}
	lt, err1 := time.Parse(time.RFC3339Nano, leftStr)
	if err1 != nil {
		return time.Time{}, time.Time{}, false
	}
	rt, err2 := time.Parse(time.RFC3339Nano, rightStr)
	if err2 != nil {
		return time.Time{}, time.Time{}, false
	}
	return lt, rt, true
}

func conditionalInt64(value any) (int64, bool) {
	switch typed := value.(type) {
	case int:
		return int64(typed), true
	case int8:
		return int64(typed), true
	case int16:
		return int64(typed), true
	case int32:
		return int64(typed), true
	case int64:
		return typed, true
	case uint8:
		return int64(typed), true
	case uint16:
		return int64(typed), true
	case uint32:
		return int64(typed), true
	case uint:
		if uint64(typed) <= math.MaxInt64 {
			return int64(typed), true
		}
		return 0, false
	case uint64:
		if typed <= math.MaxInt64 {
			return int64(typed), true
		}
		return 0, false
	case json.Number:
		if i, err := typed.Int64(); err == nil {
			return i, true
		}
		return 0, false
	default:
		return 0, false
	}
}

func conditionalFloat(value any) (float64, bool) {
	switch typed := value.(type) {
	case float64:
		return typed, true
	case float32:
		return float64(typed), true
	case int:
		return float64(typed), true
	case int8:
		return float64(typed), true
	case int16:
		return float64(typed), true
	case int32:
		return float64(typed), true
	case int64:
		return float64(typed), true
	case uint:
		return float64(typed), true
	case uint8:
		return float64(typed), true
	case uint16:
		return float64(typed), true
	case uint32:
		return float64(typed), true
	case uint64:
		return float64(typed), true
	case json.Number:
		number, err := strconv.ParseFloat(string(typed), 64)
		return number, err == nil
	default:
		return 0, false
	}
}

func (g *Graph) applyConditionalEntityMutation(
	mutation ConditionalEntityMutation,
	version int64,
	now time.Time,
	uniqueValidator *uniqueEntityValidator,
	fieldSpecsByKind map[string]map[string]FieldSpec,
	tracker *mutationFingerprintTracker,
	affected *uniqueStringCollector,
	affectedEdges *uniqueStringCollector,
) error {
	normalized, err := normalizeConditionalEntityMutation(mutation)
	if err != nil {
		return err
	}
	entityID := g.ResolveEntityReference(normalized.ID)
	if entityID == "" {
		return nil
	}
	current, ok := g.Entities.Get(entityID)
	if !ok || (normalized.Kind != "" && current.Kind != normalized.Kind) || !entityConditionMatches(current, normalized.Condition) {
		return nil
	}
	if normalized.Delete {
		tracker.touchEntityWithEdges(entityID)
		incident := g.incidentEdgeIDs(entityID)
		affectedEdges.add(incident...)
		g.deleteEntityForceWithEdges(entityID, incident)
		affected.add(entityID)
		return nil
	}

	tracker.touchEntity(entityID)
	next := copyEntity(current)
	backfillFieldSources(&next)
	owner := FieldSource{
		Source:     normalized.Source,
		Priority:   normalized.SourceRank,
		Confidence: normalized.Confidence,
		Version:    version,
		UpdatedAt:  now,
	}
	for field, value := range normalized.SetFields {
		fieldOwner := owner
		if normalized.Source == "" {
			fieldOwner = fieldSourceOrEntityOwner(next, field)
			fieldOwner.Version = version
			fieldOwner.UpdatedAt = now
		} else if p, ok := normalized.FieldPriorities[field]; ok {
			fieldOwner.Priority = p
		}
		next.Fields[field] = copyAny(value)
		next.FieldSources[field] = fieldOwner
		if g.isEntityIdentityField(next.Kind, field) {
			delete(next.Identity, field)
		}
	}
	for _, field := range normalized.UnsetFields {
		delete(next.Fields, field)
		delete(next.FieldSources, field)
		if g.isEntityIdentityField(next.Kind, field) {
			delete(next.Identity, field)
		}
	}
	fields, err := g.effectiveFieldsCached(next.Kind, fieldSpecsByKind)
	if err != nil {
		return err
	}
	if err := g.applyEntitySchemaWithSpecs(&next, fields); err != nil {
		return err
	}
	next.Version = version
	next.UpdatedAt = now
	if err := uniqueValidator.validate(next); err != nil {
		return err
	}
	if err := g.validateIdentityIndexAvailable(next); err != nil {
		return err
	}
	g.removeEntityFromIndexes(entityID, current)
	clearEntityWriteMetadata(&next)
	g.Entities.Set(entityID, next)
	g.addEntityToIndexes(entityID, next)
	uniqueValidator.add(next)
	affected.add(entityID)
	return nil
}

func (g *Graph) isEntityIdentityField(kind string, field string) bool {
	ciType, ok := g.CITypes[kind]
	if !ok {
		return false
	}
	for _, key := range ciType.IdentityKeys {
		for _, identityField := range key.Fields {
			if identityField == field {
				return true
			}
		}
	}
	return false
}
