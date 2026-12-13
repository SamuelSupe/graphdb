package codec

import (
	"fmt"
	"slices"
	"sort"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/parquetio"
)

const (
	EntityPageRowMetadata        = "metadata"
	EntityPageRowField           = "field"
	EntityPageRowFieldSource     = "field_source"
	EntityPageRowIdentity        = "identity"
	EntityPageRowSource          = "source"
	EntityPageRowMergedFrom      = "merged_from"
	EntityPageRowExistenceSource = "existence_source"
)

func NormalizeDecodedEntityInPlace(entity *graph.Entity) {
	if len(entity.Fields) == 0 {
		entity.Fields = nil
	}
	if len(entity.FieldSources) == 0 {
		entity.FieldSources = nil
	}
	if len(entity.Identity) == 0 {
		entity.Identity = nil
	}
	if len(entity.Sources) == 0 {
		entity.Sources = nil
	}
	if len(entity.MergedFrom) == 0 {
		entity.MergedFrom = nil
	}
}

func DecodedEntityCopy(entity graph.Entity) graph.Entity {
	out := graph.CopyEntity(entity)
	NormalizeDecodedEntityInPlace(&out)
	return out
}

type EntityRow struct {
	Kind         string
	Ordinal      int
	Key          string
	Value        parquetio.Value
	Strategy     string
	FieldSource  graph.FieldSource
	EntitySource graph.EntitySource
}

func VisitEntityRows(entity graph.Entity, visit func(EntityRow) error) error {
	emitted := false
	if n := len(entity.Fields); n == 1 {
		for field, raw := range entity.Fields {
			value, err := parquetio.ValueFromAny(raw)
			if err != nil {
				return err
			}
			emitted = true
			if err := visit(EntityRow{Kind: EntityPageRowField, Ordinal: 0, Key: field, Value: value}); err != nil {
				return err
			}
		}
	} else if n > 1 {
		var scratch [8]string
		fieldNames := sortedMapKeysScratch(entity.Fields, scratch[:0])
		for i, field := range fieldNames {
			value, err := parquetio.ValueFromAny(entity.Fields[field])
			if err != nil {
				return err
			}
			emitted = true
			if err := visit(EntityRow{Kind: EntityPageRowField, Ordinal: i, Key: field, Value: value}); err != nil {
				return err
			}
		}
	}
	if n := len(entity.FieldSources); n == 1 {
		for field, fs := range entity.FieldSources {
			emitted = true
			if err := visit(EntityRow{Kind: EntityPageRowFieldSource, Ordinal: 0, Key: field, FieldSource: fs}); err != nil {
				return err
			}
		}
	} else if n > 1 {
		var scratch [8]string
		sourceFields := sortedMapKeysScratch(entity.FieldSources, scratch[:0])
		for i, field := range sourceFields {
			emitted = true
			if err := visit(EntityRow{Kind: EntityPageRowFieldSource, Ordinal: i, Key: field, FieldSource: entity.FieldSources[field]}); err != nil {
				return err
			}
		}
	}
	if n := len(entity.Identity); n == 1 {
		for key, raw := range entity.Identity {
			value, err := parquetio.ValueFromAny(raw)
			if err != nil {
				return err
			}
			emitted = true
			if err := visit(EntityRow{Kind: EntityPageRowIdentity, Ordinal: 0, Key: key, Value: value}); err != nil {
				return err
			}
		}
	} else if n > 1 {
		var scratch [8]string
		identityKeys := sortedMapKeysScratch(entity.Identity, scratch[:0])
		for i, key := range identityKeys {
			value, err := parquetio.ValueFromAny(entity.Identity[key])
			if err != nil {
				return err
			}
			emitted = true
			if err := visit(EntityRow{Kind: EntityPageRowIdentity, Ordinal: i, Key: key, Value: value}); err != nil {
				return err
			}
		}
	}
	for i, source := range entity.Sources {
		emitted = true
		if err := visit(EntityRow{Kind: EntityPageRowSource, Ordinal: i, EntitySource: source}); err != nil {
			return err
		}
	}
	for i, mergedFrom := range entity.MergedFrom {
		emitted = true
		if err := visit(EntityRow{
			Kind:    EntityPageRowMergedFrom,
			Ordinal: i,
			Value:   parquetio.Value{Kind: parquetio.ParquetValueKindString, StringValue: mergedFrom},
		}); err != nil {
			return err
		}
	}
	if entity.ExistenceSource != nil {
		emitted = true
		if err := visit(EntityRow{Kind: EntityPageRowExistenceSource, FieldSource: *entity.ExistenceSource}); err != nil {
			return err
		}
	}
	if !emitted {
		return visit(EntityRow{Kind: EntityPageRowMetadata})
	}
	return nil
}

func EntityRows(entity graph.Entity) ([]EntityRow, error) {
	rowCount := len(entity.Fields) + len(entity.FieldSources) + len(entity.Identity) + len(entity.Sources) + len(entity.MergedFrom)
	if entity.ExistenceSource != nil {
		rowCount++
	}
	rows := make([]EntityRow, 0, max(1, rowCount))
	if err := VisitEntityRows(entity, func(row EntityRow) error {
		rows = append(rows, row)
		return nil
	}); err != nil {
		return nil, err
	}
	return rows, nil
}

func ApplyEntityRow(entity *graph.Entity, row EntityRow, remaining *int64) error {
	switch row.Kind {
	case EntityPageRowMetadata:
		return nil
	case EntityPageRowField:
		value, err := parquetio.AnyFromValue(row.Value)
		if err != nil {
			return err
		}
		if entity.Fields == nil {
			entity.Fields = graph.Fields{}
		}
		entity.Fields[row.Key] = value
		if row.Strategy != "" {
			if entity.FieldWriteModes == nil {
				entity.FieldWriteModes = map[string]string{}
			}
			entity.FieldWriteModes[row.Key] = row.Strategy
		}
	case EntityPageRowFieldSource:
		if entity.FieldSources == nil {
			entity.FieldSources = map[string]graph.FieldSource{}
		}
		entity.FieldSources[row.Key] = row.FieldSource
	case EntityPageRowIdentity:
		value, err := parquetio.AnyFromValue(row.Value)
		if err != nil {
			return err
		}
		if entity.Identity == nil {
			entity.Identity = map[string]any{}
		}
		entity.Identity[row.Key] = value
	case EntityPageRowSource:
		if !consumeEntityOrdinal(remaining, row.Ordinal, len(entity.Sources)) {
			return fmt.Errorf("entity page source ordinal mismatch")
		}
		for len(entity.Sources) <= row.Ordinal {
			entity.Sources = append(entity.Sources, graph.EntitySource{})
		}
		entity.Sources[row.Ordinal] = row.EntitySource
	case EntityPageRowMergedFrom:
		if !consumeEntityOrdinal(remaining, row.Ordinal, len(entity.MergedFrom)) {
			return fmt.Errorf("entity page merged_from ordinal mismatch")
		}
		for len(entity.MergedFrom) <= row.Ordinal {
			entity.MergedFrom = append(entity.MergedFrom, "")
		}
		entity.MergedFrom[row.Ordinal] = row.Value.StringValue
	case EntityPageRowExistenceSource:
		source := row.FieldSource
		entity.ExistenceSource = &source
	default:
		return fmt.Errorf("unknown entity page row kind %q", row.Kind)
	}
	return nil
}

const defaultMaxEntityOrdinalGap = 4096

func consumeEntityOrdinal(remaining *int64, index, length int) bool {
	if index < 0 {
		return false
	}
	if index < length {
		return true
	}
	gap := int64(index - length)
	if gap >= defaultMaxEntityOrdinalGap {
		return false
	}
	if remaining == nil {
		return true
	}
	if gap >= *remaining {
		return false
	}
	*remaining -= gap + 1
	return true
}

func sortedMapKeysScratch[V any](values map[string]V, scratch []string) []string {
	keys := scratch[:0]
	if cap(keys) < len(values) {
		keys = make([]string, 0, len(values))
	}
	for key := range values {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

func SortedAnyMapKeys(values map[string]any) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
