package codec

import (
	"fmt"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage/parquetio"
)

const (
	edgeShardRowMetadata        = "metadata"
	edgeShardRowField           = "field"
	edgeShardRowFieldSource     = "field_source"
	edgeShardRowSource          = "source"
	edgeShardRowExistenceSource = "existence_source"
)

type EdgeRow struct {
	Kind        string
	Ordinal     int
	Key         string
	Value       parquetio.Value
	FieldSource graph.FieldSource
	EdgeSource  graph.EdgeSource
}

func VisitEdgeRows(edge graph.Edge, visit func(EdgeRow) error) error {
	emitted := false
	if n := len(edge.Fields); n == 1 {
		for field, raw := range edge.Fields {
			value, err := parquetio.ValueFromAny(raw)
			if err != nil {
				return err
			}
			emitted = true
			if err := visit(EdgeRow{Kind: edgeShardRowField, Ordinal: 0, Key: field, Value: value}); err != nil {
				return err
			}
		}
	} else if n > 1 {
		var scratch [8]string
		fieldNames := sortedMapKeysScratch(edge.Fields, scratch[:0])
		for i, field := range fieldNames {
			value, err := parquetio.ValueFromAny(edge.Fields[field])
			if err != nil {
				return err
			}
			emitted = true
			if err := visit(EdgeRow{Kind: edgeShardRowField, Ordinal: i, Key: field, Value: value}); err != nil {
				return err
			}
		}
	}
	if n := len(edge.FieldSources); n == 1 {
		for field, fs := range edge.FieldSources {
			emitted = true
			if err := visit(EdgeRow{Kind: edgeShardRowFieldSource, Ordinal: 0, Key: field, FieldSource: fs}); err != nil {
				return err
			}
		}
	} else if n > 1 {
		var scratch [8]string
		sourceFields := sortedMapKeysScratch(edge.FieldSources, scratch[:0])
		for i, field := range sourceFields {
			emitted = true
			if err := visit(EdgeRow{Kind: edgeShardRowFieldSource, Ordinal: i, Key: field, FieldSource: edge.FieldSources[field]}); err != nil {
				return err
			}
		}
	}
	for i, source := range edge.Sources {
		emitted = true
		if err := visit(EdgeRow{Kind: edgeShardRowSource, Ordinal: i, EdgeSource: source}); err != nil {
			return err
		}
	}
	if edge.ExistenceSource != nil {
		emitted = true
		if err := visit(EdgeRow{Kind: edgeShardRowExistenceSource, FieldSource: *edge.ExistenceSource}); err != nil {
			return err
		}
	}
	if !emitted {
		return visit(EdgeRow{Kind: edgeShardRowMetadata})
	}
	return nil
}

func EdgeRows(edge graph.Edge) ([]EdgeRow, error) {
	rowCount := len(edge.Fields) + len(edge.FieldSources) + len(edge.Sources)
	if edge.ExistenceSource != nil {
		rowCount++
	}
	rows := make([]EdgeRow, 0, max(1, rowCount))
	if err := VisitEdgeRows(edge, func(row EdgeRow) error {
		rows = append(rows, row)
		return nil
	}); err != nil {
		return nil, err
	}
	return rows, nil
}

func ApplyEdgeRow(edge *graph.Edge, row EdgeRow) error {
	switch row.Kind {
	case edgeShardRowMetadata:
		return nil
	case edgeShardRowField:
		if len(edge.Fields) != row.Ordinal {
			return fmt.Errorf("edge shard field ordinal mismatch")
		}
		value, err := parquetio.AnyFromValue(row.Value)
		if err != nil {
			return err
		}
		if edge.Fields == nil {
			edge.Fields = graph.Fields{}
		}
		edge.Fields[row.Key] = value
	case edgeShardRowFieldSource:
		if len(edge.FieldSources) != row.Ordinal {
			return fmt.Errorf("edge shard field source ordinal mismatch")
		}
		if edge.FieldSources == nil {
			edge.FieldSources = map[string]graph.FieldSource{}
		}
		edge.FieldSources[row.Key] = row.FieldSource
	case edgeShardRowSource:
		if len(edge.Sources) != row.Ordinal {
			return fmt.Errorf("edge shard source ordinal mismatch")
		}
		edge.Sources = append(edge.Sources, row.EdgeSource)
	case edgeShardRowExistenceSource:
		source := row.FieldSource
		edge.ExistenceSource = &source
	default:
		return fmt.Errorf("unknown edge shard row kind %q", row.Kind)
	}
	return nil
}

func NormalizeDecodedEdgeInPlace(edge *graph.Edge) {
	if len(edge.Fields) == 0 {
		edge.Fields = nil
	}
	if len(edge.FieldSources) == 0 {
		edge.FieldSources = nil
	}
	if len(edge.Sources) == 0 {
		edge.Sources = nil
	}
}

func DecodedEdgeCopy(edge graph.Edge) graph.Edge {
	out := graph.CopyEdge(edge)
	NormalizeDecodedEdgeInPlace(&out)
	return out
}
