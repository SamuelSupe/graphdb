package graph

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"hash"
	"math"
	"slices"
	"strconv"
	"unicode/utf8"
)

// logicalJSONEncoder produces canonical JSON bytes identical to encoding/json
// for logicalEntity and logicalEdge without reflection or intermediate maps.
// Any string with non-safe ASCII or unsupported Go value falls back to json.Marshal.
type logicalJSONEncoder struct {
	buf       []byte
	hasher    hash.Hash
	keysBuf   []string
	mergedBuf []string
	entSrcBuf []EntitySource
	edgSrcBuf []EdgeSource
}

func newLogicalJSONEncoder() *logicalJSONEncoder {
	return &logicalJSONEncoder{
		buf:    make([]byte, 0, 512),
		hasher: sha256.New(),
	}
}

func (e *logicalJSONEncoder) ensureHasher() hash.Hash {
	if e.hasher == nil {
		e.hasher = sha256.New()
	}
	return e.hasher
}

func (e *logicalJSONEncoder) fingerprintBytes(kind, key string, data []byte) [sha256.Size]byte {
	h := e.ensureHasher()
	h.Reset()
	var zero [1]byte
	_, _ = h.Write([]byte(kind))
	_, _ = h.Write(zero[:])
	_, _ = h.Write([]byte(key))
	_, _ = h.Write(zero[:])
	_, _ = h.Write(data)
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return sum
}

func (e *logicalJSONEncoder) encodeEntity(entity Entity) ([]byte, error) {
	b := e.buf[:0]
	b = append(b, `{"id":`...)
	var err error
	if b, err = appendJSONString(b, entity.ID); err != nil {
		return nil, err
	}
	b = append(b, `,"kind":`...)
	if b, err = appendJSONString(b, entity.Kind); err != nil {
		return nil, err
	}
	if len(entity.Fields) > 0 {
		b = append(b, `,"fields":`...)
		if b, err = e.appendAnyMap(b, entity.Fields); err != nil {
			return nil, err
		}
	}
	if len(entity.FieldSources) > 0 {
		b = append(b, `,"field_sources":`...)
		if b, err = e.appendFieldSources(b, entity.FieldSources); err != nil {
			return nil, err
		}
	}
	if entity.ExistenceSource != nil {
		b = append(b, `,"existence_source":`...)
		if b, err = appendLogicalOwner(b, *entity.ExistenceSource); err != nil {
			return nil, err
		}
	}
	if entity.Source != "" {
		b = append(b, `,"source":`...)
		if b, err = appendJSONString(b, entity.Source); err != nil {
			return nil, err
		}
	}
	if entity.ExternalID != "" {
		b = append(b, `,"external_id":`...)
		if b, err = appendJSONString(b, entity.ExternalID); err != nil {
			return nil, err
		}
	}
	if len(entity.Identity) > 0 {
		b = append(b, `,"identity_keys":`...)
		if b, err = e.appendAnyMap(b, entity.Identity); err != nil {
			return nil, err
		}
	}
	if entity.Confidence != 0 {
		b = append(b, `,"confidence":`...)
		if b, err = appendJSONFloat(b, entity.Confidence); err != nil {
			return nil, err
		}
	}
	if entity.SourceRank != 0 {
		b = append(b, `,"source_priority":`...)
		b = strconv.AppendInt(b, int64(entity.SourceRank), 10)
	}
	if len(entity.Sources) > 0 {
		b = append(b, `,"sources":[`...)
		sources := entity.Sources
		if len(sources) > 1 {
			e.entSrcBuf = append(e.entSrcBuf[:0], sources...)
			slices.SortFunc(e.entSrcBuf, func(a, b EntitySource) int {
				if a.Source != b.Source {
					if a.Source < b.Source {
						return -1
					}
					return 1
				}
				if a.ExternalID < b.ExternalID {
					return -1
				}
				if a.ExternalID > b.ExternalID {
					return 1
				}
				return 0
			})
			sources = e.entSrcBuf
		}
		for i, src := range sources {
			if i > 0 {
				b = append(b, ',')
			}
			b = append(b, `{"source":`...)
			if b, err = appendJSONString(b, src.Source); err != nil {
				return nil, err
			}
			b = append(b, `,"external_id":`...)
			if b, err = appendJSONString(b, src.ExternalID); err != nil {
				return nil, err
			}
			if src.Confidence != 0 {
				b = append(b, `,"confidence":`...)
				if b, err = appendJSONFloat(b, src.Confidence); err != nil {
					return nil, err
				}
			}
			if src.Priority != 0 {
				b = append(b, `,"priority":`...)
				b = strconv.AppendInt(b, int64(src.Priority), 10)
			}
			if src.Stale {
				b = append(b, `,"stale":true`...)
			}
			b = append(b, '}')
		}
		b = append(b, ']')
	}
	if len(entity.MergedFrom) > 0 {
		b = append(b, `,"merged_from":[`...)
		merged := entity.MergedFrom
		if len(merged) > 1 {
			e.mergedBuf = append(e.mergedBuf[:0], merged...)
			slices.Sort(e.mergedBuf)
			merged = e.mergedBuf
		}
		for i, id := range merged {
			if i > 0 {
				b = append(b, ',')
			}
			if b, err = appendJSONString(b, id); err != nil {
				return nil, err
			}
		}
		b = append(b, ']')
	}
	if entity.SplitFrom != "" {
		b = append(b, `,"split_from":`...)
		if b, err = appendJSONString(b, entity.SplitFrom); err != nil {
			return nil, err
		}
	}
	b = append(b, '}')
	e.buf = b
	return b, nil
}

func (e *logicalJSONEncoder) encodeEdge(edge Edge) ([]byte, error) {
	b := e.buf[:0]
	b = append(b, `{"id":`...)
	var err error
	if b, err = appendJSONString(b, edge.ID); err != nil {
		return nil, err
	}
	b = append(b, `,"type":`...)
	if b, err = appendJSONString(b, edge.Type); err != nil {
		return nil, err
	}
	b = append(b, `,"from":`...)
	if b, err = appendJSONString(b, edge.From); err != nil {
		return nil, err
	}
	b = append(b, `,"to":`...)
	if b, err = appendJSONString(b, edge.To); err != nil {
		return nil, err
	}
	if len(edge.Fields) > 0 {
		b = append(b, `,"fields":`...)
		if b, err = e.appendAnyMap(b, edge.Fields); err != nil {
			return nil, err
		}
	}
	if len(edge.FieldSources) > 0 {
		b = append(b, `,"field_sources":`...)
		if b, err = e.appendFieldSources(b, edge.FieldSources); err != nil {
			return nil, err
		}
	}
	if edge.Source != "" {
		b = append(b, `,"source":`...)
		if b, err = appendJSONString(b, edge.Source); err != nil {
			return nil, err
		}
	}
	if edge.ExternalID != "" {
		b = append(b, `,"external_id":`...)
		if b, err = appendJSONString(b, edge.ExternalID); err != nil {
			return nil, err
		}
	}
	if edge.Confidence != 0 {
		b = append(b, `,"confidence":`...)
		if b, err = appendJSONFloat(b, edge.Confidence); err != nil {
			return nil, err
		}
	}
	if edge.SourceRank != 0 {
		b = append(b, `,"source_priority":`...)
		b = strconv.AppendInt(b, int64(edge.SourceRank), 10)
	}
	if len(edge.Sources) > 0 {
		b = append(b, `,"sources":[`...)
		sources := edge.Sources
		if len(sources) > 1 {
			e.edgSrcBuf = append(e.edgSrcBuf[:0], sources...)
			slices.SortFunc(e.edgSrcBuf, func(a, b EdgeSource) int {
				if a.Source != b.Source {
					if a.Source < b.Source {
						return -1
					}
					return 1
				}
				if a.ExternalID != b.ExternalID {
					if a.ExternalID < b.ExternalID {
						return -1
					}
					return 1
				}
				if a.EdgeID < b.EdgeID {
					return -1
				}
				if a.EdgeID > b.EdgeID {
					return 1
				}
				return 0
			})
			sources = e.edgSrcBuf
		}
		for i, src := range sources {
			if i > 0 {
				b = append(b, ',')
			}
			b = append(b, `{"source":`...)
			if b, err = appendJSONString(b, src.Source); err != nil {
				return nil, err
			}
			if src.ExternalID != "" {
				b = append(b, `,"external_id":`...)
				if b, err = appendJSONString(b, src.ExternalID); err != nil {
					return nil, err
				}
			}
			if src.EdgeID != "" {
				b = append(b, `,"edge_id":`...)
				if b, err = appendJSONString(b, src.EdgeID); err != nil {
					return nil, err
				}
			}
			if src.Confidence != 0 {
				b = append(b, `,"confidence":`...)
				if b, err = appendJSONFloat(b, src.Confidence); err != nil {
					return nil, err
				}
			}
			if src.Priority != 0 {
				b = append(b, `,"priority":`...)
				b = strconv.AppendInt(b, int64(src.Priority), 10)
			}
			b = append(b, '}')
		}
		b = append(b, ']')
	}
	if edge.ExistenceSource != nil {
		b = append(b, `,"existence_source":`...)
		if b, err = appendLogicalOwner(b, *edge.ExistenceSource); err != nil {
			return nil, err
		}
	}
	b = append(b, '}')
	e.buf = b
	return b, nil
}

func (e *logicalJSONEncoder) appendFieldSources(b []byte, sources map[string]FieldSource) ([]byte, error) {
	base := len(e.keysBuf)
	for k := range sources {
		e.keysBuf = append(e.keysBuf, k)
	}
	keys := e.keysBuf[base:]
	slices.Sort(keys)
	b = append(b, '{')
	var err error
	for i, k := range keys {
		if i > 0 {
			b = append(b, ',')
		}
		if b, err = appendJSONString(b, k); err != nil {
			e.keysBuf = e.keysBuf[:base]
			return nil, err
		}
		b = append(b, ':')
		if b, err = appendLogicalOwner(b, sources[k]); err != nil {
			e.keysBuf = e.keysBuf[:base]
			return nil, err
		}
	}
	e.keysBuf = e.keysBuf[:base]
	return append(b, '}'), nil
}

func (e *logicalJSONEncoder) appendAnyMap(b []byte, m map[string]any) ([]byte, error) {
	base := len(e.keysBuf)
	for k := range m {
		e.keysBuf = append(e.keysBuf, k)
	}
	keys := e.keysBuf[base:]
	slices.Sort(keys)
	b = append(b, '{')
	var err error
	for i, k := range keys {
		if i > 0 {
			b = append(b, ',')
		}
		if b, err = appendJSONString(b, k); err != nil {
			e.keysBuf = e.keysBuf[:base]
			return nil, err
		}
		b = append(b, ':')
		if b, err = e.appendAnyValue(b, m[k]); err != nil {
			e.keysBuf = e.keysBuf[:base]
			return nil, err
		}
	}
	e.keysBuf = e.keysBuf[:base]
	return append(b, '}'), nil
}

func (e *logicalJSONEncoder) appendAnyValue(b []byte, value any) ([]byte, error) {
	switch v := value.(type) {
	case nil:
		return append(b, "null"...), nil
	case bool:
		return strconv.AppendBool(b, v), nil
	case string:
		return appendJSONString(b, v)
	case float64:
		return appendJSONFloat(b, v)
	case int:
		return strconv.AppendInt(b, int64(v), 10), nil
	case int64:
		return strconv.AppendInt(b, v, 10), nil
	case int32:
		return strconv.AppendInt(b, int64(v), 10), nil
	case uint64:
		return strconv.AppendUint(b, v, 10), nil
	case uint:
		return strconv.AppendUint(b, uint64(v), 10), nil
	case map[string]any:
		if v == nil {
			return append(b, "null"...), nil
		}
		return e.appendAnyMap(b, v)
	case Fields:
		if v == nil {
			return append(b, "null"...), nil
		}
		return e.appendAnyMap(b, v)
	case []any:
		if v == nil {
			return append(b, "null"...), nil
		}
		b = append(b, '[')
		var err error
		for i, item := range v {
			if i > 0 {
				b = append(b, ',')
			}
			if b, err = e.appendAnyValue(b, item); err != nil {
				return nil, err
			}
		}
		return append(b, ']'), nil
	default:
		data, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		return append(b, data...), nil
	}
}

func appendLogicalOwner(b []byte, owner FieldSource) ([]byte, error) {
	b = append(b, '{')
	var err error
	if owner.Source != "" {
		b = append(b, `"source":`...)
		if b, err = appendJSONString(b, owner.Source); err != nil {
			return nil, err
		}
		b = append(b, `,"priority":`...)
	} else {
		b = append(b, `"priority":`...)
	}
	b = strconv.AppendInt(b, int64(owner.Priority), 10)
	if owner.Confidence != 0 {
		b = append(b, `,"confidence":`...)
		if b, err = appendJSONFloat(b, owner.Confidence); err != nil {
			return nil, err
		}
	}
	return append(b, '}'), nil
}

const jsonHex = "0123456789abcdef"

func appendJSONString(b []byte, s string) ([]byte, error) {
	origLen := len(b)
	b = append(b, '"')
	start := 0
	for i := 0; i < len(s); {
		if c := s[i]; c < utf8.RuneSelf {
			if c >= 0x20 && c != '"' && c != '\\' && c != '<' && c != '>' && c != '&' {
				i++
				continue
			}
			if c == '\b' || c == '\f' {
				data, err := json.Marshal(s)
				if err != nil {
					return nil, err
				}
				return append(b[:origLen], data...), nil
			}
			if start < i {
				b = append(b, s[start:i]...)
			}
			switch c {
			case '\\', '"':
				b = append(b, '\\', c)
			case '\n':
				b = append(b, '\\', 'n')
			case '\r':
				b = append(b, '\\', 'r')
			case '\t':
				b = append(b, '\\', 't')
			default:
				// Matches encoding/json HTML-escaped and control-character form \u00xx.
				b = append(b, '\\', 'u', '0', '0', jsonHex[c>>4], jsonHex[c&0x0f])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			data, err := json.Marshal(s)
			if err != nil {
				return nil, err
			}
			return append(b[:origLen], data...), nil
		}
		if r == '\u2028' || r == '\u2029' {
			if start < i {
				b = append(b, s[start:i]...)
			}
			b = append(b, `\u202`...)
			b = append(b, jsonHex[r&0x0f])
			i += size
			start = i
			continue
		}
		i += size
	}
	if start < len(s) {
		b = append(b, s[start:]...)
	}
	return append(b, '"'), nil
}

func appendJSONFloat(b []byte, f float64) ([]byte, error) {
	if math.IsInf(f, 0) || math.IsNaN(f) {
		return nil, fmt.Errorf("json: unsupported value: %v", f)
	}
	abs := math.Abs(f)
	format := byte('f')
	if abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	b = strconv.AppendFloat(b, f, format, -1, 64)
	if format == 'e' {
		// Match encoding/json floatEncoder: strip leading '0' from 2-digit exponents like e-07 -> e-7.
		n := len(b)
		if n >= 4 && b[n-4] == 'e' && (b[n-3] == '-' || b[n-3] == '+') && b[n-2] == '0' {
			b[n-2] = b[n-1]
			b = b[:n-1]
		}
	}
	return b, nil
}
