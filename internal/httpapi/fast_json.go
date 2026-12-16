package httpapi

import (
	"encoding/json"
	"math"
	"slices"
	"strconv"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
	"github.com/SamuelSupe/graphdb/v3/internal/query"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

const hexDigits = "0123456789abcdef"

type fastJSONEncoder struct {
	buf      []byte
	keysBuf  []string
	keyCount int
	// Field provenance, sources and entities often repeat the same timestamp
	// and score. Keep only their last formatted values for this response.
	lastTime  time.Time
	timeJSON  []byte
	lastFloat uint64
	floatJSON []byte
}

var fastJSONPool = sync.Pool{
	New: func() any {
		return &fastJSONEncoder{
			buf:     make([]byte, 0, 4096),
			keysBuf: make([]string, 0, 32),
		}
	},
}

func getFastJSONEncoder() *fastJSONEncoder {
	enc := fastJSONPool.Get().(*fastJSONEncoder)
	enc.buf = enc.buf[:0]
	enc.keysBuf = enc.keysBuf[:0]
	return enc
}

func putFastJSONEncoder(enc *fastJSONEncoder) {
	if enc == nil {
		return
	}
	if cap(enc.buf) <= 256<<10 {
		enc.buf = enc.buf[:0]
		if cap(enc.keysBuf) <= 256 {
			clear(enc.keysBuf[:cap(enc.keysBuf)])
			enc.keysBuf = enc.keysBuf[:0]
		} else {
			enc.keysBuf = nil
		}
		enc.keyCount = 0
		enc.lastTime = time.Time{}
		enc.timeJSON = enc.timeJSON[:0]
		enc.floatJSON = enc.floatJSON[:0]
		fastJSONPool.Put(enc)
	}
}

// tryFastEncodeJSON encodes hot HTTP response types directly into enc.buf
// without reflection, matching encoding/json output (including trailing newline).
// Returns handled=false when the caller should fall back to encoding/json.
func (e *fastJSONEncoder) tryEncode(value any) (handled bool, err error) {
	switch v := value.(type) {
	case query.Response:
		if err := e.appendQueryResponse(&v); err != nil {
			return true, err
		}
		e.buf = append(e.buf, '\n')
		return true, nil
	case *query.Response:
		if v == nil {
			e.buf = append(e.buf, "null\n"...)
			return true, nil
		}
		if err := e.appendQueryResponse(v); err != nil {
			return true, err
		}
		e.buf = append(e.buf, '\n')
		return true, nil
	case storage.EntityScanResult:
		if err := e.appendEntityScanResult(&v); err != nil {
			return true, err
		}
		e.buf = append(e.buf, '\n')
		return true, nil
	case *storage.EntityScanResult:
		if v == nil {
			e.buf = append(e.buf, "null\n"...)
			return true, nil
		}
		if err := e.appendEntityScanResult(v); err != nil {
			return true, err
		}
		e.buf = append(e.buf, '\n')
		return true, nil
	case storage.EdgeScanResult:
		if err := e.appendEdgeScanResult(&v); err != nil {
			return true, err
		}
		e.buf = append(e.buf, '\n')
		return true, nil
	case *storage.EdgeScanResult:
		if v == nil {
			e.buf = append(e.buf, "null\n"...)
			return true, nil
		}
		if err := e.appendEdgeScanResult(v); err != nil {
			return true, err
		}
		e.buf = append(e.buf, '\n')
		return true, nil
	case storage.IngestResult:
		if err := e.appendIngestResult(&v); err != nil {
			return true, err
		}
		e.buf = append(e.buf, '\n')
		return true, nil
	case *storage.IngestResult:
		if v == nil {
			e.buf = append(e.buf, "null\n"...)
			return true, nil
		}
		if err := e.appendIngestResult(v); err != nil {
			return true, err
		}
		e.buf = append(e.buf, '\n')
		return true, nil
	default:
		return false, nil
	}
}

// Avoid repeated whole-buffer copies on large pages. Use a quarter of
// actual output as a sample and bound speculative capacity even for a skewed page.
func (e *fastJSONEncoder) growLargePage() {
	n := len(e.buf)
	if n > 24<<10 && n < 1<<20 {
		e.buf = slices.Grow(e.buf, min(3*n, 1<<20-n))
	}
}

func (e *fastJSONEncoder) appendEntityScanResult(r *storage.EntityScanResult) error {
	e.buf = append(e.buf, `{"tenant_id":`...)
	e.appendString(r.TenantID)
	e.buf = append(e.buf, `,"version":`...)
	e.buf = strconv.AppendInt(e.buf, r.Version, 10)
	e.buf = append(e.buf, `,"entities":`...)
	if r.Entities == nil {
		e.buf = append(e.buf, "null"...)
	} else {
		e.buf = append(e.buf, '[')
		for i := range r.Entities {
			if i == len(r.Entities)/4 && i >= 4 {
				e.growLargePage()
			}
			if i > 0 {
				e.buf = append(e.buf, ',')
			}
			if err := e.appendEntity(&r.Entities[i]); err != nil {
				return err
			}
		}
		e.buf = append(e.buf, ']')
	}
	if r.NextCursor != "" {
		e.buf = append(e.buf, `,"next_cursor":`...)
		e.appendString(r.NextCursor)
	}
	e.buf = append(e.buf, `,"indexed_read":`...)
	e.buf = strconv.AppendBool(e.buf, r.IndexedRead)
	e.buf = append(e.buf, '}')
	return nil
}

func (e *fastJSONEncoder) appendEdgeScanResult(r *storage.EdgeScanResult) error {
	e.buf = append(e.buf, `{"tenant_id":`...)
	e.appendString(r.TenantID)
	e.buf = append(e.buf, `,"version":`...)
	e.buf = strconv.AppendInt(e.buf, r.Version, 10)
	e.buf = append(e.buf, `,"edges":`...)
	if r.Edges == nil {
		e.buf = append(e.buf, "null"...)
	} else {
		e.buf = append(e.buf, '[')
		for i := range r.Edges {
			if i == len(r.Edges)/4 && i >= 4 {
				e.growLargePage()
			}
			if i > 0 {
				e.buf = append(e.buf, ',')
			}
			if err := e.appendEdge(&r.Edges[i]); err != nil {
				return err
			}
		}
		e.buf = append(e.buf, ']')
	}
	if r.NextCursor != "" {
		e.buf = append(e.buf, `,"next_cursor":`...)
		e.appendString(r.NextCursor)
	}
	e.buf = append(e.buf, `,"indexed_read":`...)
	e.buf = strconv.AppendBool(e.buf, r.IndexedRead)
	e.buf = append(e.buf, '}')
	return nil
}

func (e *fastJSONEncoder) appendQueryResponse(r *query.Response) error {
	e.buf = append(e.buf, `{"version":`...)
	e.buf = strconv.AppendInt(e.buf, r.Version, 10)
	e.buf = append(e.buf, `,"results":`...)
	if r.Results == nil {
		e.buf = append(e.buf, "null"...)
	} else {
		e.buf = append(e.buf, '[')
		for i := range r.Results {
			if i == len(r.Results)/4 && i >= 4 {
				e.growLargePage()
			}
			if i > 0 {
				e.buf = append(e.buf, ',')
			}
			if err := e.appendQueryResult(&r.Results[i]); err != nil {
				return err
			}
		}
		e.buf = append(e.buf, ']')
	}
	if r.NextCursor != "" {
		e.buf = append(e.buf, `,"next_cursor":`...)
		e.appendString(r.NextCursor)
	}
	e.buf = append(e.buf, `,"stats":{"scanned":`...)
	e.buf = strconv.AppendInt(e.buf, int64(r.Stats.Scanned), 10)
	e.buf = append(e.buf, `,"visited":`...)
	e.buf = strconv.AppendInt(e.buf, int64(r.Stats.Visited), 10)
	e.buf = append(e.buf, `,"returned":`...)
	e.buf = strconv.AppendInt(e.buf, int64(r.Stats.Returned), 10)
	e.buf = append(e.buf, `,"cost":`...)
	e.buf = strconv.AppendInt(e.buf, int64(r.Stats.Cost), 10)
	if r.Stats.TimedOut {
		e.buf = append(e.buf, `,"timed_out":true`...)
	}
	if r.Stats.Truncated {
		e.buf = append(e.buf, `,"truncated":true`...)
	}
	e.buf = append(e.buf, '}')
	if len(r.Aggregates) > 0 {
		e.buf = append(e.buf, `,"aggregates":`...)
		if err := e.appendAnyMap(r.Aggregates); err != nil {
			return err
		}
	}
	if len(r.Groups) > 0 {
		e.buf = append(e.buf, `,"groups":[`...)
		for i := range r.Groups {
			if i > 0 {
				e.buf = append(e.buf, ',')
			}
			e.buf = append(e.buf, `{"key":`...)
			if r.Groups[i].Key == nil {
				e.buf = append(e.buf, "null"...)
			} else if err := e.appendAnyMap(r.Groups[i].Key); err != nil {
				return err
			}
			e.buf = append(e.buf, `,"aggregates":`...)
			if r.Groups[i].Aggregates == nil {
				e.buf = append(e.buf, "null"...)
			} else if err := e.appendAnyMap(r.Groups[i].Aggregates); err != nil {
				return err
			}
			e.buf = append(e.buf, '}')
		}
		e.buf = append(e.buf, ']')
	}
	if r.Plan != nil {
		e.buf = append(e.buf, `,"plan":`...)
		if err := e.appendFallback(r.Plan); err != nil {
			return err
		}
	}
	if len(r.Profile) > 0 {
		e.buf = append(e.buf, `,"profile":`...)
		if err := e.appendFallback(r.Profile); err != nil {
			return err
		}
	}
	e.buf = append(e.buf, '}')
	return nil
}

func (e *fastJSONEncoder) appendQueryResult(r *query.Result) error {
	e.buf = append(e.buf, '{')
	first := true
	if r.Entity != nil {
		e.buf = append(e.buf, `"entity":`...)
		if err := e.appendEntity(r.Entity); err != nil {
			return err
		}
		first = false
	}
	if r.Edge != nil {
		if !first {
			e.buf = append(e.buf, ',')
		}
		e.buf = append(e.buf, `"edge":`...)
		if err := e.appendEdge(r.Edge); err != nil {
			return err
		}
		first = false
	}
	if r.Direction != "" {
		if !first {
			e.buf = append(e.buf, ',')
		}
		e.buf = append(e.buf, `"direction":`...)
		e.appendString(r.Direction)
		first = false
	}
	if r.Path != nil {
		if !first {
			e.buf = append(e.buf, ',')
		}
		e.buf = append(e.buf, `"path":`...)
		if err := e.appendPath(r.Path); err != nil {
			return err
		}
		first = false
	}
	if len(r.Fields) > 0 {
		if !first {
			e.buf = append(e.buf, ',')
		}
		e.buf = append(e.buf, `"fields":`...)
		if err := e.appendAnyMap(r.Fields); err != nil {
			return err
		}
		first = false
	}
	if r.Score != 0 {
		if !first {
			e.buf = append(e.buf, ',')
		}
		e.buf = append(e.buf, `"score":`...)
		e.buf = strconv.AppendInt(e.buf, int64(r.Score), 10)
	}
	e.buf = append(e.buf, '}')
	return nil
}

func (e *fastJSONEncoder) appendPath(p *graph.Path) error {
	e.buf = append(e.buf, `{"entities":`...)
	if p.Entities == nil {
		e.buf = append(e.buf, "null"...)
	} else {
		e.buf = append(e.buf, '[')
		for i := range p.Entities {
			if i > 0 {
				e.buf = append(e.buf, ',')
			}
			if err := e.appendEntity(&p.Entities[i]); err != nil {
				return err
			}
		}
		e.buf = append(e.buf, ']')
	}
	e.buf = append(e.buf, `,"edges":`...)
	if p.Edges == nil {
		e.buf = append(e.buf, "null"...)
	} else {
		e.buf = append(e.buf, '[')
		for i := range p.Edges {
			if i > 0 {
				e.buf = append(e.buf, ',')
			}
			if err := e.appendEdge(&p.Edges[i]); err != nil {
				return err
			}
		}
		e.buf = append(e.buf, ']')
	}
	e.buf = append(e.buf, '}')
	return nil
}

func (e *fastJSONEncoder) appendIngestResult(r *storage.IngestResult) error {
	e.buf = append(e.buf, '{')
	if r.DetailsTruncated {
		e.buf = append(e.buf, `"details_truncated":true,`...)
	}
	e.buf = append(e.buf, `"batch_id":`...)
	e.appendString(r.BatchID)
	e.buf = append(e.buf, `,"version":`...)
	e.buf = strconv.AppendInt(e.buf, r.Version, 10)
	e.buf = append(e.buf, `,"applied":`...)
	e.buf = strconv.AppendInt(e.buf, int64(r.Applied), 10)
	e.buf = append(e.buf, `,"failed":`...)
	e.buf = strconv.AppendInt(e.buf, int64(r.Failed), 10)
	if r.ErrorCode != "" {
		e.buf = append(e.buf, `,"error_code":`...)
		e.appendString(r.ErrorCode)
	}
	if r.Suppressed != 0 {
		e.buf = append(e.buf, `,"suppressed":`...)
		e.buf = strconv.AppendInt(e.buf, int64(r.Suppressed), 10)
	}
	e.buf = append(e.buf, `,"skipped":`...)
	e.buf = strconv.AppendBool(e.buf, r.Skipped)
	if r.SkipReason != "" {
		e.buf = append(e.buf, `,"skip_reason":`...)
		e.appendString(r.SkipReason)
	}
	if r.Cursor != "" {
		e.buf = append(e.buf, `,"cursor":`...)
		e.appendString(r.Cursor)
	}
	if len(r.Failures) > 0 {
		e.buf = append(e.buf, `,"failures":[`...)
		for i := range r.Failures {
			if i > 0 {
				e.buf = append(e.buf, ',')
			}
			f := &r.Failures[i]
			e.buf = append(e.buf, `{"index":`...)
			e.buf = strconv.AppendInt(e.buf, int64(f.Index), 10)
			if f.ExternalID != "" {
				e.buf = append(e.buf, `,"external_id":`...)
				e.appendString(f.ExternalID)
			}
			e.buf = append(e.buf, `,"error":`...)
			e.appendString(f.Error)
			e.buf = append(e.buf, '}')
		}
		e.buf = append(e.buf, ']')
	}
	if len(r.Conflicts) > 0 {
		e.buf = append(e.buf, `,"conflicts":`...)
		if err := e.appendFallback(r.Conflicts); err != nil {
			return err
		}
	}
	e.buf = append(e.buf, '}')
	return nil
}

func (e *fastJSONEncoder) appendEntity(entity *graph.Entity) error {
	e.buf = append(e.buf, `{"id":`...)
	e.appendString(entity.ID)
	e.buf = append(e.buf, `,"kind":`...)
	e.appendString(entity.Kind)
	if len(entity.Fields) > 0 {
		e.buf = append(e.buf, `,"fields":`...)
		if err := e.appendAnyMap(entity.Fields); err != nil {
			return err
		}
	}
	if len(entity.FieldWriteModes) > 0 {
		e.buf = append(e.buf, `,"field_write_modes":`...)
		e.appendStringMap(entity.FieldWriteModes)
	}
	if len(entity.FieldSources) > 0 {
		e.buf = append(e.buf, `,"field_sources":`...)
		if err := e.appendFieldSourceMap(entity.FieldSources); err != nil {
			return err
		}
	}
	if entity.ExistenceSource != nil {
		e.buf = append(e.buf, `,"existence_source":`...)
		if err := e.appendFieldSource(entity.ExistenceSource); err != nil {
			return err
		}
	}
	if entity.Source != "" {
		e.buf = append(e.buf, `,"source":`...)
		e.appendString(entity.Source)
	}
	if entity.ExternalID != "" {
		e.buf = append(e.buf, `,"external_id":`...)
		e.appendString(entity.ExternalID)
	}
	if len(entity.Identity) > 0 {
		e.buf = append(e.buf, `,"identity_keys":`...)
		if err := e.appendAnyMap(entity.Identity); err != nil {
			return err
		}
	}
	if entity.Confidence != 0 {
		e.buf = append(e.buf, `,"confidence":`...)
		if err := e.appendFloat(entity.Confidence); err != nil {
			return err
		}
	}
	if entity.SourceRank != 0 {
		e.buf = append(e.buf, `,"source_priority":`...)
		e.buf = strconv.AppendInt(e.buf, int64(entity.SourceRank), 10)
	}
	if len(entity.Sources) > 0 {
		e.buf = append(e.buf, `,"sources":[`...)
		for i := range entity.Sources {
			if i > 0 {
				e.buf = append(e.buf, ',')
			}
			if err := e.appendEntitySource(&entity.Sources[i]); err != nil {
				return err
			}
		}
		e.buf = append(e.buf, ']')
	}
	if len(entity.MergedFrom) > 0 {
		e.buf = append(e.buf, `,"merged_from":[`...)
		for i, id := range entity.MergedFrom {
			if i > 0 {
				e.buf = append(e.buf, ',')
			}
			e.appendString(id)
		}
		e.buf = append(e.buf, ']')
	}
	if entity.SplitFrom != "" {
		e.buf = append(e.buf, `,"split_from":`...)
		e.appendString(entity.SplitFrom)
	}
	e.buf = append(e.buf, `,"version":`...)
	e.buf = strconv.AppendInt(e.buf, entity.Version, 10)
	e.buf = append(e.buf, `,"created_at":`...)
	if err := e.appendTime(entity.CreatedAt); err != nil {
		return err
	}
	e.buf = append(e.buf, `,"updated_at":`...)
	if err := e.appendTime(entity.UpdatedAt); err != nil {
		return err
	}
	if len(entity.Fields) > 0 {
		if _, hasLabels := entity.Fields[graph.ReservedLabelsField]; hasLabels {
			if labels := graph.EntityLabels(*entity); len(labels) > 0 {
				e.buf = append(e.buf, `,"labels":[`...)
				for i, label := range labels {
					if i > 0 {
						e.buf = append(e.buf, ',')
					}
					e.appendString(label)
				}
				e.buf = append(e.buf, ']')
			}
		}
	}
	e.buf = append(e.buf, '}')
	return nil
}

func (e *fastJSONEncoder) appendEdge(edge *graph.Edge) error {
	e.buf = append(e.buf, `{"id":`...)
	e.appendString(edge.ID)
	e.buf = append(e.buf, `,"type":`...)
	e.appendString(edge.Type)
	e.buf = append(e.buf, `,"from":`...)
	e.appendString(edge.From)
	e.buf = append(e.buf, `,"to":`...)
	e.appendString(edge.To)
	if len(edge.Fields) > 0 {
		e.buf = append(e.buf, `,"fields":`...)
		if err := e.appendAnyMap(edge.Fields); err != nil {
			return err
		}
	}
	if len(edge.FieldSources) > 0 {
		e.buf = append(e.buf, `,"field_sources":`...)
		if err := e.appendFieldSourceMap(edge.FieldSources); err != nil {
			return err
		}
	}
	if edge.Source != "" {
		e.buf = append(e.buf, `,"source":`...)
		e.appendString(edge.Source)
	}
	if edge.ExternalID != "" {
		e.buf = append(e.buf, `,"external_id":`...)
		e.appendString(edge.ExternalID)
	}
	if edge.Confidence != 0 {
		e.buf = append(e.buf, `,"confidence":`...)
		if err := e.appendFloat(edge.Confidence); err != nil {
			return err
		}
	}
	if edge.SourceRank != 0 {
		e.buf = append(e.buf, `,"source_priority":`...)
		e.buf = strconv.AppendInt(e.buf, int64(edge.SourceRank), 10)
	}
	if len(edge.Sources) > 0 {
		e.buf = append(e.buf, `,"sources":[`...)
		for i := range edge.Sources {
			if i > 0 {
				e.buf = append(e.buf, ',')
			}
			if err := e.appendEdgeSource(&edge.Sources[i]); err != nil {
				return err
			}
		}
		e.buf = append(e.buf, ']')
	}
	if edge.ExistenceSource != nil {
		e.buf = append(e.buf, `,"existence_source":`...)
		if err := e.appendFieldSource(edge.ExistenceSource); err != nil {
			return err
		}
	}
	e.buf = append(e.buf, `,"version":`...)
	e.buf = strconv.AppendInt(e.buf, edge.Version, 10)
	e.buf = append(e.buf, `,"created_at":`...)
	if err := e.appendTime(edge.CreatedAt); err != nil {
		return err
	}
	e.buf = append(e.buf, `,"updated_at":`...)
	if err := e.appendTime(edge.UpdatedAt); err != nil {
		return err
	}
	e.buf = append(e.buf, '}')
	return nil
}

func (e *fastJSONEncoder) appendEntitySource(s *graph.EntitySource) error {
	e.buf = append(e.buf, `{"source":`...)
	e.appendString(s.Source)
	e.buf = append(e.buf, `,"external_id":`...)
	e.appendString(s.ExternalID)
	if s.Confidence != 0 {
		e.buf = append(e.buf, `,"confidence":`...)
		if err := e.appendFloat(s.Confidence); err != nil {
			return err
		}
	}
	if s.Priority != 0 {
		e.buf = append(e.buf, `,"priority":`...)
		e.buf = strconv.AppendInt(e.buf, int64(s.Priority), 10)
	}
	e.buf = append(e.buf, `,"observed_at":`...)
	if err := e.appendTime(s.ObservedAt); err != nil {
		return err
	}
	if s.Stale {
		e.buf = append(e.buf, `,"stale":true`...)
	}
	e.buf = append(e.buf, `,"stale_at":`...)
	if err := e.appendTime(s.StaleAt); err != nil {
		return err
	}
	e.buf = append(e.buf, '}')
	return nil
}

func (e *fastJSONEncoder) appendEdgeSource(s *graph.EdgeSource) error {
	e.buf = append(e.buf, `{"source":`...)
	e.appendString(s.Source)
	if s.ExternalID != "" {
		e.buf = append(e.buf, `,"external_id":`...)
		e.appendString(s.ExternalID)
	}
	if s.EdgeID != "" {
		e.buf = append(e.buf, `,"edge_id":`...)
		e.appendString(s.EdgeID)
	}
	if s.Confidence != 0 {
		e.buf = append(e.buf, `,"confidence":`...)
		if err := e.appendFloat(s.Confidence); err != nil {
			return err
		}
	}
	if s.Priority != 0 {
		e.buf = append(e.buf, `,"priority":`...)
		e.buf = strconv.AppendInt(e.buf, int64(s.Priority), 10)
	}
	e.buf = append(e.buf, `,"observed_at":`...)
	if err := e.appendTime(s.ObservedAt); err != nil {
		return err
	}
	e.buf = append(e.buf, '}')
	return nil
}

func (e *fastJSONEncoder) appendFieldSource(fs *graph.FieldSource) error {
	e.buf = append(e.buf, '{')
	if fs.Source != "" {
		e.buf = append(e.buf, `"source":`...)
		e.appendString(fs.Source)
		e.buf = append(e.buf, ',')
	}
	e.buf = append(e.buf, `"priority":`...)
	e.buf = strconv.AppendInt(e.buf, int64(fs.Priority), 10)
	if fs.Confidence != 0 {
		e.buf = append(e.buf, `,"confidence":`...)
		if err := e.appendFloat(fs.Confidence); err != nil {
			return err
		}
	}
	if fs.Version != 0 {
		e.buf = append(e.buf, `,"version":`...)
		e.buf = strconv.AppendInt(e.buf, fs.Version, 10)
	}
	e.buf = append(e.buf, `,"updated_at":`...)
	if err := e.appendTime(fs.UpdatedAt); err != nil {
		return err
	}
	e.buf = append(e.buf, '}')
	return nil
}

// A scan often repeats a field set across values, sources and rows.
// Only the sorted top-level prefix is reusable. Nested maps own a suffix.
func orderedJSONKeys[T any](e *fastJSONEncoder, m map[string]T) []string {
	start := len(e.keysBuf)
	if start == 0 && len(m) == e.keyCount {
		keys := e.keysBuf[:e.keyCount]
		match := true
		for _, k := range keys {
			if _, ok := m[k]; !ok {
				match = false
				break
			}
		}
		if match {
			e.keysBuf = keys
			return keys
		}
	}
	for k := range m {
		e.keysBuf = append(e.keysBuf, k)
	}
	keys := e.keysBuf[start:]
	if len(keys) > 1 {
		slices.Sort(keys)
	}
	if start == 0 {
		e.keyCount = len(keys)
	}
	return keys
}

func (e *fastJSONEncoder) appendStringMap(m map[string]string) {
	if len(m) == 0 {
		e.buf = append(e.buf, "{}"...)
		return
	}
	start := len(e.keysBuf)
	keys := orderedJSONKeys(e, m)
	e.buf = append(e.buf, '{')
	for i, k := range keys {
		if i > 0 {
			e.buf = append(e.buf, ',')
		}
		e.appendString(k)
		e.buf = append(e.buf, ':')
		e.appendString(m[k])
	}
	e.buf = append(e.buf, '}')
	e.keysBuf = e.keysBuf[:start]
}

func (e *fastJSONEncoder) appendFieldSourceMap(m map[string]graph.FieldSource) error {
	if len(m) == 0 {
		e.buf = append(e.buf, "{}"...)
		return nil
	}
	start := len(e.keysBuf)
	keys := orderedJSONKeys(e, m)
	e.buf = append(e.buf, '{')
	for i, k := range keys {
		if i > 0 {
			e.buf = append(e.buf, ',')
		}
		e.appendString(k)
		e.buf = append(e.buf, ':')
		fs := m[k]
		if err := e.appendFieldSource(&fs); err != nil {
			e.keysBuf = e.keysBuf[:start]
			return err
		}
	}
	e.buf = append(e.buf, '}')
	e.keysBuf = e.keysBuf[:start]
	return nil
}

func (e *fastJSONEncoder) appendAnyMap(m map[string]any) error {
	if len(m) == 0 {
		e.buf = append(e.buf, "{}"...)
		return nil
	}
	start := len(e.keysBuf)
	keys := orderedJSONKeys(e, m)
	e.buf = append(e.buf, '{')
	for i, k := range keys {
		if i > 0 {
			e.buf = append(e.buf, ',')
		}
		e.appendString(k)
		e.buf = append(e.buf, ':')
		if err := e.appendAny(m[k]); err != nil {
			e.keysBuf = e.keysBuf[:start]
			return err
		}
	}
	e.buf = append(e.buf, '}')
	e.keysBuf = e.keysBuf[:start]
	return nil
}

func (e *fastJSONEncoder) appendAny(v any) error {
	switch val := v.(type) {
	case nil:
		e.buf = append(e.buf, "null"...)
	case string:
		e.appendString(val)
	case bool:
		e.buf = strconv.AppendBool(e.buf, val)
	case float64:
		return e.appendFloat(val)
	case float32:
		return e.appendFloat32(val)
	case int:
		e.buf = strconv.AppendInt(e.buf, int64(val), 10)
	case int64:
		e.buf = strconv.AppendInt(e.buf, val, 10)
	case int32:
		e.buf = strconv.AppendInt(e.buf, int64(val), 10)
	case int16:
		e.buf = strconv.AppendInt(e.buf, int64(val), 10)
	case int8:
		e.buf = strconv.AppendInt(e.buf, int64(val), 10)
	case uint:
		e.buf = strconv.AppendUint(e.buf, uint64(val), 10)
	case uint64:
		e.buf = strconv.AppendUint(e.buf, val, 10)
	case uint32:
		e.buf = strconv.AppendUint(e.buf, uint64(val), 10)
	case uint16:
		e.buf = strconv.AppendUint(e.buf, uint64(val), 10)
	case uint8:
		e.buf = strconv.AppendUint(e.buf, uint64(val), 10)
	case time.Time:
		return e.appendTime(val)
	case []any:
		if val == nil {
			e.buf = append(e.buf, "null"...)
			return nil
		}
		e.buf = append(e.buf, '[')
		for i, item := range val {
			if i > 0 {
				e.buf = append(e.buf, ',')
			}
			if err := e.appendAny(item); err != nil {
				return err
			}
		}
		e.buf = append(e.buf, ']')
	case []string:
		if val == nil {
			e.buf = append(e.buf, "null"...)
			return nil
		}
		e.buf = append(e.buf, '[')
		for i, item := range val {
			if i > 0 {
				e.buf = append(e.buf, ',')
			}
			e.appendString(item)
		}
		e.buf = append(e.buf, ']')
	case map[string]any:
		if val == nil {
			e.buf = append(e.buf, "null"...)
			return nil
		}
		return e.appendAnyMap(val)
	case graph.Fields:
		if val == nil {
			e.buf = append(e.buf, "null"...)
			return nil
		}
		return e.appendAnyMap(val)
	case map[string]string:
		if val == nil {
			e.buf = append(e.buf, "null"...)
			return nil
		}
		e.appendStringMap(val)
	default:
		return e.appendFallback(val)
	}
	return nil
}

func (e *fastJSONEncoder) appendFallback(v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	e.buf = append(e.buf, raw...)
	return nil
}

func (e *fastJSONEncoder) appendFloat(f float64) error {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return e.appendFallback(f)
	}
	abs := math.Abs(f)
	if abs == 0 || (abs >= 1e-6 && abs < 1e21) {
		bits := math.Float64bits(f) // Preserve negative zero.
		if len(e.floatJSON) == 0 || e.lastFloat != bits {
			e.floatJSON = strconv.AppendFloat(e.floatJSON[:0], f, 'f', -1, 64)
			e.lastFloat = bits
		}
		e.buf = append(e.buf, e.floatJSON...)
		return nil
	}
	return e.appendFallback(f)
}

func (e *fastJSONEncoder) appendFloat32(f float32) error {
	f64 := float64(f)
	if math.IsNaN(f64) || math.IsInf(f64, 0) {
		return e.appendFallback(f)
	}
	abs := math.Abs(f64)
	if abs == 0 || (abs >= 1e-6 && abs < 1e21) {
		e.buf = strconv.AppendFloat(e.buf, f64, 'f', -1, 32)
		return nil
	}
	return e.appendFallback(f)
}

func (e *fastJSONEncoder) appendTime(t time.Time) error {
	if t == (time.Time{}) {
		e.buf = append(e.buf, "\"0001-01-01T00:00:00Z\""...)
		return nil
	}
	// Equal instants in different time zones have different representations.
	if t != e.lastTime || len(e.timeJSON) == 0 {
		if y := t.Year(); y < 0 || y >= 10000 {
			return e.appendFallback(t)
		}
		e.timeJSON = append(e.timeJSON[:0], '"')
		e.timeJSON = t.AppendFormat(e.timeJSON, time.RFC3339Nano)
		e.timeJSON = append(e.timeJSON, '"')
		e.lastTime = t
	}
	e.buf = append(e.buf, e.timeJSON...)
	return nil
}

// appendString matches Go's encoding/json string encoding (including HTML
// escaping of '<', '>', '&', and U+2028/U+2029 line separators).
func (e *fastJSONEncoder) appendString(s string) {
	e.buf = append(e.buf, '"')
	start := 0
	for i := 0; i < len(s); {
		c := s[i]
		if c < utf8.RuneSelf {
			if c >= 0x20 && c != '"' && c != '\\' && c != '<' && c != '>' && c != '&' {
				i++
				continue
			}
			if start < i {
				e.buf = append(e.buf, s[start:i]...)
			}
			switch c {
			case '\\', '"':
				e.buf = append(e.buf, '\\', c)
			case '\n':
				e.buf = append(e.buf, '\\', 'n')
			case '\r':
				e.buf = append(e.buf, '\\', 'r')
			case '\t':
				e.buf = append(e.buf, '\\', 't')
			default:
				e.buf = append(e.buf, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xF])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			if start < i {
				e.buf = append(e.buf, s[start:i]...)
			}
			e.buf = append(e.buf, `\ufffd`...)
			i++
			start = i
			continue
		}
		if r == '\u2028' || r == '\u2029' {
			if start < i {
				e.buf = append(e.buf, s[start:i]...)
			}
			e.buf = append(e.buf, `\u202`...)
			e.buf = append(e.buf, hexDigits[r&0xF])
			i += size
			start = i
			continue
		}
		i += size
	}
	if start < len(s) {
		e.buf = append(e.buf, s[start:]...)
	}
	e.buf = append(e.buf, '"')
}
