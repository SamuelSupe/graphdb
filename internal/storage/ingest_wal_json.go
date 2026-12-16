package storage

import (
	"encoding/json"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

// Accepted requests and PREPARED mutations often have no storage version
// or timestamps yet. Omit just those typed zero values on the WAL wire.
// The existing JSON decoder reconstructs them. Never change API JSON,
// request digests, commit identity or arbitrary user field values.
type walEntityFields graph.Entity

type walEntityJSON struct {
	*walEntityFields
	Labels    []string   `json:"labels,omitempty"`
	Version   int64      `json:"version,omitempty"`
	CreatedAt *time.Time `json:"created_at,omitempty"`
	UpdatedAt *time.Time `json:"updated_at,omitempty"`
}

type walEdgeJSON struct {
	*graph.Edge
	Version   int64      `json:"version,omitempty"`
	CreatedAt *time.Time `json:"created_at,omitempty"`
	UpdatedAt *time.Time `json:"updated_at,omitempty"`
}

func walTime(t *time.Time) *time.Time {
	// IsZero also matches non-UTC offsets representing the zero instant.
	if *t == (time.Time{}) {
		return nil
	}
	return t
}

func walEntityValue(e *graph.Entity) walEntityJSON {
	return walEntityJSON{(*walEntityFields)(e), graph.EntityLabels(*e), e.Version, walTime(&e.CreatedAt), walTime(&e.UpdatedAt)}
}

func walEdgeValue(e *graph.Edge) walEdgeJSON {
	return walEdgeJSON{e, e.Version, walTime(&e.CreatedAt), walTime(&e.UpdatedAt)}
}

func (s *IngestService) marshalAcceptedWAL(envelope walIngestEnvelope) ([]byte, error) {
	if s.wal == nil || !s.wal.s3IngestOptimizations || len(envelope.Request.Items) == 0 {
		return json.Marshal(envelope)
	}
	type itemJSON struct {
		*IngestItem
		Entity *walEntityJSON `json:"entity,omitempty"`
		Edge   *walEdgeJSON   `json:"edge,omitempty"`
	}
	type requestJSON struct {
		*IngestRequest
		Items []itemJSON `json:"items"`
	}
	items := make([]itemJSON, len(envelope.Request.Items))
	for i := range items {
		item := &envelope.Request.Items[i]
		items[i].IngestItem = item
		if item.Entity != nil {
			entity := walEntityValue(item.Entity)
			items[i].Entity = &entity
		}
		if item.Edge != nil {
			edge := walEdgeValue(item.Edge)
			items[i].Edge = &edge
		}
	}
	return json.Marshal(struct {
		*walIngestEnvelope
		Request requestJSON `json:"request"`
	}{&envelope, requestJSON{&envelope.Request, items}})
}

const (
	preparedBatchPrefix = `{"items":[`
	preparedBatchSuffix = `]}`
)

// The prepared values come directly from marshalPreparedWAL. Only the
// producing service can supply these item boundaries. Replayed frames and
// raw Append calls still use the full JSON decoder.
func (w *IngestWAL) preparedRequest(items []encodedWALPreparedItem) (ingestWALAppendRequest, error) {
	req := ingestWALAppendRequest{kind: IngestWALPrepared, ids: make([]string, len(items))}
	for i, item := range items {
		req.ids[i] = item.RecordID
	}
	if !w.s3IngestOptimizations || len(items) < 2 {
		var err error
		req.payload, err = json.Marshal(encodedWALPreparedBatch{Items: items})
		return req, err
	}
	n := len(preparedBatchPrefix) + len(preparedBatchSuffix)
	for _, item := range items {
		n += len(item.Prepared) + len(item.RecordID) + 32
	}
	payload := make([]byte, 0, n)
	payload = append(payload, preparedBatchPrefix...)
	req.preparedEnds = make([]int, len(items))
	for i, item := range items {
		id, err := json.Marshal(item.RecordID)
		if err != nil {
			return ingestWALAppendRequest{}, err
		}
		if i != 0 {
			payload = append(payload, ',')
		}
		payload = append(payload, `{"record_id":`...)
		payload = append(payload, id...)
		payload = append(payload, `,"prepared":`...)
		payload = append(payload, item.Prepared...)
		payload = append(payload, '}')
		req.preparedEnds[i] = len(payload)
	}
	req.payload = append(payload, preparedBatchSuffix...)
	return req, nil
}

func (req *ingestWALAppendRequest) trackDurable(live map[string]*objectWALLiveRecord, lsn uint64) {
	if len(req.preparedEnds) > 0 {
		// Checkpoint entries retire independently. A single outstanding
		// member must never pin the other plans or bring them back on replay.
		start := len(preparedBatchPrefix)
		for i, end := range req.preparedEnds {
			id := req.ids[i]
			if entry := live[id]; entry != nil {
				data := make([]byte, 0, len(preparedBatchPrefix)+end-start+len(preparedBatchSuffix))
				data = append(data, preparedBatchPrefix...)
				data = append(data, req.payload[start:end]...)
				data = append(data, preparedBatchSuffix...)
				entry.progress(&IngestWALRecord{Type: IngestWALPrepared, LSN: lsn, Payload: data})
			}
			start = end + 1
		}
		return
	}
	var id string
	if len(req.ids) == 1 {
		id = req.ids[0]
	}
	trackObjectWALLiveRecordOwned(live, IngestWALRecord{Type: req.kind, LSN: lsn, Payload: req.payload}, id)
}

func (s *IngestService) marshalPreparedWAL(plan *IngestPreparedRequest) ([]byte, error) {
	if s.wal == nil || !s.wal.s3IngestOptimizations || plan.Commit == nil {
		return json.Marshal(plan)
	}
	type mutationsJSON struct {
		*graph.Mutations
		Entities []walEntityJSON `json:"upsert_entities,omitempty"`
		Edges    []walEdgeJSON   `json:"upsert_edges,omitempty"`
	}
	type commitJSON struct {
		*graph.Commit
		Mutations mutationsJSON `json:"mutations"`
	}
	m := &plan.Commit.Mutations
	mutations := mutationsJSON{m, make([]walEntityJSON, len(m.UpsertEntities)), make([]walEdgeJSON, len(m.UpsertEdges))}
	for i := range m.UpsertEntities {
		mutations.Entities[i] = walEntityValue(&m.UpsertEntities[i])
	}
	for i := range m.UpsertEdges {
		mutations.Edges[i] = walEdgeValue(&m.UpsertEdges[i])
	}
	return json.Marshal(struct {
		*IngestPreparedRequest
		Commit commitJSON `json:"commit"`
	}{plan, commitJSON{plan.Commit, mutations}})
}
