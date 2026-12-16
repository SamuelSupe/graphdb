package storage

import (
	"encoding/json"
	"fmt"
	"sort"
	"time"
)

// Only requests still active at the current WAL position retain their decoded
// data. Terminal history is released as it is scanned, even when an older
// request prevents its segments from being pruned.
type ingestRecovery struct {
	pending           map[string]*ingestPending
	live              ingestWALLiveRecords
	selective         bool
	highestLSN        uint64
	records           int
	unmatchedProgress map[string]uint64
	planLSN           uint64
	planOwners        map[string]struct{}
}

func (r *ingestRecovery) apply(record IngestWALRecord) error {
	if record.Type == IngestWALCheckpointMeta {
		r.highestLSN = max(r.highestLSN, record.LSN)
		return nil
	}
	if r.pending == nil {
		r.pending = make(map[string]*ingestPending)
	}
	r.records++
	ref := ingestWALFrameRef{kind: record.Type, lsn: record.LSN, segment: record.Segment, offset: record.Offset}
	if record.Type == IngestWALPrepared {
		var batch walPreparedBatchEnvelope
		if err := json.Unmarshal(record.Payload, &batch); err == nil && len(batch.Items) > 0 {
			frameBytes := int64(len(record.Payload) + ingestWALHeaderBytes + ingestWALChecksumBytes)
			share := max(int64(1), frameBytes/int64(len(batch.Items)))
			for _, prepared := range batch.Items {
				pending := r.pending[prepared.RecordID]
				if pending == nil && r.selective {
					// A shared frame can also contain plans retired after it.
					continue
				}
				if prepared.RecordID == "" || prepared.Prepared == nil {
					return fmt.Errorf("%w: incomplete prepared batch at LSN %d", ErrIngestWALCorrupt, record.LSN)
				}
				if err := r.claimPlan(prepared.RecordID, record.LSN); err != nil {
					return err
				}
				if pending == nil {
					r.rememberUnmatched(prepared.RecordID, record.LSN)
					continue
				}
				pending.bytes += share
				pending.envelope.State = IngestStatePrepared
				pending.envelope.Prepared = prepared.Prepared
				pending.envelope.Result = &prepared.Prepared.Result
				pending.envelope.Error = ""
				pending.state = IngestStatePrepared
				r.live.update(prepared.RecordID, ref)
			}
			r.highestLSN = max(r.highestLSN, record.LSN)
			return nil
		}
	}
	var envelope walIngestEnvelope
	if err := json.Unmarshal(record.Payload, &envelope); err != nil {
		return fmt.Errorf("%w: decode LSN %d: %v", ErrIngestWALCorrupt, record.LSN, err)
	}
	if envelope.RecordID == "" || (record.Type == IngestWALAccepted && envelope.TenantID == "") {
		return fmt.Errorf("%w: incomplete envelope at LSN %d", ErrIngestWALCorrupt, record.LSN)
	}
	r.highestLSN = max(r.highestLSN, record.LSN)
	r.live.update(envelope.RecordID, ref)
	switch record.Type {
	case IngestWALAccepted:
		if prior := r.pending[envelope.RecordID]; prior != nil {
			return fmt.Errorf("%w: duplicate ACCEPTED for active record %q at LSN %d after %d", ErrIngestWALCorrupt, envelope.RecordID, record.LSN, prior.acceptedLSN)
		}
		if lsn, ok := r.unmatchedProgress[envelope.RecordID]; ok {
			return fmt.Errorf("%w: ACCEPTED reuses unresolved record %q at LSN %d", ErrIngestWALCorrupt, envelope.RecordID, lsn)
		}
		envelope.AcceptedLSN = record.LSN
		pending := &ingestPending{
			envelope:    envelope,
			acceptedLSN: record.LSN,
			estimated:   time.Now().UTC(),
			bytes:       int64(len(record.Payload) + ingestWALHeaderBytes + ingestWALChecksumBytes),
			state:       IngestStateAccepted,
			done:        make(chan struct{}),
		}
		if envelope.Prepared != nil {
			pending.state = IngestStatePrepared
			if pending.envelope.Result == nil {
				pending.envelope.Result = &envelope.Prepared.Result
			}
		}
		r.pending[envelope.RecordID] = pending
	case IngestWALPrepared, IngestWALPublished:
		if record.Type == IngestWALPrepared {
			if err := r.claimPlan(envelope.RecordID, record.LSN); err != nil {
				return err
			}
		}
		if pending := r.pending[envelope.RecordID]; pending != nil {
			frameBytes := int64(len(record.Payload) + ingestWALHeaderBytes + ingestWALChecksumBytes)
			if frameBytes > pending.bytes {
				pending.bytes = frameBytes
			}
			pending.envelope.State = envelope.State
			if envelope.Prepared != nil {
				pending.envelope.Prepared = envelope.Prepared
			}
			if envelope.Result != nil {
				pending.envelope.Result = envelope.Result
			}
			pending.envelope.Error = envelope.Error
			pending.envelope.FinishedAt = envelope.FinishedAt
			pending.state = envelope.State
		} else if !r.selective {
			r.rememberUnmatched(envelope.RecordID, record.LSN)
		}
	case IngestWALFinalized, IngestWALFailed:
		delete(r.pending, envelope.RecordID)
		delete(r.unmatchedProgress, envelope.RecordID)
	}
	return nil
}

// The full decoder and checkpoint decoder can deliver a shared PREPARED
// frame in different shapes. One logical LSN can name each owner only once.
func (r *ingestRecovery) claimPlan(id string, lsn uint64) error {
	if r.planOwners == nil {
		r.planOwners = make(map[string]struct{})
	} else if r.planLSN != lsn {
		clear(r.planOwners)
	}
	r.planLSN = lsn
	if _, exists := r.planOwners[id]; exists {
		return fmt.Errorf("%w: duplicate plan for %q at LSN %d", ErrIngestWALCorrupt, id, lsn)
	}
	r.planOwners[id] = struct{}{}
	return nil
}

// Startup, takeover and disaster recovery must agree on whether a pending
// stream can be indexed without losing either an identity or a batch status.
func (r *ingestRecovery) indexPending() (map[string]*ingestPending, map[string]*ingestPending, error) {
	if err := r.validateProgress(); err != nil {
		return nil, nil, err
	}
	active := make(map[string]*ingestPending, len(r.pending))
	status := make(map[string]*ingestPending, len(r.pending))
	for _, p := range r.pending {
		tenant, req := p.envelope.TenantID, p.envelope.Request
		key := ingestRequestIdentity(tenant, req)
		batch := ingestStatusKey(tenant, req.Source, req.CollectorID, req.BatchID)
		if active[key] != nil {
			return nil, nil, fmt.Errorf("%w: duplicate active ingest identity in WAL", ErrIngestWALCorrupt)
		}
		if status[batch] != nil {
			return nil, nil, fmt.Errorf("%w: source %q collector %q batch %q has multiple active WAL identities",
				ErrIngestWALCorrupt, req.Source, req.CollectorID, req.BatchID)
		}
		active[key], status[batch] = p, p
	}
	return active, status, nil
}

func (r *ingestRecovery) validate() error {
	_, _, err := r.indexPending()
	return err
}

func (r *ingestRecovery) finish(s *IngestService) ([]*ingestPending, error) {
	active, status, err := r.indexPending()
	if err != nil {
		return nil, err
	}
	for _, pending := range r.pending {
		if owner := pending.envelope.WriterID; owner != "" && owner != s.config.OwnerID {
			return nil, fmt.Errorf("ingest WAL owner mismatch: volume belongs to %q, configured owner is %q", owner, s.config.OwnerID)
		}
	}
	s.highestLSN = r.highestLSN
	s.active, s.activeByStatus = active, status
	out := make([]*ingestPending, 0, len(r.pending))
	for _, pending := range r.pending {
		pending.envelope.WriterID = s.config.OwnerID
		s.trackWALPendingLocked(pending)
		s.adjustQueueLocked(pending.bytes)
		if s.oldestPending.IsZero() || pending.envelope.AcceptedAt.Before(s.oldestPending) {
			s.oldestPending = pending.envelope.AcceptedAt
		}
		out = append(out, pending)
	}
	s.observeQueueLocked()
	sort.Slice(out, func(i, j int) bool {
		return out[i].acceptedLSN < out[j].acceptedLSN
	})
	return out, nil
}

func (r *ingestRecovery) rememberUnmatched(id string, lsn uint64) {
	if r.unmatchedProgress == nil {
		r.unmatchedProgress = make(map[string]uint64)
	}
	if _, seen := r.unmatchedProgress[id]; !seen {
		r.unmatchedProgress[id] = lsn
	}
}

// A retained PREPARED or PUBLISHED record can outlive its ACCEPTED segment.
// Only a later terminal record proves the missing request has already finished.
func (r *ingestRecovery) validateProgress() error {
	var first uint64
	var id string
	for recordID, lsn := range r.unmatchedProgress {
		if first == 0 || lsn < first {
			first, id = lsn, recordID
		}
	}
	if first != 0 {
		return fmt.Errorf("%w: unresolved progress for record %q at LSN %d", ErrIngestWALCorrupt, id, first)
	}
	return nil
}
