package storage

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

// The recovery index owns metadata, not graph payloads. A queued request pins
// its ACCEPTED LSN (and therefore all later PREPARED records) until completion.
type ingestRecoveryPayload struct {
	accepted ingestWALRecordRef
	prepared *ingestWALRecordRef
}

type ingestWALRecordRef struct {
	kind    IngestWALRecordType
	lsn     uint64
	segment string
	offset  int64
	bytes   int64
}

func ingestWALRef(record IngestWALRecord) ingestWALRecordRef {
	return ingestWALRecordRef{
		kind: record.Type, lsn: record.LSN, segment: record.Segment, offset: record.Offset,
		bytes: int64(ingestWALHeaderBytes + len(record.Payload) + ingestWALChecksumBytes),
	}
}

// json.Unmarshal still validates JSON syntax, but does not allocate the graph
// objects that are irrelevant to indexing. Full decoding happens at replay.
type ingestRecoverySkip struct{}

func (*ingestRecoverySkip) UnmarshalJSON([]byte) error { return nil }

type ingestRecoveryRequest struct {
	IngestRequest
	Items         ingestRecoverySkip `json:"items"`
	Preconditions ingestRecoverySkip `json:"preconditions"`
}

type ingestRecoveryPrepared struct {
	IngestPreparedRequest
	Commit ingestRecoverySkip `json:"commit"`
	Result ingestRecoverySkip `json:"result"`
}

type ingestRecoveryEnvelope struct {
	walIngestEnvelope
	Request  ingestRecoveryRequest   `json:"request"`
	Prepared *ingestRecoveryPrepared `json:"prepared"`
	Result   ingestRecoverySkip      `json:"result"`
	Items    []struct {
		RecordID string                  `json:"record_id"`
		Prepared *ingestRecoveryPrepared `json:"prepared"`
	} `json:"items"`
}

type ingestRecoveryIndex struct {
	pending    map[string]*ingestPending
	highestLSN uint64
	records    int
	// Completed requests can lose their ACCEPTED segment to prefix pruning
	// while their PREPARED/terminal records remain in a later retained segment.
	// Keep only the first unmatched LSN until a subsequent terminal record
	// proves completion; never retain these requests' graph payloads.
	unmatchedPrepared map[string]uint64
}

func (r *ingestRecoveryIndex) visit(record IngestWALRecord) error {
	var decoded ingestRecoveryEnvelope
	if err := json.Unmarshal(record.Payload, &decoded); err != nil {
		return fmt.Errorf("%w: decode LSN %d: %v", ErrIngestWALCorrupt, record.LSN, err)
	}
	r.records++
	r.highestLSN = max(r.highestLSN, record.LSN)
	ref := ingestWALRef(record)
	if record.Type == IngestWALPrepared && len(decoded.Items) > 0 {
		for _, item := range decoded.Items {
			if item.RecordID == "" || item.Prepared == nil {
				return fmt.Errorf("%w: incomplete prepared batch at LSN %d", ErrIngestWALCorrupt, record.LSN)
			}
			pending := r.pending[item.RecordID]
			if pending == nil {
				if r.unmatchedPrepared == nil {
					r.unmatchedPrepared = make(map[string]uint64)
				}
				if _, exists := r.unmatchedPrepared[item.RecordID]; !exists {
					r.unmatchedPrepared[item.RecordID] = record.LSN
				}
				continue
			}
			pending.envelope.Prepared = &item.Prepared.IngestPreparedRequest
			pending.envelope.State = IngestStatePrepared
			pending.envelope.Error = ""
			pending.state = IngestStatePrepared
			pending.recovery.prepared = &ref
		}
		return nil
	}
	envelope := decoded.walIngestEnvelope
	envelope.Request = decoded.Request.IngestRequest
	if decoded.Prepared != nil {
		envelope.Prepared = &decoded.Prepared.IngestPreparedRequest
	}
	if envelope.RecordID == "" || (record.Type == IngestWALAccepted && envelope.TenantID == "") {
		return fmt.Errorf("%w: incomplete envelope at LSN %d", ErrIngestWALCorrupt, record.LSN)
	}
	switch record.Type {
	case IngestWALAccepted:
		if lsn, unresolved := r.unmatchedPrepared[envelope.RecordID]; unresolved {
			// A new attempt cannot supply the missing ACCEPTED of an earlier
			// attempt, nor may its eventual terminal record hide that gap.
			return fmt.Errorf("%w: incomplete prepared batch at LSN %d: record %q reused by ACCEPTED at LSN %d before a terminal record", ErrIngestWALCorrupt, lsn, envelope.RecordID, record.LSN)
		}
		if r.pending == nil {
			r.pending = make(map[string]*ingestPending)
		}
		envelope.AcceptedLSN = record.LSN
		payload := &ingestRecoveryPayload{accepted: ref}
		if envelope.Prepared != nil {
			payload.prepared = &ref
		}
		r.pending[envelope.RecordID] = &ingestPending{
			envelope: envelope, acceptedLSN: record.LSN, estimated: time.Now().UTC(),
			bytes: ref.bytes, state: IngestStateAccepted, done: make(chan struct{}), recovery: payload,
		}
	case IngestWALPrepared, IngestWALPublished:
		if pending := r.pending[envelope.RecordID]; pending != nil {
			pending.envelope.State = envelope.State
			pending.envelope.Error = envelope.Error
			pending.envelope.FinishedAt = envelope.FinishedAt
			pending.state = envelope.State
			if envelope.Prepared != nil {
				pending.envelope.Prepared = envelope.Prepared
				pending.recovery.prepared = &ref
			}
		}
	case IngestWALFinalized, IngestWALFailed:
		delete(r.pending, envelope.RecordID)
		delete(r.unmatchedPrepared, envelope.RecordID)
	}
	return nil
}

// Validate only after the full scan, before installing pending requests or
// pruning/replaying anything. PUBLISHED is not proof of terminal completion.
func (r *ingestRecoveryIndex) validate() error {
	var firstID string
	var firstLSN uint64
	for id, lsn := range r.unmatchedPrepared {
		if firstID == "" || lsn < firstLSN || (lsn == firstLSN && id < firstID) {
			firstID, firstLSN = id, lsn
		}
	}
	if firstID != "" {
		return fmt.Errorf("%w: incomplete prepared batch at LSN %d: record %q has no ACCEPTED or subsequent FINALIZED/FAILED record", ErrIngestWALCorrupt, firstLSN, firstID)
	}
	return nil
}

func (ref ingestWALRecordRef) read(dir string, scratch *[]byte) (IngestWALRecord, error) {
	file, err := os.Open(filepath.Join(dir, ref.segment))
	if err != nil {
		return IngestWALRecord{}, err
	}
	defer file.Close()
	if _, err := file.Seek(ref.offset, io.SeekStart); err != nil {
		return IngestWALRecord{}, err
	}
	record, err := readIngestWALRecord(file, ref.segment, ref.offset, ref.lsn-1, scratch)
	if err == nil && (record.Type != ref.kind || ingestWALRef(record).bytes != ref.bytes) {
		err = fmt.Errorf("%w: changed record at %s:%d", ErrIngestWALCorrupt, ref.segment, ref.offset)
	}
	return record, err
}

// Ordinary recovered requests are replayed in bounded batches. Persisted flush
// groups and non-atomic CAS cohorts are indivisible: splitting them could change
// their baseline/version semantics. An oversized group takes the entire shared
// recovery window, so two oversized recovery groups never load concurrently.
func (s *IngestService) recoveryFlushEnd(items []*ingestPending, start, end int) int {
	recovered := false
	for _, pending := range items[start:end] {
		if pending.recovery != nil {
			recovered = true
			break
		}
	}
	if !recovered || items[start].envelope.Prepared != nil {
		return end
	}
	limit := min(s.config.FlushMaxBytes, s.config.QueueMemoryBytes)
	bytes := items[start].bytes
	split := start + 1
	for split < end && split-start < s.config.FlushMaxRequests && bytes+items[split].bytes <= limit {
		bytes += items[split].bytes
		split++
	}
	return preserveIngestCASCohortBoundary(items, start, split, end)
}

func (s *IngestService) loadRecoveryPayloads(items []*ingestPending) (func(), error) {
	var bytes int64
	preparedRefs := make(map[ingestWALRecordRef]map[string]*ingestPending)
	for _, pending := range items {
		if payload := pending.recovery; payload != nil {
			bytes += payload.accepted.bytes
			if ref := payload.prepared; ref != nil {
				if preparedRefs[*ref] == nil {
					bytes += ref.bytes
					preparedRefs[*ref] = make(map[string]*ingestPending)
				}
				preparedRefs[*ref][pending.envelope.RecordID] = pending
			}
		}
	}
	if bytes == 0 {
		return func() {}, nil
	}
	charge := min(bytes, s.config.QueueMemoryBytes)
	if err := s.recoveryMemory.Acquire(s.runCtx, charge); err != nil {
		return nil, err
	}
	release := func() {
		s.unloadRecoveryPayloads(items)
		s.recoveryMemory.Release(charge)
	}
	if bytes > s.config.QueueMemoryBytes && s.config.Logger != nil {
		s.config.Logger.Info("ingest_recovery_oversized_group", map[string]any{
			"requests": len(items), "bytes": bytes, "budget_bytes": s.config.QueueMemoryBytes,
		})
	}
	if err := s.readRecoveryPayloads(items, preparedRefs); err != nil {
		release()
		if s.runCtx.Err() != nil {
			return nil, s.runCtx.Err()
		}
		return nil, fmt.Errorf("%w: load recovered ingest payload: %v", ErrIngestRepairRequired, err)
	}
	return release, nil
}

func (s *IngestService) readRecoveryPayloads(items []*ingestPending, preparedRefs map[ingestWALRecordRef]map[string]*ingestPending) error {
	var scratch []byte
	for _, pending := range items {
		if pending.recovery == nil {
			continue
		}
		if err := s.runCtx.Err(); err != nil {
			return err
		}
		record, err := pending.recovery.accepted.read(s.config.WAL.Dir, &scratch)
		if err != nil {
			return err
		}
		var envelope struct {
			Request IngestRequest `json:"request"`
		}
		if err := json.Unmarshal(record.Payload, &envelope); err != nil {
			return err
		}
		s.mu.Lock()
		pending.envelope.Request.Items = envelope.Request.Items
		pending.envelope.Request.Preconditions = envelope.Request.Preconditions
		s.mu.Unlock()
	}
	for ref, targets := range preparedRefs {
		if err := s.runCtx.Err(); err != nil {
			return err
		}
		record, err := ref.read(s.config.WAL.Dir, &scratch)
		if err != nil {
			return err
		}
		var envelope struct {
			walPreparedEnvelope
			Items []walPreparedEnvelope `json:"items"`
		}
		if err := json.Unmarshal(record.Payload, &envelope); err != nil {
			return err
		}
		plans := envelope.Items
		if ref.kind != IngestWALPrepared || len(plans) == 0 {
			plans = []walPreparedEnvelope{envelope.walPreparedEnvelope}
		}
		found := make(map[string]bool, len(targets))
		for _, plan := range plans {
			if pending := targets[plan.RecordID]; pending != nil && plan.Prepared != nil {
				s.mu.Lock()
				pending.envelope.Prepared = plan.Prepared
				s.mu.Unlock()
				found[plan.RecordID] = true
			}
		}
		if len(found) != len(targets) {
			return fmt.Errorf("missing prepared plans at LSN %d", ref.lsn)
		}
	}
	return nil
}

// Retries retain only disk references, including the latest successfully
// appended PREPARED record. A prolonged store outage cannot accumulate loaded
// recovery payloads as workers move between tenants.
func (s *IngestService) unloadRecoveryPayloads(items []*ingestPending) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, pending := range items {
		if pending.recovery == nil {
			continue
		}
		pending.envelope.Request.Items = nil
		pending.envelope.Request.Preconditions = nil
		pending.envelope.Result = nil
		if plan := pending.envelope.Prepared; plan != nil {
			metadata := *plan
			metadata.Commit = nil
			metadata.Result = IngestResult{}
			pending.envelope.Prepared = &metadata
		}
	}
}
