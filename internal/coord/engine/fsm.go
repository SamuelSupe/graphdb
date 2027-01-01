package engine

import (
	"fmt"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

// FSMOp identifies a deterministic replicated coordinator state machine command.
type FSMOp uint8

const (
	FSMOpCAS FSMOp = iota + 1
	FSMOpDelete
	FSMOpDeleteExpired
	FSMOpAcquireLease
	FSMOpRenewLease
	FSMOpReleaseLease
	FSMOpEnsureMinEpoch
)

// FSMCommand carries all deterministic inputs (Leader-assigned ProposedAt and
// GeneratedToken) so every Raft replica produces byte-identical Engine state.
type FSMCommand struct {
	Op             FSMOp
	ProposedAt     time.Time
	Key            string
	Namespace      string
	OwnerID        string
	OwnerEndpoint  string
	Token          string
	GeneratedToken string
	Value          []byte
	TTL            time.Duration
	Cond           coord.CASCondition
	Epoch          int64
}

type FSMResult struct {
	Entry    coord.Entry
	Lease    coord.Lease
	Deleted  bool
	Revision uint64
	Err      error
}

func NewLeaseToken() (string, error) { return newLeaseToken() }

func EncodeFSMCommand(c FSMCommand) []byte {
	w := coord.BinWriter{B: make([]byte, 0, 96+len(c.Value))}
	w.U8(uint8(c.Op))
	w.Time(c.ProposedAt)
	switch c.Op {
	case FSMOpCAS:
		w.Str(c.Key)
		w.Bytes(c.Value)
		w.U64(uint64(c.TTL))
		w.Cond(c.Cond)
	case FSMOpDelete:
		w.Str(c.Key)
		w.Cond(c.Cond)
	case FSMOpDeleteExpired:
		w.Str(c.Key)
	case FSMOpAcquireLease:
		w.Str(c.Namespace)
		w.Str(c.OwnerID)
		w.Str(c.GeneratedToken)
		w.U64(uint64(c.TTL))
		if c.OwnerEndpoint != "" {
			w.Str(c.OwnerEndpoint)
		}
	case FSMOpRenewLease:
		w.Str(c.Namespace)
		w.Str(c.OwnerID)
		w.Str(c.Token)
		w.U64(uint64(c.Epoch))
		w.U64(uint64(c.TTL))
		if c.OwnerEndpoint != "" {
			w.Str(c.OwnerEndpoint)
		}
	case FSMOpReleaseLease:
		w.Str(c.Namespace)
		w.Str(c.OwnerID)
		w.Str(c.Token)
		w.U64(uint64(c.Epoch))
	case FSMOpEnsureMinEpoch:
		w.Str(c.Namespace)
		w.U64(uint64(c.Epoch))
	}
	return w.B
}

func DecodeFSMCommand(raw []byte) (FSMCommand, error) {
	r := coord.BinReader{B: raw}
	c := FSMCommand{Op: FSMOp(r.U8()), ProposedAt: r.Time()}
	switch c.Op {
	case FSMOpCAS:
		c.Key, c.Value, c.TTL, c.Cond = r.Str(), r.Bytes(), time.Duration(int64(r.U64())), r.Cond()
	case FSMOpDelete:
		c.Key, c.Cond = r.Str(), r.Cond()
	case FSMOpDeleteExpired:
		c.Key = r.Str()
	case FSMOpAcquireLease:
		c.Namespace, c.OwnerID, c.GeneratedToken, c.TTL = r.Str(), r.Str(), r.Str(), time.Duration(int64(r.U64()))
		if r.Err == nil && r.Pos < len(r.B) {
			c.OwnerEndpoint = r.Str()
		}
	case FSMOpRenewLease:
		c.Namespace, c.OwnerID, c.Token, c.Epoch, c.TTL = r.Str(), r.Str(), r.Str(), int64(r.U64()), time.Duration(int64(r.U64()))
		if r.Err == nil && r.Pos < len(r.B) {
			c.OwnerEndpoint = r.Str()
		}
	case FSMOpReleaseLease:
		c.Namespace, c.OwnerID, c.Token, c.Epoch = r.Str(), r.Str(), r.Str(), int64(r.U64())
	case FSMOpEnsureMinEpoch:
		c.Namespace, c.Epoch = r.Str(), int64(r.U64())
	default:
		return FSMCommand{}, fmt.Errorf("coord fsm: unknown op %d", c.Op)
	}
	if r.Err != nil {
		return FSMCommand{}, r.Err
	}
	if r.Pos != len(raw) {
		return FSMCommand{}, fmt.Errorf("coord fsm: trailing data after op %d", c.Op)
	}
	return c, nil
}

func (e *Engine) applyFSMLocked(cmd FSMCommand, emitWatch bool) FSMResult {
	if cmd.ProposedAt.IsZero() {
		return FSMResult{Err: fmt.Errorf("coord fsm: proposed time is required")}
	}
	switch cmd.Op {
	case FSMOpCAS, FSMOpDelete, FSMOpDeleteExpired:
		if cmd.Key == "" || cmd.Cond.Ephemeral {
			return FSMResult{Err: fmt.Errorf("coord fsm: expected a durable key")}
		}
	case FSMOpAcquireLease, FSMOpRenewLease, FSMOpReleaseLease:
		if cmd.Namespace == "" || cmd.OwnerID == "" || (cmd.Op != FSMOpReleaseLease && cmd.TTL <= 0) ||
			(cmd.Op != FSMOpAcquireLease && (cmd.Token == "" || cmd.Epoch <= 0)) {
			return FSMResult{Err: fmt.Errorf("coord fsm: incomplete lease operation")}
		}
	case FSMOpEnsureMinEpoch:
		if cmd.Namespace == "" || cmd.Epoch <= 0 {
			return FSMResult{Err: fmt.Errorf("coord fsm: invalid epoch watermark")}
		}
	}
	var req commitReq
	switch cmd.Op {
	case FSMOpCAS:
		req = commitReq{kind: cmdCAS, key: cmd.Key, value: cmd.Value, ttl: cmd.TTL, cond: cmd.Cond}
	case FSMOpDelete:
		req = commitReq{kind: cmdDelete, key: cmd.Key, cond: cmd.Cond}
	case FSMOpDeleteExpired:
		req = commitReq{kind: cmdDeleteExpired, key: cmd.Key}
	case FSMOpAcquireLease:
		if cmd.GeneratedToken == "" {
			return FSMResult{Err: fmt.Errorf("coord fsm: lease proposal lacks leader input")}
		}
		req = commitReq{kind: cmdAcquireLease, ns: cmd.Namespace, owner: cmd.OwnerID, ownerEndpoint: cmd.OwnerEndpoint, genToken: cmd.GeneratedToken, ttl: cmd.TTL}
	case FSMOpRenewLease:
		req = commitReq{kind: cmdRenewLease, ns: cmd.Namespace, owner: cmd.OwnerID, ownerEndpoint: cmd.OwnerEndpoint, token: cmd.Token, epoch: cmd.Epoch, ttl: cmd.TTL}
	case FSMOpReleaseLease:
		req = commitReq{kind: cmdReleaseLease, ns: cmd.Namespace, owner: cmd.OwnerID, token: cmd.Token, epoch: cmd.Epoch}
	case FSMOpEnsureMinEpoch:
		req = commitReq{kind: cmdEnsureMinEpoch, ns: cmd.Namespace, epoch: cmd.Epoch}
	default:
		return FSMResult{Err: fmt.Errorf("coord fsm: unknown op %d", cmd.Op)}
	}
	ov := batchOverlay{engine: e, rev: e.revision, singleOp: true}
	if rec, mutated := e.stageReq(&ov, &req, cmd.ProposedAt); mutated {
		e.applyRecordLocked(rec, emitWatch)
	}
	return FSMResult{Entry: req.outEntry, Lease: req.outLease, Deleted: req.outDeleted, Revision: req.outRev, Err: req.err}
}

// ApplyFSMCommand deterministically applies a single Raft-committed command.
func (e *Engine) ApplyFSMCommand(cmd FSMCommand, emitWatch bool) FSMResult {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return FSMResult{Err: coord.ErrUnavailable}
	}
	res := e.applyFSMLocked(cmd, emitWatch)
	e.mu.Unlock()
	if cmd.Op == FSMOpCAS {
		e.casTotal.Add(1)
	}
	return res
}

// ApplyFSMBatch applies a contiguous batch of encoded Raft commands under a single lock.
func (e *Engine) ApplyFSMBatch(raws [][]byte, emitWatch bool) []FSMResult {
	out := make([]FSMResult, len(raws))
	var casCount uint64
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		for i := range out {
			out[i] = FSMResult{Err: coord.ErrUnavailable}
		}
		return out
	}
	for i, raw := range raws {
		if len(raw) == 0 {
			continue
		}
		cmd, err := DecodeFSMCommand(raw)
		if err != nil {
			out[i] = FSMResult{Err: err}
			continue
		}
		out[i] = e.applyFSMLocked(cmd, emitWatch)
		if cmd.Op == FSMOpCAS {
			casCount++
		}
	}
	if casCount > 0 {
		e.casTotal.Add(casCount)
	}
	return out
}

func (e *Engine) RestoreSnapshot(data []byte) error {
	p, err := decodeSnapshotBinaryWithLimit(data, e.maxSnapshotBytes())
	if err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return coord.ErrUnavailable
	}
	e.loadSnapshotPayload(p)
	clear(e.ephemeral)
	e.closeWatchersLocked()
	return nil
}

func (e *Engine) CloseAllWatchers() {
	e.mu.Lock()
	e.closeWatchersLocked()
	e.mu.Unlock()
}

// CloseLeaderOnlyWatchers closes only strict leader-only watchers on step-down
// while allowing healthy follower-watch subscribers to continue streaming.
func (e *Engine) CloseLeaderOnlyWatchers() {
	e.mu.Lock()
	for id, sub := range e.watchers {
		if sub.leaderOnly {
			delete(e.watchers, id)
			sub.close()
		}
	}
	e.mu.Unlock()
}

func (e *Engine) closeWatchersLocked() {
	for id, sub := range e.watchers {
		delete(e.watchers, id)
		sub.close()
	}
}

func (e *Engine) ExpiredKeys(now time.Time, maxKeys int) []string {
	if maxKeys <= 0 {
		maxKeys = 256
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return nil
	}
	var out []string
	for k, entry := range e.byKey {
		if entry.Expired(now) {
			out = append(out, k)
			if len(out) >= maxKeys {
				break
			}
		}
	}
	return out
}

func (e *Engine) SweepEphemeral(now time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for k, entry := range e.ephemeral {
		if entry.Expired(now) {
			delete(e.ephemeral, k)
		}
	}
}
