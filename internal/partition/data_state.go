package partition

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func (s Store) applyData(ctx context.Context, a Action) (any, error) {
	state, err := s.Data(ctx, a.Tenant, a.Generation, a.Partition)
	if a.Operation == "reserve" {
		if a.Epoch == 0 {
			return nil, invalid("partition epoch is required")
		}
		if err == nil {
			if state.Epoch == a.Epoch && state.State == "active" {
				return state, nil
			}
			return nil, conflict("partition already reserved")
		}
		if !errors.Is(err, storage.ErrNotFound) {
			return nil, err
		}
		state = DataState{Tenant: a.Tenant, Generation: a.Generation, Partition: a.Partition, Epoch: a.Epoch, State: "active"}
		return state, s.save(ctx, s.dataKey(a.Tenant, a.Generation, a.Partition), state)
	}
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, fmt.Errorf("required partition ownership is missing")
		}
		return nil, err
	}
	return s.applyDataState(ctx, a, state)
}

func (state DataState) validateTransaction(a Action) error {
	if state.Epoch != a.Epoch || state.State != "active" {
		return conflict("partition ownership changed")
	}
	if a.Txn == "" || a.Sequence == 0 {
		return invalid("transaction identity is required")
	}
	return nil
}

func VerifyPrepareDigest(a Action) error {
	encoded, err := json.Marshal(a.Changes)
	if err != nil {
		return err
	}
	if a.Digest != sha256Hex(encoded) {
		return invalid("prepare digest does not match changes")
	}
	return nil
}

func (state DataState) prepareReceipt(a Action) (*Prepared, error) {
	if err := VerifyPrepareDigest(a); err != nil {
		return nil, err
	}
	return state.prepareReceiptVerified(a)
}

func (state DataState) prepareReceiptVerified(a Action) (*Prepared, error) {
	p := state.Prepared
	if p != nil && (p.Txn != a.Txn || p.Sequence != a.Sequence || p.Base != a.Base || p.Digest != a.Digest) {
		return nil, conflict("partition has an unresolved transaction")
	}
	return p, nil
}

// ReplayPrepare returns an existing durable prepare receipt without creating pages.
// A nil receipt means the request would still need preparation.
func (s Store) ReplayPrepare(ctx context.Context, a Action) (*Prepared, error) {
	if err := VerifyPrepareDigest(a); err != nil {
		return nil, err
	}
	return s.ReplayPrepareVerified(ctx, a)
}

// ReplayPrepareVerified matches ReplayPrepare after the caller has already
// verified a.Changes against a.Digest via VerifyPrepareDigest.
func (s Store) ReplayPrepareVerified(ctx context.Context, a Action) (*Prepared, error) {
	state, err := s.Data(ctx, a.Tenant, a.Generation, a.Partition)
	if err != nil {
		return nil, err
	}
	if err := state.validateTransaction(a); err != nil {
		return nil, err
	}
	return state.prepareReceiptVerified(a)
}

func (s Store) applyDataState(ctx context.Context, a Action, state DataState) (any, error) {
	if err := state.validateTransaction(a); err != nil {
		return nil, err
	}
	switch a.Operation {
	case "prepare":
		p, err := state.prepareReceipt(a)
		if err != nil {
			return nil, err
		}
		if p != nil {
			return *p, nil
		}
		if state.GC != nil && state.GC.RecoverySequence != 0 {
			return nil, ErrGraphBusy
		}
		if a.Sequence <= state.Sequence || state.Root != a.Base {
			return nil, conflict("partition base or transaction sequence changed")
		}
		ctx = storage.WithPreparedFileParents(ctx, s.Objects)
		cache := &treeReadCache{}
		tree := s.Tree(a.Tenant, a.Generation, a.Partition)
		tree.cache = cache
		tree.balanceLeaves = a.Revision >= BalancedLeafRevision
		tree.balanceBranches = a.Revision >= BalancedBranchRevision
		var captured []Row
		if state.Capture != "" || state.GC != nil && state.GC.Phase != "cleanup" {
			tree.saved = func(_ context.Context, hash string) error {
				captured = append(captured, Row{Key: hash, Value: json.RawMessage(`true`)})
				return nil
			}
		}
		prepared := Prepared{EdgeTypeDelta: map[string]int64{}, Txn: a.Txn, Sequence: a.Sequence, Base: a.Base, Digest: a.Digest}
		entityPrefix := Key("entity")
		edgePrefix := Key("edge")
		var deltaErr error
		tree.onReplace = func(key string, oldVal, newVal json.RawMessage) {
			if deltaErr != nil {
				return
			}
			entity := strings.HasPrefix(key, entityPrefix)
			edge := !entity && strings.HasPrefix(key, edgePrefix)
			if !entity && !edge {
				return
			}
			delta := int64(0)
			if len(oldVal) > 0 {
				delta--
			}
			if len(newVal) > 0 {
				delta++
			}
			if entity {
				prepared.EntityDelta += delta
				return
			}
			prepared.EdgeDelta += delta
			var edgeTypeOnly struct {
				Type string `json:"type"`
			}
			if len(oldVal) > 0 {
				if err := json.Unmarshal(oldVal, &edgeTypeOnly); err != nil {
					deltaErr = err
					return
				}
				prepared.EdgeTypeDelta[edgeTypeOnly.Type]--
			}
			if len(newVal) > 0 {
				edgeTypeOnly.Type = ""
				if err := json.Unmarshal(newVal, &edgeTypeOnly); err != nil {
					deltaErr = err
					return
				}
				prepared.EdgeTypeDelta[edgeTypeOnly.Type]++
			}
		}
		maxChanges := MaxChanges
		if a.Revision >= LargeFragmentRevision {
			maxChanges = maxFragmentChanges
		}
		root, err := tree.updateRows(ctx, a.Base, a.Changes, maxChanges)
		if err != nil {
			return nil, err
		}
		if deltaErr != nil {
			return nil, deltaErr
		}
		if err := s.recordNewPages(ctx, &state, uniqueHashRows(captured), a.Revision); err != nil {
			return nil, err
		}
		readTree := s.Tree(a.Tenant, a.Generation, a.Partition)
		readTree.cache = cache
		prepared.Root = root
		prepared.HashBuckets, err = readTree.LogicalBuckets(ctx, root, a.Changes)
		if err != nil {
			return nil, err
		}
		state.Prepared = &prepared
		return prepared, s.save(ctx, s.dataKey(a.Tenant, a.Generation, a.Partition), state)
	case "finalize", "discard":
		if state.Sequence == a.Sequence && state.LastTxn == a.Txn && state.Prepared == nil {
			return state, nil
		}
		if state.Sequence >= a.Sequence {
			return nil, conflict("transaction already superseded")
		}
		if state.Prepared != nil && (state.Prepared.Txn != a.Txn || state.Prepared.Sequence != a.Sequence) {
			return nil, conflict("different transaction is prepared")
		}
		if a.Operation == "finalize" {
			if state.Prepared == nil || a.Prepared == nil || !samePrepared(*a.Prepared, *state.Prepared) {
				return nil, conflict("committed prepare result does not match")
			}
			state.Root = state.Prepared.Root
		}
		state.Prepared = nil
		state.Sequence = a.Sequence
		state.LastTxn = a.Txn
	case "fence":
		if state.Prepared != nil || a.Sequence <= state.Sequence {
			return nil, conflict("resolve transactions before fencing")
		}
		state.State = "frozen"
		state.Sequence = a.Sequence
	}
	return state, s.save(ctx, s.dataKey(a.Tenant, a.Generation, a.Partition), state)
}

func samePrepared(a, b Prepared) bool {
	return a.Txn == b.Txn &&
		a.Sequence == b.Sequence &&
		a.Base == b.Base &&
		a.Root == b.Root &&
		a.Digest == b.Digest &&
		a.EntityDelta == b.EntityDelta &&
		a.EdgeDelta == b.EdgeDelta &&
		maps.Equal(a.EdgeTypeDelta, b.EdgeTypeDelta) &&
		maps.Equal(a.HashBuckets, b.HashBuckets)
}
