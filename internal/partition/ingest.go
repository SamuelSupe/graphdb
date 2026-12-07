package partition

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage/ingest"
)

const IngestProtocol = 6
const CompactIngestProtocol = 7

// IngestInput binds execution to the original durable acceptance time, including
// after leadership changes and retries of accepted_at preconditions.
type IngestInput struct {
	Request    storage.IngestRequest `json:"request"`
	AcceptedAt time.Time             `json:"accepted_at"`
}

func (input IngestInput) Encode() ([]byte, error) {
	if len(input.Request.Items) > MaxChanges {
		return nil, invalid("ingest item count exceeds the graph transaction budget")
	}
	cursor, err := json.Marshal(input.Request.Cursor)
	if err != nil {
		return nil, err
	}
	if len(cursor) > MaxValueBytes {
		return nil, invalid("ingest cursor exceeds the receipt byte budget")
	}
	data, err := json.Marshal(transactionInput{Ingest: &input})
	if err == nil && len(data) > MaxChangeBytes {
		err = invalid("ingest batch exceeds the graph transaction input budget")
	}
	return data, err
}

// ValidateBudget validates ingest item, cursor, and size budgets while avoiding
// an extra full JSON marshal when requestJSONBytes is well below MaxChangeBytes.
func (input IngestInput) ValidateBudget(requestJSONBytes int) error {
	if len(input.Request.Items) > MaxChanges {
		return invalid("ingest item count exceeds the graph transaction budget")
	}
	if input.Request.Cursor != "" {
		cursor, err := json.Marshal(input.Request.Cursor)
		if err != nil {
			return err
		}
		if len(cursor) > MaxValueBytes {
			return invalid("ingest cursor exceeds the receipt byte budget")
		}
	}
	if requestJSONBytes > 0 && requestJSONBytes+128 <= MaxChangeBytes {
		return nil
	}
	_, err := input.Encode()
	return err
}

// SubmitIngest uses the acceptance identity as the transaction fence. The
// ingest result is published with the graph decision, before queue completion.
func (e Engine) SubmitIngest(ctx context.Context, identity string, input IngestInput) (storage.IngestResult, error) {
	return e.SubmitAcceptedIngest(ctx, identity, input, "")
}

// SubmitAcceptedIngest references a replicated acceptance instead of staging
// its payload again. An empty reference uses the protocol-6 staging path.
func (e Engine) SubmitAcceptedIngest(ctx context.Context, identity string, input IngestInput, acceptance string) (storage.IngestResult, error) {
	if !strings.HasPrefix(identity, "ingest:") || input.AcceptedAt.IsZero() || e.Generation <= 0 {
		return storage.IngestResult{}, invalid("ingest requires a durable identity, generation and acceptance time")
	}
	data, err := input.Encode()
	if err != nil {
		return storage.IngestResult{}, err
	}
	var completed Transaction
	_, submitErr := e.submitInput(ctx, data, identity, nil, "ingest", acceptance, &completed, nil)
	if completed.IngestResult != nil {
		return *completed.IngestResult, nil
	}
	if ctx.Err() != nil || errors.Is(submitErr, ErrGraphBusy) {
		return storage.IngestResult{}, submitErr
	}
	txn, err := e.Remote.Transaction(ctx, e.Home, e.Tenant, e.Generation, identity)
	if err != nil {
		if submitErr != nil && errors.Is(err, storage.ErrNotFound) {
			return storage.IngestResult{}, submitErr
		}
		return storage.IngestResult{}, errors.Join(submitErr, err)
	}
	if txn.Digest != sha256Hex(data) {
		return storage.IngestResult{}, conflict("idempotency key was used with different content")
	}
	if (txn.State == "committed" || txn.State == "aborted") && txn.IngestResult != nil && len(txn.Inputs) == 0 && len(txn.Participants) == 0 {
		return *txn.IngestResult, nil
	}
	if submitErr != nil {
		return storage.IngestResult{}, submitErr
	}
	return storage.IngestResult{}, fmt.Errorf("ingest transaction has no durable result")
}

func (e Engine) planIngest(ctx context.Context, g Graph, input IngestInput) (Plan, error) {
	// Leave time to publish even when a data group cannot answer speculative reads.
	planning, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()
	finish := e.Metrics.Start("partition_txn_plan")
	plan, err := buildIngestPlan(planning, View{Graph: g, Remote: e.Remote}, input)
	finish(err)
	return plan, err
}

// IngestPreparation keeps the speculative plan local to one WAL driver.
// Only Begin is sent to Raft.
type IngestPreparation struct {
	Begin      IngestBegin
	generation int64
	roots      [256]Root
	plan       Plan
}

func (p *IngestPreparation) matches(g Graph, txn Transaction) bool {
	return p != nil && g.Active != nil && g.Active.ID == txn.ID && txn.State == "preparing" &&
		txn.Purpose == "ingest" && txn.ID == p.Begin.Txn && txn.Identity == p.Begin.Identity &&
		g.Generation == p.generation && txn.BaseVersion == g.Version && g.Version == p.Begin.BaseVersion &&
		g.LayoutRevision == p.Begin.LayoutRevision && g.Roots == p.roots &&
		len(txn.Inputs) == 1 && txn.Inputs[0] == p.Begin.Input
}

// PlanIngestBegin binds the successor to the currently published graph and the
// original acceptance. A leader can reconstruct the plan from these fences.
func (e Engine) PlanIngestBegin(ctx context.Context, g Graph, identity, acceptance string, input IngestInput) (*IngestPreparation, error) {
	data, err := input.Encode()
	if err != nil {
		return nil, err
	}
	id, err := transactionID()
	if err != nil {
		return nil, err
	}
	plan, err := e.planIngest(ctx, g, input)
	if err != nil {
		return nil, err
	}
	return &IngestPreparation{
		Begin: IngestBegin{
			Txn: id, Identity: identity, BaseVersion: g.Version, LayoutRevision: g.LayoutRevision,
			Input:        Input{Stage: id, Acceptance: acceptance, Digest: sha256Hex(data), Bytes: len(data)},
			Participants: planParticipants(plan),
		},
		generation: g.Generation, roots: g.Roots, plan: plan,
	}, nil
}

func buildIngestPlan(ctx context.Context, view View, input IngestInput) (Plan, error) {
	request := input.Request
	result, mutations, indices := ingest.BuildIngestMutations(request)
	result.BatchID, result.Cursor = request.BatchID, request.Cursor
	var failure error
	switch {
	case request.FullSync:
		failure = invalid("full_sync requires a partitioned reconciliation task")
	case ingest.IngestRequestAtomic(request) && result.Failed > 0:
		failure = ingest.ErrIngestAtomicValidation
	case result.Applied > 0 && request.ExpectedVersion != nil && *request.ExpectedVersion != view.Graph.Version:
		failure = ingest.ErrVersionConflict
	}
	var plan Plan
	if failure == nil && result.Applied > 0 {
		var err error
		plan, err = buildPlan(ctx, view, CommitRequest{Mutations: mutations}, input.AcceptedAt, request.Preconditions, ingest.IngestRequestAtomic(request))
		if err != nil {
			if !errors.Is(err, storage.ErrInvalidArgument) && !mutationBudgetExceeded(err) && !errors.Is(err, ErrQuotaExceeded) &&
				!errors.Is(err, ingest.ErrIngestPreconditionFailed) && !errors.Is(err, ingest.ErrIngestAtomicSuppressed) {
				return Plan{}, err
			}
			failure = err
		} else {
			result.Suppressed = len(plan.Report.Suppressed)
			result.Conflicts = ingest.IngestConflicts(request, plan.Report.Suppressed)
			result.Skipped = !plan.Report.Changed
			if result.Skipped {
				result.SkipReason = storage.IngestSkipReasonLogicalNoop
			}
		}
	}
	if failure != nil {
		markIngestPlanFailure(&result, request, indices, failure)
	}
	if failure != nil || result.Applied == 0 {
		plan = Plan{CITypes: view.Graph.CITypes, RelationTypes: view.Graph.RelationTypes, EntityCount: view.Graph.EntityCount, EdgeCount: view.Graph.EdgeCount}
	}
	plan.IngestResult = boundIngestResult(result)
	return plan, nil
}

func failedIngestResult(input *IngestInput, failure error) *storage.IngestResult {
	if input == nil {
		return nil
	}
	result, _, indices := ingest.BuildIngestMutations(input.Request)
	result.BatchID, result.Cursor = input.Request.BatchID, input.Request.Cursor
	markIngestPlanFailure(&result, input.Request, indices, failure)
	return boundIngestResult(result)
}

func markIngestPlanFailure(result *storage.IngestResult, request storage.IngestRequest, indices []int, failure error) {
	ingest.MarkIngestResultFailure(result, request, indices, failure)
	if mutationBudgetExceeded(failure) {
		result.ErrorCode = storage.IngestErrorMutationBudget
	}
}

// An accepted request must always fit its terminal decision into a Raft
// action. Bound diagnostic details separately from the counts and cursor.
func boundIngestResult(result storage.IngestResult) *storage.IngestResult {
	budget := MaxValueBytes
	failures := boundedIngestDetails(result.Failures, &budget)
	conflicts := boundedIngestDetails(result.Conflicts, &budget)
	result.DetailsTruncated = len(failures) != len(result.Failures) || len(conflicts) != len(result.Conflicts)
	result.Failures, result.Conflicts = failures, conflicts
	return &result
}

func boundedIngestDetails[T any](details []T, budget *int) []T {
	for i, detail := range details {
		data, err := json.Marshal(detail)
		if err != nil || len(data)+1 > *budget {
			return details[:i]
		}
		*budget -= len(data) + 1
	}
	return details
}
