package storage

import "context"

// PendingIngestReceipts identifies receipts needed to replay an accepted queue.
// Populate it before handing the immutable snapshot to a GC run.
type PendingIngestReceipts struct {
	identities map[string]bool
	statusKeys map[string]bool
}

func (p *PendingIngestReceipts) Protect(tenant string, request IngestRequest) {
	if p.identities == nil {
		p.identities = make(map[string]bool)
		p.statusKeys = make(map[string]bool)
	}
	p.identities[ingestRequestIdentity(tenant, request)] = true
	p.statusKeys[ingestStatusKey(tenant, request.Source, request.CollectorID, request.BatchID)] = true
}

func (p *PendingIngestReceipts) inUse(tenantID string, request IngestRequest) bool {
	if p == nil || len(p.identities) == 0 {
		return false
	}
	identity, aliasIdentity, statusKey := ingestReceiptLookupKeys(tenantID, request)
	return p.identities[identity] || p.identities[aliasIdentity] || p.statusKeys[statusKey]
}

type replicatedReceiptSnapshotKey struct{}
type receiptSnapshotFunc func(context.Context, string) (*PendingIngestReceipts, error)

// ReplicatedReceiptGCContext supplies the queue at this Raft application or
// maintenance boundary. GC requests one snapshot only when reclaiming receipts.
func ReplicatedReceiptGCContext(ctx context.Context, snapshot func(context.Context, string) (*PendingIngestReceipts, error)) context.Context {
	return context.WithValue(ctx, replicatedReceiptSnapshotKey{}, receiptSnapshotFunc(snapshot))
}

func replicatedPendingReceipts(ctx context.Context, tenant string) (*PendingIngestReceipts, error) {
	if snapshot, _ := ctx.Value(replicatedReceiptSnapshotKey{}).(receiptSnapshotFunc); snapshot != nil {
		return snapshot(ctx, tenant)
	}
	return nil, nil
}

func ingestReceiptLookupKeys(tenantID string, request IngestRequest) (identity, aliasIdentity, statusKey string) {
	// A batch ID can also be replayed as the idempotency key of another
	// request, through loadIngestRecord's batch-as-idempotency fallback.
	alias := request
	alias.IdempotencyKey = request.BatchID
	return ingestRequestIdentity(tenantID, request), ingestRequestIdentity(tenantID, alias),
		ingestStatusKey(tenantID, request.Source, request.CollectorID, request.BatchID)
}

func (s *IngestService) ingestReceiptInUse(tenantID string, request IngestRequest) bool {
	identity, aliasIdentity, statusKey := ingestReceiptLookupKeys(tenantID, request)
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.active[identity] != nil || s.activeByStatus[statusKey] != nil ||
		s.accepting[identity] != nil || s.acceptingStatus[statusKey] != nil ||
		s.active[aliasIdentity] != nil || s.accepting[aliasIdentity] != nil
}
