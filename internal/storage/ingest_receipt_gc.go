package storage

func (s *IngestService) ingestReceiptInUse(tenantID string, request IngestRequest) bool {
	identity := ingestRequestIdentity(tenantID, request)
	// A batch ID can also be replayed as the idempotency key of another
	// request, through loadIngestRecord's batch-as-idempotency fallback.
	alias := request
	alias.IdempotencyKey = request.BatchID
	aliasIdentity := ingestRequestIdentity(tenantID, alias)
	statusKey := ingestStatusKey(tenantID, request.Source, request.CollectorID, request.BatchID)
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.active[identity] != nil || s.activeByStatus[statusKey] != nil ||
		s.accepting[identity] != nil || s.acceptingStatus[statusKey] != nil ||
		s.active[aliasIdentity] != nil || s.accepting[aliasIdentity] != nil
}
