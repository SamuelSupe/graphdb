package storage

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
