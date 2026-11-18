package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
)

type offlineIngestReceipts struct {
	identities map[string]bool
	statusKeys map[string]bool
}

type offlineIngestWAL struct {
	dir      string
	required bool
}

// ConfigureOfflineReceiptGC is for offline tools that own the data directory
// without starting an ingest service. Call it before dispatching any GC.
func (s *TenantStore) ConfigureOfflineReceiptGC(walDir string, walRequired bool) {
	s.offlineIngestWAL = offlineIngestWAL{dir: walDir, required: walRequired}
}

func (p *offlineIngestReceipts) inUse(tenantID string, request IngestRequest) bool {
	if p == nil {
		return false
	}
	identity, aliasIdentity, statusKey := ingestReceiptLookupKeys(tenantID, request)
	return p.identities[identity] || p.identities[aliasIdentity] || p.statusKeys[statusKey]
}

// The caller owns the data-directory lock. Hold the WAL's independent lock
// through deletion as well, since an auxiliary WAL may live outside that directory.
func (w offlineIngestWAL) inspect(ctx context.Context, tenantID string) (*offlineIngestReceipts, *os.File, error) {
	info, err := os.Lstat(w.dir)
	if !w.required && errors.Is(err, os.ErrNotExist) {
		return nil, nil, nil // A direct-ingest store need not have a WAL.
	}
	if err != nil {
		return nil, nil, err
	}
	if !info.IsDir() {
		return nil, nil, fmt.Errorf("ingest WAL path %q is not a directory", w.dir)
	}
	lock, err := acquireIngestWALLock(w.dir)
	if err != nil {
		return nil, nil, err
	}
	var recovery ingestRecovery
	_, _, _, err = scanIngestWALFiles(w.dir, func(record IngestWALRecord) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return recovery.apply(record)
	}, false)
	if err == nil {
		err = recovery.validate()
	}
	if err != nil {
		lock.Close()
		return nil, nil, err
	}
	protected := &offlineIngestReceipts{identities: make(map[string]bool), statusKeys: make(map[string]bool)}
	for _, p := range recovery.pending {
		if p.envelope.TenantID != tenantID {
			continue
		}
		request := p.envelope.Request
		protected.identities[ingestRequestIdentity(tenantID, request)] = true
		protected.statusKeys[ingestStatusKey(tenantID, request.Source, request.CollectorID, request.BatchID)] = true
	}
	return protected, lock, nil
}
