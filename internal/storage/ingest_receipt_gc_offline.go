package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
)

type offlineIngestWAL struct {
	dir      string
	required bool
}

// ConfigureOfflineReceiptGC is for offline tools that own the data directory
// without starting an ingest service. Call it before dispatching any GC.
func (s *TenantStore) ConfigureOfflineReceiptGC(walDir string, walRequired bool) {
	s.offlineIngestWAL = offlineIngestWAL{dir: walDir, required: walRequired}
}

// The caller owns the data-directory lock. Hold the WAL's independent lock
// through deletion as well, since an auxiliary WAL may live outside that directory.
func (w offlineIngestWAL) inspect(ctx context.Context, tenantID string) (*PendingIngestReceipts, *os.File, error) {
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
	protected := &PendingIngestReceipts{}
	for _, p := range recovery.pending {
		if p.envelope.TenantID != tenantID {
			continue
		}
		protected.Protect(tenantID, p.envelope.Request)
	}
	return protected, lock, nil
}
