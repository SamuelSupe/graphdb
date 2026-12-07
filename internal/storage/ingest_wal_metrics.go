package storage

// Optional extension: existing ingest observers need not implement disk-growth
// diagnostics. The writer supplies its in-memory accounting without scanning.
type ingestWALStorageObserver interface {
	RecordIngestWALStorageState(segments int, segmentBytes, checkpointBytes int64)
	RecordIngestWALPrune(status string, segments int, bytes int64)
}
