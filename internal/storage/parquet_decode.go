package storage

import (
	"bytes"
	"context"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet"
	pqfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

type parquetDecodeAdmission struct {
	mu    sync.RWMutex
	limit chan struct{}
	data  chan struct{}
}

var processParquetDecodeAdmission parquetDecodeAdmission

type parquetDecodeAdmissionKey struct{}

type parquetControlDecodeKey struct{}

type parquetDecodeTraceKey struct{}

type parquetDecodeTraceStats struct {
	mu         sync.Mutex
	admissions int
	wait       time.Duration
}

func withParquetDecodeTraceStats(ctx context.Context, stats *parquetDecodeTraceStats) context.Context {
	return context.WithValue(ctx, parquetDecodeTraceKey{}, stats)
}

func (s *parquetDecodeTraceStats) recordAdmission(wait time.Duration) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.admissions++
	s.wait += wait
	s.mu.Unlock()
}

func (s *parquetDecodeTraceStats) snapshot() (int, time.Duration) {
	if s == nil {
		return 0, 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.admissions, s.wait
}

// ConfigureParquetDecodeMaxConcurrent bounds Arrow/Parquet decoding for this
// process. Limits above one reserve capacity for control metadata and publication
// loads; bulk decoding uses at most one fewer slot. Non-positive is unbounded.
func ConfigureParquetDecodeMaxConcurrent(maxConcurrent int) {
	var limit, data chan struct{}
	if maxConcurrent > 0 {
		limit = make(chan struct{}, maxConcurrent)
		if maxConcurrent > 1 {
			data = make(chan struct{}, maxConcurrent-1)
		}
	}
	processParquetDecodeAdmission.mu.Lock()
	processParquetDecodeAdmission.limit = limit
	processParquetDecodeAdmission.data = data
	processParquetDecodeAdmission.mu.Unlock()
}

func acquireParquetDecode(ctx context.Context) (func(), error) {
	if admitted, _ := ctx.Value(parquetDecodeAdmissionKey{}).(bool); admitted {
		return func() {}, nil
	}
	processParquetDecodeAdmission.mu.RLock()
	limit := processParquetDecodeAdmission.limit
	data := processParquetDecodeAdmission.data
	processParquetDecodeAdmission.mu.RUnlock()
	if limit == nil {
		return func() {}, nil
	}
	waitStarted := time.Now()
	// Bulk pages must leave room for lifecycle, lease and publication metadata.
	// Both classes still share the configured total concurrency limit.
	control, _ := ctx.Value(parquetControlDecodeKey{}).(bool)
	if data != nil && !control {
		select {
		case data <- struct{}{}:
		case <-ctx.Done():
			if stats, _ := ctx.Value(parquetDecodeTraceKey{}).(*parquetDecodeTraceStats); stats != nil {
				stats.recordAdmission(time.Since(waitStarted))
			}
			return nil, ctx.Err()
		}
	} else {
		data = nil
	}
	select {
	case limit <- struct{}{}:
		if stats, _ := ctx.Value(parquetDecodeTraceKey{}).(*parquetDecodeTraceStats); stats != nil {
			stats.recordAdmission(time.Since(waitStarted))
		}
		return func() {
			<-limit
			if data != nil {
				<-data
			}
		}, nil
	case <-ctx.Done():
		if data != nil {
			<-data
		}
		if stats, _ := ctx.Value(parquetDecodeTraceKey{}).(*parquetDecodeTraceStats); stats != nil {
			stats.recordAdmission(time.Since(waitStarted))
		}
		return nil, ctx.Err()
	}
}

func readParquetControlTable(ctx context.Context, data []byte) (arrow.Table, func(), error) {
	return readParquetTable(context.WithValue(ctx, parquetControlDecodeKey{}, true), data)
}

// readParquetTable keeps its admission slot until the caller releases the
// returned table. Arrow owns the large decode buffers for that whole period.
func readParquetTable(ctx context.Context, data []byte) (arrow.Table, func(), error) {
	return readParquetTableReader(ctx, bytes.NewReader(data))
}

func readParquetTableReader(ctx context.Context, source parquet.ReaderAtSeeker) (arrow.Table, func(), error) {
	release, err := acquireParquetDecode(ctx)
	if err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		release()
		return nil, nil, err
	}
	// The caller owns source, just as with pqarrow.ReadTable. Hide Close while
	// still releasing the Parquet reader's own resources on every exit path.
	reader, err := pqfile.NewParquetReader(struct{ parquet.ReaderAtSeeker }{source})
	if err != nil {
		release()
		return nil, nil, err
	}
	defer reader.Close()
	table, err := readPreparedParquetTable(ctx, reader)
	if err != nil {
		release()
		return nil, nil, err
	}
	return table, release, nil
}

// readParquetRecordReader holds one admission slot while a streaming reader
// owns its Arrow decode buffers. Callers must release both returned values.
func readParquetRecordReader(ctx context.Context, reader *pqarrow.FileReader, columns []int, rowGroups []int) (pqarrow.RecordReader, func(), error) {
	release, err := acquireParquetDecode(ctx)
	if err != nil {
		return nil, nil, err
	}
	if err := prepareParquetPageIndexes(ctx, reader.ParquetReader(), rowGroups); err != nil {
		release()
		return nil, nil, err
	}
	recordReader, err := reader.GetRecordReader(ctx, columns, rowGroups)
	if err != nil {
		release()
		return nil, nil, err
	}
	return recordReader, release, nil
}
