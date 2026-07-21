package storage

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

const (
	writerLeaseReleaseConcurrency = 8
	maxWriterLeaseReleaseErrors   = 16
)

type WriterLeaseReleaseReport struct {
	Candidates         int `json:"candidates"`
	Attempted          int `json:"attempted"`
	Released           int `json:"released"`
	SkippedChanged     int `json:"skipped_changed"`
	SkippedActiveTasks int `json:"skipped_active_tasks"`
	Failed             int `json:"failed"`
}

type writerLeaseReleaseDisposition int

const (
	writerLeaseReleased writerLeaseReleaseDisposition = iota
	writerLeaseSkippedChanged
	writerLeaseSkippedActiveTask
	writerLeaseReleaseFailed
)

type writerLeaseReleaseResult struct {
	disposition writerLeaseReleaseDisposition
	err         error
}

// ReleaseOwnedWriterLeases retires leases currently cached as owned by this
// store. Callers must first stop accepting writes and drain request handlers.
func (s *TenantStore) ReleaseOwnedWriterLeases(ctx context.Context) (WriterLeaseReleaseReport, error) {
	candidates := s.snapshotOwnedWriterLeases()
	report := WriterLeaseReleaseReport{Candidates: len(candidates)}
	if len(candidates) == 0 {
		return report, nil
	}

	jobs := make(chan WriterLease, len(candidates))
	results := make(chan writerLeaseReleaseResult, len(candidates))
	for _, lease := range candidates {
		jobs <- lease
	}
	close(jobs)

	workerCount := min(writerLeaseReleaseConcurrency, len(candidates))
	var workers sync.WaitGroup
	workers.Add(workerCount)
	for range workerCount {
		go func() {
			defer workers.Done()
			for lease := range jobs {
				disposition, err := s.releaseOwnedWriterLease(ctx, lease)
				results <- writerLeaseReleaseResult{disposition: disposition, err: err}
			}
		}()
	}
	workers.Wait()
	close(results)

	errList := make([]error, 0, min(maxWriterLeaseReleaseErrors, len(candidates)))
	for result := range results {
		report.Attempted++
		switch result.disposition {
		case writerLeaseReleased:
			report.Released++
		case writerLeaseSkippedChanged:
			report.SkippedChanged++
		case writerLeaseSkippedActiveTask:
			report.SkippedActiveTasks++
		case writerLeaseReleaseFailed:
			report.Failed++
			if result.err != nil && len(errList) < maxWriterLeaseReleaseErrors {
				errList = append(errList, result.err)
			}
		}
	}
	if report.Failed > len(errList) {
		errList = append(errList, fmt.Errorf("%d additional writer lease releases failed", report.Failed-len(errList)))
	}
	return report, errors.Join(errList...)
}

func (s *TenantStore) snapshotOwnedWriterLeases() []WriterLease {
	s.lockMu.Lock()
	leases := make([]WriterLease, 0, len(s.writerLeaseCache))
	for _, cached := range s.writerLeaseCache {
		if cached.lease.OwnerID == s.InstanceID {
			leases = append(leases, cached.lease)
		}
	}
	s.lockMu.Unlock()
	sort.Slice(leases, func(i, j int) bool { return leases[i].TenantID < leases[j].TenantID })
	return leases
}

func (s *TenantStore) releaseOwnedWriterLease(ctx context.Context, expected WriterLease) (writerLeaseReleaseDisposition, error) {
	if err := ctx.Err(); err != nil {
		return writerLeaseReleaseFailed, fmt.Errorf("release writer lease for tenant %q: %w", expected.TenantID, err)
	}
	if expected.TenantID == "" || expected.OwnerID != s.InstanceID || expected.FenceToken == "" || expected.FenceEpoch <= 0 {
		return writerLeaseReleaseFailed, fmt.Errorf("release writer lease for tenant %q: invalid cached writer fence", expected.TenantID)
	}
	if s.tenantHasActiveTask(expected.TenantID) {
		return writerLeaseSkippedActiveTask, nil
	}

	unlock := s.lockTenant(expected.TenantID)
	defer unlock()
	if s.tenantHasActiveTask(expected.TenantID) {
		return writerLeaseSkippedActiveTask, nil
	}

	key := s.writerLeaseKey(expected.TenantID)
	s.clearWriterLeaseObjectCache(key)
	current, meta, err := s.getWriterLease(ctx, expected.TenantID, key)
	if errors.Is(err, ErrNotFound) {
		s.deleteCachedWriterLeaseIfMatches(expected.TenantID, expected)
		return writerLeaseSkippedChanged, nil
	}
	if err != nil {
		return writerLeaseReleaseFailed, fmt.Errorf("release writer lease for tenant %q: %w", expected.TenantID, err)
	}
	if !sameWriterLeaseFence(current, expected) {
		s.deleteCachedWriterLeaseIfMatches(expected.TenantID, expected)
		return writerLeaseSkippedChanged, nil
	}

	now := time.Now().UTC()
	current.OwnerID = ""
	current.UpdatedAt = now
	current.ExpiresAt = now.Add(-time.Nanosecond)
	if _, err := s.putLease(ctx, key, current, meta); err != nil {
		return writerLeaseReleaseFailed, fmt.Errorf("release writer lease for tenant %q: %w", expected.TenantID, err)
	}
	s.clearWriterLeaseObjectCache(key)
	s.deleteCachedWriterLeaseIfMatches(expected.TenantID, expected)
	return writerLeaseReleased, nil
}

func (s *TenantStore) tenantHasActiveTask(tenantID string) bool {
	s.taskMu.Lock()
	defer s.taskMu.Unlock()
	if _, ok := s.indexTasks[tenantID]; ok {
		return true
	}
	for _, task := range s.taskActive {
		if task.TenantID == tenantID {
			return true
		}
	}
	return false
}

func (s *TenantStore) deleteCachedWriterLeaseIfMatches(tenantID string, expected WriterLease) {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	cached, ok := s.writerLeaseCache[tenantID]
	if ok && sameWriterLeaseFence(cached.lease, expected) {
		delete(s.writerLeaseCache, tenantID)
	}
}

func (s *TenantStore) clearWriterLeaseObjectCache(key string) {
	if cache := FindWriterObjectCache(s.Objects); cache != nil {
		cache.ClearPrefix(key)
	}
}

func sameWriterLeaseFence(left WriterLease, right WriterLease) bool {
	return left.TenantID == right.TenantID &&
		left.OwnerID == right.OwnerID &&
		left.FenceToken == right.FenceToken &&
		left.FenceEpoch == right.FenceEpoch
}
