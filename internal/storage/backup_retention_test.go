package storage

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/backupstore"
)

type retentionFixture struct {
	listing      []backupstore.Entry
	later        *backupstore.Entry
	lists        int
	deleted      []string
	busy         string
	stillVisible bool
	failPage     int
}

func (r *retentionFixture) List(_ context.Context, tenant, cursor string, limit int) (backupstore.Page, error) {
	r.lists++
	if r.failPage == r.lists {
		return backupstore.Page{}, errors.New("listing failed")
	}
	if cursor == "" && r.lists > 1 && r.later != nil {
		r.listing = append(r.listing, *r.later)
	}
	var page backupstore.Page
	for _, e := range r.listing {
		if e.BackupKey <= cursor {
			continue
		}
		if len(page.Backups) == limit {
			page.NextCursor = page.Backups[limit-1].BackupKey
			break
		}
		page.Backups = append(page.Backups, e)
	}
	return page, nil
}

func (r *retentionFixture) DeleteAutomatic(ctx context.Context, e backupstore.Entry) error {
	if e.BackupKey == r.busy {
		return backupstore.ErrBackupInUse
	}
	r.deleted = append(r.deleted, e.BackupKey)
	return nil
}

func (r *retentionFixture) ResumeAutomaticDeletion(ctx context.Context, e backupstore.Entry) error {
	if r.stillVisible {
		return errors.New("manifest still visible")
	}
	return r.DeleteAutomatic(ctx, e)
}

func retentionEntry(id int) backupstore.Entry {
	key := fmt.Sprintf("backup-%03d", id)
	return backupstore.Entry{BackupKey: key, Manifest: backupstore.Manifest{TenantID: "tenant", BackupID: key, Automatic: true, Version: int64(id), CreatedAt: time.Unix(10000+int64(id), 0).UTC()}}
}

func TestBackupRetentionRequiresTheVerifiedCaptureAndOneInventory(t *testing.T) {
	s := NewTenantStore(NewMemoryStore(), "test")
	defer s.StopBackground()
	ctx := s.WithExecutionEnv(t.Context(), ExecutionEnv{Progress: MutedReporter{}})
	v := retentionEntry(3)
	changed := v
	changed.SHA256 = "different"
	manual := retentionEntry(4)
	manual.Automatic = false
	newer := retentionEntry(5)
	for _, tc := range []struct {
		name    string
		listing []backupstore.Entry
		wantErr bool
	}{
		{"missing", []backupstore.Entry{retentionEntry(1), retentionEntry(2)}, true},
		{"replaced", []backupstore.Entry{retentionEntry(1), retentionEntry(2), changed}, true},
		{"new after inventory", []backupstore.Entry{retentionEntry(1), v, manual}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &retentionFixture{listing: tc.listing, later: &newer}
			task := Task{ID: "retention", TenantID: "tenant", Params: map[string]any{"keep_count": 1}}
			n, err := s.retainAutomaticBackups(ctx, task, v, repo)
			if tc.wantErr {
				if err == nil || n != 0 || len(repo.deleted) != 0 {
					t.Fatalf("retention without verified capture: deleted=%v err=%v", repo.deleted, err)
				}
			} else if err != nil || n != 1 || !slices.Equal(repo.deleted, []string{"backup-001"}) || repo.lists != 1 {
				t.Fatalf("deleted=%v lists=%d err=%v", repo.deleted, repo.lists, err)
			}
		})
	}
}

func TestBackupRetentionRechecksPendingAgainstCurrentPolicy(t *testing.T) {
	s := NewTenantStore(NewMemoryStore(), "test")
	defer s.StopBackground()
	ctx := s.WithExecutionEnv(t.Context(), ExecutionEnv{Progress: MutedReporter{}})
	middle := retentionEntry(2)
	task := Task{ID: "retention", TenantID: "tenant", Params: map[string]any{"keep_count": 2}, Checkpoint: map[string]any{"retention_pending": taskResult(middle)}}
	repo := &retentionFixture{listing: []backupstore.Entry{retentionEntry(1), middle, retentionEntry(3)}}
	n, err := s.retainAutomaticBackups(ctx, task, retentionEntry(3), repo)
	if err != nil || n != 1 || !slices.Equal(repo.deleted, []string{"backup-001"}) {
		t.Fatalf("removed pending backup now protected by keep_count: deleted=%v, err=%v", repo.deleted, err)
	}
	repo = &retentionFixture{listing: []backupstore.Entry{retentionEntry(1), retentionEntry(3)}, stillVisible: true}
	if n, err := s.retainAutomaticBackups(ctx, task, retentionEntry(3), repo); err == nil || n != 0 || len(repo.deleted) != 0 {
		t.Fatalf("omitted backup still has a manifest: deleted=%v, err=%v", repo.deleted, err)
	}
	// If the manifest has already disappeared, resume payload removal.
	repo = &retentionFixture{listing: []backupstore.Entry{retentionEntry(1), retentionEntry(3)}}
	n, err = s.retainAutomaticBackups(ctx, task, retentionEntry(3), repo)
	if err != nil || n != 1 || !slices.Equal(repo.deleted, []string{"backup-002"}) {
		t.Fatalf("did not finish interrupted deletion: deleted=%v, err=%v", repo.deleted, err)
	}
}

func TestBackupRetentionPaginatesBeforeDeletingAndLimitsEachCycle(t *testing.T) {
	s := NewTenantStore(NewMemoryStore(), "test")
	defer s.StopBackground()
	ctx := s.WithExecutionEnv(t.Context(), ExecutionEnv{Progress: MutedReporter{}})
	task := Task{TenantID: "tenant", Params: map[string]any{"keep_count": 3}}
	v := retentionEntry(204)
	repo := &retentionFixture{failPage: 3}
	for i := range 205 {
		e := retentionEntry(i)
		e.CreatedAt = v.CreatedAt
		repo.listing = append(repo.listing, e)
	}
	if n, err := s.retainAutomaticBackups(ctx, task, v, repo); err == nil || n != 0 || len(repo.deleted) != 0 {
		t.Fatalf("last page read failed after %d deletions: %v", n, err)
	}
	repo.failPage = 0
	for cycle, want := range []int{100, 100, 2, 0} {
		repo.lists, repo.deleted = 0, nil
		n, err := s.retainAutomaticBackups(ctx, task, v, repo)
		if err != nil || n != want || len(repo.deleted) != want || repo.lists != (len(repo.listing)+99)/100 {
			t.Fatalf("cycle %d: deleted=%v lists=%d err=%v", cycle, repo.deleted, repo.lists, err)
		}
		for i, key := range repo.deleted {
			if key != repo.listing[i].BackupKey {
				t.Fatalf("cycle %d: deleted %q instead of %q", cycle, key, repo.listing[i].BackupKey)
			}
		}
		repo.listing = repo.listing[n:]
	}
}

func TestBackupRetentionMatchesFullSort(t *testing.T) {
	s := NewTenantStore(NewMemoryStore(), "test")
	defer s.StopBackground()
	now := retentionEntry(120).CreatedAt
	ctx := s.WithExecutionEnv(WithMutationTime(t.Context(), now), ExecutionEnv{Progress: MutedReporter{}})
	// Inventory order deliberately disagrees with time, including ties
	// across pages, manual captures and dates exactly at the cutoff.
	var listing, automated []backupstore.Entry
	for i := range 239 {
		e := retentionEntry(i)
		e.CreatedAt = retentionEntry(i * 71 % 123).CreatedAt
		e.Automatic = i%7 != 0
		listing = append(listing, e)
		if e.Automatic {
			automated = append(automated, e)
		}
	}
	slices.SortStableFunc(automated, func(a, b backupstore.Entry) int { return a.CreatedAt.Compare(b.CreatedAt) })
	for _, keep := range []int{0, 1, 120, 199, 1000} {
		for _, age := range []int{0, 1, 63, 120} {
			for _, v := range []backupstore.Entry{automated[0], automated[99], automated[len(automated)-1]} {
				task := Task{TenantID: "tenant", Params: map[string]any{"keep_count": keep, "max_age_seconds": age}}
				repo := &retentionFixture{listing: listing}
				var want []string
				for i, e := range automated[:len(automated)-1] {
					byCount := keep > 0 && i < len(automated)-keep
					byAge := age > 0 && now.Sub(e.CreatedAt) > time.Duration(age)*time.Second
					if (byCount || byAge) && e.BackupKey != v.BackupKey {
						want = append(want, e.BackupKey)
						if len(want) == 100 {
							break
						}
					}
				}
				n, err := s.retainAutomaticBackups(ctx, task, v, repo)
				if err != nil || n != len(want) || !slices.Equal(repo.deleted, want) {
					t.Fatalf("keep=%d age=%d verified=%s: want %v, got %v count=%d err=%v", keep, age, v.BackupKey, want, repo.deleted, n, err)
				}
			}
		}
	}
	task := Task{TenantID: "tenant", Params: map[string]any{"keep_count": 1}}
	repo := &retentionFixture{listing: listing[:4], busy: listing[2].BackupKey}
	if n, err := s.retainAutomaticBackups(ctx, task, listing[1], repo); err != nil || n != 0 || len(repo.deleted) != 0 {
		t.Fatalf("pinned backup removed: %v, err=%v", repo.deleted, err)
	}
}

func TestBackupRetentionReadFailurePreservesPendingCheckpoint(t *testing.T) {
	s := NewTenantStore(NewMemoryStore(), "test")
	defer s.StopBackground()
	task := Task{ID: "retention", TenantID: "tenant", Params: map[string]any{"keep_count": 1}}
	ctx := s.WithExecutionEnv(t.Context(), ExecutionEnv{Progress: MutedReporter{}})
	if err := s.Objects.Put(ctx, s.taskKey("tenant", "retention"), []byte("unreadable task checkpoint")); err != nil {
		t.Fatal(err)
	}
	repo := &retentionFixture{listing: []backupstore.Entry{retentionEntry(1), retentionEntry(2)}}
	if n, err := s.retainAutomaticBackups(ctx, task, retentionEntry(2), repo); err == nil || n != 0 || len(repo.deleted) != 0 {
		t.Fatalf("deleted after unreadable checkpoint: %v err=%v", repo.deleted, err)
	}
}
