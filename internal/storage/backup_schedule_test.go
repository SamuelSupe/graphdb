package storage

import (
	"errors"
	"testing"
	"time"
)

func TestBackupScheduleObservesEachTerminalTaskOnceAcrossReopen(t *testing.T) {
	ctx := t.Context()
	files := NewMemoryStore()
	s := NewTenantStore(files, "test")
	defer func() { s.StopBackground() }()
	if _, err := s.InitTenant(ctx, "tenant"); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1700000000, 0).UTC()
	task := Task{ID: "failed", TenantID: "tenant", Type: TaskTypeTenantBackup, Status: TaskStatusFailed, Error: "capture failed", Params: map[string]any{"automatic": true, "destination": "object"}, FinishedAt: now}
	if err := s.saveTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	if err := s.saveBackupSchedule(ctx, "tenant", BackupAutomationStatus{TaskID: task.ID, Failures: 6, PlannedParams: task.Params}); err != nil {
		t.Fatal(err)
	}
	// Disabled scheduling still observes the previous cycle. A new attempt
	// must not move its backoff deadline every time maintenance wakes up.
	for i := 0; i < 3; i++ {
		state, err := s.ScheduleObjectBackup(ctx, "tenant", now.Add(time.Duration(i)*time.Hour))
		if err != nil || state.Failures != 7 || state.LastError != task.Error || state.ObservedTaskID != task.ID ||
			state.PlannedParams != nil || !state.NextRun.Equal(now.Add(time.Hour)) {
			t.Fatalf("observation %d: %+v err=%v", i, state, err)
		}
		owner := s.InstanceID
		s.StopBackground()
		s = NewTenantStore(files, "test")
		s.InstanceID = owner
	}
	task.ID = "success"
	task.Status, task.Error = TaskStatusSucceeded, ""
	task.Params["restore_drill"] = true
	task.Result = map[string]any{"backup_key": "verified"}
	task.FinishedAt = now.Add(4 * time.Hour)
	if err := s.saveTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	if err := s.saveBackupSchedule(ctx, "tenant", BackupAutomationStatus{TaskID: task.ID, Failures: 7, LastError: "capture failed"}); err != nil {
		t.Fatal(err)
	}
	state, err := s.ScheduleObjectBackup(ctx, "tenant", task.FinishedAt.Add(time.Minute))
	if err != nil || state.Failures != 0 || state.LastError != "" || state.LastBackupKey != "verified" ||
		!state.LastSuccess.Equal(task.FinishedAt) || !state.LastDrill.Equal(task.FinishedAt) || !state.NextRun.Equal(task.FinishedAt.Add(24*time.Hour)) {
		t.Fatalf("success did not reset backoff: %+v err=%v", state, err)
	}
	state, err = s.ResetBackupAutomation(ctx, "tenant")
	if err != nil || state.TaskID != "" || !state.NextRun.IsZero() || state.LastBackupKey != "verified" || !state.LastSuccess.Equal(task.FinishedAt) || !state.LastDrill.Equal(task.FinishedAt) {
		t.Fatalf("reset lost success history: %+v err=%v", state, err)
	}
}

func TestBackupScheduleResetChecksPersistedRunningCapture(t *testing.T) {
	ctx := t.Context()
	s := NewTenantStore(NewMemoryStore(), "test")
	defer s.StopBackground()
	if _, err := s.InitTenant(ctx, "tenant"); err != nil {
		t.Fatal(err)
	}
	// The new process has no local task registration. The previous owner's
	// task is still running and hasn't recorded its capture ID yet.
	task := Task{ID: "busy", TenantID: "tenant", Type: TaskTypeTenantBackup, Status: TaskStatusRunning, OwnerID: "other-instance", UpdatedAt: time.Now().UTC(), Params: map[string]any{"destination": "object", "automatic": true}}
	if err := s.saveTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	if err := s.saveBackupSchedule(ctx, "tenant", BackupAutomationStatus{TaskID: task.ID, PlannedParams: task.Params}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ResetBackupAutomation(ctx, "tenant"); !errors.Is(err, ErrConflict) {
		t.Fatalf("reset while previous capture was running: %v", err)
	}
	state, err := s.BackupAutomationStatus(ctx, "tenant")
	if err != nil || state.TaskID != task.ID || state.PlannedParams == nil {
		t.Fatalf("lost running schedule: %+v err=%v", state, err)
	}
}

func TestBackupScheduleRejectsUnrelatedSuccess(t *testing.T) {
	ctx := t.Context()
	s := NewTenantStore(NewMemoryStore(), "test")
	defer s.StopBackground()
	if _, err := s.InitTenant(ctx, "tenant"); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	task := Task{ID: "manual", TenantID: "tenant", Type: TaskTypeTenantBackup, Status: TaskStatusSucceeded, FinishedAt: now,
		Params: map[string]any{"destination": "object"}, Result: map[string]any{"backup_key": "manual-key"}}
	if err := s.saveTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	if err := s.saveBackupSchedule(ctx, "tenant", BackupAutomationStatus{TaskID: task.ID, LastBackupKey: "previous"}); err != nil {
		t.Fatal(err)
	}
	state, err := s.ScheduleObjectBackup(ctx, "tenant", now)
	if err == nil || state.LastBackupKey != "previous" || !state.LastSuccess.IsZero() {
		t.Fatalf("counted unrelated task as verified automatic capture: %+v err=%v", state, err)
	}
}
