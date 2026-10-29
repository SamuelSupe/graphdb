package storage

import "context"

// TaskLogger reports background task and tenant lifecycle outcomes.
// Configure it before serving requests or starting task workers.
type TaskLogger interface {
	InfoContext(context.Context, string, map[string]any)
	ErrorContext(context.Context, string, map[string]any)
}

func indexTaskLogFields(task IndexTask) map[string]any {
	return map[string]any{
		"tenant":          task.TenantID,
		"task_id":         task.ID,
		"owner_id":        task.OwnerID,
		"status":          task.Status,
		"phase":           task.Phase,
		"catalog_version": task.CatalogVersion,
		"task_error":      task.Error,
	}
}

func (s *TenantStore) logIndexTaskError(ctx context.Context, event string, task IndexTask, err error) {
	if s.TaskLogger == nil {
		return
	}
	fields := indexTaskLogFields(task)
	fields["error"] = err.Error()
	s.TaskLogger.ErrorContext(ctx, event, fields)
}
