package httpapi

import (
	"net/http"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

type TaskStartRequest struct {
	Type   string         `json:"type"`
	Params map[string]any `json:"params,omitempty"`
}

func (s *Server) startTask(w http.ResponseWriter, r *http.Request) {
	if !s.writeAllowed() {
		writeError(w, http.StatusMethodNotAllowed, "tasks are disabled in reader mode")
		return
	}
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	var request TaskStartRequest
	if !decodeJSONBody(w, r, &request, maxConfigRequestBytes) {
		return
	}
	request.Type = strings.TrimSpace(request.Type)
	if storage.EnforceTenantScope(r.Context()) && (request.Type == storage.TaskTypeTenantRestore || request.Type == storage.TaskTypeTenantRestoreDrill) {
		if request.Params == nil {
			request.Params = make(map[string]any)
		}
		if request.Type == storage.TaskTypeTenantRestoreDrill &&
			((request.Params["target_tenant_id"] != nil && request.Params["target_tenant_id"] != "") || (request.Params["target_prefix"] != nil && request.Params["target_prefix"] != "")) {
			writeErrorDetail(w, http.StatusForbidden, ErrorCodeOperationDisabled, "tenant-scoped restore drills require an automatically isolated target", false, nil)
			return
		}
		request.Params["required_source_tenant"] = tenantID
	}
	task, err := s.Store.StartTask(r.Context(), tenantID, request.Type, request.Params)
	if err != nil {
		s.auditError(r.Context(), "task_start_failed", tenantID, err, map[string]any{"type": request.Type})
		writeStorageError(w, err)
		return
	}
	s.auditInfo(r.Context(), "task_started", tenantID, map[string]any{"task_id": task.ID, "type": task.Type})
	writeJSON(w, http.StatusAccepted, task)
}

func (s *Server) listTasks(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	tasks, err := s.Store.ListTasks(r.Context(), tenantID, storage.TaskListOptions{
		Type:   strings.TrimSpace(r.URL.Query().Get("type")),
		Status: strings.TrimSpace(r.URL.Query().Get("status")),
		Limit:  parsePositiveInt(r.URL.Query().Get("limit")),
	})
	if err != nil {
		writeStorageError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"tasks": tasks})
}

func (s *Server) task(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	parts, err := escapedPathParts(r, "/v1/tasks/", 1)
	if err != nil || len(parts) != 1 || parts[0] == "" {
		writeError(w, http.StatusBadRequest, "task path must be /v1/tasks/{id}")
		return
	}
	taskID := parts[0]
	// Restore holds an exclusive graph read view and temporarily marks the
	// tenant as purged. Its retained task record remains readable throughout.
	status, err := s.Store.TenantStatus(r.Context(), tenantID)
	if err != nil {
		writeStorageError(w, err)
		return
	}
	var blocked error
	switch status {
	case storage.TenantStatusDeleted:
		blocked = storage.ErrTenantDeleted
	case storage.TenantStatusInitializing:
		blocked = storage.ErrTenantInitializing
	}
	if blocked != nil {
		visible, err := s.Store.RestoreTaskVisible(r.Context(), tenantID)
		if err != nil {
			writeStorageError(w, err)
			return
		}
		if !visible {
			writeStorageError(w, blocked)
			return
		}
	}
	task, err := s.Store.GetTask(r.Context(), tenantID, taskID)
	if blocked != nil && (err != nil || task.Type != storage.TaskTypeTenantRestore) {
		writeStorageError(w, blocked)
		return
	}
	if err != nil {
		writeStorageError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, task)
}

func (s *Server) taskAction(w http.ResponseWriter, r *http.Request) {
	if !s.writeAllowed() {
		writeError(w, http.StatusMethodNotAllowed, "task updates are disabled in reader mode")
		return
	}
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	parts, err := escapedPathParts(r, "/v1/tasks/", 2)
	if err != nil || len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		writeError(w, http.StatusBadRequest, "task action path must be /v1/tasks/{id}/cancel or /v1/tasks/{id}/retry")
		return
	}
	var task storage.Task
	switch parts[1] {
	case "cancel":
		task, err = s.Store.CancelTask(r.Context(), tenantID, parts[0])
	case "retry":
		previous, getErr := s.Store.GetTask(r.Context(), tenantID, parts[0])
		if getErr != nil {
			writeStorageError(w, getErr)
			return
		}
		if storage.EnforceTenantScope(r.Context()) && (previous.Type == storage.TaskTypeTenantRestoreDrill || previous.Type == storage.TaskTypeTenantRestore) {
			if taskParamString(previous.Params, "required_source_tenant") != tenantID {
				writeErrorDetail(w, http.StatusForbidden, ErrorCodeOperationDisabled, "platform restore must be restarted through the private tenant lifecycle API", false, nil)
				return
			}
			if previous.Type == storage.TaskTypeTenantRestoreDrill &&
				(hasNonEmptyTaskParam(previous.Params, "target_tenant_id") || hasNonEmptyTaskParam(previous.Params, "target_prefix")) {
				writeErrorDetail(w, http.StatusForbidden, ErrorCodeOperationDisabled, "tenant-scoped restore drills require an automatically isolated target", false, nil)
				return
			}
		}
		task, err = s.Store.RetryTask(r.Context(), tenantID, parts[0])
	default:
		writeError(w, http.StatusBadRequest, "unsupported task action")
		return
	}
	if err != nil {
		s.auditError(r.Context(), "task_action_failed", tenantID, err, map[string]any{"task_id": parts[0], "action": parts[1]})
		writeStorageError(w, err)
		return
	}
	s.auditInfo(r.Context(), "task_action_applied", tenantID, map[string]any{"task_id": task.ID, "action": parts[1], "status": task.Status})
	if parts[1] == "retry" {
		writeJSON(w, http.StatusAccepted, task)
		return
	}
	writeJSON(w, http.StatusOK, task)
}

func hasNonEmptyTaskParam(params map[string]any, key string) bool {
	value, ok := params[key]
	if !ok || value == nil {
		return false
	}
	if s, ok := value.(string); ok {
		return strings.TrimSpace(s) != ""
	}
	return true
}

func taskParamString(params map[string]any, key string) string {
	value, ok := params[key]
	if !ok || value == nil {
		return ""
	}
	s, ok := value.(string)
	if !ok {
		return ""
	}
	return strings.TrimSpace(s)
}
