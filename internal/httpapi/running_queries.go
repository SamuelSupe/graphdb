package httpapi

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SamuelSupe/graphdb/v2/internal/query"
)

const runningQueryShardCount = 16

type runningQueryShard struct {
	mu      sync.RWMutex
	queries map[string]*runningQuery
}

type RunningQueryRegistry struct {
	nextID atomic.Uint64
	shards [runningQueryShardCount]runningQueryShard
}

type runningQuery struct {
	info   RunningQueryInfo
	cancel context.CancelFunc
}

type RunningQueryInfo struct {
	ID         string        `json:"id"`
	TenantID   string        `json:"tenant_id"`
	Op         string        `json:"op"`
	TargetOp   string        `json:"target_op,omitempty"`
	Route      string        `json:"route,omitempty"`
	RemoteAddr string        `json:"remote_addr,omitempty"`
	StartedAt  time.Time     `json:"started_at"`
	DurationMS int64         `json:"duration_ms"`
	Canceled   bool          `json:"canceled,omitempty"`
	Request    query.Request `json:"request"`
}

func NewRunningQueryRegistry() *RunningQueryRegistry {
	reg := &RunningQueryRegistry{}
	for i := range reg.shards {
		reg.shards[i].queries = map[string]*runningQuery{}
	}
	return reg
}

func runningQueryShardIndex(id string) uint64 {
	var h uint64 = 14695981039346656037
	for i := 0; i < len(id); i++ {
		h ^= uint64(id[i])
		h *= 1099511628211
	}
	return h & (runningQueryShardCount - 1)
}

func (r *RunningQueryRegistry) Start(parent context.Context, tenantID string, request query.Request, route string, remoteAddr string) (context.Context, string, func()) {
	if r == nil {
		return parent, "", func() {}
	}
	now := time.Now().UTC()
	seq := r.nextID.Add(1)
	var idBuf [48]byte
	b := append(idBuf[:0], "query-"...)
	b = strconv.AppendInt(b, now.UnixNano(), 10)
	b = append(b, '-')
	b = strconv.AppendUint(b, seq, 10)
	id := string(b)

	ctx, cancel := context.WithCancel(parent)
	item := &runningQuery{
		info: RunningQueryInfo{
			ID:         id,
			TenantID:   tenantID,
			Op:         request.Op,
			TargetOp:   request.TargetOp,
			Route:      route,
			RemoteAddr: remoteAddr,
			StartedAt:  now,
			Request:    request,
		},
		cancel: cancel,
	}
	shard := &r.shards[runningQueryShardIndex(id)]
	shard.mu.Lock()
	if shard.queries == nil {
		shard.queries = map[string]*runningQuery{}
	}
	shard.queries[id] = item
	shard.mu.Unlock()
	return ctx, id, func() {
		shard.mu.Lock()
		delete(shard.queries, id)
		shard.mu.Unlock()
		cancel()
	}
}

func (r *RunningQueryRegistry) List(tenantID string) []RunningQueryInfo {
	if r == nil {
		return nil
	}
	now := time.Now().UTC()
	result := make([]RunningQueryInfo, 0, 16)
	for i := range r.shards {
		shard := &r.shards[i]
		shard.mu.RLock()
		for _, item := range shard.queries {
			if tenantID != "" && item.info.TenantID != tenantID {
				continue
			}
			info := item.info
			info.DurationMS = now.Sub(info.StartedAt).Milliseconds()
			if info.DurationMS < 0 {
				info.DurationMS = 0
			}
			result = append(result, info)
		}
		shard.mu.RUnlock()
	}
	return result
}

func (r *RunningQueryRegistry) Count() int {
	if r == nil {
		return 0
	}
	total := 0
	for i := range r.shards {
		shard := &r.shards[i]
		shard.mu.RLock()
		total += len(shard.queries)
		shard.mu.RUnlock()
	}
	return total
}

func (r *RunningQueryRegistry) Kill(tenantID string, queryID string) (RunningQueryInfo, bool) {
	if r == nil {
		return RunningQueryInfo{}, false
	}
	shard := &r.shards[runningQueryShardIndex(queryID)]
	shard.mu.Lock()
	defer shard.mu.Unlock()
	item := shard.queries[queryID]
	if item == nil || item.info.TenantID != tenantID {
		return RunningQueryInfo{}, false
	}
	item.info.Canceled = true
	item.info.DurationMS = time.Since(item.info.StartedAt).Milliseconds()
	item.cancel()
	return item.info, true
}

func (s *Server) listRunningQueries(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"queries": s.QueryRegistry.List(tenantID)})
}

func (s *Server) killRunningQuery(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantFromRequest(w, r)
	if !ok {
		return
	}
	parts, err := escapedPathParts(r, "/v1/queries/running/", 1)
	if err != nil || len(parts) != 1 {
		writeError(w, http.StatusBadRequest, "query path must be /v1/queries/running/{id}")
		return
	}
	queryID := strings.TrimSpace(parts[0])
	if queryID == "" {
		writeError(w, http.StatusBadRequest, "query path must be /v1/queries/running/{id}")
		return
	}
	info, killed := s.QueryRegistry.Kill(tenantID, queryID)
	if !killed {
		writeError(w, http.StatusNotFound, "running query not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"killed": true, "query": info})
}
