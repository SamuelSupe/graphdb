package ha

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"github.com/SamuelSupe/graphdb/v2/internal/sharding"
	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

func (c *Cluster) listShardTenantSummaries(w http.ResponseWriter, r *http.Request) {
	var items []storage.TenantInfo
	var err error
	if r.URL.Query().Get("include_legacy") == "true" {
		items, err = c.App.Store.ListTenantInfosIncludingLegacy(r.Context())
	} else {
		items, err = c.App.Store.ListManagedTenantInfos(r.Context())
	}
	if err != nil {
		c.writeError(w, err)
		return
	}
	for i := range items {
		g, err := c.App.graphDescriptor(r.Context(), items[i].TenantID)
		if errors.Is(err, storage.ErrNotFound) {
			continue
		}
		if err != nil {
			c.writeError(w, err)
			return
		}
		if g.State == "active" {
			items[i].ManifestVersion, items[i].SnapshotVersion, items[i].CommitTailLength = g.Version, g.Version, 0
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"tenants": items})
}

func (c *Cluster) servePartitionedGraph(w http.ResponseWriter, r *http.Request, body []byte, tenant string) bool {
	if tenant == "" || c.App.ShardID == "" || c.config.Protocol < 5 {
		return false
	}
	g, err := c.App.graphDescriptor(r.Context(), tenant)
	if errors.Is(err, storage.ErrNotFound) {
		return false
	}
	if err != nil {
		c.partitionError(w, err)
		return true
	}
	if c.servePartitionIngest(w, r, body, g) {
		return true
	}
	if body != nil {
		r.Body = io.NopCloser(bytes.NewReader(body))
	}
	if sharding.ServeGraphData(w, r, g, c.graphHome(), c.shards) {
		return true
	}
	if r.Method == http.MethodGet && r.URL.Path == "/v1/tenants/"+tenant {
		if storage.EnforceTenantScope(r.Context()) {
			scope := r.Header.Get("X-Tenant-ID")
			if (scope == "" && c.requireTenantScope && !storage.IsAdminAuthorized(r.Context())) || (scope != "" && scope != tenant) {
				data, _ := resultJSON(http.StatusForbidden, map[string]any{"code": "operation_disabled", "error": "tenant scope does not authorize the requested tenant"})
				writeResult(w, data)
				return true
			}
		}
		if raw := r.Header.Get("X-GraphDB-Read-Generation"); raw != "" {
			generation, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || generation != g.Generation {
				data, _ := resultJSON(http.StatusConflict, map[string]any{"code": "tenant_generation_changed", "error": "partitioned graph generation changed"})
				writeResult(w, data)
				return true
			}
		}
		w.Header().Set("X-GraphDB-Tenant-Generation", fmt.Sprint(g.Generation))
		c.App.mu.RLock()
		info, err := c.App.Store.GetTenantInfo(r.Context(), tenant)
		c.App.mu.RUnlock()
		if err != nil {
			c.partitionError(w, err)
			return true
		}
		info.ManifestVersion = g.Version
		info.SnapshotVersion = g.Version
		info.CommitTailLength = 0
		data, _ := resultJSON(http.StatusOK, info)
		writeResult(w, data)
		return true
	}
	data, _ := resultJSON(http.StatusNotImplemented, map[string]any{"code": "operation_disabled", "error": "operation is not available for partitioned graphs", "retryable": false})
	writeResult(w, data)
	return true
}
