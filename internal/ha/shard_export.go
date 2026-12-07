package ha

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"sort"
	"sync/atomic"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/sharding"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

type tenantExport struct {
	action sharding.Action
	info   sharding.TransferInfo
	view   *storage.ObjectView
	file   *os.File
	used   time.Time
	refs   atomic.Int32
}

func (e *tenantExport) retain() { e.refs.Add(1) }

func (e *tenantExport) close() {
	if e.refs.Add(-1) == 0 {
		_ = e.file.Close()
		_ = e.view.Close()
	}
}

func (c *Cluster) runExportCleanup(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			type candidate struct {
				key   string
				entry *tenantExport
				used  time.Time
			}
			c.exportMu.Lock()
			snapshot := make([]candidate, 0, len(c.exports))
			for key, entry := range c.exports {
				snapshot = append(snapshot, candidate{key: key, entry: entry, used: entry.used})
			}
			c.exportMu.Unlock()
			if len(snapshot) == 0 {
				continue
			}
			var stale []candidate
			c.App.mu.RLock()
			for _, item := range snapshot {
				owner, err := c.App.ownership(ctx, item.entry.action.Tenant)
				if err == nil && (owner.State != "frozen" || owner.MoveID != item.entry.action.MoveID || owner.Epoch != item.entry.action.Epoch || time.Since(item.used) > 5*time.Minute) {
					stale = append(stale, item)
				}
			}
			c.App.mu.RUnlock()
			if len(stale) == 0 {
				continue
			}
			var expired []*tenantExport
			c.exportMu.Lock()
			for _, item := range stale {
				if current := c.exports[item.key]; current == item.entry {
					expired = append(expired, current)
					delete(c.exports, item.key)
				}
			}
			c.exportMu.Unlock()
			for _, entry := range expired {
				entry.close()
			}
		}
	}
}

type exportBuildFlight struct {
	done chan struct{}
	err  error
}

func (c *Cluster) tenantExport(ctx context.Context, action sharding.Action) (*tenantExport, error) {
	c.App.mu.RLock()
	owner, err := c.App.ownership(ctx, action.Tenant)
	c.App.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	if owner.State != "frozen" || owner.MoveID != action.MoveID || owner.Epoch != action.Epoch {
		return nil, fmt.Errorf("source is not frozen for this migration")
	}
	key := action.Tenant + "/" + action.MoveID
	for {
		c.exportMu.Lock()
		if c.exportClosed {
			c.exportMu.Unlock()
			return nil, context.Canceled
		}
		if cached := c.exports[key]; cached != nil {
			cached.used = time.Now()
			cached.retain()
			c.exportMu.Unlock()
			return cached, nil
		}
		if flight := c.exportFlights[key]; flight != nil {
			c.exportMu.Unlock()
			select {
			case <-flight.done:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			if flight.err != nil {
				if (errors.Is(flight.err, context.Canceled) || errors.Is(flight.err, context.DeadlineExceeded)) && ctx.Err() == nil {
					continue
				}
				return nil, flight.err
			}
			continue
		}
		if c.exportBuildSlots == nil {
			c.exportBuildSlots = make(chan struct{}, 4)
		}
		if c.exportFlights == nil {
			c.exportFlights = make(map[string]*exportBuildFlight)
		}
		slots := c.exportBuildSlots
		flight := &exportBuildFlight{done: make(chan struct{})}
		c.exportFlights[key] = flight
		c.exportMu.Unlock()

		var built *tenantExport
		var buildErr error
		func() {
			defer func() {
				if r := recover(); r != nil {
					flight.err = fmt.Errorf("migration export panic: %v", r)
					c.exportMu.Lock()
					if c.exportFlights[key] == flight {
						delete(c.exportFlights, key)
					}
					c.exportMu.Unlock()
					close(flight.done)
					panic(r)
				}
				flight.err = buildErr
				c.exportMu.Lock()
				if c.exportFlights[key] == flight {
					delete(c.exportFlights, key)
				}
				c.exportMu.Unlock()
				close(flight.done)
			}()
			select {
			case slots <- struct{}{}:
				defer func() { <-slots }()
			case <-ctx.Done():
				buildErr = ctx.Err()
				return
			}
			finish := c.metrics.Start("migration_export_build")
			entry, err := c.buildTenantExport(ctx, action)
			finish(err)
			if err != nil {
				buildErr = err
				return
			}
			var toClose *tenantExport
			c.exportMu.Lock()
			if ctx.Err() != nil || c.exportClosed {
				c.exportMu.Unlock()
				entry.close()
				buildErr = errors.Join(ctx.Err(), context.Canceled)
				return
			}
			if cached := c.exports[key]; cached != nil {
				cached.used = time.Now()
				cached.retain()
				c.exportMu.Unlock()
				entry.close()
				built = cached
				return
			}
			if len(c.exports) >= 4 {
				oldest := ""
				for id, existing := range c.exports {
					if oldest == "" || existing.used.Before(c.exports[oldest].used) {
						oldest = id
					}
				}
				toClose = c.exports[oldest]
				delete(c.exports, oldest)
			}
			if c.exports == nil {
				c.exports = make(map[string]*tenantExport)
			}
			entry.retain() // caller pin in addition to cache ownership
			c.exports[key] = entry
			c.exportMu.Unlock()
			if toClose != nil {
				toClose.close()
			}
			built = entry
		}()
		if buildErr != nil {
			return nil, buildErr
		}
		return built, nil
	}
}

// Copy one bounded chunk while holding a refcount pin on the cached export.
// Builds, disk ReadAt, and network writes all run outside exportMu.
func (c *Cluster) exportPayload(ctx context.Context, action sharding.Action, manifest bool) (sharding.TransferInfo, []byte, error) {
	if err := ctx.Err(); err != nil {
		return sharding.TransferInfo{}, nil, err
	}
	entry, err := c.tenantExport(ctx, action)
	if err != nil {
		return sharding.TransferInfo{}, nil, err
	}
	defer entry.close()
	info := entry.info
	if manifest {
		return info, nil, nil
	}
	if action.Part < 0 || action.Part >= info.Parts || action.Digest != info.Digest {
		return info, nil, storage.ErrConflict
	}
	size := min(int64(sharding.ChunkBytes), info.Bytes-int64(action.Part)*sharding.ChunkBytes)
	data := make([]byte, size)
	_, err = entry.file.ReadAt(data, int64(action.Part)*sharding.ChunkBytes)
	return info, data, err
}

func (c *Cluster) buildTenantExport(ctx context.Context, action sharding.Action) (_ *tenantExport, err error) {
	// Populate the shard-wide receipt index outside App.mu.RLock so a cold
	// post-restart scan does not stall Raft applyLoop across unrelated tenants.
	if err := c.App.ensureTenantReceipts(ctx); err != nil {
		return nil, err
	}
	// Ownership is frozen. Pin only this tenant and its terminal acceptance
	// records while excluding application, then encode outside the barrier.
	c.App.mu.RLock()
	owner, err := c.App.ownership(ctx, action.Tenant)
	if err == nil && (owner.State != "frozen" || owner.MoveID != action.MoveID || owner.Epoch != action.Epoch) {
		err = fmt.Errorf("source ownership changed before export capture")
	}
	keys := []string{}
	var objects []storage.ObjectInfo
	if err == nil {
		objects, err = c.App.Files.List(ctx, path.Join(c.App.Store.Prefix, "tenants", action.Tenant)+"/")
	}
	var estimate int64
	for _, object := range objects {
		keys = append(keys, object.Key)
		estimate += object.Size*4/3 + 1024
	}
	var generation int64
	if err == nil {
		generation, err = c.App.Store.ReplicationTenantGeneration(ctx, action.Tenant)
	}
	if err == nil {
		err = c.App.visitTenantIngestReceipts(ctx, action.Tenant, func(object storage.ObjectInfo, record acceptedRequest) error {
			if record.AcceptedEpoch == 0 || generation == record.Generation {
				keys = append(keys, object.Key)
				estimate += object.Size*4/3 + 1024
			}
			return nil
		})
	}
	var tombstone []byte
	if err == nil {
		tombstone, err = c.App.Files.Get(ctx, c.App.purgeKey(action.Tenant))
		if errors.Is(err, storage.ErrNotFound) {
			err = nil
		}
	}
	var view *storage.ObjectView
	if err == nil {
		view, err = c.App.Files.CaptureObjectView(ctx, keys, c.App.MaxSnapshotBytes)
	}
	c.App.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	success := false
	defer func() {
		if !success {
			view.Close()
		}
	}()
	tombstonedTenant := false
	if len(objects) == 0 && len(tombstone) > 0 {
		complete, err := storage.IsCompleteTenantPurgeTombstone(ctx, action.Tenant, tombstone)
		if err != nil {
			return nil, err
		}
		tombstonedTenant = complete
	}
	if !tombstonedTenant {
		source := storage.NewTenantStore(view.Store, c.App.Store.Prefix)
		source.TaskLogger = c.App.Store.TaskLogger
		source.InstanceID = c.App.Store.InstanceID
		if err := storage.ValidateTenantMigrationSource(ctx, source, action.Tenant, nil); err != nil {
			return nil, err
		}
	}
	data, _ := json.Marshal(generation)
	virtual := map[string][]byte{c.App.generationKey(action.Tenant): data, c.App.purgeKey(action.Tenant): tombstone}
	for key := range virtual {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if err := c.App.Store.CheckWriteDiskSpace(ctx, max(8<<20, min(estimate+4096, c.App.MaxSnapshotBytes))); err != nil {
		return nil, err
	}
	file, err := view.CreateTemp()
	if err != nil {
		return nil, err
	}
	defer func() {
		if !success {
			file.Close()
		}
	}()
	digest := sha256.New()
	bufferedFile := bufio.NewWriterSize(file, 64<<10)
	output := &transferWriter{Writer: io.MultiWriter(bufferedFile, digest), remaining: c.App.MaxSnapshotBytes}
	tenant, _ := json.Marshal(action.Tenant)
	move, _ := json.Marshal(action.MoveID)
	if _, err := fmt.Fprintf(output, `{"tenant_id":%s,"move_id":%s,"objects":[`, tenant, move); err != nil {
		return nil, err
	}
	for i, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if i > 0 {
			if _, err := io.WriteString(output, ","); err != nil {
				return nil, err
			}
		}
		encoded, _ := json.Marshal(key)
		if _, err := fmt.Fprintf(output, `{"key":%s,"data":`, encoded); err != nil {
			return nil, err
		}
		if value, ok := virtual[key]; ok {
			encoded, _ := json.Marshal(value)
			if _, err := output.Write(encoded); err != nil {
				return nil, err
			}
		} else {
			reader, err := view.Store.OpenReader(ctx, key)
			if err != nil {
				return nil, err
			}
			size, err := reader.Seek(0, io.SeekEnd)
			if err == nil {
				_, err = io.WriteString(output, `"`)
			}
			encoder := base64.NewEncoder(base64.StdEncoding, output)
			if err == nil {
				_, err = io.Copy(encoder, io.NewSectionReader(reader, 0, size))
			}
			err = errors.Join(err, encoder.Close(), reader.Close())
			if err != nil {
				return nil, err
			}
			if _, err := io.WriteString(output, `"`); err != nil {
				return nil, err
			}
		}
		if _, err := io.WriteString(output, "}"); err != nil {
			return nil, err
		}
	}
	if _, err := io.WriteString(output, "]}"); err != nil {
		return nil, err
	}
	if err := bufferedFile.Flush(); err != nil {
		return nil, err
	}
	bytes := c.App.MaxSnapshotBytes - output.remaining
	entry := &tenantExport{action: action, view: view, file: file, used: time.Now(), info: sharding.TransferInfo{Bytes: bytes, Digest: fmt.Sprintf("%x", digest.Sum(nil)), Parts: int((bytes + sharding.ChunkBytes - 1) / sharding.ChunkBytes)}}
	entry.refs.Store(1)
	success = true
	return entry, nil
}

type transferWriter struct {
	io.Writer
	remaining int64
}

func (w *transferWriter) Write(data []byte) (int, error) {
	if int64(len(data)) > w.remaining {
		return 0, fmt.Errorf("tenant transfer exceeds the configured snapshot budget")
	}
	n, err := w.Writer.Write(data)
	w.remaining -= int64(n)
	return n, err
}

func (c *Cluster) exportChunk(w http.ResponseWriter, request *http.Request) {
	var action sharding.Action
	if c.App.ShardID == "" {
		http.NotFound(w, request)
		return
	}
	if json.NewDecoder(http.MaxBytesReader(w, request.Body, 4096)).Decode(&action) != nil || storage.ValidateTenantID(action.Tenant) != nil || sharding.ValidateIdentifier(action.MoveID) != nil || action.Epoch == 0 {
		http.Error(w, "invalid migration export", http.StatusBadRequest)
		return
	}
	if err := c.Node.ReadBarrier(request.Context()); err != nil {
		c.writeError(w, err)
		return
	}
	c.App.mu.RLock()
	owner, err := c.App.ownership(request.Context(), action.Tenant)
	c.App.mu.RUnlock()
	if err != nil {
		c.writeError(w, err)
		return
	}
	if owner.State != "frozen" || owner.MoveID != action.MoveID || owner.Epoch != action.Epoch {
		http.Error(w, "source is not frozen for this migration", http.StatusConflict)
		return
	}
	manifest := request.URL.Path == "/cluster/export/manifest"
	if !manifest {
		c.exportMu.Lock()
		if c.exportChunkSlots == nil {
			c.exportChunkSlots = make(chan struct{}, 4)
		}
		slots := c.exportChunkSlots
		c.exportMu.Unlock()
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		case <-request.Context().Done():
			c.writeError(w, request.Context().Err())
			return
		}
	}
	info, data, err := c.exportPayload(request.Context(), action, manifest)
	if err != nil {
		if errors.Is(err, storage.ErrConflict) {
			http.Error(w, "migration range or digest changed", http.StatusConflict)
			return
		}
		c.writeError(w, err)
		return
	}
	if manifest {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(info)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	_, err = w.Write(data)
	if err == nil {
		c.metrics.Event("migration_export_chunk")
	}
}
