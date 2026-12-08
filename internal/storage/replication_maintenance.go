package storage

import (
	"archive/tar"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

type ReplicatedMaintenanceSource struct {
	root        string
	store       *TenantStore
	task        Task
	token       string
	layoutToken string
	layout      IndexWriteLayout
	release     func()
	originals   map[string]os.FileInfo
	loaded      loadedGraph
	once        sync.Once
}

type preparedMaintenanceHeader struct {
	Format      int      `json:"format"`
	BaseToken   string   `json:"base_token"`
	LayoutToken string   `json:"replica_layout_token,omitempty"`
	Task        Task     `json:"task"`
	Deleted     []string `json:"deleted,omitempty"`
}

type preparedMaintenanceBuildKey struct{}

func PreparedMaintenanceTask(task Task) bool {
	return task.Type == TaskTypeCompact || task.Type == TaskTypeIndexRebuild || task.Type == TaskTypeGC
}

func (s *TenantStore) maintenanceTokens(ctx context.Context, task Task, expectedStrict string) (string, string, error) {
	tenant := task.TenantID
	manifest, err := s.CurrentManifest(ctx, tenant)
	if err != nil {
		return "", "", err
	}
	metadata, err := s.tenantBackupMetadata(ctx, tenant)
	if err != nil {
		return "", "", err
	}
	config, _, err := s.GetTenantConfig(ctx, tenant)
	if err != nil {
		return "", "", err
	}
	policy, _, err := s.GetSourcePolicy(ctx, tenant)
	if err != nil {
		return "", "", err
	}
	schemas, err := s.GetRelationSchemas(ctx, tenant)
	if err != nil {
		return "", "", err
	}
	definitions, err := s.getIndexDefinitions(ctx, tenant)
	if err != nil {
		return "", "", err
	}
	// Retain the strict wire token used by older prepared archives.
	optionalObject := func(key string) ([]byte, string, error) {
		raw, err := s.Objects.Get(ctx, key)
		if errors.Is(err, ErrNotFound) {
			return nil, "", nil
		}
		if err != nil {
			return nil, "", err
		}
		return raw, sha256Hex(raw), nil
	}
	forward, indexCatalogHash, err := optionalObject(s.indexCatalogKey(tenant))
	if err != nil {
		return "", "", err
	}
	reverse, reverseCatalogHash, err := optionalObject(s.reverseIndexCatalogKey(tenant))
	if err != nil {
		return "", "", err
	}
	_, backupScheduleHash, err := optionalObject(s.backupScheduleKey(tenant))
	if err != nil {
		return "", "", err
	}
	activeSummary := []string{}
	useTerminalCache := s.localFileStore() != nil
	if err := s.scanTaskIDs(ctx, tenant, false, func(key taskListKey) error {
		var epoch uint64
		if useTerminalCache {
			s.taskMu.Lock()
			_, cached := s.terminalTaskHeaders[key]
			epoch = s.taskHeaderEpoch
			s.taskMu.Unlock()
			if cached {
				return nil
			}
		}
		item, err := s.getTaskObject(ctx, key.tenant, key.id)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if taskTerminal(item.Status) {
			if useTerminalCache {
				s.cacheTerminalTaskHeader(key, item, epoch)
			}
			return nil
		}
		activeSummary = append(activeSummary, fmt.Sprintf("%s:%s:%s:%d", item.ID, item.Type, item.Status, item.UpdatedAt.UnixNano()))
		return nil
	}); err != nil {
		return "", "", err
	}
	sort.Strings(activeSummary)
	data, err := json.Marshal([]any{manifest, metadata, config, policy, schemas, definitions, indexCatalogHash, reverseCatalogHash, backupScheduleHash, activeSummary})
	if err != nil {
		return "", "", err
	}
	strict := sha256Hex(data)
	files := s.localFileStore()
	if strict == expectedStrict || (task.Type != TaskTypeGC && task.Type != TaskTypeIndexRebuild && task.Type != TaskTypeCompact) || !s.ReplicationMode || files == nil || !files.replicatedWrites.Load() {
		return strict, "", nil
	}
	// The captured Raft index advances while the archive is transferred.
	// Compare logical catalog generations rather than the global log position.
	// File-level checks at publication still verify replacement data and guard
	// roots that are reachable only through this replica's physical layout.
	forwardCatalog, reverseCatalog, err := maintenanceLogicalCatalogs(ctx, forward, reverse)
	if err != nil {
		// A rebuild may be repairing an unreadable catalog. Only an exact
		// physical match can authorize publication in that case.
		if ctx.Err() != nil {
			return "", "", ctx.Err()
		}
		return strict, "", nil
	}
	data, err = json.Marshal([]any{"replica-layout-v1", manifest, metadata, config, policy, schemas, definitions, forwardCatalog, reverseCatalog, backupScheduleHash, activeSummary})
	return strict, sha256Hex(data), err
}

// Project freshly decoded catalogs onto their logical identity. Range pages,
// packs and adjacency roots can encode the same manifest using different
// object keys, row groupings and aggregate object hashes. Keep the logical
// counts, schema, catalog publication times, and indexed fields, relations
// and shards. Individual pages may have been reused from earlier publications.
func maintenanceLogicalCatalogs(ctx context.Context, forward, reverse []byte) (*IndexCatalog, *ReverseIndexCatalog, error) {
	projectEdges := func(shards []EdgeShard) {
		for i := range shards {
			shard := &shards[i]
			shard.Objects, shard.AdjacencyRoot, shard.ContentHash = nil, nil, ""
			shard.Format, shard.Codec, shard.RowCount = "", "", 0
			shard.UpdatedAt = time.Time{}
		}
	}
	var current *IndexCatalog
	if forward != nil {
		catalog, err := decodeIndexCatalogObject(ctx, forward)
		if err != nil {
			return nil, nil, err
		}
		for i := range catalog.Indexes {
			spec := &catalog.Indexes[i]
			spec.Objects, spec.Format, spec.Codec, spec.RowCount = nil, "", "", 0
			spec.UpdatedAt = time.Time{}
		}
		for i := range catalog.EntityPages {
			spec := &catalog.EntityPages[i]
			spec.Objects, spec.Format, spec.Codec, spec.RowCount, spec.ContentHash = nil, "", "", 0, ""
			spec.UpdatedAt = time.Time{}
		}
		catalog.UpdatedAt = catalog.UpdatedAt.UTC()
		projectEdges(catalog.EdgeShards)
		current = &catalog
	}
	var incoming *ReverseIndexCatalog
	if reverse != nil {
		incoming = &ReverseIndexCatalog{}
		if err := json.Unmarshal(reverse, incoming); err != nil {
			return nil, nil, err
		}
		incoming.UpdatedAt = incoming.UpdatedAt.UTC()
		projectEdges(incoming.EdgeShards)
	}
	return current, incoming, nil
}

// CaptureReplicatedMaintenance pins a tenant's current files. Application must
// be excluded until it returns; Build does not access mutable live state.
func (s *TenantStore) CaptureReplicatedMaintenance(ctx context.Context, task Task) (*ReplicatedMaintenanceSource, error) {
	if !PreparedMaintenanceTask(task) || task.Status != TaskStatusQueued {
		return nil, fmt.Errorf("unsupported prepared maintenance task")
	}
	files := s.localFileStore()
	if files == nil {
		return nil, fmt.Errorf("prepared maintenance requires local disk")
	}
	token, layoutToken, err := s.maintenanceTokens(ctx, task, "")
	if err != nil {
		return nil, err
	}
	release, err := files.beginLifecycleOperation(ctx)
	if err != nil {
		return nil, err
	}
	root, err := os.MkdirTemp(files.root, ".maintenance-view-")
	if err != nil {
		release()
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(root, objectViewMarker), []byte("1\n"), 0600); err != nil {
		_ = os.RemoveAll(root)
		release()
		return nil, err
	}
	source := &ReplicatedMaintenanceSource{root: root, store: s, task: task, token: token, layoutToken: layoutToken, layout: s.indexLayoutFor(ctx).IndexWriteLayout, release: release, originals: map[string]os.FileInfo{}}
	if task.Type != TaskTypeGC {
		if cached, ok := s.getWriteCache(task.TenantID); ok {
			manifest, meta, err := s.getManifest(ctx, task.TenantID)
			if err != nil {
				source.Close()
				return nil, err
			}
			if cachedManifestMatches(cached, manifest, meta) {
				source.loaded = cached
			}
		}
	}
	objects, err := files.List(ctx, s.tenantObjectPrefix(task.TenantID))
	if err == nil {
		capturedDirectories := make(map[string]bool)
		for _, object := range objects {
			if err = ctx.Err(); err != nil {
				break
			}
			filename, pathErr := files.path(object.Key)
			if pathErr != nil {
				err = pathErr
				break
			}
			destination := filepath.Join(root, "build", filepath.FromSlash(object.Key))
			parent := filepath.Dir(filename)
			if !capturedDirectories[parent] {
				if err = files.verifySafeParent(filename); err != nil {
					break
				}
				if err = os.MkdirAll(filepath.Dir(destination), 0700); err != nil {
					break
				}
				capturedDirectories[parent] = true
			}
			if err = os.Link(filename, destination); err != nil {
				break
			}
			source.originals[object.Key], err = os.Stat(destination)
			if err != nil {
				break
			}
		}
	}
	if err != nil {
		source.Close()
		return nil, err
	}
	return source, nil
}

func (s *ReplicatedMaintenanceSource) Close() error {
	var err error
	s.once.Do(func() { err = os.RemoveAll(s.root); s.release() })
	return err
}

func (s *ReplicatedMaintenanceSource) Build(ctx context.Context, maxBytes int64) (*os.File, error) {
	buildRoot := filepath.Join(s.root, "build")
	files, err := OpenFileStore(buildRoot)
	if err != nil {
		return nil, err
	}
	defer files.Close()
	stage := NewTenantStoreWithOptions(files, s.store.Prefix, TenantStoreOptions{InstanceID: s.store.InstanceID, MaxWriteCacheBytes: s.store.MaxWriteCacheBytes})
	stage.WriteIndexRangePages = s.store.WriteIndexRangePages
	stage.IndexWriteLayout = s.layout
	stage.WriteIndexAdjacencyPages = s.store.WriteIndexAdjacencyPages
	stage.WriteEntityRecords = s.store.WriteEntityRecords
	stage.UseEntityRecordsForRead = s.store.UseEntityRecordsForRead
	stage.EntityPagePackMaxBytes = s.store.EntityPagePackMaxBytes
	stage.MaxMaintenanceBytes = s.store.MaxMaintenanceBytes
	// The captured graph is immutable and belongs to the pinned manifest.
	// Replaying its commit tail on every preparation prolongs write conflicts.
	if s.loaded.Graph != nil {
		stage.setWriteCache(s.task.TenantID, s.loaded)
	}
	defer stage.ShutdownTasks(context.Background())
	fixed := ReplicatedIndexLayoutContext(ReplicatedContext(ctx, s.task.ID, s.task.StartedAt), s.layout)
	fixed = context.WithValue(fixed, preparedMaintenanceBuildKey{}, true)
	task, err := stage.RunReplicatedTask(fixed, s.task.TenantID, s.task.ID, nil)
	if err != nil {
		return nil, err
	}
	objects, err := files.List(ctx, stage.tenantObjectPrefix(task.TenantID))
	if err != nil {
		return nil, err
	}
	header := preparedMaintenanceHeader{Format: 1, BaseToken: s.token, LayoutToken: s.layoutToken, Task: task}
	if task.Type == TaskTypeGC {
		header.Format = 2
		remaining := make(map[string]bool, len(objects))
		for _, object := range objects {
			remaining[object.Key] = true
		}
		for key := range s.originals {
			if !remaining[key] {
				header.Deleted = append(header.Deleted, key)
			}
		}
		sort.Strings(header.Deleted)
	}
	output, err := os.CreateTemp(s.root, "prepared-")
	if err != nil {
		return nil, err
	}
	success := false
	defer func() {
		if !success {
			output.Close()
			os.Remove(output.Name())
		}
	}()
	archive := tar.NewWriter(&snapshotBudgetWriter{writer: output, remaining: maxBytes})
	metadata, err := json.Marshal(header)
	if err != nil {
		return nil, err
	}
	headerLimit := int64(1 << 20)
	if task.Type == TaskTypeGC {
		headerLimit = 16 << 20
	}
	if int64(len(metadata)) > headerLimit {
		return nil, fmt.Errorf("%w: prepared maintenance metadata exceeds its budget", ErrReplicationSnapshotTooLarge)
	}
	if err := archive.WriteHeader(&tar.Header{Name: "maintenance.json", Size: int64(len(metadata)), Mode: 0600}); err != nil {
		return nil, err
	}
	if _, err := archive.Write(metadata); err != nil {
		return nil, err
	}
	// Even an unchanged rebuilt catalog defines which dependencies the recipient
	// must have. Older replicas may hold another layout at this graph version.
	requiredCatalog := ""
	if task.Type == TaskTypeIndexRebuild && task.Status == TaskStatusSucceeded {
		requiredCatalog = stage.indexCatalogKey(task.TenantID)
	}
	for _, object := range objects {
		// Unchanged files still share the captured inode. Export only objects
		// rewritten by the staged task plus its authoritative catalog.
		current := filepath.Join(buildRoot, filepath.FromSlash(object.Key))
		before := s.originals[object.Key]
		after, err := os.Stat(current)
		if err != nil {
			return nil, err
		}
		if object.Key != requiredCatalog && before != nil && os.SameFile(before, after) {
			continue
		}
		file, err := os.Open(current)
		if err != nil {
			return nil, err
		}
		err = archive.WriteHeader(&tar.Header{Name: "objects/" + object.Key, Size: after.Size(), Mode: 0600})
		if err == nil {
			_, err = io.Copy(archive, file)
		}
		err = errors.Join(err, file.Close())
		if err != nil {
			return nil, err
		}
	}
	if err := archive.Close(); err != nil {
		return nil, err
	}
	if err := output.Sync(); err != nil {
		return nil, err
	}
	if _, err := output.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	success = true
	return output, nil
}

func (s *TenantStore) PublishReplicatedMaintenance(ctx context.Context, tenant, id string, input io.Reader, maxBytes int64) (Task, error) {
	task, err := s.getTaskObject(ctx, tenant, id)
	if err != nil {
		return task, err
	}
	if task.Status != TaskStatusQueued {
		return task, nil
	}
	if !PreparedMaintenanceTask(task) {
		return task, fmt.Errorf("unsupported prepared maintenance publication")
	}
	limited := &io.LimitedReader{R: input, N: maxBytes + 1}
	archive := tar.NewReader(limited)
	header, err := archive.Next()
	headerLimit := int64(1 << 20)
	if task.Type == TaskTypeGC {
		headerLimit = 16 << 20
	}
	if err != nil || header.Name != "maintenance.json" || header.Typeflag != tar.TypeReg || header.Size < 0 || header.Size > headerLimit {
		return task, fmt.Errorf("invalid prepared maintenance header")
	}
	data, err := io.ReadAll(archive)
	if err != nil {
		return task, err
	}
	var prepared preparedMaintenanceHeader
	if json.Unmarshal(data, &prepared) != nil || (prepared.Format != 1 && prepared.Format != 2) || (prepared.Format == 2) != (task.Type == TaskTypeGC) || (prepared.Format == 1 && len(prepared.Deleted) != 0) || prepared.Task.ID != id || prepared.Task.TenantID != tenant || prepared.Task.Type != task.Type || !taskTerminal(prepared.Task.Status) {
		return task, fmt.Errorf("invalid prepared maintenance identity")
	}
	token, layoutToken, err := s.maintenanceTokens(ctx, task, prepared.BaseToken)
	if err != nil {
		return task, err
	}
	if token != prepared.BaseToken && (!IsReplicatedContext(ctx) || layoutToken == "" || layoutToken != prepared.LayoutToken) {
		return task, fmt.Errorf("%w: tenant changed during maintenance preparation", ErrConflict)
	}
	files := s.localFileStore()
	if files == nil {
		return task, fmt.Errorf("prepared maintenance requires local file storage")
	}
	staging, err := os.MkdirTemp(files.root, ".maintenance-publish-")
	if err != nil {
		return task, err
	}
	defer os.RemoveAll(staging)
	if err := os.WriteFile(filepath.Join(staging, objectViewMarker), []byte("1\n"), 0600); err != nil {
		return task, err
	}
	keys := []string{}
	staged := make(map[string]string)
	seen := map[string]bool{}
	var collectorHistory gcCollectorHistory
	var pending *PendingIngestReceipts
	if len(prepared.Deleted) > 0 && gcOptionsFromTask(task.Params).IngestReceiptMaxAge > 0 {
		pending, err = replicatedPendingReceipts(ctx, tenant)
		if err != nil {
			return task, err
		}
	}
	for _, key := range prepared.Deleted {
		if !strings.HasPrefix(key, s.tenantObjectPrefix(tenant)) || validateFileStoreKey(key) != nil || seen[key] || key == s.taskKey(tenant, id) {
			return task, fmt.Errorf("invalid prepared maintenance deletion")
		}
		seen[key] = true
		if isIngestReceiptKey(s.tenantObjectPrefix(tenant)+"ingest/", key) {
			// Preparation runs on a captured view. A logical-noop ingest can
			// publish a fresh receipt without changing the manifest/base token.
			// Revalidate before any publication under the application barrier.
			if err := s.validatePreparedIngestReceiptDeletion(ctx, tenant, key, task, &collectorHistory, pending); err != nil {
				return task, err
			}
		}
	}
	for {
		header, err := archive.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return task, err
		}
		key := strings.TrimPrefix(header.Name, "objects/")
		if header.Typeflag != tar.TypeReg || header.Size < 0 || header.Size > maxBytes || key == header.Name || !strings.HasPrefix(key, s.tenantObjectPrefix(tenant)) || validateFileStoreKey(key) != nil || seen[key] {
			return task, fmt.Errorf("invalid prepared maintenance object")
		}
		seen[key] = true
		keys = append(keys, key)
		staged[key] = filepath.Join(staging, fmt.Sprint(len(keys)-1))
		file, err := os.Create(staged[key])
		if err != nil {
			return task, err
		}
		written, copyErr := io.Copy(file, archive)
		err = errors.Join(copyErr, file.Close())
		if err != nil {
			return task, err
		}
		if written != header.Size {
			return task, fmt.Errorf("truncated prepared maintenance object")
		}
	}
	if _, err := io.Copy(io.Discard, limited); err != nil {
		return task, err
	}
	if limited.N == 0 {
		return task, ErrReplicationSnapshotTooLarge
	}
	if _, ok := staged[s.taskKey(tenant, id)]; !ok {
		return task, fmt.Errorf("prepared maintenance is missing its terminal task")
	}
	repaired, err := s.checkPreparedIndexFiles(ctx, tenant, prepared.Task, staging, staged, prepared.Deleted, maxBytes)
	if err != nil {
		return task, err
	}
	keys = append(repaired, keys...)
	mutationKeys := append(append([]string(nil), keys...), prepared.Deleted...)
	// This publication replaces or deletes files under an application barrier;
	// directory ancestry cannot change. Reuse checks only within this scope.
	ctx = context.WithValue(ctx, preparedFileParentsKey{}, &preparedFileParents{files: s.localFileStore(), checked: make(map[string]bool)})
	if err := s.localFileStore().journalObjects(ctx, mutationKeys); err != nil {
		return task, err
	}
	for _, key := range keys {
		file, err := os.Open(staged[key])
		if err != nil {
			return task, err
		}
		err = errors.Join(s.localFileStore().putReader(ctx, key, file), file.Close())
		if err != nil {
			return task, err
		}
	}
	for _, key := range prepared.Deleted {
		if err := s.Objects.Delete(ctx, key); err != nil {
			return task, err
		}
	}
	// These tasks change storage layout or indexes, not logical graph content.
	// Expire the view so reuse still checks the authoritative manifest identity.
	s.invalidateReadViews(tenant, true)
	s.taskMu.Lock()
	delete(s.queuedTaskCatalogs, tenant)
	s.taskMu.Unlock()
	s.invalidateTenantObjectCaches(tenant)
	if prepared.Task.Status == TaskStatusFailed {
		if observer, ok := s.backpressureObserver.(interface{ RecordTaskFailure(string, string) }); ok {
			observer.RecordTaskFailure(tenant, task.Type)
		}
	}
	return prepared.Task, nil
}
