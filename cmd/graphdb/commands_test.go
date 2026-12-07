package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/config"
	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/httpapi"
	"gitlab.jiagouyun.com/guance/graphdb/internal/query"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
	bolt "go.etcd.io/bbolt"
)

func TestOfflineGCUsesConfiguredAuxiliaryWAL(t *testing.T) {
	t.Setenv("GRAPHDB_DATA_DIR", t.TempDir())
	t.Setenv("GRAPHDB_INGEST_MODE", "direct")
	dir := t.TempDir()
	t.Setenv("GRAPHDB_INGEST_WAL_DIR", dir)
	wal, err := storage.OpenIngestWAL(storage.DefaultIngestWALConfig(dir), func(storage.IngestWALRecord) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	if err := run([]string{"gc", "tenant-a", "0", "0", "3600"}); !errors.Is(err, storage.ErrIngestWALLocked) {
		t.Fatalf("offline receipt GC must honor the configured WAL even in direct mode: %v", err)
	}
	if err := run([]string{"gc", "tenant-a", "0", "0", "0"}); err != nil {
		t.Fatalf("GC without receipt expiration should not need the WAL: %v", err)
	}
	t.Setenv("GRAPHDB_INGEST_WAL_DIR", filepath.Join(dir, "missing"))
	if err := run([]string{"gc", "tenant-a", "0", "0", "3600"}); err != nil {
		t.Fatalf("a direct store may have no WAL: %v", err)
	}
	t.Setenv("GRAPHDB_INGEST_MODE", "wal")
	if err := run([]string{"gc", "tenant-a", "0", "0", "3600"}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing configured WAL should block receipt GC in WAL mode: %v", err)
	}
}

func TestRuntimeRecoveryRejectsCrossRoleDestinations(t *testing.T) {
	for _, role := range []string{"wal", "raft"} {
		t.Run(role, func(t *testing.T) {
			base := t.TempDir()
			source := map[string]string{"data": filepath.Join(base, "data"), role: filepath.Join(base, role)}
			for _, name := range []string{filepath.Join(source["data"], role, "state"), filepath.Join(source[role], "state")} {
				if err := os.MkdirAll(filepath.Dir(name), 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(name, []byte(name), 0600); err != nil {
					t.Fatal(err)
				}
			}
			manifest := runtimeArchiveManifest{Format: 1, IngestMode: "wal", Roles: []string{"data", role}}
			if role == "raft" {
				manifest.IngestMode, manifest.NodeID, manifest.ClusterID = "direct", 1, "recovery"
			}
			sort.Strings(manifest.Roles)
			archive := filepath.Join(t.TempDir(), "runtime.backup")
			if err := backupRuntime(t.Context(), archive, source, manifest, 32<<20); err != nil {
				t.Fatal(err)
			}
			root := filepath.Join(t.TempDir(), "nested-target")
			target := map[string]string{"data": root, role: filepath.Join(root, role)}
			if err := restoreRuntime(t.Context(), archive, target, manifest, 32<<20, storage.DiskSpacePolicy{}); err == nil {
				actual, _ := os.ReadFile(filepath.Join(target[role], "state"))
				t.Errorf("restore accepted two roles for the same destination and retained only %q", actual)
			}
			if _, err := os.Stat(root); !os.IsNotExist(err) {
				t.Errorf("rejected archive changed target: %v", err)
			}
			target = map[string]string{"data": filepath.Join(t.TempDir(), "data"), role: filepath.Join(t.TempDir(), role)}
			if err := restoreRuntime(t.Context(), archive, target, manifest, 32<<20, storage.DiskSpacePolicy{}); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"data/" + role + "/state", role + "/state"} {
				part, relative, _ := strings.Cut(name, "/")
				got, err := os.ReadFile(filepath.Join(target[part], relative))
				want, sourceErr := os.ReadFile(filepath.Join(source[part], relative))
				if err != nil || sourceErr != nil || !bytes.Equal(got, want) {
					t.Fatalf("nonoverlapping restore lost %s: %v/%v", name, err, sourceErr)
				}
			}
		})
	}
}

func TestRuntimeRecoveryRejectsLiveAuxiliaryDirectory(t *testing.T) {
	for _, role := range []string{"wal", "raft"} {
		t.Run(role, func(t *testing.T) {
			roots := map[string]string{"data": filepath.Join(t.TempDir(), "data"), role: t.TempDir()}
			manifest := runtimeArchiveManifest{Format: 1, IngestMode: "wal", Roles: []string{"data", role}}
			var closeOwner func() error
			if role == "wal" {
				wal, err := storage.OpenIngestWAL(storage.DefaultIngestWALConfig(roots[role]), func(storage.IngestWALRecord) error { return nil })
				if err != nil {
					t.Fatal(err)
				}
				closeOwner = wal.Close
			} else {
				manifest.IngestMode, manifest.NodeID, manifest.ClusterID = "direct", 1, "recovery"
				db, err := bolt.Open(filepath.Join(roots[role], "raft.db"), 0600, nil)
				if err != nil {
					t.Fatal(err)
				}
				closeOwner = db.Close
			}
			defer closeOwner()
			archive := filepath.Join(t.TempDir(), "runtime.backup")
			if err := backupRuntime(t.Context(), archive, roots, manifest, 32<<20); err == nil {
				t.Error("backup accepted a live " + role + " directory under an independently owned data root")
			}
			if _, err := os.Stat(archive); !os.IsNotExist(err) {
				t.Errorf("failed backup published an archive: %v", err)
			}
			if err := closeOwner(); err != nil {
				t.Fatal(err)
			}
			archive = filepath.Join(t.TempDir(), "offline.backup")
			if err := backupRuntime(t.Context(), archive, roots, manifest, 32<<20); err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(archive)
			if err != nil {
				t.Fatal(err)
			}
			contents, err := inspectRuntimeArchive(t.Context(), bytes.NewReader(raw), roots, manifest, 32<<20)
			if err != nil {
				t.Fatal(err)
			}
			plan := runtimeRestorePlan{SHA256: hex.EncodeToString(raw[:sha256.Size]), Files: contents.Files}
			if err := writeRuntimeRestorePlan(filepath.Join(roots["data"], runtimeRestoreJournal), plan); err != nil {
				t.Fatal(err)
			}
			if role == "wal" {
				config := storage.DefaultIngestWALConfig(roots[role])
				wal, err := storage.OpenIngestWAL(config, func(storage.IngestWALRecord) error { return nil })
				if err != nil {
					t.Fatal(err)
				}
				defer wal.Close()
				if _, err := wal.Append(context.Background(), storage.IngestWALAccepted, []byte("acknowledged after backup")); err != nil {
					t.Fatal(err)
				}
				if err := restoreRuntime(t.Context(), archive, roots, manifest, 32<<20, storage.DiskSpacePolicy{}); err == nil {
					t.Error("resume replaced a live WAL")
				}
				if err := wal.Close(); err != nil {
					t.Fatal(err)
				}
				var recovered []storage.IngestWALRecord
				wal, err = storage.OpenIngestWAL(config, func(record storage.IngestWALRecord) error { recovered = append(recovered, record); return nil })
				if err != nil {
					t.Fatal(err)
				}
				defer wal.Close()
				if len(recovered) != 1 || string(recovered[0].Payload) != "acknowledged after backup" {
					t.Fatalf("resume lost a durable WAL acknowledgement: %+v", recovered)
				}
			} else {
				db, err := bolt.Open(filepath.Join(roots[role], "raft.db"), 0600, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				if err := db.Update(func(tx *bolt.Tx) error { _, err := tx.CreateBucket([]byte("committed-after-backup")); return err }); err != nil {
					t.Fatal(err)
				}
				if err := restoreRuntime(t.Context(), archive, roots, manifest, 32<<20, storage.DiskSpacePolicy{}); err == nil {
					t.Error("resume replaced a live Raft database")
				}
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				db, err = bolt.Open(filepath.Join(roots[role], "raft.db"), 0600, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				if err := db.View(func(tx *bolt.Tx) error {
					if tx.Bucket([]byte("committed-after-backup")) == nil {
						t.Error("resume lost committed Raft state")
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestRuntimeRecoveryRestoresPendingWALAndOperationalIdentity(t *testing.T) {
	ctx, cancelTest := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancelTest()
	data := filepath.Join(t.TempDir(), "data")
	walDir := filepath.Join(t.TempDir(), "wal")
	files, err := storage.OpenFileStore(data)
	if err != nil {
		t.Fatal(err)
	}
	if err := files.EnableLocalReceiptPacking(ctx, "graphdb"); err != nil {
		t.Fatal(err)
	}
	store := storage.NewTenantStoreWithOptions(files, "graphdb", storage.TenantStoreOptions{InstanceID: "recovery"})
	request := storage.IngestRequest{Source: "agent", CollectorID: "collector", BatchID: "committed", Cursor: "100", Items: []storage.IngestItem{{Entity: &graph.Entity{ID: "host:a", Kind: "host"}}}}
	first, err := store.Ingest(ctx, "tenant-a", request)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"hosts", ".hidden", ".tmp-hosts", ".runtime-restore-hosts"} {
		if _, err := store.SaveQuery(ctx, "tenant-a", storage.SavedQuery{Name: name, Request: query.Request{Op: "match", Kind: "host"}}); err != nil {
			t.Fatal(err)
		}
	}
	walConfig := storage.DefaultIngestServiceConfig(walDir)
	walConfig.OwnerID = "recovery"
	walConfig.FlushInterval = time.Hour
	walConfig.WAL.MaxBytes, walConfig.WAL.SegmentBytes = 32<<10, 16<<10
	walConfig.QueueMemoryBytes = 12 << 10
	walConfig.WAL.ControlReserveBytes = 16 << 10
	service, err := storage.OpenIngestService(store, walConfig)
	if err != nil {
		t.Fatal(err)
	}
	request.BatchID = "pending"
	request.Cursor = "101"
	request.Items[0].Entity = &graph.Entity{ID: "host:b", Kind: "host"}
	accepted, err := service.Accept(ctx, "tenant-a", request)
	if err != nil {
		t.Fatal(err)
	}
	// Completed traffic folds history while the original tenant stays pending.
	// The memory budget is deliberately smaller than WAL payload capacity.
	// Bounded groups preserve group publication while building the fixture.
	completed := make([]storage.IngestAcceptance, 0, 8)
	for i := range 32 {
		fill := storage.IngestRequest{Source: "agent", CollectorID: "collector", BatchID: fmt.Sprintf("fill-%d", i), FullSync: true, Items: []storage.IngestItem{{Entity: &graph.Entity{ID: fmt.Sprintf("host:fill-%d", i), Kind: "host"}}}}
		item, err := service.Accept(ctx, "checkpoint-fill", fill)
		if err != nil {
			t.Fatal(err)
		}
		completed = append(completed, item)
		if len(completed) == cap(completed) {
			for _, accepted := range completed {
				if _, err := service.Wait(ctx, accepted); err != nil {
					t.Fatal(err)
				}
			}
			completed = completed[:0]
		}
	}

	if info, err := os.Stat(filepath.Join(walDir, ".checkpoint")); err != nil || info.Size() == 0 {
		t.Fatalf("WAL history was not checkpointed before runtime backup: %v", err)
	}
	closing, cancel := context.WithCancel(ctx)
	cancel()
	_ = service.Close(closing)
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(t.TempDir(), "runtime.backup")
	manifest := runtimeArchiveManifest{Format: 1, IngestMode: "wal", Roles: []string{"data", "wal"}}
	if err := backupRuntime(t.Context(), archive, map[string]string{"data": data, "wal": walDir}, manifest, 32<<20); err != nil {
		t.Fatal(err)
	}
	// Older backups included the process lock as a regular WAL object.
	raw, err := os.ReadFile(archive)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := gzip.NewReader(bytes.NewReader(raw[sha256.Size:]))
	if err != nil {
		t.Fatal(err)
	}
	var legacy bytes.Buffer
	compressed := gzip.NewWriter(&legacy)
	w := tar.NewWriter(compressed)
	r := tar.NewReader(reader)
	for {
		header, err := r.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if header.Name == "wal/.lock" {
			continue
		}
		if err := w.WriteHeader(header); err != nil {
			t.Fatal(err)
		}
		if _, err := io.Copy(w, r); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.WriteHeader(&tar.Header{Name: "wal/.lock", Mode: 0600, Size: 0}); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(w.Close(), compressed.Close(), reader.Close()); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(legacy.Bytes())
	if err := os.WriteFile(archive, append(digest[:], legacy.Bytes()...), 0600); err != nil {
		t.Fatal(err)
	}
	target := map[string]string{"data": filepath.Join(t.TempDir(), "data"), "wal": filepath.Join(t.TempDir(), "wal")}
	if err := restoreRuntime(t.Context(), archive, target, manifest, 32<<20, storage.DiskSpacePolicy{}); err != nil {
		t.Fatal(err)
	}

	t.Run("interrupted restore", func(t *testing.T) {
		raw, err := os.ReadFile(archive)
		if err != nil {
			t.Fatal(err)
		}
		contents, err := inspectRuntimeArchive(t.Context(), bytes.NewReader(raw), target, manifest, 32<<20)
		if err != nil {
			t.Fatal(err)
		}
		partial := map[string]string{"data": filepath.Join(t.TempDir(), "data"), "wal": filepath.Join(t.TempDir(), "wal")}
		partial["wal"] = filepath.Join(partial["data"], "wal")
		for _, root := range partial {
			if err := os.MkdirAll(root, 0700); err != nil {
				t.Fatal(err)
			}
		}
		name := contents.Files[0]
		role, relative, _ := runtimeArchiveName(name, target)
		original, err := os.ReadFile(filepath.Join(target[role], relative))
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(partial[role], relative)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, original, 0600); err != nil {
			t.Fatal(err)
		}
		plan := runtimeRestorePlan{SHA256: hex.EncodeToString(raw[:sha256.Size]), Files: append(append([]string{}, contents.Files...), "wal/.lock")}
		journal, _ := json.Marshal(plan)
		stage := filepath.Join(partial["wal"], ".runtime-restore-"+plan.SHA256[:16])
		if err := os.MkdirAll(stage, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(stage, "unfinished"), []byte("staged"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(partial["data"], runtimeRestoreJournal), journal, 0600); err != nil {
			t.Fatal(err)
		}
		if files, err := storage.OpenFileStore(partial["data"]); err == nil {
			files.Close()
			t.Fatal("partial restore served data")
		}
		unexpected := filepath.Join(partial["data"], "operator-data")
		os.WriteFile(unexpected, []byte("keep"), 0600)
		if err := restoreRuntime(t.Context(), archive, partial, manifest, 32<<20, storage.DiskSpacePolicy{}); err == nil {
			t.Fatal("resume ignored unknown data")
		}
		if data, err := os.ReadFile(path); err != nil || !bytes.Equal(data, original) {
			t.Fatalf("failed resume deleted existing files: %v", err)
		}
		os.Remove(unexpected)
		lockInfo, err := os.Stat(filepath.Join(partial["wal"], ".lock"))
		if err != nil {
			t.Fatal(err)
		}
		if err := restoreRuntime(t.Context(), archive, partial, manifest, 32<<20, storage.DiskSpacePolicy{}); err != nil {
			t.Fatal(err)
		}
		afterLock, err := os.Stat(filepath.Join(partial["wal"], ".lock"))
		if err != nil || !os.SameFile(lockInfo, afterLock) {
			t.Fatalf("resume replaced process lock inode: %v", err)
		}
		if data, err := os.ReadFile(path); err != nil || !bytes.Equal(data, original) {
			t.Fatalf("resumed data differs: %v", err)
		}
	})
	restoredFiles, err := storage.OpenFileStore(target["data"])
	if err != nil {
		t.Fatal(err)
	}
	defer restoredFiles.Close()
	if err := restoredFiles.EnableLocalReceiptPacking(ctx, "graphdb"); err != nil {
		t.Fatal(err)
	}
	restored := storage.NewTenantStoreWithOptions(restoredFiles, "graphdb", storage.TenantStoreOptions{InstanceID: "recovery"})
	for _, name := range []string{"hosts", ".hidden", ".tmp-hosts", ".runtime-restore-hosts"} {
		if saved, err := restored.GetSavedQuery(ctx, "tenant-a", name); err != nil || saved.Request.Kind != "host" {
			t.Fatalf("saved query: %+v, %v", saved, err)
		}
	}
	walConfig.WAL.Dir = target["wal"]
	recovered, err := storage.OpenIngestService(restored, walConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close(context.Background())
	status, err := recovered.Status(ctx, "tenant-a", "agent", "collector", "pending")
	if err != nil || status.AcceptedLSN == 0 || !status.AcceptedAt.Equal(accepted.AcceptedAt) {
		t.Fatalf("pending identity: %+v, %v", status, err)
	}
	if err := recovered.FlushTenant(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	replayed, err := recovered.Accept(ctx, "tenant-a", request)
	if err != nil {
		t.Fatal(err)
	}
	if err := recovered.FlushTenant(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	result, err := recovered.Wait(ctx, replayed)
	if err != nil || result.Version != first.Version+1 {
		t.Fatalf("pending result: %+v, %v", result, err)
	}
	request.BatchID = "committed"
	request.Cursor = "100"
	request.Items[0].Entity = &graph.Entity{ID: "host:a", Kind: "host"}
	replayed, err = recovered.Accept(ctx, "tenant-a", request)
	if err != nil {
		t.Fatal(err)
	}
	if err := recovered.FlushTenant(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	result, err = recovered.Wait(ctx, replayed)
	if err != nil || result.Version != first.Version {
		t.Fatalf("committed replay: %+v, %v", result, err)
	}
	g, current, err := restored.Load(ctx, "tenant-a")
	if err != nil || current.Version != first.Version+1 || len(g.Snapshot().Entities) != 2 {
		t.Fatalf("restored graph: %+v, %v", current, err)
	}
	body, err := os.ReadFile(archive)
	if err != nil {
		t.Fatal(err)
	}
	body[len(body)-1] ^= 1
	corrupt := filepath.Join(t.TempDir(), "corrupt.backup")
	if err := os.WriteFile(corrupt, body, 0600); err != nil {
		t.Fatal(err)
	}
	fresh := map[string]string{"data": filepath.Join(t.TempDir(), "data"), "wal": filepath.Join(t.TempDir(), "wal")}
	if err := restoreRuntime(t.Context(), corrupt, fresh, manifest, 32<<20, storage.DiskSpacePolicy{}); err == nil {
		t.Fatal("corrupt archive restored")
	}
	if _, err := os.Stat(fresh["data"]); !os.IsNotExist(err) {
		t.Fatalf("corrupt archive changed target: %v", err)
	}
	if err := backupRuntime(t.Context(), filepath.Join(t.TempDir(), "live.backup"), target, manifest, 32<<20); err == nil {
		t.Fatal("live directory was archived")
	}
}

func TestNewHTTPServerSetsProductionTimeouts(t *testing.T) {
	cfg := config.Config{Addr: "127.0.0.1:0", Mode: "all"}
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	server := newHTTPServer(cfg, &httpapi.Server{Store: store, Mode: cfg.Mode})

	if server.ReadHeaderTimeout != 5*time.Second {
		t.Fatalf("ReadHeaderTimeout = %s, want 5s", server.ReadHeaderTimeout)
	}
	if server.ReadTimeout != time.Minute {
		t.Fatalf("ReadTimeout = %s, want 1m", server.ReadTimeout)
	}
	if server.WriteTimeout != 10*time.Minute {
		t.Fatalf("WriteTimeout = %s, want 10m", server.WriteTimeout)
	}
	if server.IdleTimeout != 2*time.Minute {
		t.Fatalf("IdleTimeout = %s, want 2m", server.IdleTimeout)
	}
	if server.Handler == nil {
		t.Fatal("Handler is nil")
	}
}

func TestRunHTTPServerStopsOnContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	server := &http.Server{Addr: "127.0.0.1:0", Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})}
	if err := runHTTPServer(ctx, server, time.Second); err != nil {
		t.Fatalf("runHTTPServer err = %v, want nil graceful shutdown", err)
	}
}

func TestRunHTTPServerCancelsRequestsAfterGracePeriod(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	address := make(chan string, 1)
	entered, ended := make(chan struct{}), make(chan struct{})
	server := &http.Server{Addr: "127.0.0.1:0",
		BaseContext: func(listener net.Listener) context.Context {
			address <- listener.Addr().String()
			return context.Background()
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(entered)
			<-r.Context().Done()
			close(ended)
		}),
	}
	defer server.Close()
	done := make(chan error, 1)
	go func() { done <- runHTTPServer(ctx, server, 30*time.Millisecond) }()
	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		response, err := http.Get("http://" + <-address)
		if err == nil {
			response.Body.Close()
		}
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("request did not reach server")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown did not report expired grace period: %v", err)
	}
	select {
	case <-ended:
	case <-time.After(time.Second):
		t.Fatal("request context survived shutdown")
	}
	<-clientDone
}

func TestNewSeparateHTTPServersUseExpectedHandlers(t *testing.T) {
	cfg := config.Config{
		Addr:         "127.0.0.1:0",
		AdminAddr:    "127.0.0.1:0",
		PprofEnabled: true,
		Mode:         "all",
	}
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	api := &httpapi.Server{Store: store, Mode: cfg.Mode}

	data := newDataHTTPServer(cfg, api)
	metrics := httptestResponse(data.Handler, http.MethodGet, "/v1/metrics")
	if metrics.Code != http.StatusNotFound {
		t.Fatalf("data metrics status=%d, want 404", metrics.Code)
	}

	admin := newAdminHTTPServer(cfg, api)
	pprof := httptestResponse(admin.Handler, http.MethodGet, "/debug/pprof/")
	if pprof.Code != http.StatusOK {
		t.Fatalf("admin pprof status=%d, want 200", pprof.Code)
	}
}

func TestNewCombinedHTTPServerSupportsOptInPprof(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		cfg := config.Config{Addr: ":8080", Mode: "all", PprofEnabled: enabled}
		api := &httpapi.Server{Mode: "all"}
		server := newHTTPServer(cfg, api)
		response := httptestResponse(server.Handler, http.MethodGet, "/debug/pprof/")
		want := http.StatusNotFound
		if enabled {
			want = http.StatusOK
		}
		if response.Code != want {
			t.Fatalf("pprof enabled=%v status=%d want=%d", enabled, response.Code, want)
		}
	}
}

func TestStartAndWaitTaskReturnsTerminalState(t *testing.T) {
	store := storage.NewTenantStore(storage.NewMemoryStore(), "test")
	if _, err := store.InitTenant(context.Background(), "tenant-a"); err != nil {
		t.Fatalf("init tenant: %v", err)
	}
	task, err := startAndWaitTask(
		context.Background(),
		store,
		"tenant-a",
		storage.TaskTypeExportSnapshot,
		nil,
	)
	if err != nil {
		t.Fatalf("start and wait task: %v", err)
	}
	if task.Status != storage.TaskStatusSucceeded || task.ResultKey == "" {
		t.Fatalf("terminal task = %#v", task)
	}
}

func httptestResponse(handler http.Handler, method, path string) *httptest.ResponseRecorder {
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(method, path, nil))
	return response
}

func TestRaftRuntimeRestoreRequiresIsolatedClusterAcknowledgement(t *testing.T) {
	cfg := config.Config{}
	cfg.Raft.Enabled = true
	err := runRuntimeRecovery(t.Context(), []string{"runtime-restore", filepath.Join(t.TempDir(), "archive")}, cfg)
	if err == nil || !strings.Contains(err.Error(), "--isolated-cluster-recovery") {
		t.Fatalf("unacknowledged Raft rollback: %v", err)
	}
}
