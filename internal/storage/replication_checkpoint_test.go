package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
)

func TestReplicationApplicationCrashRecovery(t *testing.T) {
	// Old and new keys cross the prepared journal's 4096-object batch boundary.
	const preparedObjects = 2050
	if root := os.Getenv("GRAPHDB_TEST_REPLICA_CRASH_ROOT"); root != "" {
		files, err := OpenFileStore(root)
		if err != nil {
			t.Fatal(err)
		}
		if err := files.RequireReplicatedWrites(); err != nil {
			t.Fatal(err)
		}
		stage := os.Getenv("GRAPHDB_TEST_REPLICA_CRASH_STAGE")
		retained := strings.HasPrefix(stage, "retained")
		reused := stage == "reused" || retained
		applyCtx := context.Background()
		if retained {
			applyCtx = WithCheckpointInReplicationJournal(applyCtx)
		}
		if reused {
			_, err := files.ApplyReplicated(applyCtx, 2, "initial", time.Unix(1, 0), func(ctx context.Context) ([]byte, error) {
				if err := files.Put(ctx, "graphdb/new-data", []byte("old data")); err != nil {
					return nil, err
				}
				if err := files.Delete(ctx, "graphdb/new-data"); err != nil {
					return nil, err
				}
				if retained {
					if err := files.SetReplicationIngestQueue(ctx, &ReplicationIngestQueue{Count: 1, Keys: []string{"pending"}}); err != nil {
						return nil, err
					}
				}
				return []byte("old-response"), files.Put(ctx, "graphdb/manifest", []byte("old-version"))
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(filepath.Join(root, replicationDirectory, "pending.db")); err != nil {
				t.Fatalf("expected a reusable committed journal: %v", err)
			}
			if retained {
				if checkpoint, err := NewFileStore(root).ReplicationCheckpoint(); err != nil || checkpoint.Index != 1 {
					t.Fatalf("retained checkpoint should leave the JSON file at index 1: %+v, %v", checkpoint, err)
				}
				if stage == "retained_committed" {
					os.Exit(0)
				}
			}
		}
		index := uint64(2)
		if reused {
			index = 3
		}
		_, err = files.ApplyReplicated(applyCtx, index, "crashing-command", time.Unix(1, 0), func(ctx context.Context) ([]byte, error) {
			if stage == "empty" {
				os.Exit(0)
			}
			if reused {
				if stage != "retained_partial" {
					if err := files.JournalReplicatedObjects(ctx, []string{"graphdb/manifest", "graphdb/new-data"}); err != nil {
						return nil, err
					}
				}
				for key, data := range map[string]string{"graphdb/manifest": "interrupted", "graphdb/new-data": "first persisted"} {
					if err := files.Put(ctx, key, []byte(data)); err != nil {
						return nil, err
					}
				}
				os.Exit(0)
			}
			if stage == "concurrent" {
				jobs := make([]func() error, 8)
				for worker := range jobs {
					jobs[worker] = func() error {
						old := fmt.Sprintf("graphdb/concurrent/old/%d", worker)
						fresh := fmt.Sprintf("graphdb/concurrent/new/%d", worker)
						if err := files.Put(ctx, old, []byte("updated")); err != nil {
							return err
						}
						if err := files.Put(ctx, fresh, []byte("new")); err != nil {
							return err
						}
						return files.Put(ctx, old, []byte("updated-again"))
					}
				}
				if err := runIngestMetadataJobs(jobs); err != nil {
					return nil, err
				}
				os.Exit(0)
			}
			if stage == "prepared" {
				var keys []string
				for object := range preparedObjects {
					keys = append(keys, fmt.Sprintf("graphdb/prepared/old/%d", object), fmt.Sprintf("graphdb/prepared/new/%d", object))
				}
				if err := files.journalObjects(ctx, keys); err != nil {
					return nil, err
				}
				for object := range preparedObjects {
					if object >= 65 && object < preparedObjects-2 {
						continue
					}
					old := fmt.Sprintf("graphdb/prepared/old/%d", object)
					if err := files.Delete(ctx, old); err != nil {
						return nil, err
					}
					if err := files.PutReplicatedObject(ctx, old, []byte("replaced")); err != nil {
						return nil, err
					}
					if err := files.PutReplicatedObject(ctx, fmt.Sprintf("graphdb/prepared/new/%d", object), []byte("new")); err != nil {
						return nil, err
					}
				}
				os.Exit(0)
			}
			if err := files.Put(ctx, "graphdb/manifest", []byte("new-version")); err != nil {
				return nil, err
			}
			if err := files.Put(ctx, "graphdb/new-data", []byte("new")); err != nil {
				return nil, err
			}
			if err := files.Put(ctx, "graphdb/new/child/data", []byte("new")); err != nil {
				return nil, err
			}
			if err := files.Delete(ctx, "graphdb/manifest"); err != nil {
				return nil, err
			}
			if err := files.Put(ctx, "graphdb/manifest", []byte("newer-version")); err != nil {
				return nil, err
			}
			if err := files.Delete(ctx, "graphdb/new-data"); err != nil {
				return nil, err
			}
			if err := files.Put(ctx, "graphdb/new-data", []byte("recreated")); err != nil {
				return nil, err
			}
			os.Exit(0)
			return nil, nil
		})
		t.Fatal(err)
	}
	for _, stage := range []string{"empty", "partial", "concurrent", "prepared", "reused", "retained_committed", "retained_partial", "retained_prepared"} {
		t.Run(stage, func(t *testing.T) {
			root := t.TempDir()
			files, err := OpenFileStore(root)
			if err != nil {
				t.Fatal(err)
			}
			if err := files.RequireReplicatedWrites(); err != nil {
				t.Fatal(err)
			}
			_, err = files.ApplyReplicated(context.Background(), 1, "initial", time.Unix(1, 0), func(ctx context.Context) ([]byte, error) {
				if stage == "prepared" {
					keys := make([]string, preparedObjects)
					for object := range keys {
						keys[object] = fmt.Sprintf("graphdb/prepared/old/%d", object)
					}
					if err := files.journalObjects(ctx, keys); err != nil {
						return nil, err
					}
					for object := range preparedObjects {
						if err := files.Put(ctx, fmt.Sprintf("graphdb/prepared/old/%d", object), []byte("old")); err != nil {
							return nil, err
						}
					}
				}
				if stage == "concurrent" {
					for worker := range 8 {
						if err := files.Put(ctx, fmt.Sprintf("graphdb/concurrent/old/%d", worker), []byte("old")); err != nil {
							return nil, err
						}
					}
				}
				return []byte("old-response"), files.Put(ctx, "graphdb/manifest", []byte("old-version"))
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := files.Close(); err != nil {
				t.Fatal(err)
			}
			command := exec.Command(os.Args[0], "-test.run=^TestReplicationApplicationCrashRecovery$")
			command.Env = append(os.Environ(), "GRAPHDB_TEST_REPLICA_CRASH_ROOT="+root, "GRAPHDB_TEST_REPLICA_CRASH_STAGE="+stage)
			if output, err := command.CombinedOutput(); err != nil {
				t.Fatalf("crash helper: %v: %s", err, output)
			}
			files, err = OpenFileStore(root)
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			if err := files.RequireReplicatedWrites(); err != nil {
				t.Fatal(err)
			}
			data, err := files.Get(context.Background(), "graphdb/manifest")
			if err != nil || string(data) != "old-version" {
				t.Fatalf("partial publication was not rolled back: %q, %v", data, err)
			}
			for _, key := range []string{"graphdb/new-data", "graphdb/new/child/data"} {
				if _, err := files.Get(context.Background(), key); !errors.Is(err, ErrNotFound) {
					t.Fatalf("uncommitted file %q survived: %v", key, err)
				}
			}
			if stage == "concurrent" {
				for worker := range 8 {
					data, err := files.Get(context.Background(), fmt.Sprintf("graphdb/concurrent/old/%d", worker))
					if err != nil || string(data) != "old" {
						t.Fatalf("concurrent before-image was not restored: %q, %v", data, err)
					}
					if _, err := files.Get(context.Background(), fmt.Sprintf("graphdb/concurrent/new/%d", worker)); !errors.Is(err, ErrNotFound) {
						t.Fatalf("concurrent new object survived interrupted application: %v", err)
					}
				}
			}
			if stage == "prepared" {
				for object := range preparedObjects {
					data, err := files.Get(context.Background(), fmt.Sprintf("graphdb/prepared/old/%d", object))
					if err != nil || string(data) != "old" {
						t.Fatalf("prepared before-image was not restored: %q, %v", data, err)
					}
					if _, err := files.Get(context.Background(), fmt.Sprintf("graphdb/prepared/new/%d", object)); !errors.Is(err, ErrNotFound) {
						t.Fatalf("prepared new object survived interrupted publication: %v", err)
					}
				}
			}
			checkpoint, err := files.ReplicationCheckpoint()
			previous := uint64(1)
			retained := strings.HasPrefix(stage, "retained")
			if stage == "reused" || retained {
				previous = 2
			}
			if err != nil || checkpoint.Index != previous {
				t.Fatalf("applied position advanced across crash: %+v, %v", checkpoint, err)
			}
			if retained && (checkpoint.IngestQueue == nil || checkpoint.IngestQueue.Count != 1 ||
				len(checkpoint.IngestQueue.Keys) != 1 || checkpoint.IngestQueue.Keys[0] != "pending" || string(checkpoint.Response) != "old-response") {
				t.Fatalf("recovered retained checkpoint lost response or queue hint: %+v", checkpoint)
			}
			if _, err := files.ApplyReplicated(context.Background(), previous, "duplicate", time.Unix(2, 0), func(context.Context) ([]byte, error) {
				t.Fatal("durable application ran again after crash")
				return nil, nil
			}); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 2; i++ {
				_, err = files.ApplyReplicated(context.Background(), previous+1, "replay", time.Unix(2, 0), func(ctx context.Context) ([]byte, error) {
					if err := files.Delete(ctx, "graphdb/manifest"); err != nil {
						return nil, err
					}
					for _, key := range []string{"graphdb/manifest", "graphdb/pages/a", "graphdb/commits/b"} {
						if err := files.Put(ctx, key, []byte("committed")); err != nil {
							return nil, err
						}
					}
					return []byte("new-response"), nil
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			checkpoint, err = files.ReplicationCheckpoint()
			if err != nil || checkpoint.Index != previous+1 || string(checkpoint.Response) != "new-response" {
				t.Fatalf("replay checkpoint mismatch: %+v, %v", checkpoint, err)
			}
			if err := files.Close(); err != nil {
				t.Fatal(err)
			}
			files, err = OpenFileStore(root)
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			for _, key := range []string{"graphdb/manifest", "graphdb/pages/a", "graphdb/commits/b"} {
				data, err := files.Get(context.Background(), key)
				if err != nil || string(data) != "committed" {
					t.Fatalf("checkpointed object %q did not survive reopen: %q, %v", key, data, err)
				}
			}
		})
	}
}

func TestReplicationApplicationDirectorySyncFailure(t *testing.T) {
	root := t.TempDir()
	files, err := OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	const existing = "graphdb/state/retained"
	if _, err := files.ApplyReplicated(context.Background(), 1, "before", time.Unix(1, 0), func(ctx context.Context) ([]byte, error) {
		return nil, files.Put(ctx, existing, []byte("before"))
	}); err != nil {
		t.Fatal(err)
	}
	keys := []string{existing}
	for i := range 12 {
		keys = append(keys, fmt.Sprintf("graphdb/pages/%02d/page", i))
	}
	_, err = files.ApplyReplicated(context.Background(), 2, "directory-failure", time.Unix(2, 0), func(ctx context.Context) ([]byte, error) {
		if err := files.JournalReplicatedObjects(ctx, keys); err != nil {
			return nil, err
		}
		for _, key := range keys {
			if err := files.PutReplicatedObject(ctx, key, []byte("new")); err != nil {
				return nil, err
			}
		}
		// Simulate a directory disappearing before the publication barrier.
		return []byte("response"), os.RemoveAll(filepath.Join(root, "graphdb", "pages", "04"))
	})
	if err == nil {
		t.Fatal("failed publication directory sync was checkpointed")
	}
	checkpoint, err := files.ReplicationCheckpoint()
	if err != nil || checkpoint.Index != 1 {
		t.Fatalf("failed directory sync advanced checkpoint: %+v, %v", checkpoint, err)
	}
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	files, err = OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	data, err := files.Get(context.Background(), existing)
	if err != nil || string(data) != "before" {
		t.Fatalf("rollback did not restore the prior object: %q, %v", data, err)
	}
	for _, key := range keys[1:] {
		if _, err := files.Get(context.Background(), key); !errors.Is(err, ErrNotFound) {
			t.Fatalf("failed publication left %q: %v", key, err)
		}
	}
}

func TestReplicationApplicationReclaimsPagesAfterCheckpoint(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	files, err := OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	const page, state = "graphdb/pages/unreachable", "graphdb/partition/state"
	at := time.Unix(1, 0)
	if _, err := files.ApplyReplicated(ctx, 1, "initial", at, func(ctx context.Context) ([]byte, error) {
		return nil, files.Put(ctx, page, []byte("historical page"))
	}); err != nil {
		t.Fatal(err)
	}
	apply := func(ctx context.Context, fail bool) ([]byte, error) {
		if err := files.DeferReplicatedPageReclaim(ctx, []string{page}); err != nil {
			return nil, err
		}
		if _, err := files.Get(ctx, page); err != nil {
			return nil, fmt.Errorf("page disappeared during application: %w", err)
		}
		if err := files.PutReplicatedObject(ctx, state, []byte("advanced sweep")); err != nil {
			return nil, err
		}
		if fail {
			return nil, os.RemoveAll(filepath.Join(root, "graphdb", "partition"))
		}
		return nil, nil
	}
	_, err = files.ApplyReplicated(ctx, 2, "sweep", at, func(ctx context.Context) ([]byte, error) {
		return apply(ctx, true)
	})
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected checkpoint barrier failure: %v", err)
	}
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	files, err = OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	checkpoint, err := files.ReplicationCheckpoint()
	if err != nil || checkpoint.Index != 1 {
		t.Fatalf("failed sweep advanced checkpoint: %+v, %v", checkpoint, err)
	}
	if _, err := files.ApplyReplicated(ctx, 2, "sweep", at, func(ctx context.Context) ([]byte, error) {
		return apply(ctx, false)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := files.Get(ctx, page); !errors.Is(err, ErrNotFound) {
		t.Fatalf("durable sweep left the historical page: %v", err)
	}
	if data, err := files.Get(ctx, state); err != nil || string(data) != "advanced sweep" {
		t.Fatalf("durable sweep state: %q, %v", data, err)
	}
}

func TestReplicationRetriesInterruptedLocalPageReclaimBeforeReuse(t *testing.T) {
	t.Run("materialized", func(t *testing.T) { testInterruptedLocalPageReclaimBeforeReuse(t, false) })
	t.Run("retained", func(t *testing.T) { testInterruptedLocalPageReclaimBeforeReuse(t, true) })
}

func testInterruptedLocalPageReclaimBeforeReuse(t *testing.T, retained bool) {
	t.Helper()
	root := t.TempDir()
	open := func() *FileStore {
		t.Helper()
		f, err := OpenFileStore(root)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		return f
	}
	ctx, at := t.Context(), time.Unix(1, 0)
	if retained {
		ctx = WithCheckpointInReplicationJournal(ctx)
	}
	files := open()
	const page = "graphdb/pages/immutable"
	if _, err := files.ApplyReplicated(ctx, 1, "seed", at, func(ctx context.Context) ([]byte, error) {
		return nil, files.Put(ctx, page, []byte("same content"))
	}); err != nil {
		t.Fatal(err)
	}

	// Make just the local unlink fail after the journal's commit marker.
	name := filepath.Join(root, page)
	if err := os.Rename(name, name+".saved"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(name, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(name, "busy"), []byte("occupied"), 0600); err != nil {
		t.Fatal(err)
	}
	_, err := files.ApplyReplicated(ctx, 2, "sweep", at, func(ctx context.Context) ([]byte, error) {
		return []byte("swept"), files.DeferReplicatedPageReclaim(ctx, []string{page})
	})
	if err == nil {
		t.Fatal("sweep acknowledged an incomplete local reclaim")
	}
	if cp, err := files.ReplicationCheckpoint(); err != nil || cp.Index != 1 {
		t.Fatalf("checkpoint before local reclaim: %d %v", cp.Index, err)
	}
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	if f, err := OpenFileStore(root); err == nil {
		f.Close()
		t.Fatal("reopened with an unfinished local reclaim")
	}
	if err := os.Remove(filepath.Join(name, "busy")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(name); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(name+".saved", name); err != nil {
		t.Fatal(err)
	}
	files = open()
	if _, err := files.Get(ctx, page); !errors.Is(err, ErrNotFound) {
		t.Fatalf("recovery left an unreachable page: %v", err)
	}
	if cp, err := files.ReplicationCheckpoint(); err != nil || cp.Index != 2 || string(cp.Response) != "swept" {
		t.Fatalf("recovered sweep: %+v %v", cp, err)
	}
	if _, err := files.ApplyReplicated(ctx, 3, "reuse-page", at, func(ctx context.Context) ([]byte, error) {
		return nil, files.Put(ctx, page, []byte("same content"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	if data, err := open().Get(ctx, page); err != nil || string(data) != "same content" {
		t.Fatalf("later publication lost the reused page: %q %v", data, err)
	}
}

func TestReplicationRecoversDurableMarkerAcrossCheckpointPublication(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	open := func() *FileStore {
		t.Helper()
		files, err := OpenFileStore(root)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { files.Close() })
		return files
	}
	files := open()
	dir := filepath.Join(root, replicationDirectory)
	checkpoint := filepath.Join(dir, "checkpoint.json")
	pending := filepath.Join(dir, "pending.db")
	now := time.Unix(1, 0)
	if _, err := files.ApplyReplicated(ctx, 1, "first", now, func(ctx context.Context) ([]byte, error) {
		if err := files.PutReplicatedObject(ctx, "graphdb/pages/a", []byte("published")); err != nil {
			return nil, err
		}
		// The journal can commit, but the checkpoint rename will fail.
		return []byte("first-result"), os.Mkdir(checkpoint, 0o755)
	}); err == nil {
		t.Fatal("checkpoint publication failure was acknowledged")
	}
	if _, err := files.Get(ctx, "graphdb/pages/a"); err == nil {
		t.Fatal("replica served reads after checkpoint publication failed")
	}
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	marker, err := os.ReadFile(pending)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(checkpoint); err != nil {
		t.Fatal(err)
	}
	for _, resurrect := range []bool{false, true} {
		if resurrect {
			// Model a crash that retained an already unlinked journal name.
			if err := os.WriteFile(pending, marker, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		files = open()
		data, err := files.Get(ctx, "graphdb/pages/a")
		if err != nil || string(data) != "published" {
			t.Fatalf("committed object after reopen: %q %v", data, err)
		}
		replay, err := files.ApplyReplicated(ctx, 1, "first", now, func(context.Context) ([]byte, error) {
			t.Fatal("replayed a committed application")
			return nil, nil
		})
		if err != nil || string(replay) != "first-result" {
			t.Fatalf("committed result after reopen: %q %v", replay, err)
		}
		if err := files.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestReplicationApplicationFileSyncFailure(t *testing.T) {
	root := t.TempDir()
	files, err := OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	ctx := context.Background()
	if _, err := files.ApplyReplicated(ctx, 1, "initial", time.Unix(1, 0), func(ctx context.Context) ([]byte, error) {
		return nil, files.Put(ctx, "graphdb/manifest", []byte("old"))
	}); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, []byte("outside"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = files.ApplyReplicated(ctx, 2, "file-failure", time.Unix(2, 0), func(ctx context.Context) ([]byte, error) {
		if err := files.Put(ctx, "graphdb/manifest", []byte("new")); err != nil {
			return nil, err
		}
		if err := files.Put(ctx, "graphdb/new-data", []byte("new")); err != nil {
			return nil, err
		}
		path := filepath.Join(root, "graphdb", "manifest")
		if err := os.Remove(path); err != nil {
			return nil, err
		}
		// The final data barrier must reject a replaced leaf before checkpointing.
		return []byte("response"), os.Symlink(outside, path)
	})
	if err == nil {
		t.Fatal("failed final object sync was checkpointed")
	}
	checkpoint, err := files.ReplicationCheckpoint()
	if err != nil || checkpoint.Index != 1 {
		t.Fatalf("failed file sync advanced checkpoint: %+v, %v", checkpoint, err)
	}
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	files, err = OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	data, err := files.Get(ctx, "graphdb/manifest")
	if err != nil || string(data) != "old" {
		t.Fatalf("failed final object sync was not rolled back: %q, %v", data, err)
	}
	if _, err := files.Get(ctx, "graphdb/new-data"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("new object survived a failed final barrier: %v", err)
	}
	data, err = os.ReadFile(outside)
	if err != nil || string(data) != "outside" {
		t.Fatalf("replaced leaf modified an outside file: %q, %v", data, err)
	}
}

func TestReplicationApplicationDirectoryReplacement(t *testing.T) {
	root := t.TempDir()
	files, err := OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	if err := files.RequireReplicatedWrites(); err != nil {
		t.Fatal(err)
	}
	const target = "graphdb/tenants/a"
	_, err = files.ApplyReplicated(context.Background(), 1, "initial", time.Unix(1, 0), func(ctx context.Context) ([]byte, error) {
		if err := files.Put(ctx, target+"/old-only/object", []byte("old")); err != nil {
			return nil, err
		}
		return nil, files.Put(ctx, target+"/kept/object", []byte("old"))
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = files.ApplyReplicated(context.Background(), 2, "replacement", time.Unix(2, 0), func(ctx context.Context) ([]byte, error) {
		for _, key := range []string{target + "/old-only/object", target + "/kept/object"} {
			if err := files.Put(ctx, key, []byte("updated")); err != nil {
				return nil, err
			}
		}
		dir, err := files.newRestoreDirectory()
		if err != nil {
			return nil, err
		}
		stage := NewFileStore(filepath.Join(dir, "build"))
		if err := stage.Put(ctx, target+"/manifest", []byte("replacement")); err != nil {
			return nil, err
		}
		if err := os.Link(filepath.Join(root, target, "kept", "object"), filepath.Join(dir, "build", target, "kept-copy")); err != nil {
			return nil, err
		}
		return nil, files.publishRestoreDirectory(ctx, dir, target)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := files.Close(); err != nil {
		t.Fatal(err)
	}
	files, err = OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	data, err := files.Get(context.Background(), target+"/manifest")
	if err != nil || string(data) != "replacement" {
		t.Fatalf("replacement did not survive reopen: %q, %v", data, err)
	}
	if _, err := files.Get(context.Background(), target+"/old-only/object"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("replaced object survived: %v", err)
	}
	data, err = files.Get(context.Background(), target+"/kept-copy")
	if err != nil || string(data) != "updated" {
		t.Fatalf("updated hard-linked object did not survive replacement: %q, %v", data, err)
	}
}

func TestReplicationApplicationDoesNotCheckpointHiddenIOFailure(t *testing.T) {
	for _, operation := range []string{"put", "get", "get_with_meta", "head", "list", "list_page", "open_reader", "read_at", "seek", "read_admission", "cached_read", "migration_validation"} {
		t.Run(operation, func(t *testing.T) {
			files, err := OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			if err := files.RequireReplicatedWrites(); err != nil {
				t.Fatal(err)
			}
			_, err = files.ApplyReplicated(context.Background(), 1, "io-failure", time.Unix(1, 0), func(ctx context.Context) ([]byte, error) {
				if err := files.Put(ctx, "graphdb/original", []byte("partial")); err != nil {
					return nil, err
				}
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				switch operation {
				case "put":
					_ = files.Put(canceled, "graphdb/next", []byte("never-written"))
				case "migration_validation":
					_ = ValidateTenantMigrationSource(canceled, NewTenantStore(files, "graphdb"), "tenant-a", nil)
				case "get":
					_, _ = files.Get(canceled, "graphdb/original")
				case "get_with_meta":
					_, _, _ = files.GetWithMeta(canceled, "graphdb/original")
				case "head":
					_, _ = files.Head(canceled, "graphdb/original")
				case "list":
					_, _ = files.List(canceled, "graphdb/")
				case "list_page":
					_, _, _ = files.ListPage(canceled, "graphdb/", "", 1)
				case "open_reader":
					_, _ = files.OpenReader(canceled, "graphdb/original")
				case "read_at", "seek":
					readerCtx, cancelReader := context.WithCancel(ctx)
					defer cancelReader()
					reader, err := files.OpenReader(readerCtx, "graphdb/original")
					if err != nil {
						return nil, err
					}
					defer reader.Close()
					cancelReader()
					if operation == "read_at" {
						_, _ = reader.ReadAt(make([]byte, 1), 0)
					} else {
						_, _ = reader.Seek(0, 0)
					}
				case "read_admission":
					protected := NewReadProtectedObjectStore(files, ReadProtectionConfig{MaxConcurrent: 1})
					release, err := protected.acquireRead(ctx)
					if err != nil {
						return nil, err
					}
					defer release()
					_, _ = NewMeteredObjectStore(protected, nil, nil).Get(canceled, "graphdb/original")
				case "cached_read":
					cache := NewWriterObjectCache(files, WriterObjectCacheConfig{})
					if _, err := cache.Get(ctx, "graphdb/original"); err != nil {
						return nil, err
					}
					_, _ = cache.Get(canceled, "graphdb/original")
				}
				return []byte("handler-translated-error"), nil
			})
			if err == nil {
				t.Fatal("translated filesystem failure was checkpointed")
			}
			checkpoint, err := files.ReplicationCheckpoint()
			if err != nil || checkpoint.Index != 0 {
				t.Fatalf("failed I/O advanced checkpoint: %+v, %v", checkpoint, err)
			}
			if _, err := files.Get(context.Background(), "graphdb/original"); !errors.Is(err, ErrNotFound) {
				t.Fatalf("failed transaction retained partial data: %v", err)
			}
		})
	}
}

func TestReplicationMigrationValidationDistinguishesMissingInputFromLocalLoss(t *testing.T) {
	for _, missing := range []string{"commit", "metadata"} {
		for _, localLoss := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/local_loss_%v", missing, localLoss), func(t *testing.T) {
				ctx := context.Background()
				inputFiles := NewFileStore(t.TempDir())
				source := NewTenantStore(inputFiles, "input")
				if _, err := source.CreateTenant(ctx, "tenant-a", TenantCreateOptions{}); err != nil {
					t.Fatal(err)
				}
				manifest, err := source.Commit(ctx, "tenant-a", graph.Mutations{UpsertEntities: []graph.Entity{{ID: "host:input", Kind: "host"}}}, CommitOptions{})
				if err != nil {
					t.Fatal(err)
				}
				listed, err := inputFiles.List(ctx, "input/tenants/tenant-a/")
				if err != nil {
					t.Fatal(err)
				}
				declared := make(map[string]bool)
				for _, item := range listed {
					declared[item.Key] = true
				}
				missingKey := manifest.CommitKeys[0]
				if missing == "metadata" {
					missingKey = source.tenantMetadataKey("tenant-a")
				}
				if !localLoss {
					delete(declared, missingKey)
				}
				if err := inputFiles.Delete(ctx, missingKey); err != nil {
					t.Fatal(err)
				}
				files, err := OpenFileStore(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				defer files.Close()
				_, applyErr := files.ApplyReplicated(ctx, 1, "migration-validation", time.Unix(1, 0), func(ctx context.Context) ([]byte, error) {
					if err := ValidateTenantMigrationSource(ctx, source, "tenant-a", declared); err == nil {
						return nil, errors.New("missing input was accepted")
					}
					return []byte("409 rejected input"), nil
				})
				checkpoint, err := files.ReplicationCheckpoint()
				if err != nil {
					t.Fatal(err)
				}
				if localLoss {
					if applyErr == nil || checkpoint.Index != 0 {
						t.Fatalf("local loss consumed application: error=%v checkpoint=%d", applyErr, checkpoint.Index)
					}
				} else if applyErr != nil || checkpoint.Index != 1 {
					t.Fatalf("invalid declared input stopped application: error=%v checkpoint=%d", applyErr, checkpoint.Index)
				}
			})
		}
	}
}

func TestReplicationReaderEOFDoesNotAbortPublication(t *testing.T) {
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	_, err = files.ApplyReplicated(context.Background(), 1, "read-to-end", time.Unix(1, 0), func(ctx context.Context) ([]byte, error) {
		if err := files.Put(ctx, "graphdb/source", []byte("source")); err != nil {
			return nil, err
		}
		reader, err := files.OpenReader(ctx, "graphdb/source")
		if err != nil {
			return nil, err
		}
		defer reader.Close()
		data := make([]byte, 16)
		n, err := reader.ReadAt(data, 0)
		if err != io.EOF {
			return nil, fmt.Errorf("expected EOF, got %v", err)
		}
		return nil, files.Put(ctx, "graphdb/copy", data[:n])
	})
	if err != nil {
		t.Fatal(err)
	}
	checkpoint, err := files.ReplicationCheckpoint()
	if err != nil || checkpoint.Index != 1 {
		t.Fatalf("EOF prevented publication: index=%d error=%v", checkpoint.Index, err)
	}
	data, err := files.Get(context.Background(), "graphdb/copy")
	if err != nil || string(data) != "source" {
		t.Fatalf("copy was not published: %q, %v", data, err)
	}
}

func TestReplicationSnapshotValidatesArchiveBeforePublication(t *testing.T) {
	ctx := context.Background()
	dotKeys := []string{".namespace/queries/.hidden.parquet", "graphdb/queries/.tmp-hosts.parquet", "graphdb/indexes/.tmp-kind/data.parquet", "graphdb/queries/.runtime-restore-hosts.parquet"}
	source, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	_, err = source.ApplyReplicated(ctx, 2, "source", time.Unix(2, 0), func(ctx context.Context) ([]byte, error) {
		for _, key := range dotKeys {
			if err := source.Put(ctx, key, []byte("saved")); err != nil {
				return nil, err
			}
		}
		return nil, source.Put(ctx, "graphdb/data", bytes.Repeat([]byte("payload"), 16384))
	})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := source.ReplicationSnapshot(ctx, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	target, err := OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	_, err = target.ApplyReplicated(ctx, 1, "target", time.Unix(1, 0), func(ctx context.Context) ([]byte, error) {
		if err := target.Put(ctx, "graphdb/data", []byte("previous")); err != nil {
			return nil, err
		}
		return nil, target.Put(ctx, "graphdb/old", []byte("old"))
	})
	if err != nil {
		t.Fatal(err)
	}
	invalid := bytes.Clone(snapshot)
	invalid[len(invalid)-1] ^= 1
	sum := sha256.Sum256(invalid[32:])
	copy(invalid[:32], sum[:])
	if err := target.InstallReplicationSnapshot(ctx, 2, invalid, 1<<20); err == nil {
		t.Fatal("archive with a corrupt gzip trailer was installed")
	}
	badDigest := bytes.Clone(snapshot)
	badDigest[0] ^= 1
	if err := target.InstallReplicationSnapshot(ctx, 2, badDigest, 1<<20); err == nil {
		t.Fatal("archive with a mismatched digest was installed")
	}
	if data, err := target.Get(ctx, "graphdb/old"); err != nil || string(data) != "old" {
		t.Fatalf("rejected snapshot changed live data: %q, %v", data, err)
	}
	installCtx, cancel := context.WithCancel(ctx)
	removeListener := target.OnChange(func(key string) {
		if key == "graphdb/data" {
			cancel()
		}
	})
	err = target.InstallReplicationSnapshot(installCtx, 2, snapshot, 1<<20)
	removeListener()
	cancel()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted publication: %v", err)
	}
	for key, want := range map[string]string{"graphdb/data": "previous", "graphdb/old": "old"} {
		if data, err := target.Get(ctx, key); err != nil || string(data) != want {
			t.Fatalf("rollback did not recover %s: %q, %v", key, data, err)
		}
	}
	if checkpoint, err := target.ReplicationCheckpoint(); err != nil || checkpoint.Index != 1 {
		t.Fatalf("interrupted snapshot changed checkpoint: %+v, %v", checkpoint, err)
	}
	var stagedFile os.FileInfo
	checkStaged := func(ctx context.Context, view ObjectStore) error {
		var err error
		stagedFile, err = os.Stat(filepath.Join(view.(*FileStore).root, "graphdb/data"))
		return err
	}
	if err := target.InstallReplicationSnapshotValidated(ctx, 2, bytes.NewReader(snapshot), 1<<20, "", checkStaged); err != nil {
		t.Fatal(err)
	}
	published, err := os.Stat(filepath.Join(root, "graphdb/data"))
	if err != nil || !os.SameFile(stagedFile, published) {
		t.Fatalf("snapshot copied the staged file instead of publishing it: %v", err)
	}
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	target, err = OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	checkpoint, err := target.ReplicationCheckpoint()
	if err != nil || checkpoint.Index != 2 {
		t.Fatalf("snapshot checkpoint: %v, %v", checkpoint, err)
	}
	if data, err := target.Get(ctx, "graphdb/data"); err != nil || !bytes.Equal(data, bytes.Repeat([]byte("payload"), 16384)) {
		t.Fatalf("installed snapshot did not survive reopen: %v", err)
	}
	if _, err := target.Get(ctx, "graphdb/old"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("snapshot retained old object: %v", err)
	}
	for _, key := range dotKeys {
		if data, err := target.Get(ctx, key); err != nil || string(data) != "saved" {
			t.Fatalf("snapshot omitted %s: %q, %v", key, data, err)
		}
	}
}

func TestReplicationReadOnlyRejectionKeepsCommittedJournal(t *testing.T) {
	ctx := t.Context()
	store, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })

	const key = "graphdb/object.json"
	at := time.Unix(1700000000, 0)
	publish := func(index uint64, value string) {
		t.Helper()
		if _, err := store.ApplyReplicated(ctx, index, "publish", at, func(tx context.Context) ([]byte, error) {
			return nil, store.Put(tx, key, []byte(value))
		}); err != nil {
			t.Fatal(err)
		}
	}
	publish(1, "old")
	open := store.runtime.replicationDB
	if open == nil {
		t.Fatal("small committed journal was closed")
	}
	rejection := &ReplicationRejectedError{}
	_, err = store.ApplyReplicated(ctx, 2, "rejected", at, func(tx context.Context) ([]byte, error) {
		if _, err := store.Get(tx, key); err != nil {
			return nil, err
		}
		return nil, rejection
	})
	checkpoint, readErr := store.ReplicationCheckpoint()
	if err != rejection || readErr != nil || checkpoint.Index != 1 || store.runtime.replicationDB != open {
		t.Fatalf("rejected read changed the committed journal: checkpoint=%+v, errors=%v, %v", checkpoint, err, readErr)
	}
	publish(2, "replacement")
	if data, err := store.Get(ctx, key); err != nil || string(data) != "replacement" {
		t.Fatalf("valid retry did not publish: %s (%v)", data, err)
	}
}

func TestRetainedReplicationCheckpointMaterializesWhenJournalGrows(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	files, err := OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	const small, large = "graphdb/small", "graphdb/large"
	at := time.Unix(1, 0)
	if _, err := files.ApplyReplicated(ctx, 1, "seed", at, func(tx context.Context) ([]byte, error) {
		return nil, files.Put(tx, large, bytes.Repeat([]byte("a"), 2<<20))
	}); err != nil {
		t.Fatal(err)
	}
	retained := WithCheckpointInReplicationJournal(ctx)
	if _, err := files.ApplyReplicated(retained, 2, "retain", at, func(tx context.Context) ([]byte, error) {
		return []byte("retained"), files.Put(tx, small, []byte("original"))
	}); err != nil {
		t.Fatal(err)
	}
	rejected := &ReplicationRejectedError{Response: []byte("reject")}
	if _, err := files.ApplyReplicated(retained, 3, "reject", at, func(context.Context) ([]byte, error) {
		return nil, rejected
	}); err != rejected {
		t.Fatalf("read-only rejection changed: %v", err)
	}
	if cp, err := NewFileStore(root).ReplicationCheckpoint(); err != nil || cp.Index != 1 {
		t.Fatalf("read-only rejection materialized the retained checkpoint: %+v, %v", cp, err)
	}
	cp, err := files.ReplicationCheckpoint()
	if err != nil || cp.Index != 2 || string(cp.Response) != "retained" {
		t.Fatalf("live retained checkpoint: %+v, %v", cp, err)
	}
	if _, err := files.ApplyReplicated(retained, 3, "grow", at, func(tx context.Context) ([]byte, error) {
		return []byte("materialized"), files.Put(tx, large, []byte("replaced"))
	}); err != nil {
		t.Fatal(err)
	}
	if cp, err := NewFileStore(root).ReplicationCheckpoint(); err != nil || cp.Index != 3 || string(cp.Response) != "materialized" {
		t.Fatalf("oversized journal did not materialize the checkpoint: %+v, %v", cp, err)
	}
	if _, err := os.Stat(filepath.Join(root, replicationDirectory, "pending.db")); !os.IsNotExist(err) {
		t.Fatalf("oversized journal was not removed: %v", err)
	}
}

func TestReplicatedDeletionReclaimsEmptyDirectoriesAfterCommit(t *testing.T) {
	root := t.TempDir()
	files, err := OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	ctx := context.Background()
	const key = "graphdb/inputs/stage/chunk"
	const other = "graphdb/inputs/other/chunk"
	if _, err := files.ApplyReplicated(ctx, 1, "stage", time.Unix(1, 0), func(ctx context.Context) ([]byte, error) {
		if err := files.Put(ctx, key, []byte("original")); err != nil {
			return nil, err
		}
		return nil, files.Put(ctx, other, []byte("other"))
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := files.ApplyReplicated(ctx, 2, "rollback", time.Unix(2, 0), func(ctx context.Context) ([]byte, error) {
		if err := files.Delete(ctx, key); err != nil {
			return nil, err
		}
		return nil, &ReplicationRejectedError{}
	}); err == nil {
		t.Fatal("expected rollback")
	}
	if data, err := files.Get(ctx, key); err != nil || string(data) != "original" {
		t.Fatalf("rollback lost the staged input: %q %v", data, err)
	}
	if _, err := files.ApplyReplicated(ctx, 2, "complete", time.Unix(2, 0), func(ctx context.Context) ([]byte, error) {
		return nil, files.Delete(ctx, key)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, filepath.Dir(key))); !os.IsNotExist(err) {
		t.Fatalf("completed stage still consumes a directory inode: %v", err)
	}
	if data, err := files.Get(ctx, other); err != nil || string(data) != "other" {
		t.Fatalf("directory cleanup affected another stage: %q %v", data, err)
	}
}

func TestReplicatedDeletionRetriesDirectoryCleanup(t *testing.T) {
	root := t.TempDir()
	files, err := OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	keys := make([]string, 16)
	for i := range keys {
		keys[i] = fmt.Sprintf("graphdb/retired/%02d/page", i)
	}
	if _, err := files.ApplyReplicated(ctx, 1, "prepare", time.Unix(1, 0), func(ctx context.Context) ([]byte, error) {
		for _, key := range keys {
			if err := files.Put(ctx, key, []byte("old page")); err != nil {
				return nil, err
			}
		}
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	var release func()
	_, err = files.ApplyReplicated(ctx, 2, "delete", time.Unix(2, 0), func(ctx context.Context) ([]byte, error) {
		for _, key := range keys {
			if err := files.Delete(ctx, key); err != nil {
				return nil, err
			}
		}
		// A reader still holds a shared permit when Raft checkpoints the delete.
		var err error
		release, err = files.lockDirectoryIO(ctx)
		return nil, err
	})
	cancel()
	if release != nil {
		release()
	}
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err := os.Stat(filepath.Join(root, "graphdb", "retired"))
		if os.IsNotExist(err) {
			break
		}
		if err != nil || time.Now().After(deadline) {
			t.Fatalf("directory cleanup did not catch up after commit: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestStreamingSnapshotPinsPublishedPosition(t *testing.T) {
	ctx := context.Background()
	dotKeys := []string{"graphdb/tenants/tenant-a/indexes/parquet/versions/v1/node/name/shard.parquet", ".namespace/queries/.hidden.parquet", "graphdb/queries/.tmp-hosts.parquet", "graphdb/indexes/.tmp-kind/data.parquet", "graphdb/queries/.runtime-restore-hosts.parquet"}
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	_, err = files.ApplyReplicated(ctx, 1, "before", time.Unix(1, 0), func(ctx context.Context) ([]byte, error) {
		for _, key := range dotKeys {
			if err := files.Put(ctx, key, []byte("saved")); err != nil {
				return nil, err
			}
		}
		return nil, files.Put(ctx, "graphdb/object", []byte("before"))
	})
	if err != nil {
		t.Fatal(err)
	}
	source, err := files.CaptureReplicationSnapshot(ctx, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	_, err = files.ApplyReplicated(ctx, 2, "after", time.Unix(2, 0), func(ctx context.Context) ([]byte, error) {
		return nil, files.Put(ctx, "graphdb/object", []byte("after"))
	})
	if err != nil {
		t.Fatal(err)
	}
	archive, err := os.CreateTemp(t.TempDir(), "snapshot")
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	if err := source.WriteTo(ctx, archive); err != nil {
		t.Fatal(err)
	}
	if _, err := archive.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	target, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	if err := target.InstallReplicationSnapshotReader(ctx, 1, archive, 1<<20); err != nil {
		t.Fatal(err)
	}
	data, err := target.Get(ctx, "graphdb/object")
	if err != nil || string(data) != "before" {
		t.Fatalf("snapshot did not pin its position: %q, %v", data, err)
	}
	checkpoint, err := target.ReplicationCheckpoint()
	if err != nil || checkpoint.Index != 1 {
		t.Fatalf("checkpoint: %+v, %v", checkpoint, err)
	}
	for _, key := range dotKeys {
		if data, err := target.Get(ctx, key); err != nil || string(data) != "saved" {
			t.Fatalf("snapshot omitted %s: %q, %v", key, data, err)
		}
	}
}

func BenchmarkReplicationJournalWrites(b *testing.B) {
	for _, workers := range []int{1, 4, 8} {
		b.Run(fmt.Sprintf("workers_%d", workers), func(b *testing.B) {
			files, err := OpenFileStore(b.TempDir())
			if err != nil {
				b.Fatal(err)
			}
			defer files.Close()
			if err := files.RequireReplicatedWrites(); err != nil {
				b.Fatal(err)
			}
			payload := make([]byte, 1024)
			var writes int64
			b.ReportAllocs()
			b.ResetTimer()
			for iteration := range b.N {
				_, err := files.ApplyReplicated(context.Background(), uint64(iteration+1), "bench", time.Unix(1, 0), func(ctx context.Context) ([]byte, error) {
					jobs := make([]func() error, workers)
					for worker := range workers {
						jobs[worker] = func() error {
							for object := 0; object < 16/workers; object++ {
								key := fmt.Sprintf("graphdb/%d/%d", worker, object)
								if err := files.Put(ctx, key, payload); err != nil {
									return err
								}
								if err := files.Put(ctx, key, payload); err != nil {
									return err
								}
							}
							return nil
						}
					}
					err := runIngestMetadataJobs(jobs)
					stats := files.replicationJournal(ctx).db.Stats().TxStats
					writes += int64(stats.GetWrite())
					return nil, err
				})
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(writes)/float64(b.N), "journal_write_calls/op")
		})
	}
}

func BenchmarkReplicationSnapshotCapture(b *testing.B) {
	for _, fixture := range []struct{ objects, emptyVersions int }{{1000, 0}, {5000, 0}, {1000, 5000}} {
		objects := fixture.objects
		b.Run(fmt.Sprintf("objects_%d_empty_versions_%d", objects, fixture.emptyVersions), func(b *testing.B) {
			files, err := OpenFileStore(b.TempDir())
			if err != nil {
				b.Fatal(err)
			}
			defer files.Close()
			for object := range objects {
				key := fmt.Sprintf("graphdb/tenants/%d/records/%d", object%32, object)
				if err := files.Put(context.Background(), key, make([]byte, 256)); err != nil {
					b.Fatal(err)
				}
			}
			for version := 0; version < fixture.emptyVersions; version++ {
				dir := filepath.Join(files.root, "graphdb", "tenants", "0", "indexes", "parquet", "versions", fmt.Sprint(version), "node", "name")
				if err := os.MkdirAll(dir, 0700); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				source, err := files.CaptureReplicationSnapshot(context.Background(), 64<<20)
				if err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				if err := source.Close(); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
			}
		})
	}
}

func TestRestoreDirectoryJournalsBoundedTransactions(t *testing.T) {
	ctx := context.Background()
	files, err := OpenFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	for i := range 100 {
		if err = files.Put(ctx, fmt.Sprintf("test/old/%03d", i), []byte("old")); err != nil {
			t.Fatal(err)
		}
	}
	incoming := t.TempDir()
	for i := range 100 {
		if err = os.WriteFile(filepath.Join(incoming, fmt.Sprintf("%03d", i)), []byte("incoming"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	sentinel := errors.New("rollback probe")
	_, err = files.ApplyReplicated(ctx, 1, "replace", time.Now(), func(ctx context.Context) ([]byte, error) {
		journal := files.replicationJournal(ctx)
		stats := journal.db.Stats()
		before := stats.TxStats.GetWrite()
		if err := files.journalDirectory(ctx, "test/old", incoming); err != nil {
			return nil, err
		}
		stats = journal.db.Stats()
		writes := stats.TxStats.GetWrite() - before
		if writes > 10 {
			t.Errorf("100 small before-images required %d bolt writes", writes)
		}
		if err := files.Put(ctx, "test/old/000", []byte("mutated")); err != nil {
			return nil, err
		}
		return nil, sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	data, err := files.Get(ctx, "test/old/000")
	if err != nil || string(data) != "old" {
		t.Fatalf("rollback lost old object: %q %v", data, err)
	}
}
