package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

func TestCleanupStorageCommand(t *testing.T) {
	// Exercise real command routing and environment configuration independently
	// of a developer's service credentials or deployment mode.
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "GRAPHDB_") {
			t.Setenv(key, "")
		}
	}
	root := filepath.Join(t.TempDir(), "data")
	t.Setenv("GRAPHDB_DATA_DIR", root)
	if err := run([]string{"cleanup-storage", "unexpected"}); err == nil {
		t.Fatal("cleanup accepted an unexpected argument")
	}
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Fatalf("invalid command modified storage: %v", err)
	}
	temp := filepath.Join(root, "old/empty/.tmp-part-123")
	if err := os.MkdirAll(filepath.Dir(temp), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(temp, []byte("abandoned"), 0600); err != nil {
		t.Fatal(err)
	}
	files, err := storage.OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	if err := run([]string{"cleanup-storage"}); !errors.Is(err, storage.ErrDataDirectoryLocked) {
		t.Fatalf("command accepted live storage: %v", err)
	}
	files.Close()
	output := captureStdout(t, func() {
		if err := run([]string{"cleanup-storage"}); err != nil {
			t.Fatal(err)
		}
	})
	if output != "" {
		t.Fatalf("maintenance logs polluted stdout: %s", output)
	}
	if _, err := os.Stat(filepath.Join(root, "old")); !os.IsNotExist(err) {
		t.Fatalf("command retained historical garbage: %v", err)
	}
}
