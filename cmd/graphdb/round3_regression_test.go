package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"strings"
	"testing"
)

func TestWalkRuntimeArchiveDetectsTrailingBytesOnStage(t *testing.T) {
	manifest := runtimeArchiveManifest{
		Format:     1,
		Prefix:     "graphdb",
		IngestMode: "direct",
		Roles:      []string{"data"},
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	var payload bytes.Buffer
	gz := gzip.NewWriter(&payload)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{Name: "manifest.json", Mode: 0600, Size: int64(len(manifestBytes)), Typeflag: tar.TypeReg}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(manifestBytes); err != nil {
		t.Fatal(err)
	}
	obj := []byte("hello")
	if err := tw.WriteHeader(&tar.Header{Name: "data/obj.txt", Mode: 0600, Size: int64(len(obj)), Typeflag: tar.TypeReg}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(obj); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}

	goodSum := sha256.Sum256(payload.Bytes())
	// Append trailing bytes after the valid gzip stream so the file checksum changes.
	tampered := make([]byte, 0, sha256.Size+payload.Len()+8)
	tampered = append(tampered, goodSum[:]...)
	tampered = append(tampered, payload.Bytes()...)
	tampered = append(tampered, []byte("trailing")...)

	roots := map[string]string{"data": t.TempDir()}
	_, err = walkRuntimeArchive(context.Background(), bytes.NewReader(tampered), goodSum[:], "runtime archive changed while staging restore", roots, manifest, 1<<20, func(role, relative, name string, size int64, r io.Reader) error {
		_, err := io.Copy(io.Discard, r)
		return err
	})
	if err == nil || !strings.Contains(err.Error(), "runtime archive changed while staging restore") {
		t.Fatalf("expected checksum mismatch on trailing bytes, got %v", err)
	}
}
