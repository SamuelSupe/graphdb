package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
)

type runtimeArchiveContents struct {
	Usage map[string]int64
	Files []string
}

func inspectRuntimeArchive(ctx context.Context, input io.ReadSeeker, roots map[string]string, expected runtimeArchiveManifest, limit int64) (*runtimeArchiveContents, error) {
	return inspectRuntimeArchiveWithChecksum(ctx, input, nil, roots, expected, limit)
}

func inspectRuntimeArchiveWithChecksum(ctx context.Context, input io.ReadSeeker, expectedChecksum []byte, roots map[string]string, expected runtimeArchiveManifest, limit int64) (*runtimeArchiveContents, error) {
	return walkRuntimeArchive(ctx, input, expectedChecksum, "runtime archive checksum mismatch", roots, expected, limit, nil)
}

func walkRuntimeArchive(
	ctx context.Context,
	input io.ReadSeeker,
	expectedChecksum []byte,
	checksumErrMsg string,
	roots map[string]string,
	expected runtimeArchiveManifest,
	limit int64,
	onFile func(role, relative, name string, size int64, r io.Reader) error,
) (*runtimeArchiveContents, error) {
	if _, err := input.Seek(sha256.Size, io.SeekStart); err != nil {
		return nil, err
	}
	raw := runtimeArchiveReader{ctx: ctx, reader: input}
	var src io.Reader = raw
	var digest io.Writer
	var hasher interface {
		io.Writer
		Sum([]byte) []byte
	}
	if len(expectedChecksum) > 0 {
		hasher = sha256.New()
		digest = hasher
		src = io.TeeReader(raw, digest)
	}
	checksumMismatch := func() bool {
		if hasher == nil {
			return false
		}
		_, copyErr := io.Copy(digest, raw)
		return copyErr == nil && !bytes.Equal(expectedChecksum, hasher.Sum(nil))
	}
	compressed, err := gzip.NewReader(src)
	if err != nil {
		if checksumMismatch() {
			return nil, fmt.Errorf("%s", checksumErrMsg)
		}
		return nil, err
	}
	defer compressed.Close()
	limited := &io.LimitedReader{R: runtimeArchiveReader{ctx: ctx, reader: compressed}, N: limit + 1}
	archive := tar.NewReader(limited)
	header, err := archive.Next()
	if err != nil || header.Name != "manifest.json" || header.Typeflag != tar.TypeReg || header.Size < 0 || header.Size > 1<<20 {
		if checksumMismatch() {
			return nil, fmt.Errorf("%s", checksumErrMsg)
		}
		return nil, fmt.Errorf("invalid runtime archive manifest")
	}
	data, err := io.ReadAll(archive)
	if err != nil {
		return nil, err
	}
	var manifest runtimeArchiveManifest
	if json.Unmarshal(data, &manifest) != nil {
		return nil, fmt.Errorf("invalid runtime archive manifest")
	}
	actual, _ := json.Marshal(manifest)
	wanted, _ := json.Marshal(expected)
	if !bytes.Equal(actual, wanted) {
		return nil, fmt.Errorf("runtime archive deployment mode or Raft identity differs from the target")
	}
	seen := map[string]bool{}
	contents := &runtimeArchiveContents{Usage: map[string]int64{}}
	usage := contents.Usage
	for {
		header, err := archive.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			if checksumMismatch() {
				return nil, fmt.Errorf("%s", checksumErrMsg)
			}
			return nil, err
		}
		role, relative, err := runtimeArchiveName(header.Name, roots)
		if err != nil {
			return nil, err
		}
		if header.Typeflag != tar.TypeReg || header.Size < 0 || header.Size > limit || seen[header.Name] {
			return nil, fmt.Errorf("invalid or duplicate runtime archive object")
		}
		seen[header.Name] = true
		if header.Size > limit-usage[role] {
			return nil, fmt.Errorf("runtime archive exceeds byte budget")
		}
		usage[role] += header.Size
		if runtimeLockObject(role, relative) {
			if _, err := io.Copy(io.Discard, archive); err != nil {
				if checksumMismatch() {
					return nil, fmt.Errorf("%s", checksumErrMsg)
				}
				return nil, err
			}
			continue
		}
		contents.Files = append(contents.Files, header.Name)
		if onFile != nil {
			if err := onFile(role, relative, header.Name, header.Size, archive); err != nil {
				if checksumMismatch() {
					return nil, fmt.Errorf("%s", checksumErrMsg)
				}
				return nil, err
			}
		} else if _, err := io.Copy(io.Discard, archive); err != nil {
			if checksumMismatch() {
				return nil, fmt.Errorf("%s", checksumErrMsg)
			}
			return nil, err
		}
	}
	if _, err := io.Copy(io.Discard, limited); err != nil {
		if checksumMismatch() {
			return nil, fmt.Errorf("%s", checksumErrMsg)
		}
		return nil, err
	}
	if limited.N == 0 {
		return nil, fmt.Errorf("runtime archive exceeds uncompressed byte budget")
	}
	if hasher != nil {
		if _, err := io.Copy(digest, raw); err != nil {
			return nil, err
		}
		if !bytes.Equal(expectedChecksum, hasher.Sum(nil)) {
			return nil, fmt.Errorf("%s", checksumErrMsg)
		}
	}
	return contents, nil
}

type runtimeArchiveReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r runtimeArchiveReader) Read(data []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(data)
}

type runtimeBudgetWriter struct {
	writer    io.Writer
	remaining int64
}

func (w *runtimeBudgetWriter) Write(data []byte) (int, error) {
	if int64(len(data)) > w.remaining {
		return 0, fmt.Errorf("runtime archive exceeds uncompressed byte budget")
	}
	n, err := w.writer.Write(data)
	w.remaining -= int64(n)
	return n, err
}
