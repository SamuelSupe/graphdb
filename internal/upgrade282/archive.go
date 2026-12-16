// Package upgrade282 reads standalone v2.8.2 runtime-backup archives without
// opening the old database for writes or running its recovery procedures.
package upgrade282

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
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/storage"
	"github.com/SamuelSupe/graphdb/v3/internal/storage/backend"
)

type Archive struct {
	Store   storage.ObjectStore
	Prefix  string
	SHA256  string
	Tenants []string

	dir  string
	file *os.File
}

func (a *Archive) Close() error {
	return errors.Join(a.file.Close(), os.RemoveAll(a.dir))
}

type manifest struct {
	Format     int      `json:"format"`
	Prefix     string   `json:"prefix"`
	IngestMode string   `json:"ingest_mode"`
	Roles      []string `json:"roles"`
}

// Open checks the embedded SHA-256 of the compressed payload, scans the WAL
// and exposes one tenant. As in runtime-backup, maxBytes bounds the entire
// uncompressed tar stream, including entries from other tenants.
func Open(ctx context.Context, filename, tenantID string, maxBytes int64) (*Archive, error) {
	if err := storage.ValidateTenantID(tenantID); err != nil {
		return nil, err
	}
	return open(ctx, filename, tenantID, maxBytes)
}

// OpenAll scans the archive once and returns all tenant IDs in lexical order.
// Even a tenant with only a purge marker is included for lifecycle validation.
func OpenAll(ctx context.Context, filename string, maxBytes int64) (*Archive, error) {
	return open(ctx, filename, "", maxBytes)
}

func open(ctx context.Context, filename, tenantID string, maxBytes int64) (*Archive, error) {
	if maxBytes < 4096 || maxBytes > 1<<40 {
		return nil, fmt.Errorf("max-bytes must be between 4096 and 1099511627776")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var expected [sha256.Size]byte
	if _, err := io.ReadFull(f, expected[:]); err != nil {
		return nil, fmt.Errorf("runtime archive checksum: %w", err)
	}
	digest := sha256.New()
	gz, err := gzip.NewReader(io.TeeReader(f, digest))
	if err != nil {
		return nil, fmt.Errorf("runtime archive gzip: %w", err)
	}
	defer gz.Close()
	limited := &io.LimitedReader{R: contextReader{ctx, gz}, N: maxBytes + 1}
	tr := tar.NewReader(limited)
	m, err := readManifest(tr)
	if err != nil {
		return nil, err
	}

	dir, err := os.MkdirTemp("", "graphdb-upgrade282-")
	if err != nil {
		return nil, err
	}
	file, err := os.CreateTemp(dir, "objects-")
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	store := &archiveStore{file: file}
	a := &Archive{Store: store, Prefix: m.Prefix, SHA256: hex.EncodeToString(expected[:]), dir: dir, file: file}
	fail := func(err error) (*Archive, error) { return nil, errors.Join(err, a.Close()) }
	x := extraction{archiveStore: store, seen: map[string]bool{}, tenants: map[string]string{}}
	err = x.extract(ctx, tr, m, tenantID, maxBytes)
	if limited.N == 0 {
		return fail(fmt.Errorf("runtime archive exceeds uncompressed byte budget"))
	}
	if err != nil {
		return fail(err)
	}
	// Consume the gzip footer and reject trailing payload after the tar terminator.
	n, err := io.Copy(io.Discard, limited)
	if err != nil {
		return fail(err)
	}
	if n != 0 || !bytes.Equal(expected[:], digest.Sum(nil)) {
		return fail(fmt.Errorf("runtime archive checksum mismatch or trailing data"))
	}
	if len(x.tenants) == 0 {
		if tenantID == "" {
			return fail(fmt.Errorf("no tenants in runtime archive: %w", storage.ErrNotFound))
		}
		return fail(fmt.Errorf("tenant %q in runtime archive: %w", tenantID, storage.ErrNotFound))
	}
	a.Tenants = slices.Sorted(maps.Keys(x.tenants))
	for _, id := range a.Tenants {
		if db := x.tenants[id]; db != "" {
			prefix := path.Join(a.Prefix, "tenants", id) + "/"
			if err = x.unpackReceipts(ctx, prefix, db); err != nil {
				return fail(fmt.Errorf("tenant %q: %w", id, err))
			}
			if err = os.Remove(db); err != nil {
				return fail(err)
			}
		}
	}
	slices.SortFunc(store.objects, func(a, b entry) int { return strings.Compare(a.Key, b.Key) })
	return a, nil
}

type contextReader struct {
	ctx context.Context
	io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}

func readManifest(tr *tar.Reader) (manifest, error) {
	var m manifest
	h, err := tr.Next()
	if err != nil || h.Name != "manifest.json" || h.Typeflag != tar.TypeReg || h.Size < 1 || h.Size > 1<<20 {
		return m, errors.New("invalid runtime archive manifest")
	}
	dec := json.NewDecoder(tr)
	dec.DisallowUnknownFields()
	if err = dec.Decode(&m); err != nil || dec.Decode(new(any)) != io.EOF || m.Format != 1 {
		return m, errors.New("expected a standalone v2.8.2 runtime archive (Raft is not supported)")
	}
	if m.Prefix != "" && (backend.ValidateStrictKey(m.Prefix) != nil || m.Prefix != strings.TrimSpace(m.Prefix)) {
		return m, errors.New("invalid runtime archive prefix")
	}
	direct := m.IngestMode == "direct" && slices.Equal(m.Roles, []string{"data"})
	wal := m.IngestMode == "wal" && slices.Equal(m.Roles, []string{"data", "wal"})
	if !direct && !wal {
		return m, errors.New("unsupported v2.8.2 runtime archive roles or ingest mode")
	}
	return m, nil
}

type extraction struct {
	*archiveStore
	seen    map[string]bool
	tenants map[string]string // tenant ID to optional temporary receipt database
}

func (x *extraction) extract(ctx context.Context, tr *tar.Reader, m manifest, selected string, remaining int64) error {
	tenants := path.Join(m.Prefix, "tenants") + "/"
	purges := path.Join(m.Prefix, "control", "tenant-purges") + "/"
	wal := newWALScan()
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		// A tar sparse entry's logical size can exceed the stream size.
		if h.Size > remaining {
			return errors.New("runtime archive exceeds uncompressed byte budget")
		}
		remaining -= h.Size
		role, key, _ := strings.Cut(h.Name, "/")
		root, _, _ := strings.Cut(key, "/")
		if h.Typeflag != tar.TypeReg || h.Size < 0 || backend.ValidateStrictKey(key) != nil ||
			!slices.Contains(m.Roles, role) || x.seen[h.Name] || root == ".graphdb.lock" ||
			root == ".graphdb-runtime-restore.json" || strings.HasPrefix(root, ".runtime-restore-") ||
			root == ".graphdb-raft" || root == ".graphdb-replication" || root == ".graphdb-restores" {
			return fmt.Errorf("invalid or duplicate runtime archive object %q", h.Name)
		}
		x.seen[h.Name] = true
		switch {
		case role == "wal":
			err = wal.scan(key, tr, h.Size)
		case path.Dir(key) == "wal/ingest":
			// A direct-mode backup can still contain the default WAL directory
			// after a mode change. Never silently discard its outstanding work.
			if m.IngestMode == "wal" {
				return errors.New("multiple ingest WAL directories in runtime archive")
			}
			err = wal.scan(strings.TrimPrefix(key, "wal/ingest/"), tr, h.Size)
		case strings.HasPrefix(key, tenants):
			id, relative, ok := strings.Cut(strings.TrimPrefix(key, tenants), "/")
			if ok && (selected == "" || selected == id) { // ignore registry and other tenant-root files
				err = x.addTenantObject(tr, id, key, relative == "receipts.v1.db")
			}
		case strings.HasPrefix(key, purges):
			id, ok := strings.CutSuffix(strings.TrimPrefix(key, purges), ".parquet")
			if ok && (selected == "" || selected == id) {
				err = x.addTenantObject(tr, id, key, false)
			}
		}
		if err != nil {
			return fmt.Errorf("runtime archive object %q: %w", h.Name, err)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return wal.finish(m.IngestMode == "wal")
}

func (x *extraction) addTenantObject(r io.Reader, id, key string, packed bool) error {
	if _, known := x.tenants[id]; !known {
		if err := storage.ValidateTenantID(id); err != nil {
			return err
		}
		x.tenants[id] = ""
	}
	if !packed {
		return x.add(key, r)
	}
	file, err := os.CreateTemp(filepath.Dir(x.file.Name()), "receipts-")
	if err != nil {
		return err
	}
	x.tenants[id] = file.Name()
	_, err = io.Copy(file, r)
	return errors.Join(err, file.Close())
}
