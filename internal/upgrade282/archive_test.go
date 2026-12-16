package upgrade282

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/SamuelSupe/graphdb/v3/internal/storage"
	bolt "go.etcd.io/bbolt"
)

const (
	directManifest = `{"format":1,"prefix":"legacy","ingest_mode":"direct","roles":["data"]}`
	walManifest    = `{"format":1,"prefix":"legacy","ingest_mode":"wal","roles":["data","wal"]}`
	tenantPrefix   = "legacy/tenants/example/"
)

type member struct {
	name string
	data []byte
}

func backup(t *testing.T, m string, entries ...member) string {
	t.Helper()
	return writeArchive(t, m, append([]member{{"data/" + tenantPrefix + "manifest.parquet", []byte("head")}}, entries...)...)
}

func writeArchive(t *testing.T, m string, entries ...member) string {
	t.Helper()
	var raw bytes.Buffer
	gz := gzip.NewWriter(&raw)
	w := tar.NewWriter(gz)
	for _, e := range append([]member{{"manifest.json", []byte(m)}}, entries...) {
		if err := w.WriteHeader(&tar.Header{Name: e.name, Mode: 0600, Size: int64(len(e.data))}); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(e.data); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw.Bytes())
	path := filepath.Join(t.TempDir(), "source.backup")
	if err := os.WriteFile(path, append(sum[:], raw.Bytes()...), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestOpenAllDiscoversTenantsAndSeparatesReceipts(t *testing.T) {
	ctx := t.Context()
	const batch = "ingest/agent/batches/collector/b1.parquet"
	const tombstone = "legacy/control/tenant-purges/removed.parquet"
	path := backup(t, directManifest,
		member{"data/legacy/tenants/_registry.parquet", []byte("registry")},
		member{"data/legacy/tenants/z/metadata.parquet", []byte("disabled")},
		member{"data/legacy/tenants/z/receipts.v1.db", packed(t, member{batch, []byte("z receipt")})},
		member{"data/" + tenantPrefix + "receipts.v1.db", packed(t, member{batch, []byte("older")})},
		member{"data/" + tenantPrefix + batch, []byte("loose")},
		member{"data/legacy/tenants/empty/manifest.parquet", []byte("version 0")},
		member{"data/" + tombstone, []byte("purge in progress")},
		member{"data/other/tenants/sibling/metadata.parquet", []byte("foreign prefix")})
	all, err := OpenAll(ctx, path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer all.Close()
	if !slices.Equal(all.Tenants, []string{"empty", "example", "removed", "z"}) {
		t.Fatalf("discovered tenants: %q", all.Tenants)
	}
	for key, want := range map[string]string{
		tenantPrefix + batch:        "loose",
		"legacy/tenants/z/" + batch: "z receipt",
		tombstone:                   "purge in progress",
	} {
		value, err := all.Store.Get(ctx, key)
		if err != nil || string(value) != want {
			t.Fatalf("get %q = %q, %v", key, value, err)
		}
	}
	for _, id := range []string{"example", "removed"} {
		one, err := Open(ctx, path, id, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		defer one.Close()
		if !slices.Equal(one.Tenants, []string{id}) || one.SHA256 != all.SHA256 {
			t.Fatalf("single tenant view: %q %q", one.Tenants, one.SHA256)
		}
		if _, err := one.Store.Get(ctx, "legacy/tenants/z/"+batch); !errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("sibling receipt: %v", err)
		}
	}
}

func TestOpenAllRejectsRegistryOnlyArchive(t *testing.T) {
	path := writeArchive(t, directManifest, member{"data/legacy/tenants/_registry.parquet", []byte("registry")})
	a, err := OpenAll(t.Context(), path, 1<<20)
	if a != nil {
		defer a.Close()
	}
	if !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("registry-only archive: %v", err)
	}
}

func packed(t *testing.T, entries ...member) []byte {
	t.Helper()
	name := filepath.Join(t.TempDir(), "receipts.v1.db")
	db, err := bolt.Open(name, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket([]byte("receipts"))
		if err != nil {
			return err
		}
		for _, e := range entries {
			if err := b.Put([]byte(e.name), e.data); err != nil {
				return err
			}
		}
		return nil
	})
	if err = errors.Join(err, db.Close()); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func TestOpenResolvesPackedAndLooseReceipts(t *testing.T) {
	ctx := t.Context()
	const commit = "idempotency/commits/once.parquet"
	const batch = "ingest/agent/batches/collector/b1.parquet"
	receipts := packed(t, member{commit, []byte("older")}, member{batch, []byte("packed")})
	path := backup(t, directManifest,
		member{"data/" + tenantPrefix + "receipts.v1.db", receipts},
		member{"data/" + tenantPrefix + commit, []byte("loose")},
		member{"data/legacy/tenants/example-other/manifest.parquet", []byte("sibling")})
	a, err := Open(ctx, path, "example", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
	}()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if a.Prefix != "legacy" || a.SHA256 != hex.EncodeToString(data[:32]) {
		t.Fatalf("unexpected archive identity %q %q", a.Prefix, a.SHA256)
	}
	items, err := a.Store.List(ctx, "")
	if err != nil || len(items) != 3 {
		t.Fatalf("list %v: %v", items, err)
	}
	for key, want := range map[string]string{"manifest.parquet": "head", commit: "loose", batch: "packed"} {
		got, meta, err := a.Store.GetWithMeta(ctx, tenantPrefix+key)
		if err != nil || string(got) != want || !meta.Exists || meta.ETag == "" {
			t.Fatalf("read %s: %q %+v %v", key, got, meta, err)
		}
	}
	if err := a.Store.Delete(ctx, tenantPrefix+commit); err == nil {
		t.Fatal("source allowed deletion")
	}
	if _, err := a.Store.Get(ctx, "legacy/tenants/example-other/manifest.parquet"); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("sibling tenant: %v", err)
	}
}

func TestOpenRejectsInvalidArchive(t *testing.T) {
	const db = "data/" + tenantPrefix + "receipts.v1.db"
	corrupt := backup(t, directManifest)
	data, err := os.ReadFile(corrupt)
	if err != nil {
		t.Fatal(err)
	}
	data[0] ^= 1
	if err := os.WriteFile(corrupt, data, 0600); err != nil {
		t.Fatal(err)
	}
	for name, path := range map[string]string{
		"checksum":          corrupt,
		"duplicate":         backup(t, directManifest, member{"data/" + tenantPrefix + "manifest.parquet", nil}),
		"bad_path":          backup(t, directManifest, member{"data/../tenant", nil}),
		"raft":              backup(t, `{"format":1,"prefix":"legacy","ingest_mode":"direct","roles":["data","raft"],"node_id":1}`),
		"bad_receipt":       backup(t, directManifest, member{db, packed(t, member{"idempotency/commits/../x.parquet", []byte("value")})}),
		"leftover_wal":      backup(t, directManifest, member{"data/wal/ingest/00000000000000000001.wal", frame(1, 1, `{"record_id":"a","tenant_id":"example"}`)}),
		"broken_receipt_db": backup(t, directManifest, member{db, []byte("damaged")}),
		"wal_missing":       backup(t, walManifest),
		"budget":            backup(t, directManifest, member{"data/other", make([]byte, 5000)}),
	} {
		t.Run(name, func(t *testing.T) {
			limit := int64(1 << 20)
			if name == "budget" {
				limit = 4096
			}
			if a, err := Open(t.Context(), path, "example", limit); err == nil {
				a.Close()
				t.Fatal("accepted invalid archive")
			}
		})
	}
}

func frame(lsn uint64, kind byte, raw string) []byte {
	b := make([]byte, 20)
	copy(b, "GIWL")
	b[5], b[6] = 1, kind
	binary.BigEndian.PutUint64(b[8:], lsn)
	binary.BigEndian.PutUint32(b[16:], uint32(len(raw)))
	b = append(b, raw...)
	return binary.BigEndian.AppendUint32(b, crc32.Checksum(b, crc32.MakeTable(crc32.Castagnoli)))
}

func TestWALRequiresDrainedRequests(t *testing.T) {
	const first = "wal/00000000000000000001.wal"
	const third = "wal/00000000000000000003.wal"
	work := append(frame(1, 1, `{"record_id":"a","tenant_id":"example"}`), frame(2, 2, `{"items":[{"record_id":"a"}]}`)...)
	done := frame(3, 4, `{"record_id":"a","state":"committed"}`)
	raw := []byte(`{"version":1,"through_lsn":2,"pending":[{"record_id":"a","tenant_id":"example","accepted_lsn":1}]}`)
	checkpoint := member{"wal/.checkpoint", append(binary.BigEndian.AppendUint32(nil, crc32.Checksum(raw, crc32.MakeTable(crc32.Castagnoli))), raw...)}
	bad := bytes.Clone(done)
	bad[len(bad)-1] ^= 1
	// A real v2.8.2 dual-slot checkpoint after the eighth frame was
	// finalized, the first segment pruned and an empty ninth segment opened.
	tail, err := hex.DecodeString("4749574402000000000000000000000a000000000000000100000000000011f40000000000000008b3666c49" +
		"4749574402000000000000000000000b00000000000000090000000000000000000000000000000819364f43")
	if err != nil {
		t.Fatal(err)
	}
	durable := member{"wal/.durable", tail}
	checkpointTail := func(start uint64) member {
		tail := make([]byte, 32)
		copy(tail, "GIWD")
		tail[4], tail[5] = 1, 1
		binary.BigEndian.PutUint64(tail[8:], start)
		binary.BigEndian.PutUint64(tail[24:], start-1)
		return member{"wal/.durable", binary.BigEndian.AppendUint32(tail, crc32.Checksum(tail, crcTable))}
	}
	for _, tc := range []struct {
		name    string
		entries []member
		ok      bool
	}{
		{"retained_terminal", []member{{first, work}, {third, done}}, true},
		{"pruned_accepted", []member{{third, done}}, true},
		{"in_flight", []member{{first, work}}, false},
		{"wrong_terminal", []member{{first, work}, {third, frame(3, 5, `{"record_id":"b"}`)}}, false},
		{"damaged_terminal", []member{{first, work}, {third, bad}}, false},
		{"checkpoint_pending", []member{checkpoint, checkpointTail(3), {third, nil}}, false},
		{"checkpoint_without_tail", []member{checkpoint, {third, done}}, false},
		{"checkpoint_past_tail", []member{checkpoint, checkpointTail(1), {first, work}, {third, done}}, false},
		{"checkpoint_completed", []member{checkpoint, checkpointTail(3), {third, done}}, true},
		{"pruned_durable", []member{durable, {"wal/00000000000000000009.wal", nil}}, true},
		{"missing_durable_segment", []member{durable, {first, work}, {third, done}}, false},
		{"wrapped_lsn", []member{{"wal/18446744073709551615.wal", append(frame(^uint64(0), 4, `{"record_id":"a"}`), frame(0, 1, `{"record_id":"b","tenant_id":"example"}`)...)}}, false},
		{"wrapped_segments", []member{{"wal/18446744073709551615.wal", frame(^uint64(0), 1, `{"record_id":"a","tenant_id":"example"}`)}, {third, done}}, false},
		{"gap", []member{{first, work}, {"wal/00000000000000000004.wal", frame(4, 4, `{"record_id":"a"}`)}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, err := Open(t.Context(), backup(t, walManifest, tc.entries...), "example", 1<<20)
			if a != nil {
				defer a.Close()
			}
			if (err == nil) != tc.ok {
				t.Fatalf("accepted=%t, err=%v", tc.ok, err)
			}
		})
	}
}
