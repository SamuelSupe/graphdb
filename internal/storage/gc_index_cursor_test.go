package storage

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"testing"
)

func TestGCIndexCursorRoundTripAndScopeValidation(t *testing.T) {
	prefix := "test/tenants/tenant-a/indexes/parquet/versions/"
	for _, position := range []struct {
		key  string
		done bool
	}{
		{prefix, false}, {strings.TrimSuffix(prefix, "/"), true},
		{prefix + "v9/fields/", false}, {prefix + "v9/fields", true},
		{prefix + "v10/entities/pages/a.parquet", false},
	} {
		t.Run(fmt.Sprintf("%s/%t", position.key, position.done), func(t *testing.T) {
			cursor := encodeGCIndexCursor(prefix, position.key, position.done)
			key, done, ok := decodeGCIndexCursor(cursor)
			if !ok || key != position.key || done != position.done || !strings.HasPrefix(cursor, prefix) {
				t.Fatalf("round trip: cursor=%q key=%q done=%t ok=%t", cursor, key, done, ok)
			}
			if encodeGCIndexFilePosition(cursor) != cursor {
				t.Fatal("checkpoint encoding changed an existing directory position")
			}
		})
	}
	if encoded := encodeGCIndexCursor(prefix, "test/tenants/tenant-b/indexes/parquet/versions/v1/x", false); encoded != "" {
		t.Fatal("encoded cursor escaped its tenant scope")
	}
	for _, payload := range []string{
		`{"key":"test/tenants/tenant-b/indexes/parquet/versions/v1/x"}`,
		`{"key":"test/tenants/tenant-a/indexes/parquet/versions/../x"}`,
		`{"key":"test/tenants/tenant-a/indexes/parquet/versions/v1/x","unexpected":true}`,
		`{"key":"test/tenants/tenant-a/indexes/parquet/versions/v1/x"} {}`,
	} {
		cursor := prefix + gcIndexCursorMarker + base64.RawURLEncoding.EncodeToString([]byte(payload))
		if _, _, ok := decodeGCIndexCursor(cursor); ok {
			t.Fatalf("accepted invalid cursor payload %s", payload)
		}
	}
}

func TestGCIndexCursorNumericAndCompletedSubtreeOrder(t *testing.T) {
	prefix := "test/tenants/tenant-a/indexes/parquet/versions/"
	before := func(key string) string { return encodeGCIndexCursor(prefix, key, false) }
	done := func(key string) string { return encodeGCIndexCursor(prefix, key, true) }
	positions := []string{
		"test/tenants/tenant-a/commits/z.parquet",
		before(prefix),
		before(prefix + "v01/"),
		prefix + "v01/a.parquet",
		done(prefix + "v01"),
		before(prefix + "v1/"),
		prefix + "v1/a.parquet",
		before(prefix + "v1/a/"),
		prefix + "v1/a/part.parquet",
		done(prefix + "v1/a"),
		prefix + "v1/a0.parquet",
		done(prefix + "v1"),
		prefix + "v2/a.parquet",
		done(prefix + "v9"),
		prefix + "v10/a.parquet",
		prefix + "v100/a.parquet",
		prefix + "unrecognized/a.parquet",
		done(strings.TrimSuffix(prefix, "/")),
		"test/tenants/tenant-a/indexes/tasks/a.parquet",
	}
	for i, a := range positions {
		if compareGCIndexPositions(a, a) != 0 {
			t.Fatalf("position not equal to itself: %q", a)
		}
		for j, b := range positions {
			if i < j && (compareGCIndexPositions(a, b) >= 0 || compareGCIndexPositions(b, a) <= 0) {
				t.Fatalf("order %d -> %d: %q must precede %q", i, j, a, b)
			}
		}
	}
	if compareGCIndexPositions(prefix+"v9/a.parquet", before(prefix+"v9/a.parquet")) != 0 {
		t.Fatal("raw file and encoded checkpoint differ")
	}
}

func TestGCIndexCheckpointUsesNumericPageSearchAndDeletion(t *testing.T) {
	prefix := "test/tenants/tenant-a/indexes/parquet/versions/"
	ctx := context.Background()
	objects := NewMemoryStore()
	old := prefix + "v9/a.parquet"
	next := prefix + "v10/a.parquet"
	for _, key := range []string{old, next} {
		if err := objects.Put(ctx, key, []byte("value")); err != nil {
			t.Fatal(err)
		}
	}
	cursor := encodeGCIndexCursor(prefix, old, false)
	runner := newGCCheckpointRunner(GCOptions{orderedIndex: true, CheckpointCursor: cursor,
		listings: map[string]gcListing{prefix: {items: []ObjectInfo{{Key: prefix + "v2/a.parquet"}, {Key: old}, {Key: next}}, limit: 0}}})
	items, _, err := runner.loadListing(ctx, objects, prefix, cursor, 0)
	if err != nil || len(items) != 1 || items[0].Key != next {
		t.Fatalf("numeric page search: %+v %v", items, err)
	}
	deleted, err := runner.deleteKey(ctx, objects, next)
	if err != nil || !deleted {
		t.Fatalf("numeric delete was skipped at v9 -> v10: deleted=%t err=%v", deleted, err)
	}
	runner.pauseAt(next)
	checkpoint := runner.result()
	if key, _, ok := decodeGCIndexCursor(checkpoint.NextCursor); !ok || key != next {
		t.Fatalf("numeric checkpoint was not encoded: %+v", checkpoint)
	}
	// The opt-in must not change the established lexical path used by Raft or
	// generic storage backends.
	legacy := newGCCheckpointRunner(GCOptions{CheckpointCursor: old})
	if legacy.comparePositions(next, old) >= 0 {
		t.Fatal("legacy checkpoint unexpectedly uses numeric ordering")
	}
}
