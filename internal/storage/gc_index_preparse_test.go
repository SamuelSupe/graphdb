package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestGCIndexPreparsedResumeKeepsDirectoryAndNumericOrder(t *testing.T) {
	files := openEmptyDirectoryTestStore(t, t.TempDir())
	prefix := "test/tenants/tenant-a/indexes/parquet/versions/"
	want := []string{
		"v01/file", "v1/.hidden/file", "v2/file",
		"v9/a.parquet", "v9/a/part", "v9/a0.parquet", "v10/file",
		"v9223372036854775808/file", "vX/file",
	}
	for i := range want {
		want[i] = prefix + want[i]
		if err := files.Put(context.Background(), want[i], []byte("untouched")); err != nil {
			t.Fatal(err)
		}
	}
	// Current/future numeric directories are skipped; overflow/unrecognized
	// names still need a conservative sweep after all numeric directories.
	protected := prefix + "v11/current"
	if err := files.Put(context.Background(), protected, []byte("current")); err != nil {
		t.Fatal(err)
	}
	historicalDirectory(t, files, prefix+"v9/empty/nested")
	cursor := ""
	var got []string
	completed := false
	for turn := range 200 {
		scan := &gcIndexListing{prefix: prefix, scope: "test/tenants", beforeVersion: 11,
			dryRun: true, maxSteps: 1, duration: time.Hour}
		ctx := context.WithValue(context.Background(), gcIndexListingKey{}, scan)
		if turn == 10 {
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			if items, next, err := files.ListPage(canceled, prefix, cursor, 1); !errors.Is(err, context.Canceled) || len(items) != 0 || next != "" {
				t.Fatalf("canceled page consumed continuation: %v %q %v", items, next, err)
			}
		}
		items, next, err := files.ListPage(ctx, prefix, cursor, 1)
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range items {
			got = append(got, item.Key)
		}
		if next == "" {
			completed = true
			break
		}
		if _, _, valid := decodeGCIndexCursor(next); !valid || compareGCIndexPositions(cursor, next) >= 0 {
			t.Fatalf("invalid or stalled durable continuation: %q -> %q", cursor, next)
		}
		cursor = next
		// No cache state is required to interpret the returned continuation.
		files.gcEnumeration.invalidate("test/tenants/tenant-a/")
	}
	if !completed || !reflect.DeepEqual(got, want) {
		t.Fatalf("bounded ordered listing: completed=%t got=%v want=%v", completed, got, want)
	}
	for _, key := range append(want, protected) {
		if _, err := files.Get(context.Background(), key); err != nil {
			t.Fatalf("listing modified valid data %q: %v", key, err)
		}
	}
}

func TestGCIndexVirtualDirectoryOrdering(t *testing.T) {
	// The comparison must exactly match lexical ordering after adding a slash,
	// including prefix-equal files and directory starts returned by checkpoints.
	names := []string{"", ".", ".a", "a", "a.", "a.parquet", "a/", "a/child", "a0", "a长", "长", strings.Repeat("a", 256)}
	for _, a := range names {
		for _, b := range names {
			for _, ad := range []bool{false, true} {
				for _, bd := range []bool{false, true} {
					left, right := a, b
					if ad {
						left += "/"
					}
					if bd {
						right += "/"
					}
					got, want := compareGCIndexNames(a, ad, b, bd), strings.Compare(left, right)
					if (got == 0) != (want == 0) || (got < 0) != (want < 0) {
						t.Fatalf("virtual directory order %q vs %q: got=%d want=%d", left, right, got, want)
					}
				}
			}
		}
	}
}

func BenchmarkGCIndexListingResume(b *testing.B) {
	files, err := OpenFileStore(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer files.Close()
	prefix := "test/tenants/tenant-a/indexes/parquet/versions/"
	for version := range 1024 {
		filename := filepath.Join(files.root, filepath.FromSlash(fmt.Sprintf("%sv%d/fields/host/a.parquet", prefix, version)))
		if err := os.MkdirAll(filepath.Dir(filename), 0755); err != nil {
			b.Fatal(err)
		}
		if err := os.WriteFile(filename, []byte("value"), 0600); err != nil {
			b.Fatal(err)
		}
	}
	cursor := encodeGCIndexCursor(prefix, prefix+"v900", true)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		scan := &gcIndexListing{prefix: prefix, scope: "test/tenants", beforeVersion: 1024,
			dryRun: true, maxSteps: 256, duration: time.Hour}
		ctx := context.WithValue(context.Background(), gcIndexListingKey{}, scan)
		items, next, err := files.ListPage(ctx, prefix, cursor, 32)
		if err != nil || len(items) != 32 || next == "" || items[0].Key != prefix+"v901/fields/host/a.parquet" {
			b.Fatalf("resume page: items=%d next=%q err=%v", len(items), next, err)
		}
	}
}
