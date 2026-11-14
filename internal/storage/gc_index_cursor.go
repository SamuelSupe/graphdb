package storage

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"
)

const gcIndexCursorMarker = "~gc2/"
const gcIndexVersionsPath = "/indexes/parquet/versions/"

type gcIndexCursorValue struct {
	Key           string `json:"key"`
	DirectoryDone bool   `json:"directory_done,omitempty"`
}

// The envelope keeps the ordinary phase prefix, but is not an object key.
// A directory position follows every object in its completed subtree, even if
// that subtree contained no candidate files.
func encodeGCIndexCursor(prefix, key string, directoryDone bool) string {
	if original, done, ok := decodeGCIndexCursor(key); ok {
		key, directoryDone = original, done
	}
	if directoryDone {
		key = strings.TrimSuffix(key, "/")
	}
	if !validGCIndexCursorKey(prefix, key) {
		return ""
	}
	return marshalGCIndexCursor(prefix, key, directoryDone)
}

// Called only after validating a new position or decoding an existing cursor.
func marshalGCIndexCursor(prefix, key string, directoryDone bool) string {
	data, _ := json.Marshal(gcIndexCursorValue{Key: key, DirectoryDone: directoryDone})
	return prefix + gcIndexCursorMarker + base64.RawURLEncoding.EncodeToString(data)
}

func decodeGCIndexCursor(cursor string) (key string, directoryDone bool, ok bool) {
	marker := gcIndexVersionsPath + gcIndexCursorMarker
	index := strings.LastIndex(cursor, marker)
	if index < 0 {
		return "", false, false
	}
	prefix := cursor[:index+len(gcIndexVersionsPath)]
	token := strings.TrimPrefix(cursor[index+len(gcIndexVersionsPath):], gcIndexCursorMarker)
	if len(token) > 96<<10 {
		return "", false, false
	}
	data, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || len(data) == 0 || len(data) > 64<<10 {
		return "", false, false
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var value gcIndexCursorValue
	if decoder.Decode(&value) != nil || decoder.Decode(new(any)) != io.EOF || !validGCIndexCursorKey(prefix, value.Key) {
		return "", false, false
	}
	return value.Key, value.DirectoryDone, true
}

func validGCIndexCursorKey(prefix, key string) bool {
	if !strings.HasSuffix(prefix, gcIndexVersionsPath) || !utf8.ValidString(key) || strings.ContainsRune(key, 0) {
		return false
	}
	root := strings.TrimSuffix(prefix, "/")
	if validateFileStoreKey(root) != nil || validateFileStoreKey(strings.TrimSuffix(key, "/")) != nil {
		return false
	}
	if key != root && strings.LastIndex(key, gcIndexVersionsPath) != len(prefix)-len(gcIndexVersionsPath) {
		return false
	}
	return key == root || strings.HasPrefix(key, prefix)
}

func gcIndexPrefix(key string) string {
	if original, _, ok := decodeGCIndexCursor(key); ok {
		key = original
	}
	index := strings.LastIndex(key, gcIndexVersionsPath)
	if index >= 0 {
		return key[:index+len(gcIndexVersionsPath)]
	}
	if strings.HasSuffix(key, strings.TrimSuffix(gcIndexVersionsPath, "/")) {
		return key + "/"
	}
	return ""
}

func gcIndexCursorKey(cursor string) string {
	if key, _, ok := decodeGCIndexCursor(cursor); ok {
		return key
	}
	return cursor
}

func gcIndexVersionPosition(prefix, key string) (version int64, name, child string, ok bool) {
	relative := strings.TrimPrefix(key, prefix)
	name, child, _ = strings.Cut(relative, "/")
	if len(name) < 2 || name[0] != 'v' {
		return 0, name, child, false
	}
	for _, c := range name[1:] {
		if c < '0' || c > '9' {
			return 0, name, child, false
		}
	}
	version, err := strconv.ParseInt(name[1:], 10, 64)
	return version, name, child, err == nil
}

// gcIndexPosition is transient comparison state, not a deletion authorization.
// Parse external cursors once per batch and compare object/directory positions
// without serializing them through JSON/base64 on each traversal step.
type gcIndexPosition struct {
	original, key, prefix, versionName string
	version                            int64
	directoryDone, versioned           bool
}

func parseGCIndexPosition(cursor string) gcIndexPosition {
	key, done, ok := decodeGCIndexCursor(cursor)
	if !ok {
		key, done = cursor, false
	}
	return gcIndexObjectPosition(key, done)
}

func gcIndexObjectPosition(key string, done bool) gcIndexPosition {
	p := gcIndexPosition{original: key, key: key, directoryDone: done, prefix: gcIndexPrefix(key)}
	if p.prefix != "" {
		if p.key == p.prefix {
			p.key = strings.TrimSuffix(p.prefix, "/")
		}
		p.version, p.versionName, _, p.versioned = gcIndexVersionPosition(p.prefix, p.key)
	}
	return p
}

// Retain the same validation/canonicalization as encodeGCIndexCursor while
// leaving the position decoded until a continuation is returned to the caller.
func newGCIndexPosition(prefix, key string, done bool) (gcIndexPosition, bool) {
	if original, directoryDone, ok := decodeGCIndexCursor(key); ok {
		key, done = original, directoryDone
	}
	if done {
		key = strings.TrimSuffix(key, "/")
	}
	if !validGCIndexCursorKey(prefix, key) {
		return gcIndexPosition{}, false
	}
	return gcIndexObjectPosition(key, done), true
}

// compareGCIndexPositions accepts both real object keys and encoded GC
// positions. Non-index phases retain their ordinary object-key ordering.
func compareGCIndexPositions(a, b string) int {
	return parseGCIndexPosition(a).compare(parseGCIndexPosition(b))
}

func (a gcIndexPosition) compare(b gcIndexPosition) int {
	if a.prefix == "" || a.prefix != b.prefix {
		return strings.Compare(a.original, b.original)
	}
	aKey, bKey := a.key, b.key
	aDone, bDone := a.directoryDone, b.directoryDone
	root := strings.TrimSuffix(a.prefix, "/")
	if aKey == bKey {
		if aDone == bDone {
			return 0
		}
		if aDone {
			return 1
		}
		return -1
	}
	if aDone && gcIndexDescendant(bKey, aKey) {
		return 1
	}
	if bDone && gcIndexDescendant(aKey, bKey) {
		return -1
	}
	if aKey == root {
		return -1
	}
	if bKey == root {
		return 1
	}
	if a.versioned && b.versioned {
		if a.version < b.version {
			return -1
		}
		if a.version > b.version {
			return 1
		}
		if a.versionName != b.versionName {
			return strings.Compare(a.versionName, b.versionName)
		}
	} else if a.versioned != b.versioned {
		if a.versioned {
			return -1
		}
		return 1
	}
	// The virtual slash is part of directory ordering: a.parquet precedes
	// a/part. Avoid allocating key + "/" for every comparison.
	return compareGCIndexNames(aKey, aDone, bKey, bDone)
}

func gcIndexDescendant(key, directory string) bool {
	return len(key) > len(directory) && strings.HasPrefix(key, directory) && key[len(directory)] == '/'
}

func compareGCIndexNames(a string, aDirectory bool, b string, bDirectory bool) int {
	result := strings.Compare(a, b)
	if result == 0 {
		if aDirectory == bDirectory {
			return 0
		}
		if aDirectory {
			return 1
		}
		return -1
	}
	if aDirectory && strings.HasPrefix(b, a) {
		if next := b[len(a)]; next != '/' {
			return int('/') - int(next)
		}
		if len(b) == len(a)+1 && !bDirectory {
			return 0
		}
		return -1
	}
	if bDirectory && strings.HasPrefix(a, b) {
		return -compareGCIndexNames(b, bDirectory, a, aDirectory)
	}
	return result
}

func encodeGCIndexFilePosition(cursor string) string {
	if _, _, ok := decodeGCIndexCursor(cursor); ok {
		return cursor
	}
	if prefix := gcIndexPrefix(cursor); prefix != "" {
		if encoded := encodeGCIndexCursor(prefix, cursor, false); encoded != "" {
			return encoded
		}
	}
	return cursor
}
