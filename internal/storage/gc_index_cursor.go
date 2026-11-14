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

// compareGCIndexPositions accepts both real object keys and encoded GC
// positions. Non-index phases retain their ordinary object-key ordering.
func compareGCIndexPositions(a, b string) int {
	aKey, aDone := a, false
	if key, done, ok := decodeGCIndexCursor(a); ok {
		aKey, aDone = key, done
	}
	bKey, bDone := b, false
	if key, done, ok := decodeGCIndexCursor(b); ok {
		bKey, bDone = key, done
	}
	prefix := gcIndexPrefix(aKey)
	if prefix == "" || prefix != gcIndexPrefix(bKey) {
		return strings.Compare(aKey, bKey)
	}
	root := strings.TrimSuffix(prefix, "/")
	if aKey == prefix {
		aKey = root
	}
	if bKey == prefix {
		bKey = root
	}
	if aKey == bKey {
		if aDone == bDone {
			return 0
		}
		if aDone {
			return 1
		}
		return -1
	}
	if aDone && strings.HasPrefix(bKey, aKey+"/") {
		return 1
	}
	if bDone && strings.HasPrefix(aKey, bKey+"/") {
		return -1
	}
	if aKey == root {
		return -1
	}
	if bKey == root {
		return 1
	}
	aVersion, aName, _, aVersioned := gcIndexVersionPosition(prefix, aKey)
	bVersion, bName, _, bVersioned := gcIndexVersionPosition(prefix, bKey)
	if aVersioned && bVersioned {
		if aVersion < bVersion {
			return -1
		}
		if aVersion > bVersion {
			return 1
		}
		if aName != bName {
			return strings.Compare(aName, bName)
		}
	} else if aVersioned != bVersioned {
		if aVersioned {
			return -1
		}
		return 1
	}
	// The slash is part of directory ordering: a.parquet precedes a/part.
	if aDone {
		aKey += "/"
	}
	if bDone {
		bKey += "/"
	}
	return strings.Compare(aKey, bKey)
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
