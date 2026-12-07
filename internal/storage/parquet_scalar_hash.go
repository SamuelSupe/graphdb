package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
)

func parquetScalarContentHash(parts ...string) string {
	h := sha256.New()
	var sep [1]byte
	for i, part := range parts {
		if i > 0 {
			_, _ = h.Write(sep[:])
		}
		if len(part) > 0 {
			_, _ = h.Write([]byte(part))
		}
	}
	var sum [sha256.Size]byte
	return hex.EncodeToString(h.Sum(sum[:0]))
}

func formatInt64ForHash(value int64) string {
	return strconv.FormatInt(value, 10)
}

func formatBoolForHash(value bool) string {
	return strconv.FormatBool(value)
}

func formatFloat64ForHash(value float64) string {
	return strconv.FormatFloat(value, 'g', -1, 64)
}
