// Package identity validates tenant IDs and encodes storage-path identities.
package identity

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"strings"
)

// IsValidTenantID reports whether tenantID matches ^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$
// without containing "..", using a single zero-allocation ASCII scan.
func IsValidTenantID(tenantID string) bool {
	n := len(tenantID)
	if n == 0 || n > 128 {
		return false
	}
	c0 := tenantID[0]
	if !((c0 >= 'A' && c0 <= 'Z') || (c0 >= 'a' && c0 <= 'z') || (c0 >= '0' && c0 <= '9')) {
		return false
	}
	prevDot := false
	for i := 1; i < n; i++ {
		c := tenantID[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			prevDot = false
			continue
		}
		if c == '.' {
			if prevDot {
				return false
			}
			prevDot = true
			continue
		}
		return false
	}
	return true
}

func ValidateTenantID(tenantID string) error {
	if !IsValidTenantID(tenantID) {
		return fmt.Errorf("invalid tenant id %q", tenantID)
	}
	return nil
}

func ObjectSegment(value string) string {
	escaped := url.PathEscape(strings.TrimSpace(value))
	switch escaped {
	case ".":
		return "%2E"
	case "..":
		return "%2E%2E"
	default:
		return escaped
	}
}

func NewCommitID() (string, error) {
	var bytes [12]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(bytes[:]), nil
}
