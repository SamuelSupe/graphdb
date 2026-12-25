package graphdb

import (
	"fmt"
	"net/url"
)

func escapePathSegment(value string) (string, error) {
	if value == "" || value == "." || value == ".." {
		return "", fmt.Errorf("graphdb: invalid path segment %q", value)
	}
	return url.PathEscape(value), nil
}
