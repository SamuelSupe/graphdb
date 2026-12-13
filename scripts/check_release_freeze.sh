#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
version="$(cat VERSION)"
[[ "$version" == 3.* ]]
grep -Fx "toolchain go1.27.3" go.mod >/dev/null
[[ "$(go env GOVERSION)" == go1.27.3 ]] || { echo "Release qualification requires Go 1.27.3" >&2; exit 1; }
grep -Fx "  version: $version" docs/openapi.yaml >/dev/null
grep -F 'SDKVersion       = "'"$version"'"' sdk/go/graphdb/client.go >/dev/null
grep -Fx 'version = "'"$version"'"' sdk/python/pyproject.toml >/dev/null
grep -Fx '__version__ = "'"$version"'"' sdk/python/graphdb_sdk/__init__.py >/dev/null
grep -Fx 'SDK_VERSION = "'"$version"'"' sdk/python/graphdb_sdk/client.py >/dev/null
grep -F 'module github.com/SamuelSupe/graphdb/v3' go.mod >/dev/null
grep -Fx "ARG VERSION=$version" Dockerfile >/dev/null
grep -F 'Version = "'"$version"'"' internal/buildinfo/buildinfo.go >/dev/null
grep -F 'data_hash:' docs/openapi.yaml >/dev/null
grep -F 'routeSpec{pattern: "POST /v1/query/graphql"' internal/httpapi/routes.go >/dev/null
echo "GGraphDB $version contracts verified"
