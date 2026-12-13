#!/usr/bin/env bash
# Build only from a committed tree. Local files and test credentials must never enter the archive.
set -euo pipefail
cd "$(dirname "$0")/.."
commit="$(git rev-parse --verify HEAD)"
tag="v$(git show "$commit:VERSION")"
[[ "$tag" =~ ^v3\.[0-9]+\.[0-9]+$ ]] || { echo "Expected a stable 3.x VERSION" >&2; exit 1; }
build_date="$(git show -s --format=%cI "$commit")"
timestamp="$(git show -s --format=%ct "$commit")"
out="${1:-dist}"
mkdir -p "$out"
out="$(cd "$out" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/$tag"
git archive "$commit" -- cmd internal tools docs examples sdk deploy scripts release \
  .dockerignore Dockerfile docker-compose.yml Makefile go.mod go.sum VERSION \
  README.md README.zh-CN.md CHANGELOG.md CONTRIBUTING.md LICENSE SECURITY.md release.sh |
  tar -xf - -C "$work/$tag"
cd "$work/$tag"
scripts/check_release_freeze.sh
go_version="$(go env GOVERSION)"
printf '{"version":"%s","commit":"%s","build_date":"%s","go_version":"%s","branch":"3.0"}\n' \
  "$tag" "$commit" "$build_date" "$go_version" > BUILD-METADATA.json
cp release/object-storage.md RELEASE-NOTES.md
package=github.com/SamuelSupe/graphdb/v3/internal/buildinfo
flags="-s -w -X $package.Version=$tag -X $package.Commit=$commit -X $package.Date=$build_date"

archive() {
  local folder="$1" name="$2.tar.gz"
  tar --sort=name --mtime="@$timestamp" --owner=0 --group=0 --numeric-owner \
    -C "$work" -cf - "$folder" | gzip -n > "$work/$name"
  (cd "$work" && sha256sum "$name" > "$name.sha256")
  mv "$work/$name" "$work/$name.sha256" "$out/"
}

mkdir bin
for platform in linux-arm64 linux-amd64 darwin-arm64; do
  echo "Building $platform at $commit"
  CGO_ENABLED=0 GOOS="${platform%-*}" GOARCH="${platform#*-}" \
    go build -mod=readonly -trimpath -buildvcs=false -ldflags="$flags" \
      -o "bin/graphdb-$platform" ./cmd/graphdb
  if [[ "$platform" == linux-* ]]; then
    folder="graphdb-$tag-$platform"
    mkdir "$work/$folder"
    cp "bin/graphdb-$platform" "$work/$folder/graphdb"
    cp LICENSE VERSION BUILD-METADATA.json RELEASE-NOTES.md "$work/$folder/"
    archive "$folder" "$folder"
  fi
done
sha256sum bin/graphdb-* > SHA256SUMS
archive "$tag" "graphdb-$tag"
cd "$out"
for suffix in '' -linux-arm64 -linux-amd64; do
  sha256sum -c "graphdb-$tag$suffix.tar.gz.sha256"
done
