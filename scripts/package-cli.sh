#!/usr/bin/env bash
# Package a release build of `scry` as a tarball plus its SHA-256 checksum.
#
#   scripts/package-cli.sh <rust-target> <os> <arch>
#
# Reads target/<rust-target>/release/scry and writes
# dist/scry-<version>-<os>-<arch>.tar.gz and its .sha256, where <version> is
# the workspace package version. The release workflow attaches both.
set -euo pipefail

if [ "$#" -ne 3 ]; then
  echo "usage: $0 <rust-target> <os> <arch>" >&2
  exit 2
fi
target=$1
os=$2
arch=$3

version=$(awk '
  /^\[workspace\.package\]$/ { in_section=1; next }
  in_section && /^\[/ { exit }
  in_section && /^version[[:space:]]*=/ {
    sub(/^[^"]*"/, ""); sub(/".*/, ""); print; exit
  }
' Cargo.toml)
if [ -z "$version" ]; then
  echo "could not read [workspace.package] version from Cargo.toml" >&2
  exit 1
fi

binary="target/${target}/release/scry"
test -x "$binary"

asset="scry-${version}-${os}-${arch}.tar.gz"
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
cp "$binary" README.md "$stage/"
mkdir -p dist
tar -czf "dist/${asset}" -C "$stage" scry README.md
(
  cd dist
  if command -v sha256sum >/dev/null; then
    sha256sum "$asset" > "${asset}.sha256"
  else
    shasum -a 256 "$asset" > "${asset}.sha256"
  fi
)
echo "packaged dist/${asset}"
