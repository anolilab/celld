#!/bin/sh
# Fetches the runtimes that the s3bench job shows beside celld (Cello and
# Workerd, pinned in .github/s3bench-runtimes.pin) into the directory given as
# $1. An archive is untrusted until its SHA-256 matches the pin, and nothing in
# it is unpacked or run before that. A runtime that cannot be fetched or does
# not match is reported on stderr and skipped: the bench shows its row as "not
# evaluated", and this script still exits 0. For each runtime that is ready it
# appends S3BENCH_CELLO_BIN or S3BENCH_WORKERD_BIN to $GITHUB_ENV when that is
# set, and prints the line. Linux x86-64 and macOS arm64 (Workerd only).
set -u
dest=${1:?usage: install-s3bench-runtimes.sh <dir>}
pin="$(dirname "$0")/../s3bench-runtimes.pin"
. "$pin"
mkdir -p "$dest"

digest() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | cut -d' ' -f1
  else
    shasum -a 256 "$1" | cut -d' ' -f1
  fi
}

# Downloads $1 to $2 and checks it against $3, or deletes it.
fetch() {
  url=$1; file=$2; want=$3
  if ! curl -fsSL --retry 3 -o "$file" "$url"; then
    echo "s3bench: could not download $url" >&2
    return 1
  fi
  got=$(digest "$file")
  if [ "$got" != "$want" ]; then
    echo "s3bench: $url has digest $got, not the pinned $want" >&2
    rm -f "$file"
    return 1
  fi
}

export_bin() {
  line="$1=$2"
  echo "$line"
  if [ -n "${GITHUB_ENV:-}" ]; then echo "$line" >> "$GITHUB_ENV"; fi
}

cello() {
  case "$(uname -s)-$(uname -m)" in
    Linux-x86_64) ;;
    *) echo "s3bench: no Cello build for $(uname -s)-$(uname -m)" >&2; return 1 ;;
  esac
  dir="$dest/cello-$CELLO_VERSION"
  rm -rf "$dir"; mkdir -p "$dir/unpacked" || return 1
  base="https://github.com/ryuzcorp/cello/releases/download/v$CELLO_VERSION"
  archive="cello-$CELLO_VERSION-linux-amd64.tar.gz"
  fetch "$base/SHA256SUMS" "$dir/SHA256SUMS" "$CELLO_SHA256_SUMS" || return 1
  fetch "$base/$archive" "$dir/$archive" "$CELLO_SHA256_LINUX_AMD64" || return 1
  listed=$(awk -v f="$archive" '$2 == f || $2 == "*" f { print $1 }' "$dir/SHA256SUMS")
  if [ "$listed" != "$CELLO_SHA256_LINUX_AMD64" ]; then
    echo "s3bench: SHA256SUMS lists $listed for $archive, not the pinned digest" >&2
    return 1
  fi
  tar -xzf "$dir/$archive" -C "$dir/unpacked" || return 1
  bin=$(find "$dir/unpacked" -type f -name cello | head -n 1)
  if [ -z "$bin" ]; then echo "s3bench: no cello binary in $archive" >&2; return 1; fi
  chmod +x "$bin"
  export_bin S3BENCH_CELLO_BIN "$bin"
}

workerd() {
  case "$(uname -s)-$(uname -m)" in
    Linux-x86_64) platform=linux-64; sha256=$WORKERD_SHA256_LINUX_64 ;;
    Darwin-arm64) platform=darwin-arm64; sha256=$WORKERD_SHA256_DARWIN_ARM64 ;;
    *) echo "s3bench: no pinned workerd for $(uname -s)-$(uname -m)" >&2; return 1 ;;
  esac
  dir="$dest/workerd-$WORKERD_VERSION"
  rm -rf "$dir"; mkdir -p "$dir" || return 1
  fetch "https://github.com/cloudflare/workerd/releases/download/v$WORKERD_VERSION/workerd-$platform.gz" \
    "$dir/workerd.gz" "$sha256" || return 1
  gunzip -c "$dir/workerd.gz" > "$dir/workerd" || return 1
  chmod +x "$dir/workerd"
  export_bin S3BENCH_WORKERD_BIN "$dir/workerd"
}

cello || echo "s3bench: Cello will be not evaluated" >&2
workerd || echo "s3bench: Workerd will be not evaluated" >&2
exit 0
