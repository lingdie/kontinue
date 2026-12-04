#!/usr/bin/env bash
# Build an opt-in native Sentry. No installation or modification of a checkout.
set -euo pipefail
variant=${4:-aot}
if [[ $# -lt 3 || $# -gt 4 || ! $variant =~ ^(aot|graph)$ || ! $3 =~ ^[A-Za-z0-9._+-]+$ ]]; then
  echo "usage: $0 gvisor-release-20261116.0.tar.gz NEW_OUTPUT_DIRECTORY VERSION [aot|graph]" >&2
  exit 2
fi
here=$(cd "$(dirname "$0")" && pwd)
archive=$(realpath "$1")
out=$(realpath -m "$2")
version=$3
expected=5f38ec5f75d7034d33988424297a275e6ee6ce32fde440a4ec4bf0ac98e9dd7b
[[ $(sha256sum "$archive" | cut -d' ' -f1) == "$expected" ]] || {
  echo "Unexpected source archive. Check the pinned release and archive hash." >&2
  exit 1
}
[[ ! -e "$out" ]] || { echo "Output directory already exists" >&2; exit 1; }
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
tar -xzf "$archive" -C "$tmp" --strip-components=1
cd "$tmp"
patches=("$here/gvisor-schema-fingerprint.patch" "$here/build-schema.patch")
if [[ $variant == graph ]]; then
  patches+=("$here/reuse-type-scratch.patch")
fi
for patch in "${patches[@]}"; do
  patch --batch --fuzz=0 -p1 < "$patch"
done
printf '#!/bin/sh\necho STABLE_VERSION %s\n' "$version" > status.sh
chmod +x status.sh
flags=(-c opt --strip=never --jobs=6 --workspace_status_command="$tmp/status.sh")
bazel=${BAZEL:-bazel}
"$bazel" --batch test "${flags[@]}" //pkg/state:state_test
"$bazel" --batch build "${flags[@]}" //runsc/cmd/sentry:verified_sentry
bin=bazel-bin/runsc/cmd/sentry/gvisor_sentry_precomputed
"$bin" --verify-build-schema
mkdir "$out"
printf '%s\n' "$variant" > "$out/variant.txt"
install -m 755 "$bin" "$out/gvisor_sentry"
"$out/gvisor_sentry" --verify-build-schema
"$out/gvisor_sentry" --emit-build-schema > "$out/schema.txt"
printf '%s\n' "$version" > "$out/version.txt"
(cd "$out" && sha256sum gvisor_sentry > SHA256SUMS)
