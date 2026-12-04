#!/usr/bin/env bash
# Run on a native Linux target (or its Docker Desktop host).
# Writes the Rust node helpers to bin/linux-$arch for Kind's worker setup.
set -euo pipefail
cd "$(dirname "$0")/.."
scope="${1:-all}"
case "$scope" in all|runtime) ;; *) echo "usage: $0 [all|runtime]" >&2; exit 2;; esac
case "$(docker version --format '{{.Server.Arch}}')" in
  amd64|x86_64) arch=amd64 ;;
  arm64|aarch64) arch=arm64 ;;
  *) echo "Kontinue images require a Linux amd64 or arm64 engine" >&2; exit 1 ;;
esac
prefix=ghcr.io/lingdie/kontinue
tag="${IMAGE_TAG:-dev}"
bin="bin/linux-$arch"
mkdir -p "$bin"
options=(--provenance=false --label org.opencontainers.image.source=https://github.com/lingdie/kontinue)
if [[ -n "${GITHUB_SHA:-}" ]]; then options+=(--label "org.opencontainers.image.revision=$GITHUB_SHA"); fi

stage=$(mktemp -d)
cid=""
cleanup() {
  if [[ -n "$cid" ]]; then docker rm "$cid" >/dev/null || :; fi
  rm -rf "$stage"
}
trap cleanup EXIT

artifacts="kontinue-local/rust-artifacts:$tag"
tools=(ktd)
target=guest-artifacts
if [[ "$scope" == all ]]; then
  target=artifacts
  tools+=(kontinue-runsc kontinue-arena-helper)
fi
docker build "${options[@]}" -f build/Dockerfile.rust-linux --target "$target" -t "$artifacts" .
cid=$(docker create "$artifacts")
for tool in "${tools[@]}"; do
  docker cp "$cid:/out/$tool" "$bin/$tool"
  chmod +x "$bin/$tool"
done
cp "$bin/ktd" "$stage/ktd"
cp examples/python-agent-template/Dockerfile "$stage/Dockerfile"
docker build "${options[@]}" -t "$prefix/python-agent:$tag" "$stage"
docker build "${options[@]}" -f build/Dockerfile.carrier -t "$prefix/carrier:$tag" .

if [[ "$scope" == all ]]; then
  for service in kontinue-apiserver kontinue-gateway kontinued; do
    if [[ "${KONTINUE_PREBUILT_GO:-0}" != 1 ]]; then
      CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -trimpath -o "$bin/$service" "./cmd/$service"
    fi
    test -x "$bin/$service"
    docker build "${options[@]}" -f build/Dockerfile.go-service \
      --build-arg "BINARY_PATH=$bin/$service" -t "$prefix/$service:$tag" .
  done
  for service in postgres redis; do
    docker build "${options[@]}" -f "build/Dockerfile.infra-$service" -t "$prefix/$service:$tag" .
  done
fi
