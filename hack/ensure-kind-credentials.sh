#!/usr/bin/env bash
# Run after creating kontinue-system. Existing credentials survive redeployment.
set -euo pipefail
namespace=kontinue-system
# The signing key has its own Secret so clusters created before signed file
# URLs can upgrade without rotating the tenant or trace credentials.
signing=kontinue-file-url-signing
existing=$(kubectl -n "$namespace" get secret "$signing" --ignore-not-found -o name)
if [[ -z "$existing" ]]; then
  if ! python3 -c 'import secrets,sys; sys.stdout.write(secrets.token_urlsafe(32))' |
      kubectl -n "$namespace" create secret generic "$signing" --from-file=key=/dev/stdin; then
    # A concurrent installer may have created it first.
    kubectl -n "$namespace" get secret "$signing" -o name >/dev/null
  fi
fi
name=kontinue-api-credentials
if [[ -n "$(kubectl -n "$namespace" get secret "$name" --ignore-not-found -o name)" ]]; then
  exit 0
fi
python3 - "$@" <<'PY' | kubectl -n "$namespace" create -f -
import json, secrets, sys
tenants = sys.argv[1:] or ["local"]
keys = {name: secrets.token_urlsafe(32) for name in tenants}
print(json.dumps({"apiVersion": "v1", "kind": "Secret",
                  "metadata": {"name": "kontinue-api-credentials"},
                  "stringData": {"tenants.json": json.dumps(keys), "trace-token": secrets.token_urlsafe(32)}}))
PY
