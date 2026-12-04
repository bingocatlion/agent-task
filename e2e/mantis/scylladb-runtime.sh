#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/mantis-scylla-service.XXXXXX")
work=$(cd "$work" && pwd -P)
fixture="mantis-scylla-service-$$"
compose=(docker compose -p "$fixture" -f "$root/mantis/deploy/scylladb/compose.yml" --profile dev)
cleanup() {
  "${compose[@]}" down --volumes --timeout 5 >/dev/null 2>&1 || true
  rm -rf -- "$work"
}
trap cleanup EXIT

go -C "$root/mantis" build -o "$work/mantis-hub" ./cmd/mantis-hub
"${compose[@]}" up -d --wait --wait-timeout 100

export MANTIS_SCYLLADB_HOSTS=127.0.0.1 MANTIS_SCYLLADB_PORT=9042 MANTIS_SCYLLADB_DATACENTER=datacenter1 MANTIS_SCYLLADB_DEV_MODE=1
export MANTIS_SCYLLADB_KEYSPACE="mantis_test_service_$$" MANTIS_SCYLLADB_USERNAME='' MANTIS_SCYLLADB_PASSWORD=''
export MANTIS_SCYLLADB_CA_FILE='' MANTIS_SCYLLADB_TLS_SERVER_NAME='' MANTIS_LOOPFORGE_URL='' MANTIS_PUBLIC_URL='' MANTIS_HUB_POLICY=''
if [[ "${1:-}" == --storage-contract ]]; then
  node "$root/e2e/mantis/storage-contract.mjs" --scylladb "$work/mantis-hub"
  exit
fi
node "$root/e2e/mantis/scylladb-runtime.mjs" "$work/mantis-hub" "$work"
if [[ "${MANTIS_SCYLLADB_VERIFY_REAL_RUNNER:-0}" == 1 ]]; then
  (
    cd "$root"
    GIN_MODE=release MANTIS_HUB_BIN="$work/mantis-hub" \
      go test -p 1 -count=1 -timeout 4m -run '^TestMantisScyllaDispatch' -v ./internal/runner
  )
fi
