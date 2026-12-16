#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set -euo pipefail

evidence=${1:?usage: scylladb-native-chain-ci.sh evidence-directory}
image=scylladb/scylla@sha256:2d7aedec565b377035a0f254968c2020064cc6bde4cac59afe1c819dc7995682
: "${MANTIS_EXECUTION_BIN:?set the Execution binary path}"
: "${MANTIS_RUNNER_BIN:?set the Runner binary path}"
: "${MANTIS_HUB_BIN:?set the Hub binary path}"
test -x "$MANTIS_EXECUTION_BIN"
test -x "$MANTIS_RUNNER_BIN"
test -x "$MANTIS_HUB_BIN"

mkdir -p "$evidence"
scratch=$(mktemp -d)
cleanup() {
  local result=$? cleanup_status=0
  trap - EXIT
  if [[ -s $scratch/container.id ]]; then
    local container
    container=$(<"$scratch/container.id")
    docker logs --tail 200 "$container" > "$evidence/scylla.log" 2>&1 || true
    docker rm --force --volumes "$container" > "$evidence/cleanup.log" 2>&1 || cleanup_status=$?
  fi
  rm -rf -- "$scratch"
  printf 'fixture_exit=%s\ncleanup_exit=%s\n' "$result" "$cleanup_status" > "$evidence/status.txt"
  if (( result != 0 )); then
    exit "$result"
  fi
  exit "$cleanup_status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

docker pull --platform linux/arm64 "$image"
docker image inspect "$image" --format '{{.Id}} {{json .RepoDigests}}' > "$evidence/image.txt"
docker run --detach --platform linux/arm64 --cidfile "$scratch/container.id" \
  --publish 127.0.0.1::9042 "$image" \
  --rpc-address 0.0.0.0 --broadcast-rpc-address 127.0.0.1 \
  --smp 2 --memory 1536M --overprovisioned 1 --developer-mode 1
container=$(<"$scratch/container.id")
mapping=$(docker port "$container" 9042/tcp)
[[ $mapping =~ ^127\.0\.0\.1:([0-9]+)$ ]]
export MANTIS_EXECUTION_TEST_SCYLLADB_PORT=${BASH_REMATCH[1]}
export MANTIS_EXECUTION_TEST_SCYLLADB_HOST=127.0.0.1
export MANTIS_EXECUTION_TEST_SCYLLADB_DATACENTER=datacenter1

ready=0
for ((attempt = 0; attempt < 60; attempt++)); do
  if docker exec "$container" cqlsh -e 'SELECT data_center, rpc_address FROM system.local;' > "$scratch/readiness" 2>&1 &&
    grep -Eq 'datacenter1[[:space:]]*\|[[:space:]]*127\.0\.0\.1[[:space:]]*$' "$scratch/readiness" &&
    python3 -c 'import os,socket; socket.create_connection(("127.0.0.1", int(os.environ["MANTIS_EXECUTION_TEST_SCYLLADB_PORT"])), timeout=2).close()' >> "$scratch/readiness" 2>&1; then
    cat "$scratch/readiness" >> "$evidence/readiness.log"
    ready=1
    break
  fi
  cat "$scratch/readiness" >> "$evidence/readiness.log"
  sleep 2
done
if (( ready != 1 )); then
  printf 'ScyllaDB fixture did not advertise and accept its loopback endpoint\n' >&2
  exit 1
fi

redact_fixture_log() {
  sed -E 's/[[:xdigit:]]{64}/[redacted fixture hex]/g'
}
go test -mod=readonly -race -count=1 -timeout=6m -v ./internal/runstore/scylladb \
  -run '^(TestNativeChain|TestScyllaExecutionFixedNativeIntermediateApprovalFencesResume$)' \
  2>&1 | redact_fixture_log | tee "$evidence/runstore.log"
grep -Fq -- '--- PASS: TestScyllaExecutionFixedNativeIntermediateApprovalFencesResume (' "$evidence/runstore.log"
go test -mod=readonly -race -count=1 -timeout=12m -v ./internal/httpapi \
  -run '^TestScyllaExecutionBinaryChain(IntermediateGate|TerminalGate|MultipleGates)OriginalHubTask$' \
  2>&1 | redact_fixture_log | tee "$evidence/httpapi.log"
for gate in Intermediate Terminal; do
  for action in approve reject cancel; do
    grep -Fq -- "--- PASS: TestScyllaExecutionBinaryChain${gate}GateOriginalHubTask/$action (" "$evidence/httpapi.log"
  done
done
for action in approve reject cancel; do
  grep -Fq -- "--- PASS: TestScyllaExecutionBinaryChainMultipleGatesOriginalHubTask/$action (" "$evidence/httpapi.log"
done
if grep -Fq -- '--- SKIP:' "$evidence/runstore.log" "$evidence/httpapi.log"; then
  exit 1
fi
