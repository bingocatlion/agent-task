#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set -euo pipefail
umask 077

if [[ $# -lt 1 || $# -gt 2 ]]; then
  printf 'usage: %s evidence-directory [pages|receipts]\n' "${0##*/}" >&2
  exit 2
fi
mode=${2:-pages}
case "$mode" in
  pages) tests=(TestScyllaExecutionFixedAdmissionFIFOPageExperimentRF3) ;;
  receipts) tests=(TestScyllaExecutionFixedAdmissionCASReceiptClockRF3 TestScyllaExecutionFixedAdmissionIndependentAttachProofRF3) ;;
  *) printf 'Unknown RF3 experiment mode.\n' >&2; exit 2 ;;
esac
mkdir -p "$1"
evidence=$(cd "$1" && pwd -P)
if [[ -n $(ls -Aq -- "$evidence") ]]; then
  printf 'Use an empty evidence directory.\n' >&2
  exit 2
fi
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

socket=${MANTIS_SCYLLADB_COVERAGE_DOCKER_SOCKET:-/var/run/docker.sock}
if [[ $socket != /* || ! -S $socket ]]; then
  printf 'The FIFO experiment needs a local Docker Unix socket.\n' >&2
  exit 2
fi
docker_local() {
  local limit=$1
  shift
  timeout "$limit" env -u DOCKER_CONTEXT -u DOCKER_HOST -u DOCKER_TLS -u DOCKER_TLS_VERIFY -u DOCKER_CERT_PATH -u DOCKER_API_VERSION \
    docker --host "unix://$socket" "$@"
}

scratch=$(mktemp -d)
network="mantis-fifo-page-${scratch##*.}"
nodes=()
network_created=false
cleanup() {
  local result=$? cleanup_exit=0 node
  trap - EXIT
  for node in "${nodes[@]}"; do
    docker_local 10s logs --tail 150 "$node" > "$evidence/$node.log" 2>&1 || true
    docker_local 30s rm --force --volumes "$node" >> "$evidence/cleanup.log" 2>&1 || cleanup_exit=1
  done
  if [[ $network_created == true ]]; then
    docker_local 20s network rm "$network" >> "$evidence/cleanup.log" 2>&1 || cleanup_exit=1
  fi
  rmdir "$scratch" || cleanup_exit=1
  printf 'fixture_exit=%s\ncleanup_exit=%s\n' "$result" "$cleanup_exit" > "$evidence/status.txt"
  if (( result != 0 )); then exit "$result"; fi
  exit "$cleanup_exit"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

image=scylladb/scylla@sha256:2d7aedec565b377035a0f254968c2020064cc6bde4cac59afe1c819dc7995682
{
  git log -1 --format='commit=%H%ntree=%T'
  go version
  printf 'image=%s\n' "$image"
} > "$evidence/provenance.txt"
docker_local 5m pull "$image" > "$evidence/image-pull.log" 2>&1
docker_local 20s network create "$network" > "$evidence/network.txt"
network_created=true

seed=
for index in 1 2 3; do
  name="$network-$index"
  options=()
  scylla_options=()
  if [[ $index == 1 ]]; then
    options=(--publish 127.0.0.1::9042)
    scylla_options=(--rpc-address 0.0.0.0 --broadcast-rpc-address 127.0.0.1)
  else
    scylla_options=(--seeds "$seed")
  fi
  node=$(docker_local 35s run --detach --pull never --network "$network" --name "$name" \
    "${options[@]}" "$image" --smp 1 --memory 1024M --overprovisioned 1 --developer-mode 1 "${scylla_options[@]}")
  nodes+=("$node")
  if [[ $index == 1 ]]; then
    seed=$(docker_local 15s inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$node")
  fi
  ready=false
  for ((attempt=0; attempt<40; attempt++)); do
    if docker_local 5s logs "$node" 2>&1 | grep -F 'Starting listening for CQL clients' > /dev/null; then
      ready=true
      break
    fi
    sleep 2
  done
  if [[ $ready != true ]]; then
    printf 'ScyllaDB node %d did not start CQL.\n' "$index" >&2
    exit 1
  fi
done

ready=false
for ((attempt=0; attempt<40; attempt++)); do
  if docker_local 10s exec "${nodes[0]}" nodetool status > "$evidence/ring-before.txt" 2>&1 &&
    [[ $(awk '$1 == "UN" { count++ } END { print count+0 }' "$evidence/ring-before.txt") == 3 ]]; then
    ready=true
    break
  fi
  sleep 2
done
if [[ $ready != true ]]; then
  printf 'Expected three live members before testing.\n' >&2
  exit 1
fi
mapping=$(docker_local 10s port "${nodes[0]}" 9042/tcp)
if [[ ! $mapping =~ ^127\.0\.0\.1:([0-9]+)$ ]]; then
  printf 'Expected one loopback CQL endpoint.\n' >&2
  exit 1
fi

export MANTIS_EXECUTION_TEST_SCYLLADB_HOST=127.0.0.1
export MANTIS_EXECUTION_TEST_SCYLLADB_PORT=${BASH_REMATCH[1]}
export MANTIS_EXECUTION_TEST_SCYLLADB_DATACENTER=datacenter1
pattern=$(IFS='|'; printf '%s' "${tests[*]}")
go test -mod=readonly -p=2 -count=1 -timeout=7m -json ./internal/runstore/scylladb -run "^($pattern)$" \
  > "$evidence/test.jsonl" 2> "$evidence/test.stderr.log"
for test_name in "${tests[@]}"; do
  jq -se --arg test "$test_name" 'any(.[]; .Test == $test and .Action == "pass")' "$evidence/test.jsonl" > /dev/null
done
if [[ $mode == pages ]]; then
  jq -r 'select(.Action == "output" and (.Output | contains("rf3 fifo experiment arm="))) | .Output | rtrimstr("\n")' \
    "$evidence/test.jsonl" | tee "$evidence/turns.txt"
  [[ $(wc -l < "$evidence/turns.txt") == 5 ]]
else
  jq -r 'select(.Action == "output" and (.Output | test("attach-cas-clock arm=|attach-proof phase="))) | .Output | rtrimstr("\n")' \
    "$evidence/test.jsonl" | tee "$evidence/receipts.txt"
  [[ $(awk '/exact_committed_clock_returned=/ { count++ } END { print count+0 }' "$evidence/receipts.txt") == 6 ]]
  [[ $(awk '/queue_proofs_equal=true/ { count++ } END { print count+0 }' "$evidence/receipts.txt") == 3 ]]
fi
docker_local 10s exec "${nodes[0]}" nodetool status > "$evidence/ring-after.txt"
[[ $(awk '$1 == "UN" { count++ } END { print count+0 }' "$evidence/ring-after.txt") == 3 ]]
