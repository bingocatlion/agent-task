#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set -euo pipefail
umask 077

if [[ $# != 1 ]]; then
  printf 'usage: %s evidence-directory\n' "${0##*/}" >&2
  exit 2
fi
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
network="mantis-fifo-op-v2-${scratch##*.}"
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
tests='TestScyllaExecutionFixedAdmissionFIFOOperationRowV2RF3|TestScyllaExecutionFixedAdmissionFIFOOperationRowV2LegacyFenceRF3|TestScyllaExecutionFixedAdmissionFIFOOperationRowV2LifecycleRF3|TestScyllaExecutionFixedAdmissionFIFOOperationRowV2AutoBoundaryRF3|TestScyllaExecutionFixedAdmissionFIFOOperationRowV2AutoCompatibilityRF3'
go test -mod=readonly -p=2 -count=1 -timeout=10m -json ./internal/runstore/scylladb -run "^($tests)$" \
  > "$evidence/test.jsonl" 2> "$evidence/test.stderr.log"
for test_name in ${tests//|/ }; do
  jq -se --arg test "$test_name" 'any(.[]; .Test == $test and .Action == "pass")' "$evidence/test.jsonl" > /dev/null
done
jq -r 'select(.Action == "output" and (.Output | test("fifo-op-v2(-fence|-lifecycle|-auto|-auto-compatible)? "))) | .Output | rtrimstr("\n")' \
  "$evidence/test.jsonl" | tee "$evidence/fifo-op-v2.txt"
[[ $(wc -l < "$evidence/fifo-op-v2.txt") == 10 ]]
grep -Fq "merge_blocked=true" "$evidence/fifo-op-v2.txt"
grep -Fq "stale_v1_cas_rejected=true fresh_v1_appends_rejected=true old_fifo_read_closed=true exact_v1_replay_preserved=true v2_batch_width=8 v2_batch_statements=10" "$evidence/fifo-op-v2.txt"
grep -Fq "activation_rejects_stale_cas=true activation_requires_zero_load=true activation_requires_no_pending=true persisted_sequence_retained=true" "$evidence/fifo-op-v2.txt"
grep -Fq "legacy_terminal_reads_preserved=true canonical_and_noncanonical_aliases_rejected=true same_partition_legacy_lookup=true clean_batch_statements=10 eight_sequences_preserved=true" "$evidence/fifo-op-v2.txt"
grep -Fq "legacy_worker_slot_hidden=true exact_new_worker_slot_visible=true release_ack_recovered=true stale_release_cas_rejected=true held_index_cleared=true stale_pending_ack_preserved_release=true drained_slot_count_verified=true initial_receipt_unchanged=true" "$evidence/fifo-op-v2.txt"
grep -Fq "active_auto_blocks_activation=true pending_auto_release_blocks_activation=true exact_legacy_auto_replay=true released_auto_visible_after_activation=true legacy_new_auto_placement_closed=true no_partial_auto_write=true" "$evidence/fifo-op-v2.txt"
grep -Fq "fixed_precedence=true older_auto_reserves=true shared_capacity=true exact_auto_replay=true epoch_retirement=true stale_epoch_preserved_current=true legacy_release_rejected=true legacy_auto_index_hidden=true migrated_legacy_epoch_preserves_history=true packed_fixed_rejects_auto_alias=true" "$evidence/fifo-op-v2.txt"
docker_local 10s exec "${nodes[0]}" nodetool status > "$evidence/ring-after.txt"
[[ $(awk '$1 == "UN" { count++ } END { print count+0 }' "$evidence/ring-after.txt") == 3 ]]
