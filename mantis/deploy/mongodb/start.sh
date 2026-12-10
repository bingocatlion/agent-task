#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set -euo pipefail

case "${1:-}" in
  dev)
    replica_set=mantis-dev
    ports=(27018)
    ;;
  election)
    replica_set=mantis-election
    ports=(27117 27118 27119)
    ;;
  *) exit 2 ;;
esac

pids=()
# Shut down these fixture processes when Docker stops the container.
stop_members() {
  local pid
  for pid in "${pids[@]}"; do
    kill -TERM "$pid" 2>/dev/null || true
  done
  wait || true
}
trap stop_members EXIT
trap 'exit 143' TERM
trap 'exit 130' INT

# Bash wait without an operand hides child exit codes, and wait -n can miss
# a child that exited during startup before it started waiting.
check_members() {
  local index status
  for index in "${!pids[@]}"; do
    if kill -0 "${pids[index]}" 2>/dev/null; then
      continue
    fi
    status=0
    wait "${pids[index]}" || status=$?
    printf 'MongoDB fixture member on port %s exited unexpectedly (status %d)\n' "${ports[index]}" "$status" >&2
    exit "$((status == 0 ? 1 : status))"
  done
}

seeds=()
for port in "${ports[@]}"; do
  seeds+=("localhost:$port")
  mkdir -p "/fixture-data/$port"
  mongod --replSet "$replica_set" --port "$port" --bind_ip_all \
    --dbpath "/fixture-data/$port" --logpath "/fixture-data/$port/mongod.log" &
  pids+=("$!")
done

deadline=$((SECONDS + 60))
for seed in "${seeds[@]}"; do
  until mongosh --norc --quiet "mongodb://$seed/?directConnection=true&serverSelectionTimeoutMS=500" \
    --eval 'if (!db.adminCommand({ping: 1}).ok) quit(1)' >/dev/null 2>&1; do
    check_members
    if (( SECONDS >= deadline )); then
      printf 'MongoDB fixture member did not start: %s\n' "$seed" >&2
      exit 1
    fi
    sleep 1
  done
done

seed_list=$(IFS=,; printf '%s' "${seeds[*]}")
MANTIS_FIXTURE_REPLICA_SET="$replica_set" MANTIS_FIXTURE_SEEDS="$seed_list" \
  mongosh --norc --quiet "mongodb://${seeds[0]}/?directConnection=true&serverSelectionTimeoutMS=1000" --eval '
    const members = process.env.MANTIS_FIXTURE_SEEDS.split(",").map((host, _id) => ({ _id, host }));
    const result = rs.initiate({ _id: process.env.MANTIS_FIXTURE_REPLICA_SET, members });
    if (!result.ok) quit(1);
  '

uri="mongodb://$seed_list/?replicaSet=$replica_set&serverSelectionTimeoutMS=1000"
deadline=$((SECONDS + 60))
until mongosh --norc --quiet "$uri" --eval 'if (!db.hello().isWritablePrimary) quit(1)' >/dev/null 2>&1; do
  check_members
  if (( SECONDS >= deadline )); then
    printf 'MongoDB fixture did not elect a primary\n' >&2
    exit 1
  fi
  sleep 1
done
check_members
printf 'MongoDB fixture primary ready in %s\n' "$replica_set"

while :; do
  check_members
  sleep 1
done
