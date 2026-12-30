#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set +x
set -euo pipefail
umask 077

if [[ $# != 1 || $(uname -s) != Linux || $(uname -m) != x86_64 ]]; then
  printf 'usage on Linux x86-64: %s evidence-directory\n' "$0" >&2
  exit 2
fi

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
mkdir -p -- "$1"
evidence=$(cd -- "$1" && pwd -P)
if [[ -n $(ls -Aq -- "$evidence") ]]; then
  printf 'Choose an empty evidence directory.\n' >&2
  exit 2
fi
cd "$root"

scratch=$(mktemp -d)
mongo_pid=''
cleanup() {
  local status=$? cleanup_status=0
  trap - EXIT
  trap '' INT TERM
  if [[ -n $mongo_pid ]]; then
    if [[ $(jobs -pr) == "$mongo_pid" ]]; then
      kill -TERM "$mongo_pid" 2>/dev/null || true
    fi
    for ((attempt = 0; attempt < 45; attempt++)); do
      [[ $(jobs -pr) == "$mongo_pid" ]] || break
      sleep 1
    done
    if [[ $(jobs -pr) == "$mongo_pid" ]]; then
      kill -KILL "$mongo_pid" 2>/dev/null || true
      cleanup_status=1
    fi
    wait "$mongo_pid" || cleanup_status=$?
  fi
  rm -rf -- "$scratch" || cleanup_status=$?
  printf 'fixture_exit=%s\ncleanup_exit=%s\n' "$status" "$cleanup_status" > "$evidence/status.txt"
  if (( status != 0 )); then
    exit "$status"
  fi
  exit "$cleanup_status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Match the authenticated migration fixture's pinned MongoDB package.
deb=mongodb-org-server_8.0.32_amd64.deb
sha256=a6f0d74f63fa232a8cada49580368f4c29022d6b13ec157a7a816aaa8ce4203b
url="https://repo.mongodb.org/apt/ubuntu/dists/noble/mongodb-org/8.0/multiverse/binary-amd64/$deb"
curl --fail --silent --show-error --location --retry 2 --max-time 120 --output "$scratch/$deb" "$url"
printf '%s  %s\n' "$sha256" "$scratch/$deb" | sha256sum --check --status
dpkg-deb --extract "$scratch/$deb" "$scratch/mongo"
mongod="$scratch/mongo/usr/bin/mongod"
{
  git rev-parse HEAD
  go version
  printf 'package=%s\npackage_sha256=%s\n' "$url" "$sha256"
  "$mongod" --version
} > "$evidence/provenance.txt"

mkdir -- "$scratch/db"
openssl rand -hex 48 > "$scratch/mongo-key"
port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')
"$mongod" --dbpath "$scratch/db" --bind_ip 127.0.0.1 --port "$port" --nounixsocket \
  --replSet mantis-execution-bulk-role-probe --auth --keyFile "$scratch/mongo-key" \
  --wiredTigerCacheSizeGB 0.25 --logpath "$scratch/mongo.log" > "$scratch/mongo-process.log" 2>&1 &
mongo_pid=$!
deadline=$((SECONDS + 60))
until grep -Fq '"msg":"Waiting for connections"' "$scratch/mongo.log" 2>/dev/null; do
  if (( SECONDS >= deadline )) || [[ $(jobs -pr) != "$mongo_pid" ]]; then
    printf 'Authenticated MongoDB fixture failed to start.\n' >&2
    exit 1
  fi
  sleep 1
done

go run -mod=readonly -p=2 e2e/mantis/execution-mongodb-bulk-role-probe.go "$port" > "$evidence/result.json"
