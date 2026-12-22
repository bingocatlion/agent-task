#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set +x
set -euo pipefail
umask 077

if [[ $# -ne 1 ]]; then
  echo "Usage: $0 evidence-directory" >&2
  exit 2
fi

mkdir -p -- "$1"
evidence=$(cd -- "$1" && pwd -P)
if [[ -n $(ls -Aq -- "$evidence") ]]; then
  echo 'The evidence directory must be empty.' >&2
  exit 2
fi
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.."

image=mysql:8.4.13@sha256:dda33f32f0a2dce4cdbf3ffc3ea4db2a99d8f3fa4f22ad41986995f5b9fa46e5
docker_socket=${MANTIS_MYSQL_COVERAGE_DOCKER_SOCKET:-/var/run/docker.sock}
if [[ $docker_socket != /* || ! -S $docker_socket ]]; then
  echo 'The MySQL coverage fixture needs a local Docker Unix socket.' >&2
  exit 2
fi

docker_local() {
  env -u DOCKER_CONTEXT -u DOCKER_HOST -u DOCKER_TLS -u DOCKER_TLS_VERIFY -u DOCKER_CERT_PATH -u DOCKER_API_VERSION \
    docker --host "unix://$docker_socket" "$@"
}

scratch=$(mktemp -d)
cleanup() {
  local status=$? cleanup_status=0 kind id
  trap - EXIT
  trap '' INT TERM
  for kind in codec candidate; do
    if [[ -s $scratch/$kind.cid ]]; then
      id=$(<"$scratch/$kind.cid")
      docker_local logs --tail 200 "$id" > "$evidence/mysql-$kind.log" 2>&1 || true
      docker_local rm --force --volumes "$id" >> "$evidence/cleanup.log" 2>&1 || cleanup_status=$?
    fi
  done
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

docker_local pull --platform linux/amd64 "$image" > "$evidence/mysql-pull.log" 2>&1 || {
  status=$?
  cat "$evidence/mysql-pull.log" >&2
  exit "$status"
}
docker_local image inspect "$image" --format '{{.Os}}/{{.Architecture}} {{.Id}} {{json .RepoDigests}}' > "$evidence/image.txt"

start_mysql() {
  local kind=$1 database=$2 password=$3 id mapping port version attempt
  MYSQL_ROOT_PASSWORD="$password" docker_local run --detach --pull never --platform linux/amd64 \
    --cidfile "$scratch/$kind.cid" --publish 127.0.0.1::3306 \
    --tmpfs /var/lib/mysql:rw,size=512m,mode=1777 \
    --env MYSQL_ROOT_PASSWORD --env MYSQL_ROOT_HOST=% --env "MYSQL_DATABASE=$database" \
    "$image" --event-scheduler=OFF --performance-schema=ON --innodb-buffer-pool-size=64M >/dev/null || return
  id=$(<"$scratch/$kind.cid")
  mapping=$(docker_local port "$id" 3306/tcp) || return
  if [[ ! $mapping =~ ^127\.0\.0\.1:([0-9]+)$ ]]; then
    echo "MySQL $kind fixture did not publish a loopback TCP port." >&2
    return 1
  fi
  port=${BASH_REMATCH[1]}

  for ((attempt = 0; attempt < 60; attempt++)); do
    # The entrypoint's temporary server disables TCP during initialization.
    # shellcheck disable=SC2016 # MySQL credentials expand only inside the container.
    if version=$(docker_local exec "$id" sh -ec '
      export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"
      exec mysql --connect-timeout=2 --protocol=tcp --host=127.0.0.1 --user=root \
        --database="$MYSQL_DATABASE" --batch --skip-column-names --execute="SELECT VERSION()"
    ' 2> "$evidence/mysql-$kind-readiness.log"); then
      if [[ $version != 8.4.13 ]]; then
        echo "MySQL $kind fixture reported unexpected version $version." >&2
        return 1
      fi
      printf 'version=%s\nport=%s\n' "$version" "$port" >> "$evidence/mysql-$kind-readiness.log"
      printf '%s\n' "$port"
      return 0
    fi
    sleep 2
  done
  echo "MySQL $kind fixture never accepted an authenticated TCP query." >&2
  return 1
}

codec_db=mantis_test_reverse_codec_coverage
candidate_db=mantis_test_reverse_candidate_coverage
codec_password=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
candidate_password=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
codec_port=$(start_mysql codec "$codec_db" "$codec_password")
candidate_port=$(start_mysql candidate "$candidate_db" "$candidate_password")

print_test_diagnostics() {
  CODEC_PASSWORD="$codec_password" CANDIDATE_PASSWORD="$candidate_password" python3 - "$evidence" <<'PY' >&2
import os
from pathlib import Path
import re
import sys

root = Path(sys.argv[1])
# The candidate test also generates role passwords with crypto/rand.Text.
role_password = re.compile(r"(?<![A-Z2-7])[A-Z2-7]{26}(?![A-Z2-7])")
for name in ("tests.jsonl", "go-stderr.log"):
    text = (root / name).read_text(encoding="utf-8", errors="replace")
    for key in ("CODEC_PASSWORD", "CANDIDATE_PASSWORD"):
        text = text.replace(os.environ[key], "[redacted]")
    if text:
        print(f"--- {name} ---")
        print(role_password.sub("[redacted]", text), end="")
PY
}

profile=$scratch/coverage.out
MANTIS_EXECUTION_TEST_REVERSE_MYSQL_CODEC_DSN="root:$codec_password@tcp(127.0.0.1:$codec_port)/$codec_db?parseTime=true" \
MANTIS_EXECUTION_TEST_REVERSE_MYSQL_CANDIDATE_DSN="root:$candidate_password@tcp(127.0.0.1:$candidate_port)/$candidate_db?parseTime=true" \
  go test -mod=readonly -count=1 -timeout=10m -covermode=set -coverpkg=agentflow/internal/... \
    -coverprofile="$profile" -json ./internal/executionstorage > "$evidence/tests.jsonl" 2> "$evidence/go-stderr.log" || {
  status=$?
  print_test_diagnostics || true
  exit "$status"
}

anchors=(TestMySQLReverseManifestRowsLive TestMySQLReverseCandidateJournalLive)
if ! python3 - "$evidence/tests.jsonl" "${anchors[@]}" <<'PY'
import json
import sys

required = set(sys.argv[2:])
passed = set()
with open(sys.argv[1], encoding="utf-8") as events:
    for line in events:
        event = json.loads(line)
        if event.get("Package") == "agentflow/internal/executionstorage" and event.get("Action") == "pass":
            passed.add(event.get("Test"))

if missing := required - passed:
    sys.exit("Missing MySQL fixture test passes: " + ", ".join(sorted(missing)))
PY
then
  print_test_diagnostics || true
  exit 1
fi
# Reject a profile that lacks exercised blocks from the selected package.
if ! awk 'NR == 1 && $0 != "mode: set" { exit 1 }
  $1 ~ /^agentflow\/internal\/executionstorage\// && $3 == 1 { hit = 1 }
  END { exit !hit }' "$profile"; then
  echo 'MySQL fixture did not produce a set-mode profile with execution storage coverage.' >&2
  print_test_diagnostics || true
  exit 1
fi
mv -- "$profile" "$evidence/coverage.out"
printf 'PASS %s\n' "${anchors[@]}"
