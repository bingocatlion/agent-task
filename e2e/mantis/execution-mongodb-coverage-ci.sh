#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set +x
set -euo pipefail
umask 077

if [[ $# != 1 ]]; then
  printf 'usage: %s evidence-directory\n' "$0" >&2
  exit 2
fi

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
mkdir -p -- "$1"
evidence=$(cd -- "$1" && pwd -P)
if [[ -n $(ls -Aq -- "$evidence") ]]; then
  printf 'Choose an empty evidence directory: %s\n' "$evidence" >&2
  exit 2
fi
cd "$root"

# MongoDB 8.0.32 is the version used by the repository's storage fixtures.
# Pin the official multi-platform index so the CI image is reproducible.
image=mongo:8.0.32@sha256:d0d926f94df099bff534b7ee5b5986458131a22489dfff8664509af0c1e2ca9c
replica_set=mantis-execution-coverage
package=agentflow/internal/runstore/mongodb
docker_socket=${MANTIS_MONGODB_COVERAGE_DOCKER_SOCKET:-/var/run/docker.sock}
if [[ $docker_socket != /* || ! -S $docker_socket ]]; then
  printf 'The MongoDB coverage fixture requires a local Docker Unix socket.\n' >&2
  exit 2
fi

docker_local() {
  env -u DOCKER_CONTEXT -u DOCKER_HOST -u DOCKER_TLS -u DOCKER_TLS_VERIFY -u DOCKER_CERT_PATH -u DOCKER_API_VERSION \
    docker --host "unix://$docker_socket" "$@"
}

scratch=$(mktemp -d "$evidence/.work.XXXXXX")
profile="$evidence/.coverage-${scratch##*.}.out"

# shellcheck disable=SC2329  # Called by the EXIT trap.
cleanup() {
  local status=$? cleanup_status=0 container_id network_id
  trap - EXIT
  trap '' INT TERM
  if [[ -s $scratch/container.id ]]; then
    container_id=$(<"$scratch/container.id")
    docker_local logs --tail 200 "$container_id" > "$evidence/mongodb.log" 2>&1 || true
    docker_local rm --force --volumes "$container_id" >> "$evidence/cleanup.log" 2>&1 || cleanup_status=$?
  fi
  if [[ -s $scratch/network.id ]]; then
    network_id=$(<"$scratch/network.id")
    docker_local network rm "$network_id" >> "$evidence/cleanup.log" 2>&1 || cleanup_status=$?
  fi
  rm -rf -- "$scratch" || cleanup_status=$?
  if (( status == 0 && cleanup_status == 0 )); then
    mv -- "$profile" "$evidence/coverage.out" || status=$?
  fi
  rm -f -- "$profile" || cleanup_status=$?
  printf 'fixture_exit=%s\ncleanup_exit=%s\n' "$status" "$cleanup_status" > "$evidence/status.txt"
  if (( status != 0 )); then
    exit "$status"
  fi
  exit "$cleanup_status"
}
trap 'cleanup' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

{
  git rev-parse HEAD
  go version
  printf 'image=%s\n' "$image"
} > "$evidence/provenance.txt"
docker_local pull --quiet "$image"
docker_local image inspect "$image" --format '{{.Id}} {{.Os}}/{{.Architecture}} {{json .RepoDigests}}' >> "$evidence/provenance.txt"
docker_local network create "mantis-mongo-coverage-${scratch##*.}" > "$scratch/network.id"

# Use the same port inside and outside Docker so replica discovery works from
# the normal Go driver, with the published port bound only to IPv4 loopback.
port=$(python3 - <<'PY'
import socket

with socket.socket() as listener:
    listener.bind(("127.0.0.1", 0))
    print(listener.getsockname()[1])
PY
)
docker_local create --pull never --cidfile "$scratch/container.id" --init --network "$(<"$scratch/network.id")" \
  --publish "127.0.0.1:$port:$port" --user 999:999 --env HOME=/data/db \
  --tmpfs /data/db:uid=999,gid=999,mode=0700 --tmpfs /data/configdb:uid=999,gid=999,mode=0700 \
  --entrypoint mongod "$image" --port "$port" --bind_ip_all --replSet "$replica_set" \
  --wiredTigerCacheSizeGB 0.25 --setParameter enableTestCommands=1 >/dev/null
container_id=$(<"$scratch/container.id")
docker_local start "$container_id" >/dev/null

mongo() {
  docker_local exec "$container_id" mongosh --norc --quiet "$1" --eval "$2"
}

wait_for_mongo() {
  local uri=$1 check=$2 phase=$3 deadline=$((SECONDS + 60))
  until mongo "$uri" "$check" > "$scratch/readiness.log" 2>&1; do
    if (( SECONDS >= deadline )) || [[ $(docker_local inspect --format '{{.State.Running}}' "$container_id") != true ]]; then
      cat "$scratch/readiness.log" >> "$evidence/fixture.log"
      printf 'MongoDB fixture did not reach %s\n' "$phase" >&2
      return 1
    fi
    sleep 1
  done
  printf '%s ready\n' "$phase" >> "$evidence/fixture.log"
}

direct_uri="mongodb://127.0.0.1:$port/?directConnection=true&serverSelectionTimeoutMS=1000"
uri="mongodb://127.0.0.1:$port/?replicaSet=$replica_set"
wait_for_mongo "$direct_uri" 'if (!db.adminCommand({ping: 1}).ok) quit(1)' 'MongoDB server'
mongo "$direct_uri" "const result = rs.initiate({_id: '$replica_set', members: [{_id: 0, host: 'localhost:$port'}]});
if (!result.ok) { printjson(result); quit(1) }" >> "$evidence/fixture.log"
wait_for_mongo "$uri&serverSelectionTimeoutMS=1000" \
  "const hello = db.hello(); if (!hello.isWritablePrimary || hello.setName !== '$replica_set') quit(1)" \
  'MongoDB replica primary'

test_status=0
# This private fixture permits the lost-commit fault and large-payload cases.
# Primary-election cases require multiple members and keep their native skip.
MANTIS_EXECUTION_TEST_MONGODB_URI="$uri" MANTIS_EXECUTION_TEST_MONGODB_CLI='' \
  MANTIS_EXECUTION_TEST_MONGODB_FAULTS=1 MANTIS_EXECUTION_TEST_MONGODB_FAILOVER=0 \
  MANTIS_MONGO_LARGE_ASSET_TEST=1 MANTIS_EXECUTION_TEST_MONGODB_LARGE_PAYLOAD=1 \
  go test -mod=readonly -p=2 -parallel=1 -count=1 -timeout=12m -json \
    -covermode=set -coverpkg=agentflow/internal/... -coverprofile="$profile" \
    ./internal/runstore/mongodb > "$evidence/tests.jsonl" 2> "$evidence/go-test.stderr.log" || test_status=$?

report_status=0
python3 - "$evidence" "$profile" "$package" "$test_status" <<'PY' || report_status=$?
import json
from pathlib import Path
import re
import sys

evidence = Path(sys.argv[1])
coverage = Path(sys.argv[2])
package = sys.argv[3]
test_status = int(sys.argv[4])
required = {
    "TestDispatchCatalogReplicaSet",
    "TestMongoExecutionDispatch",
    "TestMongoExecutionDispatchRetriesLostCommitReply",
    "TestMongoExecutionAccountsBootstrapAndProfileIsolation",
    "TestMongoFixedDispatchBatchCommitsBeforeAcknowledging",
    "TestMongoIssueDispatchAtomicallyReplaysOriginalTaskAndRun",
    "TestMongoProjectScheduleClaimsReplaysAndKeepsScope",
    "TestMongoWorkspaceCheckpointHandoffStreamAndRestore",
    "TestMongoAssets64MiBSkillPackage",
    "TestMongoRunnerTaskFullSkillBudget",
    "TestMySQLMongoIssueDispatchStageReplicaSet",
}
multi_member = {
    "TestMongoExecutionDecisionSurvivesPrimaryChange",
    "TestMongoExecutionDispatchSurvivesPrimaryChange",
    "TestMongoRunnerTaskCompletionSurvivesPrimaryChange",
}
results = {}
locations = {}
package_result = None
with (evidence / "tests.jsonl").open() as stream:
    for line in stream:
        event = json.loads(line)
        action = event.get("Action")
        if event.get("Package") != package:
            continue
        name = event.get("Test")
        if action in {"pass", "skip", "fail"}:
            if name:
                results[name] = action
            else:
                package_result = action
        elif action == "output" and name:
            for location in re.findall(r"(?m)^\s*(\w+_test\.go:\d+):", event.get("Output", "")):
                locations.setdefault(name, set()).add(location)

passed = sorted(name for name, action in results.items() if action == "pass")
skipped = {name for name, action in results.items() if action == "skip"}
failed = sorted(name for name, action in results.items() if action == "fail")
missing = sorted(required - set(passed))
unexpected_skips = sorted(skipped - multi_member)

blocks = {}
if coverage.is_file():
    with coverage.open() as stream:
        if stream.readline().rstrip() != "mode: set":
            raise SystemExit("Expected a set-mode Go coverage profile")
        for line in stream:
            location, statements, hits = line.split()
            if location.startswith(package + "/"):
                previously_hit = blocks.get(location, (0, False))[1]
                blocks[location] = (int(statements), previously_hit or int(hits) > 0)
statements = sum(count for count, hit in blocks.values())
covered = sum(count for count, hit in blocks.values() if hit)
summary = {
    "package": package,
    "go_test_exit": test_status,
    "package_result": package_result,
    "passed_tests": passed,
    "failed_tests": failed,
    "failed_test_locations": {name: sorted(locations[name]) for name in failed if name in locations},
    "declared_topology_skips": sorted(skipped & multi_member),
    "unexpected_skips": unexpected_skips,
    "required_tests_not_passed": missing,
    "package_statements": statements,
    "package_covered_statements": covered,
}
(evidence / "test-summary.json").write_text(json.dumps(summary, indent=2) + "\n")
print(f"{package}: {len(passed)} passed, {len(skipped)} skipped, {len(failed)} failed; "
      f"{covered}/{statements} package statements covered")
if missing:
    print("Required tests without a PASS event: " + ", ".join(missing), file=sys.stderr)
if unexpected_skips:
    print("Unexpected skips: " + ", ".join(unexpected_skips), file=sys.stderr)
if failed:
    for name in failed:
        sources = ", ".join(sorted(locations.get(name, ()))) or "see private test log"
        print(f"Failed test {name} ({sources})", file=sys.stderr)
if test_status or package_result != "pass" or missing or unexpected_skips or failed or not covered:
    raise SystemExit(1)
PY
if (( test_status != 0 )); then
  printf 'go test exited %s. Local diagnostics are in tests.jsonl and go-test.stderr.log.\n' "$test_status" >&2
  exit "$test_status"
fi
exit "$report_status"
