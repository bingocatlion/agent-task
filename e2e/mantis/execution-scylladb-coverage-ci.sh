#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set +x
set -euo pipefail
umask 077

if (( $# != 1 )); then
  printf 'usage: %s evidence-directory\n' "${0##*/}" >&2
  exit 2
fi
mkdir -p "$1"
evidence=$(cd "$1" && pwd -P)
repository=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)
cd "$repository"
if [[ -n $(ls -Aq -- "$evidence") ]]; then
  printf 'Use an empty evidence directory so previous results cannot be mistaken for this run.\n' >&2
  exit 2
fi
if [[ $(go env GOOS GOARCH | paste -sd / -) != linux/amd64 ]]; then
  printf 'Use native Linux amd64 to match the platform coverage profiles.\n' >&2
  exit 2
fi
go version > "$evidence/go-version.txt"

# This 2025.1.17 manifest list is shared with the native-chain acceptance.
# Its linux/amd64 child is sha256:eb60bcdd04cc234395d8cacae6f82eee80fea707e4e9035eae0cc3e93283b354.
image=scylladb/scylla@sha256:2d7aedec565b377035a0f254968c2020064cc6bde4cac59afe1c819dc7995682
docker_socket=${MANTIS_SCYLLADB_COVERAGE_DOCKER_SOCKET:-/var/run/docker.sock}
if [[ $docker_socket != /* || ! -S $docker_socket ]]; then
  printf 'The ScyllaDB coverage fixture needs a local Docker Unix socket.\n' >&2
  exit 2
fi

docker_local() {
  local limit=$1
  shift
  timeout "$limit" env -u DOCKER_CONTEXT -u DOCKER_HOST -u DOCKER_TLS -u DOCKER_TLS_VERIFY -u DOCKER_CERT_PATH -u DOCKER_API_VERSION \
    docker --host "unix://$docker_socket" "$@"
}

scratch=$(mktemp -d)
cleanup() {
  local result=$? cleanup_status=0
  trap - EXIT
  trap '' INT TERM
  if [[ -s $scratch/container.id ]]; then
    local container
    container=$(<"$scratch/container.id")
    docker_local 15s logs --tail 200 "$container" > "$evidence/scylla.log" 2>&1 || true
    docker_local 30s rm --force --volumes "$container" > "$evidence/cleanup.log" 2>&1 || cleanup_status=$?
  fi
  rm -rf -- "$scratch" || cleanup_status=$?
  printf 'fixture_exit=%s\ncleanup_exit=%s\n' "$result" "$cleanup_status" > "$evidence/status.txt"
  if (( result != 0 )); then
    exit "$result"
  fi
  exit "$cleanup_status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

docker_local 5m pull --platform linux/amd64 "$image" > "$evidence/image-pull.log" 2>&1
printf 'reference=%s\n' "$image" > "$evidence/image.txt"
docker_local 15s image inspect "$image" --format '{{.Os}}/{{.Architecture}} {{.Id}} {{json .RepoDigests}}' >> "$evidence/image.txt"
grep -q '^linux/amd64 ' "$evidence/image.txt"
docker_local 30s run --detach --pull never --platform linux/amd64 --cidfile "$scratch/container.id" \
  --publish 127.0.0.1::9042 "$image" \
  --rpc-address 0.0.0.0 --broadcast-rpc-address 127.0.0.1 \
  --smp 2 --memory 1536M --overprovisioned 1 --developer-mode 1 > "$evidence/container-start.log" 2>&1
container=$(<"$scratch/container.id")
mapping=$(docker_local 10s port "$container" 9042/tcp)
if [[ ! $mapping =~ ^127\.0\.0\.1:([0-9]+)$ ]]; then
  printf 'ScyllaDB fixture did not publish a single loopback endpoint.\n' >&2
  exit 1
fi
export MANTIS_EXECUTION_TEST_SCYLLADB_HOST=127.0.0.1
export MANTIS_EXECUTION_TEST_SCYLLADB_PORT=${BASH_REMATCH[1]}
export MANTIS_EXECUTION_TEST_SCYLLADB_DATACENTER=datacenter1

ready=0
for ((attempt = 0; attempt < 30; attempt++)); do
  if docker_local 5s exec "$container" cqlsh -e 'SELECT data_center, rpc_address FROM system.local;' > "$scratch/readiness" 2>&1 &&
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
  printf 'ScyllaDB fixture did not advertise and accept its loopback endpoint.\n' >&2
  exit 1
fi

# These tests call the Execution HTTP transport and repository in the
# instrumented process. The separately packaged service/Runner tests remain in
# native acceptance, and the peer helper runs only through its parent fixture.
tests='^(TestScyllaExecution|TestScyllaNativeExecutionHTTPDispatchApprovalAndScopedLiveOutput$|TestScyllaFixedExecutionMCPConfigurationRoutes$|TestScyllaIssueCalendar)'
external='^TestScyllaExecution(Binary|WorkerBinary|NativeWorkerProcessTakeover$|NativeRunner(PersistsTerminalOutput|MaintenanceThroughFixedHTTP|UsesFrozenSandboxAndCurrentCredential|RemovesOriginalRunWorkspace)$|NativeWorkspaceCleanupAndReleaseRecovery$|FixedAdmissionEnqueueBatchProcessPeer$)'
unset MANTIS_EXECUTION_PLAYWRIGHT
test_status=0
go test -mod=readonly -p=1 -count=1 -timeout=18m -json \
  -covermode=set -coverpkg=agentflow/internal/... -coverprofile="$scratch/coverage.out" \
  -run "$tests" -skip "$external" ./internal/runstore/scylladb ./internal/httpapi \
  > "$evidence/tests.jsonl" 2> "$evidence/tests.stderr.log" || test_status=$?
if (( test_status != 0 )); then
  # Verbose fixture output can contain ephemeral session or receipt values.
  printf 'ScyllaDB Go tests failed (exit %s). See private tests.jsonl and tests.stderr.log.\n' "$test_status" >&2
  exit "$test_status"
fi

python3 - "$evidence/tests.jsonl" <<'PY'
import json
import sys
from collections import Counter

required = {
    ("agentflow/internal/httpapi", "TestScyllaNativeExecutionHTTPDispatchApprovalAndScopedLiveOutput"),
    ("agentflow/internal/runstore/scylladb", "TestScyllaExecutionFixedNativeIntermediateApprovalFencesResume"),
}
events = {}
skipped = []
with open(sys.argv[1], encoding="utf-8") as stream:
    for line in stream:
        event = json.loads(line)
        test = event.get("Test")
        action = event.get("Action")
        package = event.get("Package")
        if test and action == "skip":
            root_test = test.split("/", 1)[0]
            if (package, root_test) in required:
                raise SystemExit(f"Required real ScyllaDB test skipped: {package}::{root_test}")
            skipped.append((package, root_test))
        key = (package, test)
        if key in required:
            events.setdefault(key, Counter())[action] += 1
if skipped:
    print(f"Optional ScyllaDB skip events: {len(skipped)} (details in private tests.jsonl)")
for key in sorted(required):
    actual = events.get(key, {})
    if actual.get("run") != 1 or actual.get("pass") != 1 or actual.get("fail"):
        raise SystemExit(f"Required real ScyllaDB test did not run and pass: {key[0]}::{key[1]}")
    print(f"Verified real ScyllaDB PASS: {key[0]}::{key[1]}")
PY

if ! grep -qx 'mode: set' "$scratch/coverage.out" ||
  ! grep -Eq '^agentflow/internal/runstore/scylladb/.* [1-9][0-9]*$' "$scratch/coverage.out"; then
  printf 'Expected set-mode coverage containing an exercised ScyllaDB storage block.\n' >&2
  exit 1
fi
mv "$scratch/coverage.out" "$evidence/coverage.out"
