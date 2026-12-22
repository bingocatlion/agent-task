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

# Use the same Noble package as the MongoDB storage contract in platform.yml.
deb=mongodb-org-server_8.0.32_amd64.deb
deb_sha256=a6f0d74f63fa232a8cada49580368f4c29022d6b13ec157a7a816aaa8ce4203b
deb_url="https://repo.mongodb.org/apt/ubuntu/dists/noble/mongodb-org/8.0/multiverse/binary-amd64/$deb"
replica_set=mantis-execution-coverage
package=agentflow/internal/runstore/mongodb
if [[ $(uname -s) != Linux || $(uname -m) != x86_64 ]]; then
  printf 'The pinned MongoDB fixture binary requires Linux x86-64.\n' >&2
  exit 2
fi

scratch=$(mktemp -d "$evidence/.work.XXXXXX")
profile="$evidence/.coverage-${scratch##*.}.out"
mongo_pid=''

# shellcheck disable=SC2329  # Called by the EXIT trap.
cleanup() {
  local status=$? cleanup_status=0 attempt log
  trap - EXIT
  trap '' INT TERM
  if [[ -n $mongo_pid ]]; then
    if [[ $(jobs -pr) == "$mongo_pid" ]]; then
      kill -TERM "$mongo_pid" 2>/dev/null || true
      for ((attempt = 0; attempt < 15; attempt++)); do
        [[ $(jobs -pr) == "$mongo_pid" ]] || break
        sleep 1
      done
      if [[ $(jobs -pr) == "$mongo_pid" ]]; then
        kill -KILL "$mongo_pid" 2>/dev/null || true
        cleanup_status=1
      fi
    fi
    wait "$mongo_pid" || cleanup_status=$?
  fi
  for log in mongodb.log mongodb-process.log; do
    if [[ -f $scratch/$log ]]; then
      mv -- "$scratch/$log" "$evidence/$log" || cleanup_status=$?
    fi
  done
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
  printf 'package=%s\npackage_sha256=%s\n' "$deb_url" "$deb_sha256"
} > "$evidence/provenance.txt"
curl --fail --silent --show-error --location --retry 2 --max-time 120 --output "$scratch/$deb" "$deb_url"
printf '%s  %s\n' "$deb_sha256" "$scratch/$deb" | sha256sum --check
dpkg-deb --extract "$scratch/$deb" "$scratch/mongo"
mongod="$scratch/mongo/usr/bin/mongod"
"$mongod" --version >> "$evidence/provenance.txt"
mkdir -- "$scratch/db"

port=$(python3 - <<'PY'
import socket

with socket.socket() as listener:
    listener.bind(("127.0.0.1", 0))
    print(listener.getsockname()[1])
PY
)
"$mongod" --dbpath "$scratch/db" --bind_ip 127.0.0.1 --port "$port" --nounixsocket \
  --replSet "$replica_set" --wiredTigerCacheSizeGB 0.25 --setParameter enableTestCommands=1 \
  --logpath "$scratch/mongodb.log" > "$scratch/mongodb-process.log" 2>&1 &
mongo_pid=$!

startup_failed() {
  local child_status=0
  printf 'MongoDB fixture failed while %s. Raw diagnostics are in the private evidence directory.\n' "$1" >&2
  if [[ $(jobs -pr) != "$mongo_pid" ]]; then
    wait "$mongo_pid" || child_status=$?
    printf 'mongod exited with status %s.\n' "$child_status" >&2
    mongo_pid=''
  fi
  python3 - "$scratch/mongodb.log" <<'PY' >&2
import json
from pathlib import Path
import re
import sys

log = Path(sys.argv[1])
if log.is_file():
    events = []
    for line in log.read_text(errors="replace").splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if event.get("s") not in {"E", "F"}:
            continue
        message = re.sub(r"[^a-zA-Z0-9 ._():-]", "?", event.get("msg", ""))[:180]
        detail = event.get("attr", {}).get("error", {})
        code = detail.get("codeName", "") if isinstance(detail, dict) else ""
        if not isinstance(code, str) or not re.fullmatch(r"[A-Za-z0-9_]*", code):
            code = ""
        events.append(f"mongod {event['s']}: {message}" + (f" ({code})" if code else ""))
    if events:
        print("\n".join(events[-5:]))
PY
  exit 1
}

deadline=$((SECONDS + 60))
until grep -Fq '"msg":"Waiting for connections"' "$scratch/mongodb.log" 2>/dev/null; do
  if (( SECONDS >= deadline )) || [[ $(jobs -pr) != "$mongo_pid" ]]; then
    startup_failed 'starting the loopback server'
  fi
  sleep 1
done

# The existing MongoDB fixture admin uses the Go driver's replSetInitiate
# command. Use the same command with this single, unauthenticated member.
cat > "$scratch/replica.go" <<'GO'
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

func configure(address, replicaSet string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	base := "mongodb://" + address + "/?"
	direct, err := mongo.Connect(options.Client().ApplyURI(base + "directConnection=true"))
	if err != nil {
		return fmt.Errorf("connect to MongoDB: %w", err)
	}
	defer direct.Disconnect(ctx)
	member := bson.D{{Key: "_id", Value: 0}, {Key: "host", Value: address}}
	config := bson.D{{Key: "_id", Value: replicaSet}, {Key: "members", Value: bson.A{member}}}
	command := bson.D{{Key: "replSetInitiate", Value: config}}
	if err := direct.Database("admin").RunCommand(ctx, command).Err(); err != nil {
		return fmt.Errorf("initialize MongoDB replica set: %w", err)
	}
	replica, err := mongo.Connect(options.Client().ApplyURI(base + "replicaSet=" + replicaSet))
	if err != nil {
		return fmt.Errorf("connect to MongoDB replica set: %w", err)
	}
	defer replica.Disconnect(ctx)
	if err := replica.Ping(ctx, readpref.Primary()); err != nil {
		return fmt.Errorf("wait for MongoDB primary: %w", err)
	}
	return nil
}

func main() {
	if err := configure(os.Args[1], os.Args[2]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println("MongoDB replica primary ready")
}
GO
if ! go run -mod=readonly "$scratch/replica.go" "127.0.0.1:$port" "$replica_set" > "$evidence/fixture.log" 2>&1; then
  startup_failed 'initializing the replica set and selecting its primary'
fi
uri="mongodb://127.0.0.1:$port/?replicaSet=$replica_set"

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
