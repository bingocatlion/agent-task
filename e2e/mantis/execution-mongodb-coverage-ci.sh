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
tapd_package=agentflow/internal/httpapi
tapd_test=TestMongoFixedExecutionTAPDIssues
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
    -covermode=set -coverpkg=agentflow/internal/... -coverprofile="$scratch/runstore.out" \
    ./internal/runstore/mongodb > "$evidence/tests.jsonl" 2> "$evidence/go-test.stderr.log" || test_status=$?

tapd_status=0
# The fixed HTTP test creates its own MongoDB database and loopback TAPD MCP.
# Keep its browser-only branch disabled for this HTTP contract run.
MANTIS_EXECUTION_TEST_MONGODB_URI="$uri" MANTIS_EXECUTION_PLAYWRIGHT='' \
  go test -mod=readonly -p=2 -parallel=1 -count=1 -timeout=3m -json \
    -covermode=set -coverpkg=agentflow/internal/... -coverprofile="$scratch/tapd-http.out" \
    -run "^${tapd_test}\$" ./internal/httpapi \
    > "$evidence/tapd-tests.jsonl" 2> "$evidence/tapd-go-test.stderr.log" || tapd_status=$?

report_status=0
python3 - "$evidence" "$scratch" "$profile" "$package" "$test_status" \
  "$tapd_package" "$tapd_test" "$tapd_status" <<'PY' || report_status=$?
import json
from pathlib import Path
import re
import sys

evidence = Path(sys.argv[1])
scratch = Path(sys.argv[2])
coverage = Path(sys.argv[3])
package = sys.argv[4]
test_status = int(sys.argv[5])
tapd_package, tapd_test = sys.argv[6:8]
tapd_status = int(sys.argv[8])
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


def read_events(path, target_package):
    results, locations, runs = {}, {}, {}
    package_result = None
    with path.open() as stream:
        for line in stream:
            event = json.loads(line)
            if event.get("Package") != target_package:
                continue
            action, name = event.get("Action"), event.get("Test")
            if action in {"pass", "skip", "fail"}:
                if name:
                    results[name] = action
                else:
                    package_result = action
            elif action == "run" and name:
                runs[name] = runs.get(name, 0) + 1
            elif action == "output" and name:
                for location in re.findall(r"(?m)^\s*(\w+_test\.go:\d+):", event.get("Output", "")):
                    locations.setdefault(name, set()).add(location)
    return results, locations, runs, package_result


def read_profile(path):
    blocks = {}
    if path.is_file():
        with path.open() as stream:
            if stream.readline().rstrip() != "mode: set":
                raise SystemExit(f"Expected set-mode Go coverage in {path.name}")
            for line in stream:
                location, statements, hits = line.split()
                add_block(blocks, location, int(statements), int(hits) > 0)
    return blocks


def add_block(blocks, location, statements, hit):
    old_statements, old_hit = blocks.get(location, (statements, False))
    if old_statements != statements:
        raise SystemExit(f"Coverage profiles disagree on statement count for {location}")
    blocks[location] = (statements, old_hit or hit)


def coverage_counts(blocks, prefix):
    statements = covered = 0
    for location, (count, hit) in blocks.items():
        if location.startswith(prefix):
            statements += count
            if hit:
                covered += count
    return statements, covered


results, locations, _, package_result = read_events(evidence / "tests.jsonl", package)
tapd_results, tapd_locations, tapd_runs, tapd_package_result = read_events(evidence / "tapd-tests.jsonl", tapd_package)
tapd_passed = (tapd_status == 0 and tapd_package_result == "pass" and tapd_runs.get(tapd_test) == 1
               and tapd_results.get(tapd_test) == "pass"
               and all(action == "pass" and (name == tapd_test or name.startswith(tapd_test + "/"))
                       for name, action in tapd_results.items()))

passed = sorted(name for name, action in results.items() if action == "pass")
skipped = {name for name, action in results.items() if action == "skip"}
failed = sorted(name for name, action in results.items() if action == "fail")
missing = sorted(required - set(passed))
unexpected_skips = sorted(skipped - multi_member)

blocks = read_profile(scratch / "runstore.out")
tapd_blocks = read_profile(scratch / "tapd-http.out")
statements, covered = coverage_counts(blocks, package + "/")
tapd_statements, tapd_covered = coverage_counts(tapd_blocks, package + "/issue_tapd.go:")
tapd_summary = {
    "package": tapd_package,
    "test": tapd_test,
    "go_test_exit": tapd_status,
    "package_result": tapd_package_result,
    "test_result": tapd_results.get(tapd_test),
    "passed": tapd_passed,
    "failed_test_locations": {name: sorted(tapd_locations.get(name, ()))
                              for name, action in tapd_results.items() if action == "fail"},
    "mongo_tapd_statements": tapd_statements,
    "mongo_tapd_covered_statements": tapd_covered,
}
if tapd_passed:
    tapd_summary["passed_assertions"] = [
        "Denied import leaves the provider untouched and revoked authority cannot commit",
        "Provider failure and mismatched identity are rejected before a successful resync preserves the stored issue lifecycle",
        "Repeated import and resync preserve the original identity and audit history",
        "Concurrent cross-project import leaves exactly one issue and replay returns that issue without a second audit entry",
    ]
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
    "tapd_http": tapd_summary,
}
(evidence / "test-summary.json").write_text(json.dumps(summary, indent=2) + "\n")
print(f"{package}: {len(passed)} passed, {len(skipped)} skipped, {len(failed)} failed; "
      f"{covered}/{statements} package statements covered")
print(f"{tapd_test}: {'PASS' if tapd_passed else 'required PASS not observed'}; "
      f"{tapd_covered}/{tapd_statements} MongoDB TAPD statements covered")
if missing:
    print("Required tests without a PASS event: " + ", ".join(missing), file=sys.stderr)
if unexpected_skips:
    print("Unexpected skips: " + ", ".join(unexpected_skips), file=sys.stderr)
if failed:
    for name in failed:
        sources = ", ".join(sorted(locations.get(name, ()))) or "see private test log"
        print(f"Failed test {name} ({sources})", file=sys.stderr)
if not tapd_passed:
    for name, action in tapd_results.items():
        if action != "pass":
            sources = ", ".join(sorted(tapd_locations.get(name, ()))) or "see private test log"
            print(f"TAPD test {name} returned {action} ({sources})", file=sys.stderr)
if (test_status or package_result != "pass" or missing or unexpected_skips or failed or not covered
        or not tapd_passed or not tapd_covered):
    raise SystemExit(1)

for location, (statements, hit) in tapd_blocks.items():
    add_block(blocks, location, statements, hit)
with coverage.open("w") as stream:
    stream.write("mode: set\n")
    for location, (statements, hit) in sorted(blocks.items()):
        stream.write(f"{location} {statements} {int(hit)}\n")
PY
if (( test_status != 0 )); then
  printf 'go test exited %s. Local diagnostics are in tests.jsonl and go-test.stderr.log.\n' "$test_status" >&2
  exit "$test_status"
fi
if (( tapd_status != 0 )); then
  printf 'TAPD go test exited %s. Local diagnostics are in tapd-tests.jsonl and tapd-go-test.stderr.log.\n' "$tapd_status" >&2
  exit "$tapd_status"
fi
exit "$report_status"
