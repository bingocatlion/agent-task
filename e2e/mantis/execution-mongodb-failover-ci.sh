#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set +x
set -euo pipefail
umask 077

if [[ $# -lt 2 || $# -gt 3 || ( $# == 3 && $3 != --runner-only ) ]]; then
  printf 'usage: %s evidence-directory mongodb-org-server_8.0.32_amd64.deb [--runner-only]\n' "$0" >&2
  exit 2
fi
if [[ $(uname -s) != Linux || $(uname -m) != x86_64 ]]; then
  printf 'The pinned MongoDB fixture requires Linux x86-64.\n' >&2
  exit 2
fi
if [[ ! -f $2 || ! -r $2 ]]; then
  printf 'Supply the locally staged MongoDB 8.0.32 Noble package.\n' >&2
  exit 2
fi
deb=$(realpath -- "$2")
deb_sha256=a6f0d74f63fa232a8cada49580368f4c29022d6b13ec157a7a816aaa8ce4203b

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
mkdir -p -- "$1"
evidence=$(cd -- "$1" && pwd -P)
if [[ -n $(ls -Aq -- "$evidence") ]]; then
  printf 'Choose an empty evidence directory: %s\n' "$evidence" >&2
  exit 2
fi
cd "$root"
scratch=$(mktemp -d "$evidence/.work.XXXXXX")
profile="$evidence/.coverage-${scratch##*.}.out"
pids=()

# Use only the staged Go toolchain and module cache. Keep the public checksum
# verifier key but fail closed on any attempted uncached checksum lookup.
export GOENV=off GOTOOLCHAIN=local GOPROXY=off GONOPROXY=none
export GOSUMDB='sum.golang.org https://127.0.0.1:0'
export XDG_CONFIG_HOME="$scratch/config"

running() {
  jobs -pr | grep -Fxq -- "$1"
}

# shellcheck disable=SC2329  # Called by the EXIT trap.
cleanup() {
  local status=$? cleanup_status=0 pid attempt log
  trap - EXIT
  trap '' INT TERM
  for pid in "${pids[@]}"; do
    if running "$pid"; then
      kill -TERM "$pid" 2>/dev/null || true
    fi
  done
  # A replica-set member can stay in its quiesce phase after SIGTERM.
  for ((attempt = 0; attempt < 45; attempt++)); do
    [[ -n $(jobs -pr) ]] || break
    sleep 1
  done
  for pid in "${pids[@]}"; do
    if running "$pid"; then
      kill -KILL "$pid" 2>/dev/null || true
      cleanup_status=1
    fi
    wait "$pid" || cleanup_status=$?
  done
  for log in "$scratch"/member-*.log; do
    [[ ! -f $log ]] || mv -- "$log" "$evidence/" || cleanup_status=$?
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

cp -- "$deb" "$scratch/mongodb.deb"
if ! printf '%s  %s\n' "$deb_sha256" "$scratch/mongodb.deb" | sha256sum --check --status; then
  printf 'The staged MongoDB package does not match the pinned SHA-256.\n' >&2
  exit 2
fi
go telemetry off
dpkg-deb --extract "$scratch/mongodb.deb" "$scratch/mongo"
rm -- "$scratch/mongodb.deb"
mongod="$scratch/mongo/usr/bin/mongod"
{
  git rev-parse HEAD
  go version
  printf 'package=mongodb-org-server_8.0.32_amd64.deb\npackage_sha256=%s\n' "$deb_sha256"
  "$mongod" --version
} > "$evidence/provenance.txt"

python3 - <<'PY' > "$scratch/ports"
from contextlib import ExitStack
import socket

# Reserve all three addresses at once so they are distinct before starting mongod.
with ExitStack() as stack:
    for _ in range(3):
        listener = stack.enter_context(socket.socket())
        listener.bind(("127.0.0.1", 0))
        print(listener.getsockname()[1])
PY
mapfile -t ports < "$scratch/ports"
seeds=()
replica_set=mantis-execution-failover
for index in "${!ports[@]}"; do
  port=${ports[index]}
  seeds+=("127.0.0.1:$port")
  mkdir -- "$scratch/member-$index"
  "$mongod" --dbpath "$scratch/member-$index" --bind_ip 127.0.0.1 --port "$port" --nounixsocket \
    --replSet "$replica_set" --wiredTigerCacheSizeGB 0.25 --logpath "$scratch/member-$index.log" \
    > "$scratch/member-$index-process.log" 2>&1 &
  pids+=("$!")
done

deadline=$((SECONDS + 60))
for index in "${!pids[@]}"; do
  until grep -Fq '"msg":"Waiting for connections"' "$scratch/member-$index.log" 2>/dev/null; do
    if (( SECONDS >= deadline )) || ! running "${pids[index]}"; then
      printf 'MongoDB member %s did not start. See its private member logs.\n' "$index" >&2
      exit 1
    fi
    sleep 1
  done
done

# Use the same driver command as the existing MongoDB fixture admin. This
# bootstrap needs neither its TLS/Hub configuration nor a mongosh install.
cat > "$scratch/replica.go" <<'GO'
package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func configure(replicaSet string, seeds []string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	direct, err := mongo.Connect(options.Client().ApplyURI("mongodb://" + seeds[0] + "/?directConnection=true"))
	if err != nil {
		return fmt.Errorf("connect to the fixture seed: %w", err)
	}
	defer direct.Disconnect(ctx)
	var members bson.A
	for index, seed := range seeds {
		members = append(members, bson.D{{Key: "_id", Value: index}, {Key: "host", Value: seed}})
	}
	config := bson.D{{Key: "_id", Value: replicaSet}, {Key: "members", Value: members}}
	if err := direct.Database("admin").RunCommand(ctx, bson.D{{Key: "replSetInitiate", Value: config}}).Err(); err != nil {
		return fmt.Errorf("initialize the three-member replica set: %w", err)
	}
	replica, err := mongo.Connect(options.Client().ApplyURI("mongodb://" + strings.Join(seeds, ",") + "/?replicaSet=" + replicaSet))
	if err != nil {
		return fmt.Errorf("connect to the replica set: %w", err)
	}
	defer replica.Disconnect(ctx)

	for ctx.Err() == nil {
		var status struct {
			Set     string `bson:"set"`
			Members []struct {
				Name   string  `bson:"name"`
				State  int     `bson:"state"`
				Health float64 `bson:"health"`
			} `bson:"members"`
		}
		if err := replica.Database("admin").RunCommand(ctx, bson.D{{Key: "replSetGetStatus", Value: 1}}).Decode(&status); err == nil {
			seen := make(map[string]bool)
			primary, secondary := 0, 0
			for _, member := range status.Members {
				seen[member.Name] = true
				if member.Health == 1 && member.State == 1 {
					primary++
				}
				if member.Health == 1 && member.State == 2 {
					secondary++
				}
			}
			if status.Set == replicaSet && len(status.Members) == 3 && primary == 1 && secondary == 2 &&
				seen[seeds[0]] && seen[seeds[1]] && seen[seeds[2]] {
				return nil
			}
		}
		time.Sleep(250 * time.Millisecond)
	}
	return fmt.Errorf("wait for one primary and two secondaries: %w", ctx.Err())
}

func main() {
	if err := configure(os.Args[1], os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println("Three local MongoDB members are healthy: one primary and two secondaries")
}
GO
if ! go run -mod=readonly "$scratch/replica.go" "$replica_set" "${seeds[@]}" > "$evidence/fixture.log" 2>&1; then
  printf 'Could not initialize the three-member loopback replica. See the private fixture log.\n' >&2
  exit 1
fi

seed_list=$(IFS=,; printf '%s' "${seeds[*]}")
uri="mongodb://$seed_list/?replicaSet=$replica_set"
tests=(
  TestMongoExecutionDispatchSurvivesPrimaryChange
  TestMongoExecutionDecisionSurvivesPrimaryChange
  TestMongoRunnerTaskCompletionSurvivesPrimaryChange
)
if [[ ${3:-} == --runner-only ]]; then
  tests=(TestMongoRunnerTaskCompletionSurvivesPrimaryChange)
fi
for index in "${!tests[@]}"; do
  name=${tests[index]}
  status=0
  MANTIS_EXECUTION_TEST_MONGODB_URI="$uri" MANTIS_EXECUTION_TEST_MONGODB_FAILOVER=1 \
    go test -mod=readonly -p=2 -parallel=1 -count=1 -timeout=3m -json \
      -covermode=set -coverpkg=agentflow/internal/... -coverprofile="$scratch/$name.out" \
      -run "^${name}\$" ./internal/runstore/mongodb \
      >> "$evidence/tests.jsonl" 2>> "$evidence/go-test.stderr.log" || status=$?
  printf '%s\n' "$status" > "$scratch/$name.exit"
  if (( index + 1 < ${#tests[@]} )); then
    # The test's replSetStepDown makes its former primary ineligible for 25s.
    # Let it become eligible again before stepping down the next primary.
    sleep 26
  fi
done

python3 - "$evidence" "$scratch" "$profile" "${tests[@]}" <<'PY'
from collections import Counter
import json
from pathlib import Path
import re
import sys

evidence, scratch, output = map(Path, sys.argv[1:4])
tests = sys.argv[4:]
package = "agentflow/internal/runstore/mongodb"
actions = Counter()
package_actions = Counter()
failure_locations = {}
test_location = re.compile(
    r"^\s*(dispatch_test|run_transitions_test|runner_task_failover_test|runner_tasks_test)"
    r"\.go:(\d+):"
)
with (evidence / "tests.jsonl").open() as stream:
    for line in stream:
        event = json.loads(line)
        action = event.get("Action")
        if event.get("Package") != package:
            continue
        name = event.get("Test")
        if name in tests and action == "output":
            if match := test_location.match(event.get("Output", "")):
                source, line_number = match.groups()
                failure_locations.setdefault(name, set()).add(f"{source}.go:{line_number}")
        if action not in {"run", "pass", "skip", "fail"}:
            continue
        if name:
            actions[name, action] += 1
        else:
            package_actions[action] += 1

cases = []
for name in tests:
    status = int((scratch / (name + ".exit")).read_text())
    observed = {action: actions[name, action] for action in ("run", "pass", "skip", "fail")}
    passed = status == 0 and observed == {"run": 1, "pass": 1, "skip": 0, "fail": 0}
    locations = [] if passed else sorted(failure_locations.get(name, ()))
    cases.append({"test": name, "go_test_exit": status, "events": observed,
                  "fixture_locations": locations, "passed": passed})
unexpected = sorted({name for name, _ in actions} - set(tests))
required_passes = (all(case["passed"] for case in cases) and not unexpected
                   and package_actions == Counter({"pass": len(tests)}))
blocks = {}
profile_error = None
if required_passes:
    for name in tests:
        try:
            with (scratch / (name + ".out")).open() as stream:
                if stream.readline().rstrip() != "mode: set":
                    raise ValueError("expected set mode")
                package_hit = False
                for line in stream:
                    location, statements, hits = line.split()
                    count, hit = int(statements), int(hits) > 0
                    old_count, old_hit = blocks.get(location, (count, False))
                    if old_count != count:
                        raise ValueError("inconsistent statement count across profiles")
                    blocks[location] = (count, old_hit or hit)
                    package_hit |= location.startswith(package + "/") and hit
                if not package_hit:
                    raise ValueError("no exercised MongoDB adapter blocks")
        except (OSError, ValueError):
            profile_error = f"Invalid set-mode coverage profile for {name}"
            break

passed = required_passes and profile_error is None
summary = {
    "package": package,
    "topology": {"physical_hosts": 1, "replica_members": 3, "bind_address": "127.0.0.1"},
    "cases": cases,
    "unexpected_tests": unexpected,
    "package_events": dict(package_actions),
    "profile_error": profile_error,
    "passed": passed,
}
(evidence / "test-summary.json").write_text(json.dumps(summary, indent=2) + "\n")
for case in cases:
    print(f"{case['test']}: {'PASS' if case['passed'] else 'required PASS not observed'}")
    if case["fixture_locations"]:
        print(f"  Fixture locations: {', '.join(case['fixture_locations'])}")
if not passed:
    sys.exit(profile_error or "Election validation failed. See the private test logs.")
with output.open("w") as stream:
    stream.write("mode: set\n")
    for location, (count, hit) in sorted(blocks.items()):
        stream.write(f"{location} {count} {int(hit)}\n")
PY
