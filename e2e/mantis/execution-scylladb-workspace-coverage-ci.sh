#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set +x
set -euo pipefail
umask 077

if [[ $# -lt 3 || $# -gt 4 || $2 != /* || $3 != /* || ! -f $2 || ! -x $2 || ! -f $3 || ! -x $3 ]]; then
  printf 'usage: %s evidence-directory /absolute/mantis-execution /absolute/mantis-runner [relay|rework|worker-recovery|git-checkout|git-checkout-chain|insight-boundary|issue-dispatch|issue-calendar|issue-deletion|script-chain|agent-chain|gate-rework|cleanup-recovery|hub-approval|project-auto]\n' "${0##*/}" >&2
  exit 2
fi

mode=${4:-relay}
case "$mode" in
  relay) selector=TestScyllaExecutionBinaryRelaysNativeRunnerCheckpoint ;;
  rework) selector=TestScyllaExecutionBinaryReworksNativeRunnerCheckpoint ;;
  worker-recovery) selector=TestScyllaExecutionWorkerBinaryRecoversNativeRunnerAndReleasesFIFO ;;
  git-checkout) selector=TestScyllaExecutionBinaryChecksOutProtectedGitHTTPS ;;
  git-checkout-chain) selector=TestScyllaExecutionBinaryContinuesProtectedGitHTTPSChain ;;
  insight-boundary) selector=TestScyllaExecutionBinaryAuditsInsightHTTPAndUsesFencedManagement ;;
  issue-dispatch) selector=TestScyllaExecutionBinaryDispatchesAndApprovesOriginalIssueTask ;;
  issue-calendar) selector=TestScyllaExecutionBinaryCalendarResumesOriginalScheduledIssue ;;
  issue-deletion) selector=TestScyllaExecutionBinaryDeletesOnlyVerifiedOriginalIssueHistory ;;
  script-chain) selector=TestScyllaNativeChainThroughHTTPAndProductionRunner ;;
  agent-chain)
    selector=TestScyllaNativeAgentChainThroughHTTPAndProductionRunner
    unset MANTIS_EXECUTION_TEST_REAL_CODEX_BIN
    ;;
  gate-rework) selector=TestScyllaNativeGateReworkThroughHTTPAndProductionRunner ;;
  cleanup-recovery) selector=TestScyllaExecutionBinaryRunnerRecoversCleanupBeforeRelease ;;
  project-auto)
    selector=TestScyllaExecutionBinaryProjectAutoMUIAndHubKeepOriginalDispatch
    if [[ ${MANTIS_HUB_BIN:-} != /* || ! -x $MANTIS_HUB_BIN ]]; then
      printf 'Provide an absolute path to the candidate Hub binary in MANTIS_HUB_BIN.\n' >&2
      exit 2
    fi
    ;;
  hub-approval)
    selector='TestScyllaExecutionBinary(SeparateAPIAndWorkerApproveOriginalHubTask|ChainTerminalGateOriginalHubTask|ChainIntermediateGateOriginalHubTask|ChainMultipleGatesOriginalHubTask|NestedLOOPKeepsWorkspaceAndHubReceipt|NestedLOOPCancelsOriginalHubTask|NestedLOOPFailsOriginalHubTask|NestedLOOPAutomaticallyPlacesOriginalHubTask)'
    if [[ ${MANTIS_HUB_BIN:-} != /* || ! -f $MANTIS_HUB_BIN || ! -x $MANTIS_HUB_BIN ]]; then
      printf 'Provide an absolute path to the candidate Hub binary in MANTIS_HUB_BIN.\n' >&2
      exit 2
    fi
    ;;
  *) printf 'Unknown ScyllaDB coverage scenario: %s\n' "$mode" >&2; exit 2 ;;
esac

mkdir -- "$1"
evidence=$(cd -- "$1" && pwd -P)
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)
cd -- "$root"
test "$(go env GOOS)/$(go env GOARCH)" = linux/amd64

SCYLLA_IMAGE=scylladb/scylla@sha256:2d7aedec565b377035a0f254968c2020064cc6bde4cac59afe1c819dc7995682
scratch=$(mktemp -d "$evidence/.workspace.XXXXXXXX")

docker_local() {
  local limit=$1
  shift
  timeout "$limit" env -u DOCKER_CONTEXT -u DOCKER_HOST -u DOCKER_TLS -u DOCKER_TLS_VERIFY \
    -u DOCKER_CERT_PATH -u DOCKER_API_VERSION docker --host unix:///var/run/docker.sock "$@"
}
phase=startup
cleanup() {
  local status=$? cleanup_status=0 container
  trap - EXIT
  trap '' INT TERM
  if [[ -s "$scratch/container.id" ]]; then
    container=$(<"$scratch/container.id")
    docker_local 30s rm --force --volumes "$container" >"$scratch/docker-cleanup.log" 2>&1 || cleanup_status=$?
  fi
  if (( status == 0 && cleanup_status == 0 )); then
    mv -- "$scratch/coverage.out" "$evidence/coverage.out" || cleanup_status=$?
  fi
  rm -rf -- "$scratch" || cleanup_status=$?
  printf 'phase=%s\nfixture_exit=%s\ncleanup_exit=%s\n' "$phase" "$status" "$cleanup_status" >"$evidence/status.txt"
  if (( status != 0 )); then exit "$status"; fi
  exit "$cleanup_status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
source_sha=$(git rev-parse HEAD)
{ printf '%s\n' "$source_sha"; go version; printf '%s\n' "$SCYLLA_IMAGE"; } >"$evidence/provenance.txt"
http_coverage=()
if [[ $mode == script-chain || $mode == agent-chain || $mode == gate-rework || $mode == cleanup-recovery || $mode == git-checkout-chain || $mode == hub-approval || $mode == project-auto ]]; then
  http_coverage=(-covermode=set -coverpkg=agentflow/internal/... -coverprofile="$scratch/http.out")
fi
if [[ $mode == git-checkout || $mode == insight-boundary || $mode == issue-* || ${#http_coverage[@]} -gt 0 ]]; then
  go_version=$(go env GOVERSION)
  programs=("agentflow/cmd/agentflow:$2" "agentflow/cmd/agentflow-runner:$3")
  if [[ $mode == hub-approval || $mode == project-auto ]]; then
    programs+=("mantis.local/mantis/cmd/mantis-hub:$MANTIS_HUB_BIN")
  fi
  for program in "${programs[@]}"; do
    package=${program%%:*}
    binary=${program#*:}
    metadata=$(go version -m "$binary")
    grep -Fxq "$binary: $go_version" <<< "$metadata"
    grep -Fxq $'\tpath\t'"$package" <<< "$metadata"
    grep -Fxq $'\tbuild\tvcs.revision='"$source_sha" <<< "$metadata"
    grep -Fxq $'\tbuild\tvcs.modified=false' <<< "$metadata"
    printf 'candidate_build=%s %s %s\n' "$package" "$go_version" "$source_sha" >>"$evidence/provenance.txt"
  done
fi
test -S /var/run/docker.sock
docker_local 5m pull --platform linux/amd64 "$SCYLLA_IMAGE" >"$scratch/docker-pull.log" 2>&1
docker_local 30s run --detach --pull never --platform linux/amd64 --cidfile "$scratch/container.id" \
  --publish 127.0.0.1::9042 "$SCYLLA_IMAGE" --rpc-address 0.0.0.0 --broadcast-rpc-address 127.0.0.1 \
  --smp 2 --memory 1536M --overprovisioned 1 --developer-mode 1 >"$scratch/docker-start.log" 2>&1
container=$(<"$scratch/container.id")
mapping=$(docker_local 10s port "$container" 9042/tcp)
[[ $mapping =~ ^127\.0\.0\.1:([0-9]+)$ ]]
export MANTIS_EXECUTION_TEST_SCYLLADB_HOST=127.0.0.1
export MANTIS_EXECUTION_TEST_SCYLLADB_PORT=${BASH_REMATCH[1]}
export MANTIS_EXECUTION_TEST_SCYLLADB_DATACENTER=datacenter1
phase=readiness
ready=0
for ((attempt = 0; attempt < 30; attempt++)); do
  if docker_local 5s exec "$container" cqlsh -e 'SELECT data_center, rpc_address FROM system.local;' >"$scratch/scylla-readiness.log" 2>&1 &&
    grep -Eq 'datacenter1[[:space:]]*\|[[:space:]]*127\.0\.0\.1[[:space:]]*$' "$scratch/scylla-readiness.log" &&
    python3 -c 'import os,socket; socket.create_connection(("127.0.0.1", int(os.environ["MANTIS_EXECUTION_TEST_SCYLLADB_PORT"])), timeout=2).close()'; then
    ready=1
    break
  fi
  sleep 2
done
(( ready == 1 ))
phase='test'
export MANTIS_EXECUTION_BIN="$2"
export MANTIS_RUNNER_BIN="$3"
export GOCOVERDIR="$scratch/process-coverage"
if (( ${#http_coverage[@]} > 0 )); then
  export MANTIS_TEST_PROCESS_COVERAGE_DIR="$GOCOVERDIR"
fi
if [[ $mode == git-checkout* ]]; then
  export MANTIS_TEST_SCYLLADB_GIT_HTTPS=1
fi
mkdir -- "$GOCOVERDIR"
test_exit=0
test_timeout=6m
if [[ $mode == hub-approval ]]; then test_timeout=10m; fi
go test -mod=readonly -p=1 -count=1 -timeout="$test_timeout" -json "${http_coverage[@]}" ./internal/httpapi -run "^${selector}$" \
  >"$scratch/test.jsonl" 2>"$scratch/test.stderr" || test_exit=$?
python3 - "$scratch/test.jsonl" "$evidence/test-summary.json" "$selector" "$test_exit" "$mode" <<'PY'
from collections import Counter
import json
from pathlib import Path
import re
import sys

source, output, selector, status, mode = sys.argv[1:]
actions, package_actions = Counter(), Counter()
unexpected, locations = set(), set()
cases = {selector: actions}
if mode == "insight-boundary":
    cases.update({selector + "/" + suffix: Counter() for suffix in (
        "ordinary", "with_project_history", "with_management", "with_native_mr_observations", "with_native_mr_discovery",
    )})
if mode == "issue-dispatch":
    cases.update({selector + "/" + suffix: Counter() for suffix in (
        "preflight_rejections_preserve_key", "concurrent_same_key", "concurrent_same_key/source", "concurrent_same_key/peer",
    )})
if mode == "hub-approval":
    direct = "TestScyllaExecutionBinarySeparateAPIAndWorkerApproveOriginalHubTask"
    nested = "TestScyllaExecutionBinaryNestedLOOPKeepsWorkspaceAndHubReceipt"
    nested_cancel = "TestScyllaExecutionBinaryNestedLOOPCancelsOriginalHubTask"
    nested_auto = "TestScyllaExecutionBinaryNestedLOOPAutomaticallyPlacesOriginalHubTask"
    nested_failure = "TestScyllaExecutionBinaryNestedLOOPFailsOriginalHubTask"
    chains = ("TestScyllaExecutionBinaryChainTerminalGateOriginalHubTask",
              "TestScyllaExecutionBinaryChainIntermediateGateOriginalHubTask",
              "TestScyllaExecutionBinaryChainMultipleGatesOriginalHubTask")
    hub_cases = {direct, direct + "/issue_closure", direct + "/active_cancellation", nested, nested_cancel, nested_auto, nested_failure, *chains}
    hub_cases.update(f"{test}/{action}" for test in chains for action in ("approve", "reject", "cancel"))
    cases = {name: Counter() for name in sorted(hub_cases)}
    expected_approved = {direct, nested, nested_auto, *(test + "/approve" for test in chains)}
    approvals, active_cancellations, automatic_placements, failures = Counter(), Counter(), Counter(), Counter()
project_auto_receipts = 0
authenticated_checkouts = 0
git_continuations = []
git_scenario = mode in {"git-checkout", "git-checkout-chain"}
worker_read_errors = set()
http_status_mismatches = set()
run_detail_failures = set()
http_status = re.compile(r"\breturned (?:HTTP )?([1-5][0-9]{2}), want ([1-5][0-9]{2}):")
pattern = re.compile(r"^\s*(scylladb_workspace_checkpoint_binary_test|runner_scylladb_(?:worker|chain|agent_chain|gate_rework|cleanup_recovery)_binary_test|runner_scylladb_test|mongodb_execution_binary_test|accounts_scylladb_test|scylladb_git_checkout_binary_test|scylladb_insights_binary_test|scylladb_execution_(?:approval|family)_binary_test|scylladb_issue_(?:dispatch|calendar|deletion)_binary_test)\.go:(\d+):")
checkout_proof = re.compile(r": verified private HTTPS checkout commit=[0-9a-f]+ branch=\S+ authorized_uploads=[1-9][0-9]*\s*$")
checkout_continuation = re.compile(
    r": protected checkout continued after origin revocation, generation (\d+) to (\d+), "
    r"authenticated uploads (\d+) to (\d+), original artifacts and cleanup verified\s*$"
)
read_error = re.compile(r"^\s*runner_scylladb_worker_binary_test\.go:[0-9]+: worker recovery lease read kind="
                        r"(cql-request code=[0-9]{1,6}|timeout|context-canceled|cql-client|command-validation)\s*$")
with Path(source).open() as stream:
    for line in stream:
        event = json.loads(line)
        if event.get("Package") != "agentflow/internal/httpapi":
            continue
        action, test = event.get("Action"), event.get("Test")
        if action == "output" and test in cases:
            message = event.get("Output", "")
            if match := pattern.match(message):
                location = f"{match[1]}.go:{match[2]}"
                locations.add(location)
                if mode in {"insight-boundary", "issue-dispatch"} and (statuses := http_status.search(message)):
                    http_status_mismatches.add((location, int(statuses[1]), int(statuses[2])))
                    if mode == "issue-dispatch":
                        for code in ("run_access_unavailable", "run_detail_unavailable"):
                            if re.search(r'"code"\s*:\s*"' + code + '"', message):
                                run_detail_failures.add((location, code))
            if git_scenario and checkout_proof.search(message):
                authenticated_checkouts += 1
            if mode == "git-checkout-chain" and (match := checkout_continuation.search(message)):
                before, after, uploads_before, uploads_after = map(int, match.groups())
                if after > before >= 1 and uploads_before == uploads_after > 0:
                    git_continuations.append({
                        "worker_generation_before": before, "worker_generation_after": after,
                        "authenticated_uploads_before": uploads_before, "authenticated_uploads_after": uploads_after,
                    })
            if mode == "worker-recovery" and (match := read_error.match(message)):
                worker_read_errors.add(match[1])
            if mode == "project-auto" and re.search(
                r"Scylla project automatic assignment preserved manual Run \S+ and Hub task \S+ Run \S+ dispatch \S+\s*$",
                message,
            ):
                project_auto_receipts += 1
            if mode == "hub-approval":
                if "real Scylla API, Worker and native Runner approved run " in message and " for original Hub task " in message:
                    approvals[test] += 1
                if "true Runner cancellation retained " in message and " remained unsettled until its replacement Worker cleaned the workspace" in message:
                    active_cancellations[test] += 1
                if "real Scylla automatic placement used the second Runner for run " in message and " preserved the first Runner slot" in message:
                    automatic_placements[test] += 1
                if "real Runner failed the first child script for run " in message and " cleaned the workspace and reused the slot" in message:
                    failures[test] += 1
        if action not in {"run", "pass", "skip", "fail"}:
            continue
        if test in cases:
            cases[test][action] += 1
        elif test is None:
            package_actions[action] += 1
        else:
            unexpected.add(test)
passed = (status == "0" and all(events == Counter({"run": 1, "pass": 1}) for events in cases.values())
          and package_actions == Counter({"pass": 1}) and not unexpected
          and (not git_scenario or authenticated_checkouts == 1)
          and (mode != "git-checkout-chain" or len(git_continuations) == 1)
          and (mode != "project-auto" or project_auto_receipts == 1))
if mode == "hub-approval":
    expected_cancellations = {direct + "/active_cancellation", nested_cancel}
    passed = (passed and approvals == Counter(dict.fromkeys(expected_approved, 1))
              and active_cancellations == Counter(dict.fromkeys(expected_cancellations, 1))
              and automatic_placements == Counter({nested_auto: 1})
              and failures == Counter({nested_failure: 1}))
report = {"scenario": mode, "test": selector, "go_test_exit": int(status), "test_events": dict(actions),
          "package_events": dict(package_actions), "unexpected_test_count": len(unexpected),
          "failure_locations": [] if passed else sorted(locations), "passed": passed}
if mode == "project-auto":
    report["project_auto_receipts"] = project_auto_receipts
if git_scenario:
    report["authenticated_checkouts"] = authenticated_checkouts
if mode == "git-checkout-chain":
    report["git_continuations"] = git_continuations
if mode == "worker-recovery":
    report["lease_read_error_categories"] = sorted(worker_read_errors)
if mode in {"insight-boundary", "issue-dispatch"}:
    report["http_status_mismatches"] = [
        {"location": location, "received": received, "expected": expected}
        for location, received, expected in sorted(http_status_mismatches)
    ] if not passed else []
if mode == "insight-boundary":
    report["catalog_cases"] = {key.removeprefix(selector + "/"): dict(events)
                               for key, events in cases.items() if key != selector}
if mode == "issue-dispatch":
    report["run_read_failure_codes"] = [
        {"location": location, "code": code} for location, code in sorted(run_detail_failures)
    ] if not passed else []
    report["concurrent_api_cases"] = {key.removeprefix(selector + "/"): dict(events)
                                     for key, events in cases.items() if key.startswith(selector + "/concurrent_same_key")}
    report["preflight_rejections_preserve_key"] = dict(cases[selector + "/preflight_rejections_preserve_key"])
if mode == "hub-approval":
    report["hub_cases"] = {name: dict(events) for name, events in cases.items()}
    report["hub_approval_receipts"] = dict(approvals)
    report["hub_active_cancellation_receipts"] = dict(active_cancellations)
    report["hub_automatic_placement_receipts"] = dict(automatic_placements)
    report["hub_first_script_failure_receipts"] = dict(failures)
Path(output).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
print(json.dumps(report))
sys.exit(0 if passed else 1)
PY
phase=coverage
if (( ${#http_coverage[@]} > 0 )); then
  test -s "$scratch/http.out"
fi
go tool covdata textfmt -i="$GOCOVERDIR" -o="$scratch/coverage.out"
python3 - "$scratch/coverage.out" "$GOCOVERDIR" "$evidence/coverage-summary.json" "$mode" <<'PY'
from collections import Counter
import json
from pathlib import Path
import sys

profile, process_coverage, output = map(Path, sys.argv[1:4])
mode = sys.argv[4]
files = {
    "relay": {
        "agentflow/internal/httpapi/fixed_execution_workspace.go",
        "agentflow/internal/httpapi/fixed_execution_workspace_peer.go",
    },
    "rework": {
        "agentflow/internal/httpapi/fixed_execution_workspace.go",
        "agentflow/internal/runstore/scylladb/fixed_native_rework.go",
    },
    "worker-recovery": {
        "agentflow/internal/scyllaworker/service.go",
        "agentflow/internal/runstore/scylladb/fixed_admission_queue_writes.go",
    },
    "git-checkout": {
        "agentflow/internal/httpapi/fixed_native_git_checkout.go",
        "agentflow/internal/httpapi/runner_git_checkout.go",
        "agentflow/internal/runner/verified_git_checkout.go",
        "agentflow/internal/runstore/scylladb/fixed_native_git_checkout.go",
    },
    "git-checkout-chain": {
        "agentflow/internal/httpapi/runner_git_checkout.go",
        "agentflow/internal/runner/verified_git_checkout.go",
        "agentflow/internal/runstore/scylladb/fixed_native_chain.go",
    },
    "insight-boundary": {
        "agentflow/internal/httpapi/fixed_execution_server.go",
        "agentflow/internal/runstore/scylladb/catalog.go",
    },
    "issue-dispatch": {
        "agentflow/internal/httpapi/issue_fixed_dispatch.go",
        "agentflow/internal/runstore/scylladb/issue_dispatch.go",
    },
    "issue-calendar": {
        "agentflow/internal/httpapi/fixed_issue_calendar.go",
        "agentflow/internal/runstore/scylladb/issue_calendar_dispatch.go",
    },
    "issue-deletion": {
        "agentflow/internal/httpapi/issue_fixed_deletion.go",
        "agentflow/internal/runstore/scylladb/issue_deletion_service.go",
    },
    "script-chain": {
        "agentflow/internal/runstore/scylladb/fixed_native_script.go",
        "agentflow/internal/scyllaworker/service.go",
    },
    "agent-chain": {
        "agentflow/internal/httpapi/fixed_execution_native.go",
        "agentflow/internal/runstore/scylladb/fixed_native_agent.go",
        "agentflow/internal/runner/daemon.go",
    },
    "gate-rework": {
        "agentflow/internal/httpapi/fixed_execution_native.go",
        "agentflow/internal/runstore/scylladb/fixed_native_rework.go",
    },
    "cleanup-recovery": {
        "agentflow/internal/runstore/scylladb/fixed_native_cleanup.go",
        "agentflow/internal/runstore/scylladb/fixed_native_cleanup_coordinator.go",
    },
    "project-auto": {
        "agentflow/internal/httpapi/fixed_execution_server.go",
        "agentflow/internal/runstore/scylladb/project_auto_queue.go",
        "agentflow/internal/runstore/scylladb/project_auto_runner_queue.go",
        "agentflow/internal/runner/daemon.go",
    },
    "hub-approval": {
        "agentflow/internal/httpapi/fixed_execution_native.go",
        "agentflow/internal/runstore/scylladb/fixed_native_approval.go",
        "agentflow/internal/runstore/scylladb/fixed_native_cleanup.go",
        "agentflow/internal/runstore/scylladb/project_auto_queue.go",
        "agentflow/internal/runstore/scylladb/run_family_approval.go",
        "agentflow/internal/runstore/scylladb/run_family_cancel.go",
        "agentflow/internal/runstore/scylladb/run_family_cleanup.go",
        "agentflow/internal/runstore/scylladb/run_family_schedule.go",
        "agentflow/internal/runner/daemon.go",
    },
}[mode]
minimum_builds = 1 if mode == "insight-boundary" else 2
minimum_counter_files = 2 if mode in {"worker-recovery", "insight-boundary"} else 4
http_profile = profile.with_name("http.out")
blocks = {}
native_commands = set()
profile_paths = [profile]
if http_profile.is_file():
    profile_paths.append(http_profile)
    minimum_counter_files = 3 if mode == "git-checkout-chain" else 2
for path in profile_paths:
    with path.open() as stream:
        if next(stream, "").strip() != "mode: set":
            sys.exit(f"Expected set-mode coverage in {path.name}.")
        for line in stream:
            block, statements, count = line.split()
            statements, hit = int(statements), int(count) > 0
            old_statements, old_hit = blocks.get(block, (statements, False))
            if old_statements != statements:
                sys.exit(f"Coverage block width changed: {block}")
            blocks[block] = (statements, hit or old_hit)
            if path == profile and hit and block.startswith("agentflow/cmd/"):
                native_commands.add(block.split("/", 3)[2])
covered, total = Counter(), Counter()
for block, (statements, hit) in blocks.items():
    name = block.split(":", 1)[0]
    if name in files:
        total[name] += statements
        if hit:
            covered[name] += statements
metadata = {path.name.split(".")[1] for path in process_coverage.glob("covmeta.*")}
counters = list(process_coverage.glob("covcounters.*"))
counter_builds = {path.name.split(".")[1] for path in counters}
report = {"scenario": mode, "builds_with_counters": len(metadata & counter_builds), "counter_files": len(counters),
          "files": {name: {"covered": covered[name], "statements": total[name]} for name in sorted(files)}}
if http_profile.is_file():
    report["native_commands"] = sorted(native_commands)
Path(output).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
print(json.dumps(report))
if len(metadata & counter_builds) < minimum_builds or len(counters) < minimum_counter_files or not all(covered[name] > 0 for name in files):
    sys.exit("Missing native process counters or required scenario coverage.")
if http_profile.is_file():
    if not {"agentflow", "agentflow-runner"} <= native_commands:
        sys.exit("Missing coverage from the packaged Execution or Runner process.")
    with profile.open("w") as merged:
        merged.write("mode: set\n")
        for block, (statements, hit) in sorted(blocks.items()):
            merged.write(f"{block} {statements} {int(hit)}\n")
PY
phase=complete
