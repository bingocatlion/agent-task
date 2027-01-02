#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set +x
set -euo pipefail
umask 077

if (( $# < 2 || $# > 3 )); then
  printf 'usage: %s evidence-directory {store-0|store-1|store-2|store-3|store-4|http|enqueue|target-fence|issue-dispatch-recovery|business-domains|insight-management|native-mr|native-mr-discovery|native-mr-report|business-run-catalog|business-report-evidence|native-mr-tracker|historical-catalogs|serial-replicas} [single|rf3]\n' "${0##*/}" >&2
  exit 2
fi
shard=$2
case "$shard" in
  store-[0-4]|enqueue|target-fence|issue-dispatch-recovery|business-domains|insight-management|native-mr|native-mr-discovery|native-mr-report|business-run-catalog|business-report-evidence|native-mr-tracker|historical-catalogs|serial-replicas) package=agentflow/internal/runstore/scylladb ;;
  http) package=agentflow/internal/httpapi ;;
  *) printf 'Unknown ScyllaDB coverage shard: %s\n' "$shard" >&2; exit 2 ;;
esac
mkdir -p "$1"
evidence=$(cd "$1" && pwd -P)
repository=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)
cd "$repository"
if [[ -n $(ls -Aq -- "$evidence") ]]; then
  printf 'Use an empty evidence directory so previous results cannot be mistaken for this run.\n' >&2
  exit 2
fi
# This 2025.1.17 manifest list is shared with the native-chain acceptance.
# Its linux/amd64 child is sha256:eb60bcdd04cc234395d8cacae6f82eee80fea707e4e9035eae0cc3e93283b354.
image=scylladb/scylla@sha256:2d7aedec565b377035a0f254968c2020064cc6bde4cac59afe1c819dc7995682
docker_socket=${MANTIS_SCYLLADB_COVERAGE_DOCKER_SOCKET:-/var/run/docker.sock}
docker_local() {
  local limit=$1
  shift
  timeout "$limit" env -u DOCKER_CONTEXT -u DOCKER_HOST -u DOCKER_TLS -u DOCKER_TLS_VERIFY -u DOCKER_CERT_PATH -u DOCKER_API_VERSION \
    docker --host "unix://$docker_socket" "$@"
}

scratch=$(mktemp -d)
network=
topology=${3:-single}
all_coordinators=${MANTIS_EXECUTION_TEST_SCYLLADB_ALL_COORDINATORS:-0}
rf3=false
case "$topology:$shard" in
  rf3:serial-replicas) rf3=true; all_coordinators=1; export MANTIS_EXECUTION_TEST_SCYLLADB_ALL_COORDINATORS=1 ;;
  single:serial-replicas) printf 'The serial replica test requires ScyllaDB RF3.\n' >&2; exit 2 ;;
  single:*) ;;
  rf3:store-3) rf3=true; all_coordinators=1; export MANTIS_EXECUTION_TEST_SCYLLADB_ALL_COORDINATORS=1 ;;
  rf3:store-4) rf3=true ;;
  *) printf 'Invalid ScyllaDB topology for this coverage shard.\n' >&2; exit 2 ;;
esac
phase=prerequisites
cleanup() {
  local result=$? cleanup_status=0
  trap - EXIT
  trap '' INT TERM
  local container id_file log_file
  for id_file in "$scratch"/container*.id; do
    [[ -s $id_file ]] || continue
    container=$(<"$id_file")
    log_file="scylla${id_file##*/container}"
    docker_local 15s logs --tail 200 "$container" > "$evidence/${log_file%.id}.log" 2>&1 || true
    docker_local 30s rm --force --volumes "$container" >> "$evidence/cleanup.log" 2>&1 || cleanup_status=$?
  done
  if [[ -n $network ]]; then
    docker_local 20s network rm "$network" >> "$evidence/cleanup.log" 2>&1 || cleanup_status=$?
  fi
  rm -rf -- "$scratch" || cleanup_status=$?
  printf 'fixture_exit=%s\ncleanup_exit=%s\n' "$result" "$cleanup_status" > "$evidence/status.txt"
  if [[ ! -f $evidence/test-summary.json ]]; then
    printf '{"shard":"%s","phase":"%s","fixture_exit":%s}\n' "$shard" "$phase" "$result" > "$evidence/test-summary.json"
  fi
  if (( result != 0 )); then
    exit "$result"
  fi
  exit "$cleanup_status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if [[ $(go env GOOS GOARCH | paste -sd / -) != linux/amd64 ]]; then
  printf 'Use native Linux amd64 to match the platform coverage profiles.\n' >&2
  exit 2
fi
if [[ $docker_socket != /* || ! -S $docker_socket ]]; then
  printf 'The ScyllaDB coverage fixture needs a local Docker Unix socket.\n' >&2
  exit 2
fi
{
  printf 'shard=%s\npackage=%s\ncommit=%s\n' "$shard" "$package" "$(git rev-parse HEAD)"
  go version
} > "$evidence/provenance.txt"
go version > "$evidence/go-version.txt"

phase=image
printf 'Pulling the pinned ScyllaDB image for %s.\n' "$shard"
docker_local 5m pull --platform linux/amd64 "$image" > "$evidence/image-pull.log" 2>&1
printf 'reference=%s\n' "$image" > "$evidence/image.txt"
docker_local 15s image inspect "$image" --format '{{.Os}}/{{.Architecture}} {{.Id}} {{json .RepoDigests}}' >> "$evidence/image.txt"
grep -q '^linux/amd64 ' "$evidence/image.txt"
phase=startup
if [[ $rf3 == true ]]; then
  printf 'Starting the three-member ScyllaDB fixture for %s.\n' "$shard"
  fixture_name="mantis-scylla-coverage-${scratch##*.}"
  network=$(docker_local 20s network create "$fixture_name")
  first_node=
  seed=
  client_port=
  for index in 1 2 3; do
    publish=()
    addresses=()
    id_file="$scratch/container-$index.id"
    if [[ $index == 1 ]]; then
      publish=(--publish 127.0.0.1::9042)
      addresses=(--rpc-address 0.0.0.0 --broadcast-rpc-address 127.0.0.1)
      id_file="$scratch/container.id"
    else
      addresses=(--seeds "$seed")
      if [[ $all_coordinators == 1 ]]; then
        client_host="127.0.0.$index"
        publish=(--publish "$client_host:$client_port:9042")
        addresses+=(--rpc-address 0.0.0.0 --broadcast-rpc-address "$client_host")
      fi
    fi
    docker_local 35s run --detach --pull never --platform linux/amd64 --cidfile "$id_file" \
      --network "$network" --name "$fixture_name-$index" "${publish[@]}" "$image" \
      --smp 1 --memory 1024M --overprovisioned 1 --developer-mode 1 "${addresses[@]}" \
      >> "$evidence/container-start.log" 2>&1
    node=$(<"$id_file")
    if [[ $index == 1 ]]; then
      first_node=$node
      seed=$(docker_local 15s inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$node")
      if [[ $all_coordinators == 1 ]]; then
        first_mapping=$(docker_local 10s port "$node" 9042/tcp)
        if [[ ! $first_mapping =~ ^127\.0\.0\.1:([0-9]+)$ ]]; then
          printf 'The coverage fixture did not assign a loopback client port.\n' >&2
          exit 1
        fi
        client_port=${BASH_REMATCH[1]}
      fi
    fi
    ready=false
    for ((attempt = 0; attempt < 40; attempt++)); do
      if docker_local 5s logs "$node" 2>&1 | grep -F 'Starting listening for CQL clients' > /dev/null; then
        ready=true
        break
      fi
      sleep 2
    done
    if [[ $ready != true ]]; then
      printf 'ScyllaDB fixture member %s did not start CQL.\n' "$index" >&2
      exit 1
    fi
  done
  ready=false
  for ((attempt = 0; attempt < 40; attempt++)); do
    if docker_local 10s exec "$first_node" nodetool status > "$evidence/ring-before.txt" 2>&1 &&
      [[ $(awk '$1 == "UN" { count++ } END { print count+0 }' "$evidence/ring-before.txt") == 3 ]]; then
      ready=true
      break
    fi
    sleep 2
  done
  if [[ $ready != true ]]; then
    printf 'The coverage fixture did not establish a three-member ring.\n' >&2
    exit 1
  fi
  printf 'datacenter1_members_up_normal=3\n' > "$evidence/fixture-resources.txt"
else
  printf 'Starting the loopback ScyllaDB fixture for %s.\n' "$shard"
  docker_local 30s run --detach --pull never --platform linux/amd64 --cidfile "$scratch/container.id" \
    --publish 127.0.0.1::9042 "$image" \
    --rpc-address 0.0.0.0 --broadcast-rpc-address 127.0.0.1 \
    --smp 2 --memory 1536M --overprovisioned 1 --developer-mode 1 > "$evidence/container-start.log" 2>&1
fi
container=$(<"$scratch/container.id")
mapping=$(docker_local 10s port "$container" 9042/tcp)
if [[ ! $mapping =~ ^127\.0\.0\.1:([0-9]+)$ ]]; then
  printf 'ScyllaDB fixture did not publish a single loopback endpoint.\n' >&2
  exit 1
fi
export MANTIS_EXECUTION_TEST_SCYLLADB_HOST=127.0.0.1
export MANTIS_EXECUTION_TEST_SCYLLADB_PORT=${BASH_REMATCH[1]}
export MANTIS_EXECUTION_TEST_SCYLLADB_DATACENTER=datacenter1

phase=readiness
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
printf 'ScyllaDB CQL and the published loopback port are ready for %s.\n' "$shard"
if [[ $rf3 == true && $all_coordinators == 1 ]]; then
  python3 -B - "$client_port" <<'PY'
import socket
import sys

for member in range(1, 4):
    with socket.create_connection((f"127.0.0.{member}", int(sys.argv[1])), timeout=2):
        pass
PY
  printf 'Three distinct loopback CQL endpoints are reachable for %s.\n' "$shard"
fi

# These tests call the Execution HTTP transport and repository in the
# instrumented process. The separately packaged service/Runner tests remain in
# native acceptance, and the peer helper runs only through its parent fixture.
tests='^(TestScyllaExecution|TestScyllaNativeExecutionHTTPDispatchApprovalAndScopedLiveOutput$|TestScyllaFixedExecutionMCPConfigurationRoutes$|TestScyllaIssueCalendar)'
external='^TestScyllaExecution(Binary|WorkerBinary|NativeWorkerProcessTakeover$|NativeRunner(PersistsTerminalOutput|MaintenanceThroughFixedHTTP|UsesFrozenSandboxAndCurrentCredential|RemovesOriginalRunWorkspace)$|NativeWorkspaceCleanupAndReleaseRecovery$|FixedAdmissionEnqueueBatchProcessPeer$)'
unset MANTIS_EXECUTION_PLAYWRIGHT
phase=go-tests
python3 -u - "$evidence" "$scratch" "$shard" "$package" "$tests" "$external" "$topology" <<'PY'
import json
import re
import subprocess
import sys
from collections import Counter, defaultdict
from pathlib import Path

evidence, scratch = map(Path, sys.argv[1:3])
shard, package, include, exclude, topology = sys.argv[3:]
rf3_by_shard = {
    "serial-replicas": {"TestScyllaExecutionFixedDispatchSerialReadReplicasRF3"},
    "store-3": {
        "TestScyllaExecutionFixedDispatchSerialReadReplicasRF3",
        "TestScyllaExecutionPackedFixedAdmissionCatalogRF3",
    },
    "store-4": {
        "TestScyllaExecutionFixedAdmissionPreparedRunnerOpeningRF3",
        "TestScyllaExecutionPackedFixedAdmissionRuntimeRF3",
    },
}
rf3_tests = set.union(*rf3_by_shard.values())
storage_anchors = {
    "store-0": "TestScyllaExecutionFixedNativeIntermediateApprovalFencesResume",
    "store-1": "TestScyllaExecutionAccountsConcurrentBootstrapAndPrivacy",
    "store-2": "TestScyllaExecutionWorkflowGenericBundlePrecedenceAndHistory",
    "store-3": "TestScyllaExecutionRunnerTasksCancelAndDeregisterFencesCandidates",
    "store-4": "TestScyllaExecutionFixedWorkerClaimRecoversExpiryAndFencesOldEpoch",
}
historical_catalog_tests = {
    "TestMySQLScyllaRuntimeRestoreConditionalWireInsert",
    "TestScyllaCutoverCatalogReadback",
    "TestScyllaExecutionFixedAdmissionWorkerIndexRecoversHistoricalTickets",
    "TestScyllaImportedFailedTaskConsumesOnlyItsWorkflow",
    "TestScyllaImportedIssueDispatchContinuesOriginalTask",
    "TestScyllaIssueDispatchImportCatalogPreservesV25AndResumesPreparedRelease",
    "TestScyllaIssueDispatchImportCatalogRejectsLegacyRestoreReceipt",
    "TestScyllaNativeIssueProjectRestoreCatalogPreservesSealedSnapshot",
    "TestScyllaProjectRecommissionCatalogResume",
    "TestScyllaProjectRestoreV26CASPersistsOneVersionAndOldFence",
}
anchors = {
    **storage_anchors,
    "http": "TestScyllaNativeExecutionHTTPDispatchApprovalAndScopedLiveOutput",
    "enqueue": "TestScyllaExecutionFixedAdmissionEnqueueBatchReusesConfirmedHead",
    "target-fence": "TestScyllaExecutionFixedAdmissionSubmitClosesAgainAfterRunnerChange",
    "issue-dispatch-recovery": "TestScyllaExecutionIssueDispatchRecoveryFencesExpiredHeadAcrossPages",
    "business-domains": "TestScyllaExecutionBusinessReportScopeRevalidatesBetweenAPIInstances",
    "insight-management": "TestScyllaExecutionInsightManagementFencesAuthorityAndRecovers",
    "native-mr": "TestScyllaExecutionNativeMRObservationKeepsExactSettledAuthority",
    "native-mr-discovery": "TestScyllaExecutionNativeMRDiscoveryRecoversAuthorizedPolls",
    "native-mr-report": "TestScyllaExecutionBusinessNativeMRRequiresCompleteDeliveryEvidence",
    "business-run-catalog": "TestScyllaExecutionBusinessReportRunCatalogProvesNativeMembership",
    "business-report-evidence": "TestScyllaExecutionBusinessReportEvidenceSealsRunMRAndInsight",
    "native-mr-tracker": "TestScyllaExecutionNativeMRTrackerBindsLiveProviderAuthority",
    "historical-catalogs": "TestScyllaCutoverCatalogReadback",
    "serial-replicas": "TestScyllaExecutionFixedDispatchSerialReadReplicasRF3",
}
anchor = anchors[shard]
native_mr_shards = {"native-mr", "native-mr-discovery", "native-mr-report", "business-report-evidence", "native-mr-tracker"}
lineage_shards = {"native-mr-discovery", "business-run-catalog"}
focused = shard in {"enqueue", "target-fence", "issue-dispatch-recovery", "business-domains", "insight-management", "business-run-catalog", "historical-catalogs", "serial-replicas"} | native_mr_shards
if shard == "enqueue":
    required = {
        anchor,
        "TestScyllaExecutionFixedAdmissionEnqueueBatchReplayAndFIFO",
        "TestScyllaExecutionFixedAdmissionEnqueueBatchIsolatesConflicts",
        "TestScyllaExecutionFixedAdmissionEnqueueBatchAcrossProcesses",
        "TestScyllaExecutionFixedAdmissionConcurrentOffersAndExactUnknownAck",
        "TestScyllaExecutionFixedAdmissionFIFOSlotAndPendingProof",
    }
elif shard == "target-fence":
    required = {
        anchor,
        "TestScyllaExecutionFixedAdmissionSubmitClosingFence",
        "TestScyllaExecutionFixedAdmissionSubmitOpeningCohort",
        "TestScyllaExecutionFixedAdmissionSubmitMiddleCohorts",
    }
elif shard == "issue-dispatch-recovery":
    required = {
        anchor,
        "TestScyllaExecutionIssueDispatchRecoveryPreservesFreshStage",
        "TestScyllaExecutionIssueDispatchRecoversOriginalPublication",
        "TestScyllaExecutionIssueDispatchRevocationClearsOwnPendingClaim",
    }
elif shard in {"native-mr", "native-mr-report", "business-run-catalog", "business-report-evidence", "native-mr-tracker", "serial-replicas"}:
    required = {anchor}
elif shard == "native-mr-discovery":
    required = {anchor, "TestScyllaNativeMRHostCredentialRequiresLiveExactAuthority"}
elif shard == "insight-management":
    required = {anchor, "TestScyllaExecutionBusinessInsightEvidenceUsesOneAuthorizedWindow"}
elif shard == "historical-catalogs":
    required = historical_catalog_tests
elif shard == "business-domains":
    required = {
        anchor,
        "TestScyllaExecutionBusinessDomainCatalogResumesBothLineages",
        "TestScyllaExecutionBusinessDomainsFenceVersionsAndNameClaims",
        "TestScyllaExecutionBusinessDomainAssignmentUpgradeResumesBothLineages",
        "TestScyllaExecutionBusinessDomainAssignmentsFenceDisableAndOwnerTransfer",
        "TestScyllaExecutionBusinessReportProjectCatalogBackfillsAndFencesCompleteness",
        "TestScyllaExecutionBusinessReportProjectCatalogProvesEmptyIssueImportLineage",
        "TestScyllaExecutionBusinessNativeIssueEvidenceIncludesSettledOriginalAttempts",
        "TestScyllaBusinessNativeIssueRejectsChangedRunnerTaskProof",
        "TestScyllaExecutionBusinessReportIssueCatalogBackfillsAndVerifiesCurrentHeads",
        "TestScyllaExecutionBusinessReportIssueCatalogPreservesIssueImportLineage",
        "TestScyllaExecutionBusinessNativeProjectEvidenceRequiresEverySettledIssue",
        "TestScyllaExecutionInsightSourceRegistryPreservesCatalogLineages",
        "TestScyllaExecutionInsightWriteFencesBothIDsAndSourceAccess",
        "TestScyllaExecutionInsightSourceHistoryProvesScopedSequenceCoverage",
        "TestScyllaExecutionInsightProjectHistoryVerifiesRosterAndEverySource",
    }
elif shard == "http":
    required = {
        anchor,
        "TestScyllaExecutionRunnerHTTPReclaimsAndRejectsOldSession",
        "TestScyllaExecutionRunnerLongPollRechecksRotatedSession",
        "TestScyllaExecutionRunnerReleasesUnissuedClaimAfterSessionRotation",
    }
else:
    required = set(storage_anchors.values())
if focused:
    include = "^(" + "|".join(sorted(required)) + ")$"
if shard in storage_anchors:
    include += "|^(" + "|".join(sorted(historical_catalog_tests)) + ")$"
go = [
    "go", "test", "-mod=readonly", "-p=1", "-count=1", "-timeout=18m", "-json",
    "-covermode=set", "-coverpkg=agentflow/internal/...", "-skip", exclude,
]
target = "./" + package.removeprefix("agentflow/")
summary = {"shard": shard, "package": package, "required_test": anchor, "topology": topology}


def write_json(filename, value):
    (evidence / filename).write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def read_events(arguments, log_name, handle, test_target=target):
    # Test and build output can contain fixture credentials and absolute paths.
    with (evidence / (log_name + ".jsonl")).open("wb") as raw, \
         (evidence / (log_name + ".stderr.log")).open("wb") as stderr:
        with subprocess.Popen(go + arguments + [test_target], stdout=subprocess.PIPE, stderr=stderr) as process:
            for line in process.stdout:
                raw.write(line)
                try:
                    event = json.loads(line)
                except (ValueError, UnicodeError):
                    continue
                handle(event)
            return process.wait()


eligible = set()
test_name = re.compile(r"Test[A-Za-z0-9_]+")


def collect_name(event):
    if event.get("Package") != package or event.get("Action") != "output":
        return
    name = event.get("Output", "").strip()
    if test_name.fullmatch(name) and re.search(include, name) and not re.search(exclude, name):
        eligible.add(name)


print(f"Compiling and listing Go tests for {shard} ({package}).")
list_status = read_events(["-list", include], "test-list", collect_name)
expected_inventory = required | historical_catalog_tests | rf3_tests if shard in storage_anchors else required
if list_status or not expected_inventory <= eligible:
    summary.update(phase="list", go_exit=list_status, missing_anchors=sorted(expected_inventory - eligible))
    write_json("test-summary.json", summary)
    sys.exit(list_status or "Go test listing omitted a required ScyllaDB test.")

if shard == "http" or focused:
    selected = sorted(eligible)
else:
    # Each shard owns a real test and one disjoint share of the remaining inventory.
    offset = list(storage_anchors).index(shard)
    remaining = sorted(eligible - required)
    selected = sorted(set([anchor, *remaining[offset::len(storage_anchors)]]) - rf3_tests)
if topology == "rf3":
    selected = sorted(rf3_by_shard[shard])
    required = set(selected)
    anchor = selected[0]
    focused = True
    summary["required_test"] = anchor
write_json("test-plan.json", {
    "shard": shard,
    "package": package,
    "eligible_tests": sorted(eligible),
    "selected_tests": selected,
    "topology": topology,
})
print(f"Running {len(selected)} of {len(eligible)} eligible Go tests for {shard}.")

events = defaultdict(Counter)
log_locations = defaultdict(set)
keyspace_cleanup = defaultdict(set)
native_mr_proof = defaultdict(set)
catalog_lineages = {name: Counter() for name in ("ordinary", "issue-import")}
go_test_location = re.compile(r"^\s+([A-Za-z0-9_]+_test\.go:[0-9]{1,6}):")
cleanup_marker = re.compile(
    r"^\s+[A-Za-z0-9_]+_test\.go:[0-9]{1,6}: ScyllaDB test keyspace cleanup (retry|failed) "
    r"category=(driver_timeout|connection|cleanup_deadline|server_unavailable|server_timeout|still_present|other)\s*$"
)
native_mr_proof_marker = re.compile(
    r"^\s+(?:native_mr_observations|business_native_mr_evidence|business_report_evidence|native_mr_tracker)_integration_test\.go:[0-9]{1,6}: ScyllaDB native MR proof failed stage="
    r"(coordinates|issue_head|dispatch_receipt|settled_attempt|run_command|verified_checkout|direct_target|"
    r"project_authority|account_authority|poll_grant|repository_head|repository_catalog|repository_identity|"
    r"approved_mr_output|runner_artifact_receipt|artifact_open|artifact_digest|provider_identity|binding|"
    r"receipt_read|receipt_missing|receipt_stale|receipt_recheck|binding_recheck|attempt_recheck)\s*$"
)
selected_set = set(selected)
active = set()
timed_out = set()
optional_skips = 0
package_result = None
timeout_seen = False
build_failure = False


def report(event):
    global optional_skips, package_result, timeout_seen, build_failure
    action = event.get("Action")
    if action == "build-fail":
        build_failure = True
    if event.get("Package") != package:
        return
    if action == "output" and event.get("Output", "").startswith("panic: test timed out after "):
        timeout_seen = True
        timed_out.update(active)
        print("Go test executable reached its timeout." +
              (f" Active tests: {', '.join(sorted(active))}." if active else ""))
        return
    name = event.get("Test")
    if not name:
        if action in {"pass", "fail", "skip"}:
            package_result = action
        return
    root, _, nested = name.partition("/")
    if root not in selected_set:
        return
    if action == "output":
        # Export source locations and allowlisted synthetic markers only.
        output = event.get("Output", "")
        if len(log_locations[root]) < 8 and (location := go_test_location.match(output)):
            log_locations[root].add(location[1])
        if cleanup := cleanup_marker.fullmatch(output):
            keyspace_cleanup[root].add(f"{cleanup[1]}:{cleanup[2]}")
        if shard in native_mr_shards and (proof := native_mr_proof_marker.fullmatch(output)):
            native_mr_proof[root].add(proof[1])
    if action == "skip":
        if root in required:
            events[root]["required_skip"] += 1
        else:
            optional_skips += 1
    if shard in lineage_shards and root == anchor and nested in catalog_lineages and action in {"run", "pass", "skip", "fail"}:
        catalog_lineages[nested][action] += 1
    if nested or action not in {"run", "pass", "fail", "skip"}:
        return
    events[root][action] += 1
    if action == "run":
        active.add(root)
        print(f"RUN {root}")
    else:
        active.discard(root)
        elapsed = event.get("Elapsed")
        duration = f" ({elapsed:.2f}s)" if type(elapsed) in (int, float) else ""
        print(f"{action.upper()} {root}{duration}")
        if action == "fail" and log_locations[root]:
            print(f"Test log locations: {', '.join(sorted(log_locations[root]))}")
        if action == "fail" and native_mr_proof[root]:
            print(f"Native MR proof stages: {', '.join(sorted(native_mr_proof[root]))}")


run_selection = "^(" + "|".join(selected) + ")$"
test_status = read_events(["-run", run_selection, "-coverprofile", str(scratch / "coverage.out")], "tests", report)
missing = [
    name for name in selected
    if events[name]["run"] != 1 or sum(events[name][result] for result in ("pass", "fail", "skip")) != 1
]
failed = [name for name in selected if events[name]["fail"]]
historical_not_passed = sorted(name for name in selected_set & historical_catalog_tests if events[name]["pass"] != 1)
anchor_passed = (events[anchor]["run"] == 1 and events[anchor]["pass"] == 1 and
                 not events[anchor]["fail"] and not events[anchor]["required_skip"])
required_http_not_passed = sorted(name for name in required
                                  if shard == "http" and (events[name]["pass"] != 1 or events[name]["required_skip"]))
summary.update(
    phase="tests", go_exit=test_status, package_result=package_result,
    build_failure=build_failure, timeout=timeout_seen, timed_out_tests=sorted(timed_out),
    failed_tests=failed, missing_results=missing, optional_skip_events=optional_skips,
    historical_catalog_tests_not_passed=historical_not_passed,
    failed_test_log_locations={name: sorted(log_locations[name]) for name in failed if log_locations[name]},
    keyspace_cleanup={name: sorted(keyspace_cleanup[name]) for name in selected if keyspace_cleanup[name]},
    required_test_passed=anchor_passed, required_http_tests_not_passed=required_http_not_passed,
    passed=sum(events[name]["pass"] for name in selected),
)
if shard in native_mr_shards:
    summary["native_mr_proof_stages"] = {
        name: sorted(native_mr_proof[name]) for name in failed if native_mr_proof[name]
    }
if shard in lineage_shards:
    lineage_key = "native_mr_lineages" if shard == "native-mr-discovery" else "catalog_lineages"
    summary[lineage_key] = {name: dict(events) for name, events in catalog_lineages.items()}
write_json("test-summary.json", summary)
if test_status or package_result != "pass" or missing or failed or historical_not_passed or required_http_not_passed or not anchor_passed or (focused and optional_skips):
    if build_failure:
        print("Go reported a build failure. Diagnostics are in the private fixture logs.")
    elif not timeout_seen:
        print("The ScyllaDB shard did not complete successfully. Diagnostics are in the private fixture logs.")
    if not anchor_passed:
        print(f"Required real test did not run and pass without skips: {anchor}")
    if required_http_not_passed:
        print("Required ScyllaDB HTTP tests without a pass: " + ", ".join(required_http_not_passed))
    if historical_not_passed:
        print("Required historical catalog tests without a pass: " + ", ".join(historical_not_passed))
    sys.exit(test_status or 1)
if shard in lineage_shards and not all(events == Counter({"run": 1, "pass": 1}) for events in catalog_lineages.values()):
    sys.exit("The required ScyllaDB test did not verify both catalog lineages without skips.")
print(f"Verified real ScyllaDB PASS: {package}::{anchor}")
if shard == "native-mr-discovery":
    auxiliary = {
        "tracker": ("TestDirectMRObserverChecksProviderAndLiveCredential",
                    ("same_repository", "different_branch", "fork", "credential_rotation")),
        "scyllaworker": ("TestFixedRunnerWorkerCannotStartNativeMRDiscovery", ()),
    }
    results = {}
    for component, (test, subtests) in auxiliary.items():
        observed = Counter()
        cases = {test: Counter(), **{test + "/" + subtest: Counter() for subtest in subtests}}

        def collect_auxiliary(event):
            action = event.get("Action")
            if event.get("Package") != "agentflow/internal/" + component or action not in {"run", "pass", "skip", "fail"}:
                return
            name = event.get("Test")
            if name is None:
                observed["package_" + action] += 1
            elif name in cases:
                cases[name][action] += 1
            else:
                observed["unexpected"] += 1

        status = read_events(["-run", "^" + test + "$"], "native-mr-" + component, collect_auxiliary,
                             "./internal/" + component)
        passed = (status == 0 and observed == Counter({"package_pass": 1}) and
                  all(events == Counter({"run": 1, "pass": 1}) for events in cases.values()))
        results[test] = {"pass": passed, "go_exit": status, "package_events": dict(observed),
                         "test_events": {name: dict(events) for name, events in cases.items()}}
        print(f"{'PASS' if passed else 'FAIL'} {test}")
    summary["native_mr_auxiliary_tests"] = results
    write_json("test-summary.json", summary)
    if not all(result["pass"] for result in results.values()):
        sys.exit("Native MR tracker or worker did not run and pass without skips.")
PY

phase=profile
if ! grep -qx 'mode: set' "$scratch/coverage.out" ||
  ! grep -Eq '^agentflow/internal/runstore/scylladb/.* [1-9][0-9]*$' "$scratch/coverage.out"; then
  printf 'Expected set-mode coverage containing an exercised ScyllaDB storage block.\n' >&2
  exit 1
fi
if [[ $rf3 == true ]]; then
  docker_local 10s exec "$container" nodetool status > "$evidence/ring-after.txt"
  [[ $(awk '$1 == "UN" { count++ } END { print count+0 }' "$evidence/ring-after.txt") == 3 ]]
  printf 'datacenter1_members_after_up_normal=3\n' >> "$evidence/fixture-resources.txt"
fi
mv "$scratch/coverage.out" "$evidence/coverage.out"
