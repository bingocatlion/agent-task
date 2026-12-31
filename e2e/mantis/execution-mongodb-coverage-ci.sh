#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set +x
set -euo pipefail
umask 077

if [[ $# != 2 ]]; then
  printf 'usage: %s evidence-directory runstore-0|runstore-1|runstore-2|fixed-dispatch|issue-dispatch-recovery|child-authority|engine-recovery|http|http-notifications|http-native-recovery|http-native-browser|http-runner-daemon\n' "$0" >&2
  exit 2
fi
shard=$2
case "$shard" in
  runstore-[0-2]|fixed-dispatch|issue-dispatch-recovery) suite=runstore ;;
  child-authority|engine-recovery|http|http-notifications|http-native-recovery|http-native-browser|http-runner-daemon) suite=$shard ;;
  *) printf 'Unknown MongoDB coverage shard: %s\n' "$shard" >&2; exit 2 ;;
esac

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
http_package=agentflow/internal/httpapi
engine_package=agentflow/internal/engine
http_tests=(
  TestMongoHTTPFixtureCleanupChecksAmbiguousDrop
  TestMongoHTTPFixtureCleanupWaitsForIdleTransaction
  TestMongoNotificationHTTPSetupWorkflowAndPermissions
  TestMongoFixedExecutionTAPDIssues
  TestMongoFixedExecutionIssueDispatchAuthorizationReplayAndListing
  TestMongoFixedExecutionGateRejection
  TestMongoFixedExecutionHTTPStandaloneAuthDispatchAndReview
  TestMongoFixedDispatchWriterReadsCurrentMembershipFirst
  TestMongoFixedExecutionDingTalkBindingHTTP
  TestMongoFixedExecutionBusinessDomains
  TestMongoFixedExecutionBusinessReport
  TestMongoFixedExecutionInsights
)
if [[ $suite == http-notifications ]]; then
  if [[ ! -x ${MANTIS_RUNNER_BIN:-} || ! -x ${MANTIS_HUB_BIN:-} ]]; then
    printf 'Set MANTIS_RUNNER_BIN and MANTIS_HUB_BIN to the candidate binaries.\n' >&2
    exit 2
  fi
  http_tests=(TestMongoFixedExecutionBindsDingTalkAndDeliversWorkflow)
fi
if [[ $suite == http-runner-daemon ]]; then
  if [[ ! -x ${MANTIS_HUB_BIN:-} ]]; then
    printf 'Set MANTIS_HUB_BIN to the candidate Hub binary.\n' >&2
    exit 2
  fi
  http_tests=(
    TestMongoRunnerDaemonTerminalAndOutput
    TestMongoWorkbenchActualRunnerDispatchAndApproval
    TestMongoHubDispatchActualRunnerApprovalAndTasksWriteback
  )
fi
browser_module=''
native_processes=false
if [[ $suite == http-native-recovery || $suite == http-native-browser ]]; then
  native_processes=true
  if [[ ! -x ${MANTIS_EXECUTION_BIN:-} || ! -x ${MANTIS_RUNNER_BIN:-} || ! -x ${MANTIS_HUB_BIN:-} ]]; then
    printf 'Set MANTIS_EXECUTION_BIN, MANTIS_RUNNER_BIN and MANTIS_HUB_BIN to the candidate binaries.\n' >&2
    exit 2
  fi
fi
if [[ $suite == http-native-recovery ]]; then
  http_tests=(
    TestMongoExecutionBinarySeparateAPIAndWorker
    TestMongoExecutionBinaryProjectAutoAssignsAndRecoversQueue
    TestMongoExecutionBinaryNestedLOOPKeepsParentWorkspaceAndHubReceipt
    TestMongoExecutionBinaryRestoresRunnerCheckpointThroughPeerAPI
    TestMongoExecutionBinaryCalendarWithTwoWorkers
    TestMongoExecutionBinaryProjectScheduleWithTwoWorkers
  )
elif [[ $suite == http-native-browser ]]; then
  browser_module=${MANTIS_EXECUTION_PLAYWRIGHT:-}
  if [[ ! -f $browser_module ]]; then
    printf 'Set MANTIS_EXECUTION_PLAYWRIGHT to the installed Playwright module.\n' >&2
    exit 2
  fi
  http_tests=(
    TestMongoExecutionBinaryAuditsThenRunsHubApproval
    TestMongoExecutionBinaryChecksOutPrivateGitThenApprovesHub
    TestMongoExecutionBinarySeparateWorkerChecksOutPrivateGit
    TestMongoExecutionBinaryBrowserRejectsAndReworks
    TestMongoExecutionBinaryBrowserDispatchesIssue
    TestMongoExecutionBinaryWorkerReconcilesHistoricalIssueTask
    TestMongoExecutionBinaryBrowserClosesAndReopensIssue
    TestMongoExecutionBinaryBrowserDeletesSettledIssue
  )
fi
if [[ $(uname -s) != Linux || $(uname -m) != x86_64 ]]; then
  printf 'The pinned MongoDB fixture binary requires Linux x86-64.\n' >&2
  exit 2
fi

scratch=$(mktemp -d "$evidence/.work.XXXXXX")
profile="$evidence/.coverage-${scratch##*.}.out"
log_dir="$evidence"
parallelism=2
strict_plan=false
if [[ $suite == child-authority || $suite == engine-recovery ]]; then
  strict_plan=true
  log_dir="$scratch"
  parallelism=1
fi
mongo_pid=''
cgroup_path=$(awk -F: '$1 == 0 && $2 == "" { print $3; exit }' /proc/self/cgroup)
cgroup_dir="/sys/fs/cgroup${cgroup_path%/}"

snapshot_resources() {
  {
    printf 'stage=%s\nelapsed_seconds=%s\n' "$1" "$SECONDS"
    if [[ -z $mongo_pid ]]; then
      printf 'mongod_running=not_started\n'
    elif [[ $(jobs -pr) == "$mongo_pid" ]]; then
      printf 'mongod_running=yes\n'
      awk '/^State:/ { print "mongod_state=" $2 }
           /^VmRSS:/ { print "mongod_rss_kib=" $2 }
           /^VmHWM:/ { print "mongod_peak_rss_kib=" $2 }' "/proc/$mongo_pid/status" 2>/dev/null || true
      awk '$1 == "read_bytes:" { print "mongod_read_bytes=" $2 }
           $1 == "write_bytes:" { print "mongod_write_bytes=" $2 }' "/proc/$mongo_pid/io" 2>/dev/null || true
    else
      printf 'mongod_running=no\n'
    fi
    if [[ -n $cgroup_path && -d $cgroup_dir ]]; then
      local counter value
      for counter in current peak max; do
        if { read -r value < "$cgroup_dir/memory.$counter"; } 2>/dev/null && [[ $value =~ ^([0-9]+|max)$ ]]; then
          printf 'cgroup_memory_%s=%s\n' "$counter" "$value"
        fi
      done
      awk '$1 ~ /^(high|max|oom|oom_kill|oom_group_kill)$/ && $2 ~ /^[0-9]+$/ {
             print "cgroup_memory_event_" $1 "=" $2
           }' "$cgroup_dir/memory.events" 2>/dev/null || true
    fi
    df -Pk -- "$scratch" 2>/dev/null | awk 'NR == 2 { print "fixture_disk_available_kib=" $4 }' || true
    awk '$1 == "oom_kill" && $2 ~ /^[0-9]+$/ { print "host_oom_kill=" $2 }' /proc/vmstat 2>/dev/null || true
    printf '\n'
  } >> "$evidence/fixture-resources.txt"
}

# shellcheck disable=SC2329  # Called by the EXIT trap.
cleanup() {
  local status=$? cleanup_status=0 attempt log child_status=not_started shutdown=not_started
  trap - EXIT
  trap '' INT TERM
  snapshot_resources before_cleanup
  if [[ -n $mongo_pid ]]; then
    shutdown=already_exited
    if [[ $(jobs -pr) == "$mongo_pid" ]]; then
      shutdown=term_requested
      kill -TERM "$mongo_pid" 2>/dev/null || true
      for ((attempt = 0; attempt < 60; attempt++)); do
        [[ $(jobs -pr) == "$mongo_pid" ]] || break
        sleep 1
      done
      if [[ $(jobs -pr) == "$mongo_pid" ]]; then
        shutdown=kill_requested
        kill -KILL "$mongo_pid" 2>/dev/null || true
        cleanup_status=1
      fi
    fi
    child_status=0
    wait "$mongo_pid" || child_status=$?
    if (( child_status != 0 )); then
      cleanup_status=$child_status
    fi
  fi
  snapshot_resources after_mongod_wait
  printf 'mongod_shutdown=%s\nmongod_wait_exit=%s\n' "$shutdown" "$child_status" >> "$evidence/fixture-resources.txt"
  if [[ $strict_plan == false ]]; then
    for log in mongodb.log mongodb-process.log; do
      if [[ -f $scratch/$log ]]; then
        mv -- "$scratch/$log" "$evidence/$log" || cleanup_status=$?
      fi
    done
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

snapshot_resources before_startup
{
  git rev-parse HEAD
  go version
  printf 'suite=%s\nshard=%s\npackage=%s\npackage_sha256=%s\n' "$suite" "$shard" "$deb_url" "$deb_sha256"
} > "$evidence/provenance.txt"

go_flags=(-mod=readonly "-p=$parallelism" -count=1 -json -covermode=set -coverpkg=agentflow/internal/...)
if [[ $suite == http-notifications || $native_processes == true || $suite == http-runner-daemon ]]; then
  candidate=$(git rev-parse HEAD)
  go_version=$(go env GOVERSION)
  programs=("hub:$MANTIS_HUB_BIN")
  if [[ $suite != http-runner-daemon ]]; then
    programs+=("runner:$MANTIS_RUNNER_BIN")
  fi
  if [[ $native_processes == true ]]; then
    programs+=("execution:$MANTIS_EXECUTION_BIN")
  fi
  for entry in "${programs[@]}"; do
    role=${entry%%:*}
    program=${entry#*:}
    metadata=$(go version -m "$program")
    grep -Fxq "$program: $go_version" <<< "$metadata"
    grep -Fxq $'\tbuild\tvcs.revision='"$candidate" <<< "$metadata"
    grep -Fxq $'\tbuild\tvcs.modified=false' <<< "$metadata"
    printf 'candidate_build=%s %s %s\n' "$role" "$go_version" "$candidate" >> "$evidence/provenance.txt"
  done
fi
if [[ $suite == runstore ]]; then
  # Discover from the linked test binary so build tags and package tests are reflected.
  if ! go test "${go_flags[@]}" -list '^Test' ./internal/runstore/mongodb \
    > "$scratch/test-list.jsonl" 2> "$evidence/go-list.stderr.log"; then
    printf 'MongoDB runstore test discovery failed.\n' >&2
    exit 1
  fi
  runstore_pattern=$(python3 - "$scratch/test-list.jsonl" "$evidence/test-plan.json" "$package" "$shard" <<'PY'
import json
from pathlib import Path
import re
import sys

listing, plan = map(Path, sys.argv[1:3])
package, shard = sys.argv[3:]
anchors = (
    "TestMongoAssets64MiBSkillPackage",
    "TestMongoRunnerTaskFullSkillBudget",
    "TestMongoRunnerTaskLargeSkillPayloadAndLightControlRead",
)
eligible = set()
with listing.open() as stream:
    for line in stream:
        event = json.loads(line)
        if event.get("Package") != package or event.get("Action") != "output":
            continue
        name = event.get("Output", "").strip()
        if name.startswith("Test"):
            if not re.fullmatch(r"Test[A-Za-z0-9_]+", name) or name in eligible:
                sys.exit("Invalid or repeated test name in MongoDB runstore inventory.")
            eligible.add(name)
if missing := set(anchors) - eligible:
    sys.exit("MongoDB runstore inventory misses payload tests: " + ", ".join(sorted(missing)))
if shard == "fixed-dispatch":
    selected = sorted({
        "TestMongoExecutionDispatch",
        "TestMongoExecutionIndexedDispatchReplay",
        "TestMongoFixedAdmissionRechecksGrantsAndExpiryAcrossConnections",
        "TestMongoFixedBatchAdmissionCombinesQueueAndHeldCount",
        "TestMongoFixedDispatchGroupAdmissionSnapshotMixedReplayAndRetry",
        "TestMongoFixedDispatchBatchCommitsBeforeAcknowledging",
        "TestMongoFixedDispatchBatchRefreshesStaleReservations",
        "TestMongoFixedDispatchBatchRejectsRunnerExpiryAfterFence",
        "TestMongoFixedDispatchBatchReservationPrecedence",
        "TestMongoFixedDispatchBatchSemanticRollbackDoesNotAcknowledge",
        "TestMongoFixedDispatchBatchSharesHeldClock",
        "TestMongoFixedDispatchBulkCommand",
        "TestMongoFixedDispatchBulkDerivedKeyDuplicateRollsBack",
        "TestMongoFixedDispatchBulkErrorSemantics",
        "TestMongoFixedDispatchBulkTransactionFailures",
        "TestMongoFixedDispatchFullBatchCommitsBeforeAcknowledging",
        "TestMongoFixedDispatchLaneCapsCompatibleGroup",
        "TestMongoFixedDispatchLaneFIFOAndCancellation",
        "TestMongoFixedDispatchLaneStartupGather",
        "TestMongoFixedDispatchRetryTimingAttributesRunnerWriteConflict",
        "TestMongoFixedDispatchTargetPreflightSnapshot",
        "TestMongoWorkflowLookupReadsEffectiveEntryOnce",
    })
elif shard == "issue-dispatch-recovery":
    selected = sorted({
        "TestMongoIssueDispatchAtomicallyReplaysOriginalTaskAndRun",
        "TestMongoIssueDispatchFencesTitleAuthorityAndRollsBackReceiptFailure",
        "TestMongoIssueDispatchTakeoverRechecksCurrentActorAndProject",
        "TestMongoIssueDispatchReplayRequiresExactRunCommand",
        "TestMongoImportedIssueDispatchReusesRetiredPrimaryTask",
        "TestMongoImportedIssueDispatchRequiresOriginalReservationProof",
    })
else:
    offset = int(shard[-1])
    # Distribute the larger payload tests across fresh database processes first.
    selected = sorted([anchors[offset], *sorted(eligible - set(anchors))[offset::len(anchors)]])
if missing := set(selected) - eligible:
    sys.exit("MongoDB runstore inventory misses selected tests: " + ", ".join(sorted(missing)))
plan.write_text(json.dumps({
    "shard": shard, "package": package,
    "eligible_tests": sorted(eligible), "selected_tests": selected,
}, indent=2) + "\n", encoding="utf-8")
print("^(" + "|".join(selected) + ")$")
PY
)
elif [[ $suite == child-authority ]]; then
  child_authority_runstore_tests=(
    TestMongoChildReceiptFencesRecoveryWithLaterNodeAttempt
    TestMongoChildClaimRequiresAncestorNativeReceipt
    TestMongoFixedWorkerRejectsLegacyChildClaim
    TestMongoNestedRunLinksAtomicallyAcrossWorkersAndFencesAttempts
    TestMongoNestedRunObeysRootCancelAndProtectsSharedWorkspace
    TestMongoNestedRunRequiresExplicitV17Upgrade
    TestMongoNestedRunRecoveryCancelsDetachedWaitingChild
  )
  child_authority_engine_test=TestMongoFixedRunnerNestedWorkflowSurvivesWorkerRestart
  child_authority_pattern=$(python3 - "$evidence/test-plan.json" "$package" "$engine_package" \
    "$child_authority_engine_test" "${child_authority_runstore_tests[@]}" <<'PY'
import json
from pathlib import Path
import sys

plan, runstore, engine, engine_test, *runstore_tests = sys.argv[1:]
tests = {runstore: sorted(runstore_tests), engine: [engine_test]}
Path(plan).write_text(json.dumps({"shard": "child-authority", "selected_tests": tests}, indent=2) + "\n")
print("^(" + "|".join([*runstore_tests, engine_test]) + ")$")
PY
)
elif [[ $suite == engine-recovery ]]; then
  engine_recovery_tests=(
    TestMongoEngineApprovalCommitsAcrossWaitingWorkerRelease
    TestMongoEngineFixedAdmissionStartsFIFOOnWorkerStartup
    TestMongoEngineRuntimeFixedDispatchDecisionAndInstanceControl
    TestMongoEngineWorkspaceBindsAndFencesWorkerTakeover
    TestMongoExecutionCatalogRuntimeBundleAndFrozenSandbox
    TestMongoExecutionConfigurationRuntimeCredentialAndRepository
    TestMongoFixedRunnerRuntimeWithoutSQLScriptApprovalAndCleanup
    TestMongoProjectAutoRunnerEngineWaitsAndPreservesFrozenCheckout
  )
  engine_recovery_pattern=$(python3 - "$evidence/test-plan.json" "$engine_package" "${engine_recovery_tests[@]}" <<'PY'
import json
from pathlib import Path
import sys

plan, package, *selected = sys.argv[1:]
Path(plan).write_text(json.dumps({"shard": "engine-recovery", "selected_tests": {package: selected}}, indent=2) + "\n")
print("^(" + "|".join(selected) + ")$")
PY
)
fi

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
snapshot_resources after_spawn

startup_failed() {
  snapshot_resources "$1"
  printf 'MongoDB fixture failed at %s. Process and memory snapshots are in fixture-resources.txt.\n' "$1" >&2
  exit 1
}

deadline=$((SECONDS + 60))
until grep -Fq '"msg":"Waiting for connections"' "$scratch/mongodb.log" 2>/dev/null; do
  if (( SECONDS >= deadline )) || [[ $(jobs -pr) != "$mongo_pid" ]]; then
    startup_failed listener_start_failed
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
if ! go run -mod=readonly "$scratch/replica.go" "127.0.0.1:$port" "$replica_set" > "$log_dir/fixture.log" 2>&1; then
  startup_failed replica_init_failed
fi
snapshot_resources replica_ready
uri="mongodb://127.0.0.1:$port/?replicaSet=$replica_set"

test_status=0
snapshot_resources before_tests
if [[ $suite == runstore ]]; then
  # Primary-election cases need multiple members and keep their native skip.
  MANTIS_EXECUTION_TEST_MONGODB_URI="$uri" MANTIS_EXECUTION_TEST_MONGODB_CLI='' \
    MANTIS_EXECUTION_TEST_MONGODB_FAULTS=1 MANTIS_EXECUTION_TEST_MONGODB_FAILOVER=0 \
    MANTIS_MONGO_LARGE_ASSET_TEST=1 MANTIS_EXECUTION_TEST_MONGODB_LARGE_PAYLOAD=1 \
    go test "${go_flags[@]}" -parallel=1 -timeout=12m -coverprofile="$scratch/tests.out" \
      -run "$runstore_pattern" ./internal/runstore/mongodb \
      > "$evidence/tests.jsonl" 2> "$evidence/go-test.stderr.log" || test_status=$?
elif [[ $suite == child-authority ]]; then
  MANTIS_EXECUTION_TEST_MONGODB_URI="$uri" MANTIS_EXECUTION_TEST_MONGODB_FAILOVER=0 MANTIS_EXECUTION_TEST_MONGODB_FAULTS=0 \
    go test "${go_flags[@]}" -parallel=1 -timeout=5m -coverprofile="$scratch/tests.out" \
      -run "$child_authority_pattern" ./internal/runstore/mongodb ./internal/engine \
      > "$log_dir/tests.jsonl" 2> "$log_dir/go-test.stderr.log" || test_status=$?
elif [[ $suite == engine-recovery ]]; then
  MANTIS_EXECUTION_TEST_MONGODB_URI="$uri" \
    go test "${go_flags[@]}" -parallel=1 -timeout=8m -coverprofile="$scratch/tests.out" \
      -run "$engine_recovery_pattern" ./internal/engine \
      > "$log_dir/tests.jsonl" 2> "$log_dir/go-test.stderr.log" || test_status=$?
elif [[ $native_processes == true ]]; then
  http_pattern=$(IFS='|'; printf '^(%s)$' "${http_tests[*]}")
  mkdir -- "$scratch/process-coverage"
  GOCOVERDIR="$scratch/process-coverage" MANTIS_EXECUTION_TEST_MONGODB_URI="$uri" MANTIS_EXECUTION_PLAYWRIGHT="$browser_module" \
    go test -mod=readonly -p=1 -parallel=1 -count=1 -json -timeout=8m \
      -run "$http_pattern" ./internal/httpapi \
      > "$evidence/tests.jsonl" 2> "$evidence/go-test.stderr.log" || test_status=$?
  if (( test_status == 0 )); then
    go tool covdata textfmt -i="$scratch/process-coverage" -o="$scratch/process.out" || test_status=$?
  fi
else
  http_pattern=$(IFS='|'; printf '^(%s)$' "${http_tests[*]}")
  # The provider is isolated on loopback. The notification test uses the supplied native binaries.
  http_environment=("MANTIS_EXECUTION_TEST_MONGODB_URI=$uri" 'MANTIS_EXECUTION_PLAYWRIGHT=')
  if [[ $suite == http-runner-daemon ]]; then
    http_environment+=('MANTIS_EXECUTION_TEST_MONGODB_RUNNER_DAEMON=1')
  elif [[ $suite == http ]]; then
    http_environment+=('MANTIS_EXECUTION_TEST_MONGODB_FAULTS=1')
  fi
  env "${http_environment[@]}" \
    go test "${go_flags[@]}" -parallel=1 -timeout=7m -coverprofile="$scratch/tests.out" \
      -run "$http_pattern" ./internal/httpapi \
      > "$evidence/tests.jsonl" 2> "$evidence/go-test.stderr.log" || test_status=$?
fi
snapshot_resources after_tests

report_status=0
python3 - "$evidence" "$scratch" "$profile" "$suite" "$package" "$http_package" \
  "$test_status" "$shard" "${http_tests[@]}" <<'PY' || report_status=$?
from collections import Counter, defaultdict
import json
from pathlib import Path
import re
import sys

evidence = Path(sys.argv[1])
scratch = Path(sys.argv[2])
coverage = Path(sys.argv[3])
suite, package, http_package = sys.argv[4:7]
test_status = int(sys.argv[7])
shard = sys.argv[8]
http_required = set(sys.argv[9:])
git_checkout_tests = {
    "TestMongoExecutionBinaryChecksOutPrivateGitThenApprovesHub",
    "TestMongoExecutionBinarySeparateWorkerChecksOutPrivateGit",
}
if suite == "http":
    http_required.update({
        "TestMongoNotificationHTTPSetupWorkflowAndPermissions/credential_create_rechecks_membership",
        "TestMongoNotificationHTTPSetupWorkflowAndPermissions/credential_rotation_rechecks_management",
        "TestMongoNotificationHTTPSetupWorkflowAndPermissions/unreadable_catalog_preserves_configuration",
        "TestMongoNotificationHTTPSetupWorkflowAndPermissions/unreadable_catalog_preserves_fixed_delivery_receipt",
        "TestMongoHTTPFixtureCleanupChecksAmbiguousDrop/drop_did_not_apply",
        "TestMongoHTTPFixtureCleanupChecksAmbiguousDrop/drop_applied_before_timeout",
        "TestMongoFixedExecutionIssueDispatchAuthorizationReplayAndListing/issue_calendar",
        "TestMongoFixedExecutionIssueDispatchAuthorizationReplayAndListing/project_schedule",
        "TestMongoFixedExecutionHTTPStandaloneAuthDispatchAndReview/dispatch_target_preflight",
        "TestMongoFixedExecutionHTTPStandaloneAuthDispatchAndReview/runner_defaults",
        "TestMongoFixedExecutionHTTPStandaloneAuthDispatchAndReview/runner_maintenance_route",
        "TestMongoFixedExecutionHTTPStandaloneAuthDispatchAndReview/runner_model_catalog",
        "TestMongoFixedExecutionHTTPStandaloneAuthDispatchAndReview/workflow_metrics",
        "TestMongoFixedExecutionHTTPStandaloneAuthDispatchAndReview/WorkflowDeletion",
    })
elif suite == "http-native-recovery":
    nested = "TestMongoExecutionBinaryNestedLOOPKeepsParentWorkspaceAndHubReceipt"
    http_required.update({nested + "/automatic", nested + "/fixed"})
http_files = (
    http_package + "/business_domains.go",
    http_package + "/fixed_execution_bindings.go",
    http_package + "/fixed_execution_notifications.go",
    http_package + "/fixed_issue_calendar.go",
    http_package + "/fixed_project_schedule.go",
    http_package + "/git_http_credentials.go",
    http_package + "/issue_fixed_dispatch.go",
    http_package + "/run_gate_rejection.go",
    package + "/business_report.go",
    package + "/gate_rejection.go",
    package + "/issue_calendar.go",
    package + "/issue_dispatch_reads.go",
    package + "/issue_tapd.go",
    package + "/notification_binding_accounts.go",
    package + "/notification_binding_trials.go",
)
if suite == "http-notifications":
    http_files = (
        http_package + "/fixed_execution_bindings.go",
        http_package + "/fixed_execution_notifications.go",
        package + "/notification_actions.go",
        package + "/notification_binding_accounts.go",
        package + "/notification_outbox.go",
    )
elif suite == "http-native-recovery":
    http_files = (
        http_package + "/fixed_execution_server.go",
        http_package + "/fixed_issue_calendar.go",
        http_package + "/fixed_project_schedule.go",
        package + "/issue_calendar.go",
        package + "/project_schedules.go",
        package + "/run_children.go",
        package + "/project_auto_queue.go",
        package + "/run_workspaces.go",
        "agentflow/internal/runner/workspace.go",
    )
elif suite == "http-native-browser":
    http_files = (
        "agentflow/internal/engine/fixed_git_checkout.go",
        http_package + "/fixed_execution_server.go",
        http_package + "/issue_fixed_dispatch.go",
        http_package + "/run_gate_rejection.go",
        http_package + "/runner_git_checkout.go",
        package + "/issue_dispatch.go",
        package + "/gate_rejection.go",
        package + "/git_https_hosts.go",
        "agentflow/internal/runner/daemon.go",
    )
elif suite == "http-runner-daemon":
    http_files = (
        http_package + "/runners.go",
        package + "/runner_tasks.go",
        "agentflow/internal/runner/daemon.go",
    )
required = {
    "TestDispatchCatalogReplicaSet",
    "TestMongoExecutionDispatch",
    "TestMongoExecutionDispatchRetriesLostCommitReply",
    "TestMongoExecutionIndexedDispatchReplay",
    "TestMongoExecutionAccountsBootstrapAndProfileIsolation",
    "TestMongoFixedDispatchBatchCommitsBeforeAcknowledging",
    "TestMongoFixedDispatchBatchRefreshesStaleReservations",
    "TestMongoFixedDispatchBatchReservationPrecedence",
    "TestMongoFixedDispatchGroupAdmissionSnapshotMixedReplayAndRetry",
    "TestMongoFixedDispatchBatchSemanticRollbackDoesNotAcknowledge",
    "TestMongoFixedDispatchBulkCommand",
    "TestMongoFixedDispatchBulkDerivedKeyDuplicateRollsBack",
    "TestMongoFixedDispatchBulkErrorSemantics",
    "TestMongoFixedDispatchBulkTransactionFailures",
    "TestMongoFixedDispatchLaneStartupGather",
    "TestMongoFixedDispatchTargetPreflightSnapshot",
    "TestMongoIssueDispatchAtomicallyReplaysOriginalTaskAndRun",
    "TestMongoIssueDispatchFencesTitleAuthorityAndRollsBackReceiptFailure",
    "TestMongoIssueDispatchTakeoverRechecksCurrentActorAndProject",
    "TestMongoIssueDispatchReplayRequiresExactRunCommand",
    "TestMongoImportedIssueDispatchReusesRetiredPrimaryTask",
    "TestMongoImportedIssueDispatchRequiresOriginalReservationProof",
    "TestMongoProjectScheduleClaimsReplaysAndKeepsScope",
    "TestMongoWorkspaceCheckpointHandoffStreamAndRestore",
    "TestMongoWorkspaceEditorChecksTheCurrentRun",
    "TestMongoWorkspaceEditorDoesNotRepeatCallbacksAfterAnAbort",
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
    results, locations, runs = {}, defaultdict(set), Counter()
    terminals, diagnostics = Counter(), defaultdict(set)
    package_result, package_events = None, Counter()
    package_timeout = False
    fixture_operations = {
        "connect MongoDB execution fixture:": "connect",
        "ping MongoDB execution fixture:": "ping",
        "drop MongoDB execution fixture:": "drop",
        "disconnect MongoDB execution fixture:": "disconnect",
        "reach HTTP execution fixture:": "ping",
        "drop HTTP execution fixture:": "drop",
        "disconnect HTTP execution fixture:": "disconnect",
        "engine did not bind the MongoDB run's initial workspace:": "workspace_bind",
        "replacement worker did not reuse the bound host workspace:": "workspace_takeover",
    }
    fixture_error_kinds = (
        ("server selection error", "server_selection"),
        ("context deadline exceeded", "context_deadline"),
        ("connection refused", "connection_refused"),
        ("i/o timeout", "network_timeout"),
        ("no space left on device", "storage_exhaustion"),
        ("bwrap sandbox unavailable", "missing_bubblewrap"),
        ("run lease lost", "lease_lost"),
    )
    with path.open() as stream:
        for line in stream:
            event = json.loads(line)
            if event.get("Package") != target_package:
                continue
            action, name = event.get("Action"), event.get("Test")
            if not name and action in {"start", "pass", "skip", "fail"}:
                package_events[action] += 1
            if action in {"pass", "skip", "fail"}:
                if name:
                    results[name] = action
                    terminals[name] += 1
                else:
                    package_result = action
            elif action == "run" and name:
                runs[name] += 1
            elif action == "output":
                output = event.get("Output", "")
                if output.startswith("panic: test timed out after "):
                    package_timeout = True
                if not name:
                    continue
                if name in git_checkout_tests and re.search(
                    r"(?m)^\s*\w+_test\.go:\d+: verified private HTTPS checkout commit=[0-9a-f]{40} "
                    r"branch=feature/mantis-[a-z0-9-]+ authorized_uploads=[1-9]\d*\s*$", output
                ):
                    diagnostics[name].add("authenticated_git_pack")
                if name == "TestMongoExecutionBinaryBrowserDeletesSettledIssue":
                    for checkpoint in re.findall(r"(?m)^\s*(?:\w+_test\.go:\d+:\s*)?issue_deletion_checkpoint=(fixture-started|invoke-browser|verify-browser-receipt|confirmation-busy-observed|verify-deletion-ledger|verify-original-dispatch|verify-runner-cleanup)\s*$", output):
                        diagnostics[name].add(f"issue_deletion_checkpoint:{checkpoint}")
                    for stage, failure in re.findall(r"(?m)^\s*issue_deletion_browser_stage=(open-issue|authorize|dispatch|active-guard|approve|settlement|confirmation-guard|confirm-delete|peer-authorization|continue-delete|verify-deleted|check-page-errors):(timeout|assertion|other)\s*$", output):
                        diagnostics[name].add(f"issue_deletion_browser:{stage}:{failure}")
                for source, message in re.findall(r"(?m)^\s*(\w+_test\.go:\d+):\s*([^\n]*)", output):
                    locations[name].add(source)
                    if message == "HTTP execution fixture namespace verified absent":
                        diagnostics[name].add("drop:verified_absent")
                    cleanup = re.match(r"drop HTTP execution fixture: attempt=([1-4]) commands_sent=([0-9]{1,2}) namespace=(present|unverified): ", message)
                    if cleanup:
                        attempts, sent, namespace = cleanup.groups()
                        diagnostics[name].add(f"drop:attempts={attempts}:commands_sent={sent}:namespace={namespace}")
                    transactions = re.search(r"; mongo_transactions=(unverified|open:\d+,active:\d+,inactive:\d+)$", message)
                    if cleanup and transactions:
                        diagnostics[name].add(f"drop:transactions:{transactions[1]}")
                    for prefix, operation in fixture_operations.items():
                        if message.startswith(prefix):
                            kind = next((kind for text, kind in fixture_error_kinds if text in message.lower()), "other")
                            diagnostics[name].add(f"{operation}:{kind}")
    return results, locations, runs, terminals, package_result, package_timeout, diagnostics, package_events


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


def runstore_summary(results, locations, runs, terminals, package_result, package_timeout, diagnostics, blocks):
    plan = json.loads((evidence / "test-plan.json").read_text(encoding="utf-8"))
    eligible, selected = set(plan["eligible_tests"]), set(plan["selected_tests"])
    passed = sorted(name for name, action in results.items() if action == "pass")
    skipped = {name for name, action in results.items() if action == "skip"}
    failed = sorted(name for name, action in results.items() if action == "fail")
    missing = sorted((required - eligible) | ((required & selected) - set(passed)))
    unexpected_skips = sorted(skipped - multi_member)
    unexpected = sorted(name for name in results.keys() | runs.keys() if name.split("/", 1)[0] not in selected)
    incomplete = sorted(name for name in selected if runs[name] != 1 or terminals[name] != 1)
    statements, covered = coverage_counts(blocks, package + "/")
    verdict = not (test_status or package_result != "pass" or package_timeout or missing or unexpected_skips
                   or failed or unexpected or incomplete or not covered)
    print(f"{package}: {len(passed)} passed, {len(skipped)} skipped, {len(failed)} failed; "
          f"{covered}/{statements} package statements covered")
    if missing:
        print("Required tests without a PASS event: " + ", ".join(missing), file=sys.stderr)
    if unexpected_skips:
        print("Unexpected skips: " + ", ".join(unexpected_skips), file=sys.stderr)
    if unexpected or incomplete:
        print("MongoDB runstore did not execute its selected top-level test plan exactly once.", file=sys.stderr)
    return {
        "suite": suite,
        "shard": shard,
        "package": package,
        "go_test_exit": test_status,
        "package_result": package_result,
        "package_timeout": package_timeout,
        "passed": verdict,
        "passed_tests": passed,
        "failed_tests": failed,
        "failed_test_locations": locations,
        "fixture_error_kinds": {name: sorted(diagnostics[name]) for name in failed if diagnostics[name]},
        "declared_topology_skips": sorted(skipped & multi_member),
        "unexpected_skips": unexpected_skips,
        "unexpected_tests": unexpected,
        "incomplete_tests": incomplete,
        "required_tests_not_passed": missing,
        "package_statements": statements,
        "package_covered_statements": covered,
    }, verdict


def http_summary(results, locations, runs, package_result, diagnostics, blocks):
    missing = sorted(name for name in http_required
                     if results.get(name) != "pass" or runs.get(name) != 1)
    unexpected = sorted((results.keys() | runs.keys()) - http_required)
    files = {}
    for source in http_files:
        statements, covered = coverage_counts(blocks, source + ":")
        files[source] = {"statements": statements, "covered": covered}
    uncovered = sorted(source for source, counts in files.items() if not counts["covered"])
    missing_checkouts = sorted(name for name in http_required & git_checkout_tests
                               if "authenticated_git_pack" not in diagnostics.get(name, ()))
    verdict = not (test_status or package_result != "pass" or missing or unexpected or uncovered or missing_checkouts)
    print(f"{http_package}: {len(http_required) - len(missing)}/{len(http_required)} "
          "required fixed HTTP tests and subtests passed exactly once")
    if missing:
        print("Fixed HTTP tests without exactly one run and a PASS: " + ", ".join(missing), file=sys.stderr)
    if unexpected:
        print("Unexpected fixed HTTP tests: " + ", ".join(unexpected), file=sys.stderr)
    if uncovered:
        print("Required fixed HTTP files without hits: " + ", ".join(uncovered), file=sys.stderr)
    if missing_checkouts:
        print("Private Git tests without an authenticated pack receipt: " + ", ".join(missing_checkouts), file=sys.stderr)
    return {"suite": suite, "fixed_http": {
        "package": http_package,
        "go_test_exit": test_status,
        "package_result": package_result,
        "passed": verdict,
        "test_results": results,
        "test_runs": runs,
        "required_tests_not_passed_once": missing,
        "unexpected_tests": unexpected,
        "failed_test_locations": locations,
        "fixture_diagnostics": {name: sorted(codes) for name, codes in diagnostics.items()},
        "files": files,
        "files_without_hits": uncovered,
    }}, verdict


def strict_plan_summary(blocks):
    plan = json.loads((evidence / "test-plan.json").read_text(encoding="utf-8"))
    build_locations = set()
    if test_status:
        source_location = re.compile(r"(?:^|\s)((?:internal/[a-z0-9_/]+/)?[a-zA-Z0-9_]+\.go:\d+:\d+):")
        with (scratch / "tests.jsonl").open() as stream:
            for line in stream:
                event = json.loads(line)
                if event.get("Action") == "build-output":
                    build_locations.update(source_location.findall(event.get("Output", "")))
        with (scratch / "go-test.stderr.log").open(errors="replace") as stream:
            for line in stream:
                build_locations.update(source_location.findall(line))
    packages = {}
    for target_package, selected in plan["selected_tests"].items():
        results, locations, runs, terminals, _, timed_out, diagnostics, events = read_events(
            scratch / "tests.jsonl", target_package
        )
        selected = set(selected)
        passed = sorted(name for name in selected
                        if runs[name] == 1 and terminals[name] == 1 and results.get(name) == "pass")
        missing = sorted(selected - set(passed))
        unexpected_count = len((runs.keys() | terminals.keys()) - selected)
        skipped_count = sum(action == "skip" for action in results.values())
        statements, covered = coverage_counts(blocks, target_package + "/")
        verdict = not (test_status or events != Counter({"start": 1, "pass": 1}) or timed_out or missing
                       or unexpected_count or skipped_count or not covered)
        print(f"{target_package}: {len(passed)}/{len(selected)} selected tests passed exactly once; "
              f"{skipped_count} skipped, {unexpected_count} unexpected")
        packages[target_package] = {
            "passed": verdict,
            "package_events": events,
            "package_timeout": timed_out,
            "expected_test_count": len(selected),
            "passed_test_count": len(passed),
            "passed_tests": passed,
            "required_tests_not_passed_once": missing,
            "skipped_test_count": skipped_count,
            "unexpected_test_count": unexpected_count,
            "failed_test_locations": {name: sorted(locations[name]) for name in missing if locations[name]},
            "fixture_error_kinds": {name: sorted(diagnostics[name]) for name in missing if diagnostics[name]},
            "package_statements": statements,
            "package_covered_statements": covered,
        }
    passed = all(report["passed"] for report in packages.values())
    return {"suite": suite, "shard": shard, "go_test_exit": test_status, "passed": passed,
            "build_failure_locations": sorted(build_locations), "packages": packages}, passed


native_processes = None
if suite in {"http-native-recovery", "http-native-browser"}:
    blocks = read_profile(scratch / "process.out")
    directory = scratch / "process-coverage"
    metadata_ids = {path.name.split(".")[1] for path in directory.glob("covmeta.*")}
    counter_ids = {path.name.split(".")[1] for path in directory.glob("covcounters.*")}
    native_processes = {
        "builds_with_counters": len(metadata_ids & counter_ids),
        "counter_files": len(list(directory.glob("covcounters.*"))),
    }
else:
    blocks = read_profile(scratch / "tests.out")
if suite in {"child-authority", "engine-recovery"}:
    summary, passed = strict_plan_summary(blocks)
else:
    target_package = package if suite == "runstore" else http_package
    results, locations, runs, terminals, package_result, package_timeout, diagnostics, _ = read_events(
        evidence / "tests.jsonl", target_package
    )
    failed_locations = {name: sorted(locations.get(name, ()))
                        for name, action in results.items() if action == "fail"}
    for name, reported_locations in sorted(failed_locations.items()):
        sources = ", ".join(reported_locations) or "see private test log"
        print(f"Failed test {name} ({sources})", file=sys.stderr)
    if suite == "runstore":
        summary, passed = runstore_summary(results, failed_locations, runs, terminals, package_result,
                                           package_timeout, diagnostics, blocks)
    else:
        summary, passed = http_summary(results, failed_locations, runs, package_result, diagnostics, blocks)
        if native_processes is not None:
            summary["native_processes"] = native_processes
            passed = passed and native_processes["builds_with_counters"] >= 2 and native_processes["counter_files"] >= 4
            summary["fixed_http"]["passed"] = passed
(evidence / "test-summary.json").write_text(json.dumps(summary, indent=2) + "\n")
if not passed:
    raise SystemExit(1)

with coverage.open("w") as stream:
    stream.write("mode: set\n")
    for location, (statements, hit) in sorted(blocks.items()):
        stream.write(f"{location} {statements} {int(hit)}\n")
PY
if (( test_status != 0 )); then
  if [[ $strict_plan == true ]]; then
    printf 'go test exited %s. Safe diagnostics are in test-summary.json.\n' "$test_status" >&2
  else
    printf 'go test exited %s. Local diagnostics are in tests.jsonl and go-test.stderr.log.\n' "$test_status" >&2
  fi
  exit "$test_status"
fi
exit "$report_status"
