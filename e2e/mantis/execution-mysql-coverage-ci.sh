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
cd -P -- "$(dirname -- "${BASH_SOURCE[0]}")/../.."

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

# Keep the temporary schema installer inside the module for Go internal imports.
scratch=$(mktemp -d "$PWD/.mantis-mysql-coverage.XXXXXX")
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
  CODEC_PASSWORD="$codec_password" CANDIDATE_PASSWORD="$candidate_password" python3 - "$evidence" "$@" <<'PY' >&2
import os
from pathlib import Path
import re
import sys

root = Path(sys.argv[1])
# The candidate test also generates role passwords with crypto/rand.Text.
role_password = re.compile(r"(?<![A-Z2-7])[A-Z2-7]{26}(?![A-Z2-7])")
for name in sys.argv[2:]:
    text = (root / name).read_text(encoding="utf-8", errors="replace")
    for key in ("CODEC_PASSWORD", "CANDIDATE_PASSWORD"):
        text = text.replace(os.environ[key], "[redacted]")
    if text:
        print(f"--- {name} ---")
        print(role_password.sub("[redacted]", text), end="")
PY
}

run_covered_tests() {
  local suite=$1 package=$2 stderr=$3 status
  shift 3
  go test -mod=readonly -count=1 -timeout=10m -covermode=set -coverpkg=agentflow/internal/... \
    -coverprofile="$scratch/$suite.out" -json "./${package#agentflow/}" "$@" \
    > "$evidence/$suite.jsonl" 2> "$evidence/$stderr" || {
    status=$?
    print_test_diagnostics "$suite.jsonl" "$stderr" || true
    return "$status"
  }
}

require_passes() {
  local suite=$1 package=$2 stderr=$3
  shift 3
  if ! python3 - "$evidence/$suite.jsonl" "$package" "$@" <<'PY'
import json
import sys

required = set(sys.argv[3:])
passed = set()
with open(sys.argv[1], encoding="utf-8") as events:
    for line in events:
        event = json.loads(line)
        if event.get("Package") == sys.argv[2] and event.get("Action") == "pass":
            passed.add(event.get("Test"))

if missing := required - passed:
    sys.exit("Missing MySQL fixture test passes: " + ", ".join(sorted(missing)))
PY
  then
    print_test_diagnostics "$suite.jsonl" "$stderr" || true
    return 1
  fi
}

storage_pkg=agentflow/internal/executionstorage
storage_anchors=(TestMySQLReverseManifestRowsLive TestMySQLReverseCandidateJournalLive TestMySQLRetainedRunEvidenceLive)
MANTIS_EXECUTION_TEST_REVERSE_MYSQL_CODEC_DSN="root:$codec_password@tcp(127.0.0.1:$codec_port)/$codec_db?parseTime=true" \
MANTIS_EXECUTION_TEST_REVERSE_MYSQL_CANDIDATE_DSN="root:$candidate_password@tcp(127.0.0.1:$candidate_port)/$candidate_db?parseTime=true" \
  run_covered_tests tests "$storage_pkg" go-stderr.log
require_passes tests "$storage_pkg" go-stderr.log "${storage_anchors[@]}"

# The reverse candidate needs its own server. Once the codec tests finish, use
# the codec server for the independently bootstrapped execution databases.
create_fixture_database() {
  local database=$1 logfile=$2 status codec_id
  codec_id=$(<"$scratch/codec.cid")
  # shellcheck disable=SC2016 # MySQL credentials expand only inside the container.
  printf 'CREATE DATABASE %s CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;\n' "$database" |
    docker_local exec -i "$codec_id" sh -ec '
      export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"
      exec mysql --connect-timeout=2 --protocol=tcp --host=127.0.0.1 --user=root
    ' > "$evidence/$logfile" 2>&1 || {
    status=$?
    print_test_diagnostics "$logfile" || true
    return "$status"
  }
}

issue_db=mantis_test_issue_dispatch_coverage
create_fixture_database "$issue_db" mysql-issue-dispatch-init.log

# Use the same installer and catalog check as the Execution CLI without building
# the embedded web assets required by the full command.
cat > "$scratch/mysql-init.go" <<'GO'
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dsn := os.Getenv("MANTIS_MYSQL_CATALOG_FIXTURE_DSN")
	if dsn == "" {
		log.Fatal("MySQL catalog fixture DSN is required")
	}
	db, err := executionstorage.ConnectMySQL(ctx, dsn, true)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	if _, err := executionstorage.ApplyMySQL(ctx, db, true, repo.PrepareMySQLExecution); err != nil {
		log.Fatal(err)
	}
	audit, err := executionstorage.AuditMySQL(ctx, db)
	if err != nil {
		log.Fatal(err)
	}
	if audit.Version == 0 || audit.Version != audit.TargetVersion || len(audit.Pending) != 0 {
		log.Fatalf("incomplete MySQL release audit: version %d/%d, pending %d", audit.Version, audit.TargetVersion, len(audit.Pending))
	}
	if err := repo.CheckMySQLExecutionCatalog(ctx, db); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Audited MySQL execution catalog %d/%d\n", audit.Version, audit.TargetVersion)
}
GO

issue_dsn="root:$codec_password@tcp(127.0.0.1:$codec_port)/$issue_db?parseTime=true"
MANTIS_MYSQL_CATALOG_FIXTURE_DSN="$issue_dsn" \
  go run -mod=readonly "$scratch/mysql-init.go" >> "$evidence/mysql-issue-dispatch-init.log" 2>&1 || {
  status=$?
  print_test_diagnostics mysql-issue-dispatch-init.log || true
  exit "$status"
}

repo_pkg=agentflow/internal/repo
issue_anchor=TestSQLIssueDispatchAbandonLedger/mysql
MANTIS_EXECUTION_TEST_MYSQL_ISSUE_DISPATCH_DSN="$issue_dsn" \
  run_covered_tests issue-dispatch-tests "$repo_pkg" issue-dispatch-stderr.log -run '^TestSQLIssueDispatchAbandonLedger$/^mysql$'
require_passes issue-dispatch-tests "$repo_pkg" issue-dispatch-stderr.log "$issue_anchor"

# The abandonment test requires an untouched catalog, so run it before the
# batch tests. The batch fixture creates its own project and Runner per test.
batch_anchors=(
  TestMySQLDispatchBatchesWaitingPinnedStarts
  TestMySQLDispatchBatchResolvesSealedAndDuplicateKeysAfterRollback
  TestMySQLDispatchBatchHonorsArchiveAndRollsBackReceipts
  TestMySQLDispatchBatchDoesNotRetryWithoutCommitReply
)
batch_pattern=$(IFS='|'; printf '%s' "${batch_anchors[*]}")
AGENTFLOW_TEST_MYSQL_DSN="$issue_dsn" \
  run_covered_tests dispatch-batch-tests "$repo_pkg" dispatch-batch-stderr.log -run "^($batch_pattern)\$"
require_passes dispatch-batch-tests "$repo_pkg" dispatch-batch-stderr.log "${batch_anchors[@]}"

# The lease and artifact fixtures bootstrap their own models through Open. The
# pages fixture requires an empty catalog and runs the audited installer itself.
lease_db=mantis_test_run_lease_coverage
create_fixture_database "$lease_db" mysql-run-lease-init.log
lease_test=TestMySQLRunStoreContract
lease_anchors=("$lease_test" "$lease_test/lease_handover" "$lease_test/expired_leases_cannot_renew_or_change_workspace_placement")
MANTIS_EXECUTION_TEST_MYSQL_RUNSTORE_DSN="root:$codec_password@tcp(127.0.0.1:$codec_port)/$lease_db?parseTime=true" \
  run_covered_tests run-lease-tests "$repo_pkg" run-lease-stderr.log \
  -run '^TestMySQLRunStoreContract$/^(lease_handover|expired_leases_cannot_renew_or_change_workspace_placement)$'
require_passes run-lease-tests "$repo_pkg" run-lease-stderr.log "${lease_anchors[@]}"

artifact_db=mantis_test_artifact_upload_coverage
create_fixture_database "$artifact_db" mysql-artifact-upload-init.log
artifact_anchor=TestMySQLArtifactBlobInterruptedUpload
MANTIS_EXECUTION_TEST_MYSQL_ARTIFACT_DSN="root:$codec_password@tcp(127.0.0.1:$codec_port)/$artifact_db?parseTime=true" \
  run_covered_tests artifact-upload-tests "$repo_pkg" artifact-upload-stderr.log -run "^$artifact_anchor\$"
require_passes artifact-upload-tests "$repo_pkg" artifact-upload-stderr.log "$artifact_anchor"

pages_db=mantis_test_run_pages_coverage
create_fixture_database "$pages_db" mysql-run-pages-init.log
pages_test=TestMySQLExecutionRunPages
pages_anchors=("$pages_test" "$pages_test/logs" "$pages_test/telemetry")
MANTIS_EXECUTION_TEST_MYSQL_PAGES_DSN="root:$codec_password@tcp(127.0.0.1:$codec_port)/$pages_db?parseTime=true" \
  run_covered_tests run-pages-tests "$repo_pkg" run-pages-stderr.log -run "^$pages_test\$"
require_passes run-pages-tests "$repo_pkg" run-pages-stderr.log "${pages_anchors[@]}"

# Run the same MySQL receipt contracts as the notification relay race step.
# A fresh schema keeps the set-mode run independent of its committed receipts.
notification_db=mantis_test_notification_coverage
create_fixture_database "$notification_db" mysql-notification-init.log
notification_dsn="root:$codec_password@tcp(127.0.0.1:$codec_port)/$notification_db?parseTime=true"
notification_anchors=(
  TestMySQLHubNoticeReplayReadsCommittedReceiptWhileBotConfigIsLocked
  TestMySQLNotificationRetryReceiptSerializes
  TestMySQLBotRetentionPurge
  TestMySQLPushTrialReservation
  TestMySQLPushTrialSettlement
  TestMySQLWeComTrialReceipt
  TestMySQLNotificationTargetReceipt
  TestMySQLStopBotPreservesOriginalTrialReceipts
)
notification_pattern=$(IFS='|'; printf '%s' "${notification_anchors[*]}")
AGENTFLOW_TEST_MYSQL_DSN="$notification_dsn" AGENTFLOW_BOT_TEST_MYSQL_DSN="$notification_dsn" \
  run_covered_tests notification-tests "$repo_pkg" notification-stderr.log -run "^($notification_pattern)\$"
require_passes notification-tests "$repo_pkg" notification-stderr.log "${notification_anchors[@]}"

workbench_db=mantis_test_workbench_coverage
create_fixture_database "$workbench_db" mysql-workbench-init.log
workbench_anchors=(TestWorkbenchReferencesAndAssetsUseSelectedMySQL TestIssueHistoryUsesSelectedMySQL
  TestCatalogApprovalUsesSelectedMySQL TestSOPSelectionUsesSelectedMySQL TestTAPDUsesSelectedMySQL
  TestTaskViewsUseSelectedMySQL TestIssueDispatchUsesSelectedMySQL TestConversationDeliveryUsesSelectedMySQL
  TestIssueClarifyUsesSelectedMySQL TestConversationWorkspaceUsesSelectedMySQL)
workbench_pattern=$(IFS='|'; printf '%s' "${workbench_anchors[*]}")
AGENTFLOW_TEST_MYSQL_DSN="root:$codec_password@tcp(127.0.0.1:$codec_port)/$workbench_db?parseTime=true" \
  run_covered_tests workbench-tests agentflow/internal/httpapi workbench-stderr.log -run "^($workbench_pattern)\$"
require_passes workbench-tests agentflow/internal/httpapi workbench-stderr.log "${workbench_anchors[@]}"

# Exercise ordinary workspace routes against the audited release schema.
workspace_db=mantis_test_run_workspace_routes
create_fixture_database "$workspace_db" mysql-workspace-routes-init.log
workspace_dsn="root:$codec_password@tcp(127.0.0.1:$codec_port)/$workspace_db?parseTime=true"
MANTIS_MYSQL_CATALOG_FIXTURE_DSN="$workspace_dsn" \
  go run -mod=readonly "$scratch/mysql-init.go" >> "$evidence/mysql-workspace-routes-init.log" 2>&1 || {
  status=$?
  print_test_diagnostics mysql-workspace-routes-init.log || true
  exit "$status"
}
workspace_test=TestSOPWorkspaceRestoresConversationCheckpointOnMySQL
workspace_anchors=("$workspace_test" "$workspace_test/sync" "$workspace_test/async")
AGENTFLOW_TEST_MYSQL_DSN="$workspace_dsn" \
  run_covered_tests workspace-route-tests agentflow/internal/httpapi workspace-route-stderr.log -run "^$workspace_test\$"
require_passes workspace-route-tests agentflow/internal/httpapi workspace-route-stderr.log "${workspace_anchors[@]}"

run_list_test=TestRunListUsesSelectedMySQLAndLegacyScope
AGENTFLOW_TEST_MYSQL_DSN="$workspace_dsn" \
  run_covered_tests run-list-route-tests agentflow/internal/httpapi run-list-route-stderr.log -run "^$run_list_test\$"
require_passes run-list-route-tests agentflow/internal/httpapi run-list-route-stderr.log "$run_list_test"

passed_tests=("${storage_anchors[@]}" "$issue_anchor" "${batch_anchors[@]}"
  "${lease_anchors[@]}" "$artifact_anchor" "${pages_anchors[@]}" "${notification_anchors[@]}"
  "${workbench_anchors[@]}" "${workspace_anchors[@]}" "$run_list_test")

python3 - "$scratch" "$storage_pkg" "$repo_pkg" "${passed_tests[@]}" <<'PY'
import json
from pathlib import Path
import sys

scratch_path, storage_pkg, repo_pkg, *passed_tests = sys.argv[1:]
scratch = Path(scratch_path)
blocks = {}
for name, *required in (
    ("tests", f"{storage_pkg}/"),
    ("issue-dispatch-tests", f"{repo_pkg}/issue_dispatch_abandon.go:"),
    ("dispatch-batch-tests", f"{repo_pkg}/run_dispatch_mysql_batch.go:"),
    ("run-lease-tests", "agentflow/internal/runstore/lease.go:"),
    ("artifact-upload-tests", f"{repo_pkg}/run_artifact_blobs.go:"),
    ("run-pages-tests", f"{repo_pkg}/runs.go:"),
    ("notification-tests", f"{repo_pkg}/notification_delivery_receipts.go:",
     f"{repo_pkg}/notification_target_receipts.go:"),
    ("workbench-tests", "agentflow/internal/httpapi/assistant_workbench.go:",
     "agentflow/internal/httpapi/assistant_subagents.go:", "agentflow/internal/httpapi/issue_routes.go:",
     f"{repo_pkg}/issue_access.go:"),
    ("workspace-route-tests", "agentflow/internal/httpapi/workspace_restore.go:",
     "agentflow/internal/httpapi/workspace_preparation.go:", "agentflow/internal/httpapi/run_workspace.go:"),
    ("run-list-route-tests", "agentflow/internal/httpapi/runs.go:", f"{repo_pkg}/runs.go:", f"{repo_pkg}/issue_access.go:"),
):
    profile = scratch / (name + ".out")
    missing = set(required)
    with profile.open(encoding="utf-8") as lines:
        if next(lines, "").strip() != "mode: set":
            sys.exit(f"Expected set-mode coverage for {name}")
        for line in lines:
            block, count, hit = line.split()
            if hit not in {"0", "1"}:
                sys.exit(f"Invalid set-mode count for {block} in {name}")
            if int(count) > 0 and hit == "1":
                missing.difference_update(prefix for prefix in required if block.startswith(prefix))
            previous_count, previous_hit = blocks.get(block, (count, "0"))
            if count != previous_count:
                sys.exit(f"Coverage profiles disagree on the statement count for {block}")
            blocks[block] = (count, max(previous_hit, hit))
    if missing:
        sys.exit(f"MySQL fixture did not exercise required coverage blocks for {', '.join(sorted(missing))}")

with (scratch / "coverage.out").open("w", encoding="utf-8") as output:
    print("mode: set", file=output)
    for block, (count, hit) in sorted(blocks.items()):
        print(block, count, hit, file=output)
(scratch / "test-summary.json").write_text(json.dumps({"required_tests_passed": passed_tests}, indent=2) + "\n")
PY
mv -- "$scratch/coverage.out" "$evidence/coverage.out"
mv -- "$scratch/test-summary.json" "$evidence/test-summary.json"
printf 'PASS %s\n' "${passed_tests[@]}"
