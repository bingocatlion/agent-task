#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set +x
set -euo pipefail
umask 077

if (( $# < 1 || $# > 2 )); then
  printf 'usage: %s evidence-directory [stage|authorize|abort|forward-evidence|legacy-dispatch|space-artifacts|space-timeline|space-registration|insight-replay|repository-contracts|repository-transactions|execution-continuity]\n' "$0" >&2
  exit 2
fi
mode=${2:-stage}
relational_contract=''
case "$mode" in
  stage) handoff_mode='' ;;
  forward-evidence) handoff_mode='' ; relational_contract=forward-evidence ;;
  legacy-dispatch) handoff_mode='' ; relational_contract=legacy-dispatch ;;
  execution-continuity) handoff_mode='' ; relational_contract=execution-continuity ;;
  space-artifacts) handoff_mode='' ; relational_contract=space-artifact-contract ;;
  space-timeline) handoff_mode='' ; relational_contract=space-timeline-contract ;;
  space-registration) handoff_mode='' ; relational_contract=space-registration-contract ;;
  insight-replay) handoff_mode='' ; relational_contract=insight-replay-contract ;;
  repository-contracts) handoff_mode='' ; relational_contract=execution-repository-contracts ;;
  repository-transactions) handoff_mode='' ; relational_contract=execution-repository-transactions ;;
  authorize|abort) handoff_mode=$mode ;;
  *) printf 'Unknown fixture mode: %s\n' "$mode" >&2; exit 2 ;;
esac
test "$(go env GOOS)/$(go env GOARCH)" = linux/amd64
test -S /var/run/docker.sock
mkdir -- "$1"
evidence=$(cd -- "$1" && pwd -P)
cd -- "$(dirname -- "$0")/../.."
scratch=$(mktemp -d /tmp/mantis-mysql-postgres-v2.XXXXXXXX)
phase=images
postgres_started=0
postgres_home=/var/lib/postgresql/data/fixture
postgres_autovacuum=on
# The reverse reader has no monitor privileges. It sees autovacuum workers
# as unknown sessions, so keep that background activity out of this isolated
# handoff fixture. The tests still open real competing client sessions.
if [[ -z $relational_contract ]]; then
  postgres_autovacuum=off
fi
mysql_image=mysql:8.4.13@sha256:dda33f32f0a2dce4cdbf3ffc3ea4db2a99d8f3fa4f22ad41986995f5b9fa46e5
postgres_image=postgres:16.15-bookworm@sha256:5983db9a9c6ad225a48a46cfe2e03e6680b1826662befd0465eb05b34cb1c64e

docker_local() {
  local limit=$1
  shift
  timeout "$limit" env -u DOCKER_CONTEXT -u DOCKER_HOST -u DOCKER_TLS -u DOCKER_TLS_VERIFY \
    -u DOCKER_CERT_PATH -u DOCKER_API_VERSION docker --host unix:///var/run/docker.sock "$@"
}

cleanup() {
  local result=$? cleanup_status=0 kind
  trap - EXIT
  trap '' INT TERM
  if (( postgres_started )); then
    docker_local 25s exec "$postgres" pg_ctl -D "$postgres_home/cluster" -m fast -w -t 20 stop \
      >"$scratch/postgres-stop.log" 2>&1 || cleanup_status=$?
  fi
  for kind in postgres candidate source; do
    if [[ -s $scratch/$kind.cid ]]; then
      docker_local 25s rm --force --volumes "$(<"$scratch/$kind.cid")" \
        >"$scratch/$kind-remove.log" 2>&1 || cleanup_status=$?
    fi
  done
  if (( result == 0 && cleanup_status == 0 )) && [[ $phase == complete ]]; then
    mv -- "$scratch/coverage.out" "$evidence/coverage.out" || cleanup_status=$?
    if [[ $mode == legacy-dispatch ]]; then
      mv -- "$scratch/mysql-coverage.out" "$evidence/mysql-coverage.out" || cleanup_status=$?
    fi
    if [[ -n $handoff_mode ]]; then
      mv -- "$scratch/cli-coverage.out" "$evidence/cli-coverage.out" || cleanup_status=$?
    fi
  fi
  rm -rf -- "$scratch" || cleanup_status=$?
  printf 'phase=%s\nfixture_exit=%s\ncleanup_exit=%s\n' "$phase" "$result" "$cleanup_status" | tee "$evidence/status.txt"
  if (( result != 0 )); then exit "$result"; fi
  exit "$cleanup_status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

{
  if [[ -n $relational_contract ]]; then
    printf 'commit=%s\nmode=%s\n' "$(git rev-parse HEAD)" "$relational_contract"
  else
    printf 'commit=%s\nmode=postgres-issue-dispatch-v2\nhandoff=%s\n' "$(git rev-parse HEAD)" "$mode"
  fi
  printf 'mysql_image=%s\npostgres_image=%s\n' "$mysql_image" "$postgres_image"
  go version
} >"$evidence/provenance.txt"
docker_local 5m pull --platform linux/amd64 "$mysql_image" >"$scratch/mysql-pull.log" 2>&1
docker_local 5m pull --platform linux/amd64 "$postgres_image" >"$scratch/postgres-pull.log" 2>&1

mysql_root_query() {
  local container=$1
  shift
  # The inner shell reads the container's MySQL credentials.
  # shellcheck disable=SC2016
  docker_local 15s exec -i "$container" sh -ec '
    export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"
    exec mysql --connect-timeout=2 --protocol=tcp --host=127.0.0.1 --user=root \
      --database="$MYSQL_DATABASE" --batch --skip-column-names "$@"
  ' sh "$@"
}

start_mysql() {
  local kind=$1 database=$2 root_password=$3 container mapping port version attempt
  shift 3
  MYSQL_ROOT_PASSWORD="$root_password" docker_local 60s run --detach --pull never --platform linux/amd64 \
    --cidfile "$scratch/$kind.cid" --publish 127.0.0.1::3306 --tmpfs /var/lib/mysql:rw,size=512m,mode=1777 \
    --env MYSQL_ROOT_PASSWORD --env "MYSQL_DATABASE=$database" "$@" "$mysql_image" \
    --event-scheduler=OFF --performance-schema=ON --innodb-buffer-pool-size=64M \
    --innodb-flush-log-at-trx-commit=1 --sync-binlog=1 >"$scratch/$kind-start.log" 2>&1 || return
  container=$(<"$scratch/$kind.cid")
  mapping=$(docker_local 10s port "$container" 3306/tcp) || return
  [[ $mapping =~ ^127\.0\.0\.1:([0-9]+)$ ]] || return
  port=${BASH_REMATCH[1]}
  for ((attempt = 0; attempt < 60; attempt++)); do
    if version=$(mysql_root_query "$container" --execute='SELECT VERSION()' 2>"$scratch/$kind-readiness.log") && [[ $version == 8.4.13 ]]; then
      printf '%s\n' "$port"
      return
    fi
    sleep 2
  done
  return 1
}

phase=mysql-source
mysql_db=mantis_test_mysql_postgres_source
mysql_admin=$(openssl rand -hex 24)
mysql_reader=$(openssl rand -hex 24)
mysql_port=$(start_mysql source "$mysql_db" "$(openssl rand -hex 24)")
mysql_root_query "$(<"$scratch/source.cid")" >"$scratch/mysql-grants.log" 2>&1 <<SQL
CREATE USER 'fixture'@'%' IDENTIFIED BY '$mysql_admin';
CREATE USER 'fixture_reader'@'%' IDENTIFIED BY '$mysql_reader';
GRANT ALL ON $mysql_db.* TO 'fixture'@'%';
GRANT SYSTEM_VARIABLES_ADMIN, PERSIST_RO_VARIABLES_ADMIN ON *.* TO 'fixture'@'%';
GRANT SELECT ON performance_schema.persisted_variables TO 'fixture'@'%';
GRANT SELECT ON $mysql_db.* TO 'fixture_reader'@'%';
GRANT SELECT ON performance_schema.persisted_variables TO 'fixture_reader'@'%';
GRANT SELECT ON performance_schema.replication_applier_status TO 'fixture_reader'@'%';
GRANT SELECT ON performance_schema.replication_connection_configuration TO 'fixture_reader'@'%';
GRANT SHOW DATABASES, FLUSH_TABLES ON *.* TO 'fixture_reader'@'%';
SQL

phase=mysql-candidate
if [[ -z $relational_contract ]]; then
  candidate_db=mantis_test_reverse_e2e_postgres
  candidate_root=$(openssl rand -hex 24)
  candidate_port=$(start_mysql candidate "$candidate_db" "$candidate_root" --env 'MYSQL_ROOT_HOST=%')
  test "$mysql_port" != "$candidate_port"
fi

phase='postgres-init'
pg_db=mantis_test_postgres_issue_dispatch
pg_port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')
pg_admin=$(openssl rand -hex 24)
pg_stager=$(openssl rand -hex 24)
pg_cutover=$(openssl rand -hex 24)
pg_runtime=$(openssl rand -hex 24)
pg_reader=$(openssl rand -hex 24)
printf '%s\n' "$pg_admin" >"$scratch/pg-admin-password"
openssl req -x509 -newkey rsa:2048 -sha256 -nodes -days 1 -subj '/CN=localhost' \
  -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1' \
  -keyout "$scratch/server.key" -out "$scratch/server.crt" >"$scratch/postgres-tls.log" 2>&1

# The release fixture checks the server-side address as well as the DSN.
# Host networking allows a loopback-only PostgreSQL listener on Linux.
docker_local 60s run --detach --pull never --platform linux/amd64 --network host --user postgres \
  --cidfile "$scratch/postgres.cid" --tmpfs /var/lib/postgresql/data:rw,size=512m,mode=1777 \
  --entrypoint /bin/sleep "$postgres_image" infinity >"$scratch/postgres-container.log" 2>&1
postgres=$(<"$scratch/postgres.cid")
docker_local 10s exec "$postgres" mkdir -m 700 "$postgres_home" >"$scratch/postgres-mkdir.log" 2>&1
tar -C "$scratch" -cf - server.crt server.key pg-admin-password |
  docker_local 20s exec -i "$postgres" tar -xf - -C "$postgres_home" >"$scratch/postgres-copy.log" 2>&1
docker_local 60s exec -i "$postgres" sh -s -- "$postgres_home" "$pg_port" "$postgres_autovacuum" >"$scratch/postgres-init.log" 2>&1 <<'PG'
set -eu
umask 077
home=$1
port=$2
autovacuum=$3
mkdir "$home/socket"
chmod 600 "$home/server.key"
initdb -D "$home/cluster" -U fixture_admin --encoding=UTF8 --no-locale \
  --auth-local=trust --auth-host=scram-sha-256 --pwfile="$home/pg-admin-password"
rm -- "$home/pg-admin-password"
cat >"$home/cluster/pg_hba.conf" <<CONF
local   all   fixture_admin                 trust
hostssl all   all           127.0.0.1/32    scram-sha-256
CONF
cat >>"$home/cluster/postgresql.conf" <<CONF
listen_addresses = '127.0.0.1'
port = $port
unix_socket_directories = '$home/socket'
ssl = on
ssl_cert_file = '$home/server.crt'
ssl_key_file = '$home/server.key'
password_encryption = 'scram-sha-256'
timezone = 'UTC'
autovacuum = $autovacuum
CONF
pg_ctl -D "$home/cluster" -l "$home/server.log" -w -t 45 start
PG
postgres_started=1
rm -- "$scratch/pg-admin-password"
observed_autovacuum=$(docker_local 10s exec "$postgres" psql -h "$postgres_home/socket" -p "$pg_port" \
  -U fixture_admin -d postgres -X -qAt -v ON_ERROR_STOP=1 -c 'SHOW autovacuum')
test "$observed_autovacuum" = "$postgres_autovacuum"
printf 'postgres_autovacuum=%s\n' "$observed_autovacuum" >>"$evidence/provenance.txt"

phase='postgres-roles'
docker_local 20s exec -i "$postgres" psql -h "$postgres_home/socket" -p "$pg_port" \
  -U fixture_admin -d postgres -X -qAt -v ON_ERROR_STOP=1 >"$scratch/postgres-roles.log" 2>&1 <<SQL
CREATE DATABASE $pg_db;
CREATE ROLE fixture_stager LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '$pg_stager';
CREATE ROLE fixture_cutover LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '$pg_cutover';
CREATE ROLE fixture_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '$pg_runtime';
CREATE ROLE fixture_reader LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '$pg_reader';
SQL

postgres_probe() {
  local login=$1 password=$2 sslmode=$3
  PGPASSWORD="$password" docker_local 12s exec --env PGPASSWORD --env "PGSSLMODE=$sslmode" \
    --env "PGSSLROOTCERT=$postgres_home/server.crt" --env PGCONNECT_TIMEOUT=3 --env PGGSSENCMODE=disable \
    "$postgres" psql -h 127.0.0.1 -p "$pg_port" -U "$login" -d "$pg_db" -X -qAt -v ON_ERROR_STOP=1 \
    -c "SELECT current_user, current_setting('server_version_num'), inet_server_addr() = '127.0.0.1'::inet,
        ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()"
}
for login in admin stager cutover runtime reader; do
  password=pg_$login
  test "$(postgres_probe "fixture_$login" "${!password}" verify-full 2>>"$scratch/postgres-probe.log")" = "fixture_$login|160015|t|t"
done
if postgres_probe fixture_reader "$pg_reader" disable >>"$scratch/postgres-probe.log" 2>&1 ||
  postgres_probe fixture_reader "$(openssl rand -hex 24)" verify-full >>"$scratch/postgres-probe.log" 2>&1; then
  exit 1
fi
printf 'postgres_version_num=160015\npostgres_verify_full_roles=5\npostgres_cleartext_and_bad_password_denied=1\n' >"$evidence/bootstrap.txt"

postgres_url() {
  printf 'postgresql://%s:%s@127.0.0.1:%s/%s?sslmode=verify-full&sslrootcert=%s/server.crt' \
    "$1" "$2" "$pg_port" "$pg_db" "$scratch"
}

grant_postgres_contract_roles() {
  docker_local 20s exec -i "$postgres" psql -h "$postgres_home/socket" -p "$pg_port" \
    -U fixture_admin -d "$pg_db" -X -qAt -v ON_ERROR_STOP=1 \
    -v runtime_role=fixture_runtime -v backup_role=fixture_reader \
    <deploy/execution/postgres/roles.sql >"$scratch/contract-roles.log" 2>&1
}

if [[ $mode == legacy-dispatch ]]; then
  phase=legacy-forward-batch
  batch_status=0
  mysql_source_dsn="fixture:$mysql_admin@tcp(127.0.0.1:$mysql_port)/$mysql_db?parseTime=true"
  MANTIS_EXECUTION_TEST_BATCH_MYSQL_ADMIN_DSN="$mysql_source_dsn" \
    MANTIS_EXECUTION_TEST_BATCH_MYSQL_READER_DSN="fixture_reader:$mysql_reader@tcp(127.0.0.1:$mysql_port)/$mysql_db?parseTime=true" \
    MANTIS_EXECUTION_TEST_BATCH_POSTGRES_ADMIN_DSN="$(postgres_url fixture_admin "$pg_admin")" \
    MANTIS_EXECUTION_TEST_BATCH_POSTGRES_STAGER_DSN="$(postgres_url fixture_stager "$pg_stager")" \
    MANTIS_EXECUTION_TEST_BATCH_CUTOVER_MODE= \
    go test -mod=readonly -p=2 -count=1 -timeout=8m -json -covermode=set -coverpkg=agentflow/internal/... \
    -coverprofile="$scratch/coverage.out" ./cmd/agentflow -run '^TestMySQLPostgresMigrationBatchRecovery$' \
    >"$scratch/legacy-batch.jsonl" 2>"$scratch/legacy-batch.stderr" || batch_status=$?

  # The v1 batch requires the only database on an empty server. Allocate the
  # two MySQL-only fixture schemas after that test has retired its writer fence.
  phase=legacy-source-audit
  audit_db=mantis_test_legacy_dispatch_audit
  upgrade_db=mantis_migration_test_dispatch_ledger
  mysql_container=$(<"$scratch/source.cid")
  mysql_root_query "$mysql_container" >"$scratch/legacy-databases.log" 2>&1 <<SQL
CREATE DATABASE $audit_db;
CREATE DATABASE $upgrade_db;
GRANT ALL ON $audit_db.* TO 'fixture'@'%';
GRANT ALL ON $upgrade_db.* TO 'fixture'@'%';
SQL
  mysql_status=0
  MANTIS_EXECUTION_TEST_MYSQL_DISPATCH_AUDIT_DSN="fixture:$mysql_admin@tcp(127.0.0.1:$mysql_port)/$audit_db?parseTime=true" \
    MANTIS_MYSQL_MIGRATION_TEST_DSN="fixture:$mysql_admin@tcp(127.0.0.1:$mysql_port)/$upgrade_db?parseTime=true" \
    go test -mod=readonly -p=2 -count=1 -timeout=8m -json -covermode=set -coverpkg=agentflow/internal/... \
    -coverprofile="$scratch/mysql-coverage.out" ./cmd/agentflow ./internal/repo \
    -run '^(TestMySQLDispatchMigrationAudit|TestMySQLMantisDispatchMigrationPreservesExistingRun)$' \
    >"$scratch/legacy-mysql.jsonl" 2>"$scratch/legacy-mysql.stderr" || mysql_status=$?

  phase=legacy-dispatch-verification
  python3 - "$scratch" "$evidence/test-summary.json" "$batch_status" "$mysql_status" <<'PY'
from collections import Counter
import json
from pathlib import Path
import re
import sys

directory, report, batch_exit, mysql_exit = sys.argv[1:]
command = "agentflow/cmd/agentflow"
repository = "agentflow/internal/repo"
plans = {
    "legacy-batch": {command: "TestMySQLPostgresMigrationBatchRecovery"},
    "legacy-mysql": {
        command: "TestMySQLDispatchMigrationAudit",
        repository: "TestMySQLMantisDispatchMigrationPreservesExistingRun",
    },
}
results = {}
for suite, expected in plans.items():
    tests, packages = Counter(), Counter()
    rejected, locations = set(), set()
    with (Path(directory) / (suite + ".jsonl")).open(encoding="utf-8") as lines:
        for line in lines:
            event = json.loads(line)
            package = event.get("Package")
            test = event.get("Test")
            action = event.get("Action")
            if action == "pass" and test:
                tests[(package, test)] += 1
            elif action == "pass":
                packages[package] += 1
            elif test and action in {"fail", "skip"}:
                rejected.add(test)
            elif action == "output":
                location = re.match(r"\s*(\w+_test\.go:\d+):", event.get("Output", ""))
                if location:
                    locations.add(location.group(1))
    passed = tests == Counter(expected.items()) and packages == Counter(expected.keys()) and not rejected
    results[suite] = {
        "verified": passed, "expected": sorted(expected.values()),
        "passed": sorted(test for _, test in tests), "failed_or_skipped": sorted(rejected),
        "locations": sorted(locations),
    }
verified = batch_exit == mysql_exit == "0" and all(result["verified"] for result in results.values())
Path(report).write_text(json.dumps({
    "verified": verified, "batch_exit": int(batch_exit), "mysql_exit": int(mysql_exit), "suites": results,
}, indent=2) + "\n", encoding="utf-8")
sys.exit(not verified)
PY
  phase=complete
  exit 0
fi

if [[ $mode == forward-evidence ]]; then
  phase=forward-evidence-tests
  selector=TestMySQLMigrationSourceEvidence
  test_status=0
  MANTIS_EXECUTION_TEST_MYSQL_SOURCE_EVIDENCE_DSN="fixture:$mysql_admin@tcp(127.0.0.1:$mysql_port)/$mysql_db?parseTime=true" \
    MANTIS_EXECUTION_TEST_MIGRATION_PLAN_MYSQL_READER_DSN="fixture_reader:$mysql_reader@tcp(127.0.0.1:$mysql_port)/$mysql_db?parseTime=true" \
    MANTIS_EXECUTION_TEST_STAGE_POSTGRES_MIGRATOR_DSN="$(postgres_url fixture_admin "$pg_admin")" \
    MANTIS_EXECUTION_TEST_STAGE_POSTGRES_RUNTIME_DSN="$(postgres_url fixture_runtime "$pg_runtime")" \
    MANTIS_EXECUTION_TEST_MIGRATION_PLAN_POSTGRES_READER_DSN="$(postgres_url fixture_reader "$pg_reader")" \
    go test -mod=readonly -p=2 -count=1 -timeout=8m -json -covermode=set -coverpkg=agentflow/internal/... \
    -coverprofile="$scratch/coverage.out" ./cmd/agentflow -run "^$selector$" \
    >"$scratch/test.jsonl" 2>"$scratch/test.stderr" || test_status=$?

  phase=forward-evidence-verification
  python3 - "$scratch/test.jsonl" "$evidence/test-summary.json" "$selector" "$test_status" <<'PY'
from collections import Counter
import json
from pathlib import Path
import re
import sys

events, report, root, status = sys.argv[1:]
settled = root + "/settled_root"
stage = settled + "/postgres_stage"
families = stage + "/nested_run_families"
expected = Counter([root, settled, stage, stage + "/frozen_project", families, families + "/migration_plan"])
passed, packages = Counter(), 0
failed, skipped, locations = set(), set(), set()
for line in Path(events).open(encoding="utf-8"):
    event = json.loads(line)
    if event.get("Package") != "agentflow/cmd/agentflow":
        continue
    name, action = event.get("Test"), event.get("Action")
    if name is None and action == "pass":
        packages += 1
    elif name and action == "pass":
        passed[name] += 1
    elif name and action == "fail":
        failed.add(name)
    elif name and action == "skip":
        skipped.add(name)
    elif action == "output":
        location = re.match(r"\s*(execution_migration_\w+_test\.go:\d+):", event.get("Output", ""))
        if location:
            locations.add(location.group(1))
verified = status == "0" and packages == 1 and passed == expected and not failed and not skipped
Path(report).write_text(json.dumps({
    "verified": verified, "test_exit": int(status), "expected": sorted(expected),
    "passed": sorted(passed), "failed": sorted(failed), "skipped": sorted(skipped),
    "locations": sorted(locations),
}, indent=2) + "\n", encoding="utf-8")
sys.exit(not verified)
PY
  phase=complete
  exit 0
fi

if [[ -n $relational_contract ]]; then
  packages=(./internal/repo ./internal/httpapi)
  if [[ $mode != repository-contracts && $mode != repository-transactions ]]; then
    phase=contract-schema
    MANTIS_EXECUTION_POSTGRES_MIGRATION_DSN="$(postgres_url fixture_admin "$pg_admin")" \
      go run -mod=readonly ./cmd/agentflow -db-driver postgres -db-action init \
      >"$scratch/contract-schema.log" 2>&1
    grant_postgres_contract_roles
  fi
  phase=contract-tests
  contract_mysql_dsn="fixture:$mysql_admin@tcp(127.0.0.1:$mysql_port)/$mysql_db?parseTime=true"
  contract_postgres_dsn="$(postgres_url fixture_runtime "$pg_runtime")"
  if [[ $mode == space-artifacts ]]; then
    tests=(TestSQLiteSpaceArtifactContract TestMySQLSpaceArtifactContract TestPostgresSpaceArtifactContract
      TestSpaceArtifactStorageScopeAndReadFailures TestSpaceArtifactStorageAtomicAnnouncement
      TestSpaceFeaturesArtifactsRawAndPublishing TestSpaceFeaturesLanesCatalogFlowAndUsage)
    export MANTIS_EXECUTION_TEST_SPACE_ARTIFACT_MYSQL_DSN="$contract_mysql_dsn"
    export MANTIS_EXECUTION_TEST_SPACE_ARTIFACT_POSTGRES_DSN="$contract_postgres_dsn"
  elif [[ $mode == space-timeline ]]; then
    tests=(TestSQLiteSpaceTimelineContract TestMySQLSpaceTimelineContract TestPostgresSpaceTimelineContract
      TestSpaceTimelineRoutesScopeAndStorageFailures TestSpaceFeaturesThreadsMessagesAndDefaults)
    export MANTIS_EXECUTION_TEST_SPACE_TIMELINE_MYSQL_DSN="$contract_mysql_dsn"
    export MANTIS_EXECUTION_TEST_SPACE_TIMELINE_POSTGRES_DSN="$contract_postgres_dsn"
  elif [[ $mode == space-registration ]]; then
    tests=(TestSQLiteSpaceRegistrationContract TestMySQLSpaceRegistrationContract TestPostgresSpaceRegistrationContract
      TestCollaborationUsesSelectedStorage TestCollaborationUsesSelectedMySQL TestCollaborationUsesSelectedPostgres
      TestSpaceRegistrationRoutesLegacyAndRollback TestSpaceFeaturesLifecycleAndAuthorization
      TestSpaceFeaturesThreadsMessagesAndDefaults TestSpaceFeaturesLanesCatalogFlowAndUsage
      TestConversationLifecycle TestConversationRequirementIsExplicit TestConversationMessageAttachments
      TestSpaceAIPromptAndPureHelpers TestSpaceValidationAndArtifactBranches)
    export MANTIS_EXECUTION_TEST_SPACE_REGISTRATION_MYSQL_DSN="$contract_mysql_dsn"
    export MANTIS_EXECUTION_TEST_SPACE_REGISTRATION_POSTGRES_DSN="$contract_postgres_dsn"
  elif [[ $mode == insight-replay ]]; then
    tests=(TestSQLiteInsightReplayContract TestMySQLInsightReplayContract TestPostgresInsightReplayContract
      TestInsightsValidationAndHTTP TestInsightIngressPermissionsAndValidation)
    export MANTIS_EXECUTION_TEST_INSIGHT_REPLAY_MYSQL_DSN="$contract_mysql_dsn"
    export MANTIS_EXECUTION_TEST_INSIGHT_REPLAY_POSTGRES_DSN="$contract_postgres_dsn"
  elif [[ $mode == execution-continuity ]]; then
    phase=continuity-schemas
    packages=(./internal/httpapi ./cmd/agentflow ./internal/repo ./internal/engine)
    tests=(TestRelationalExecutionContinuity TestMySQLRunnerRejectsExpiredAndPriorLeaseWrites TestMySQLExecutionReleaseLifecycle)
    tests+=(TestPostgresArtifactBlobInterruptedUpload TestPostgresDeliveryRecoveryCommit TestPostgresExecutionRunPages TestPostgresWorkspaceCheckpointChunks)
    tests+=(TestIssueHistoryUsesSelectedPostgres TestCatalogApprovalUsesSelectedPostgres
      TestSOPSelectionUsesSelectedPostgres TestTAPDUsesSelectedPostgres TestTaskViewsUseSelectedPostgres
      TestIssueDispatchUsesSelectedPostgres TestConversationDeliveryUsesSelectedPostgres
      TestIssueClarifyUsesSelectedPostgres TestConversationWorkspaceUsesSelectedPostgres)
    tests+=(TestPostgresAntigravityRunnerModelProbeUsesSelectedAccount TestPostgresTrackerPublishUsesSelectedExecutionStores)
    tests+=(TestPostgresRunRelationsUseSelectedExecutionStores TestPostgresBotDraftUsesSelectedExecutionCatalog TestPostgresClarificationWriteBackUsesSelectedAuthority)
    tests+=(TestPostgresAssistantPreferencesUseSelectedAccountStorage TestPostgresAssistantWorkbenchUsesSelectedAccountStorage)
    tests+=(TestPostgresPersonalGitCredentialsUseSelectedStorage TestPostgresRepositoryCommandsUseSelectedStorage)
    lease_db=mantis_test_mysql_continuity_lease
    audit_db=mantis_test_mysql_continuity_audit
    mysql_root_query "$(<"$scratch/source.cid")" >"$scratch/continuity-databases.log" 2>&1 <<SQL
CREATE DATABASE $lease_db;
CREATE DATABASE $audit_db;
GRANT ALL ON $lease_db.* TO 'fixture'@'%';
GRANT ALL ON $audit_db.* TO 'fixture'@'%';
SQL
    export MANTIS_EXECUTION_TEST_MYSQL_CONTINUITY_DSN="$contract_mysql_dsn"
    export MANTIS_EXECUTION_TEST_POSTGRES_CONTINUITY_DSN="$contract_postgres_dsn"
    # Continuity must start from an empty catalog. Keep write-heavy HTTP
    # contracts on separate, fully migrated databases in the same cluster.
    for kind in ISSUE_HISTORY CATALOG RUN_RELATIONS BOT_APPROVAL CLARIFICATION_WRITEBACK ASSISTANT_PREFERENCES ASSISTANT_WORKBENCH PERSONAL_GIT REPOSITORY_COMMANDS; do
      database="mantis_test_${kind,,}"
      docker_local 20s exec "$postgres" createdb -h "$postgres_home/socket" -p "$pg_port" \
        -U fixture_admin "$database" >>"$scratch/continuity-postgres-databases.log" 2>&1
      (
        pg_db=$database
        MANTIS_EXECUTION_POSTGRES_MIGRATION_DSN="$(postgres_url fixture_admin "$pg_admin")" \
          go run -mod=readonly ./cmd/agentflow -db-driver postgres -db-action init \
          >>"$scratch/continuity-postgres-schemas.log" 2>&1
        grant_postgres_contract_roles
      )
      export "MANTIS_EXECUTION_TEST_POSTGRES_${kind}_DSN=$(pg_db="$database" postgres_url fixture_runtime "$pg_runtime")"
    done
    export MANTIS_EXECUTION_TEST_MYSQL_DSN="fixture:$mysql_admin@tcp(127.0.0.1:$mysql_port)/$lease_db?parseTime=true"
    export MANTIS_EXECUTION_TEST_MYSQL_AUDIT_DSN="fixture:$mysql_admin@tcp(127.0.0.1:$mysql_port)/$audit_db?parseTime=true"
    for kind in ARTIFACT DELIVERY_RECOVERY PAGES WORKSPACE; do
      database="mantis_test_retained_${kind,,}"
      docker_local 20s exec "$postgres" createdb -h "$postgres_home/socket" -p "$pg_port" \
        -U fixture_admin "$database" >>"$scratch/continuity-postgres-databases.log" 2>&1
      export "MANTIS_EXECUTION_TEST_POSTGRES_${kind}_DSN=$(pg_db="$database" postgres_url fixture_admin "$pg_admin")"
    done
    phase=contract-tests
  else
    packages=(./internal/repo)
    tests=()
    phase=contract-schemas
    go build -mod=readonly -o "$scratch/execution-migration" ./cmd/agentflow
    if [[ $mode == repository-transactions ]]; then
      fixture_plan=$(cat <<'PLAN'
TestAssistantHistoryStoreSQLContract ASSISTANT_HISTORY runtime
TestAssistantScheduledTaskSQLContract ASSISTANT_TASK runtime
TestProjectScheduleSQLContract PROJECT_SCHEDULE runtime
TestGitHostTrustStorageContract GIT_HOST_TRUST runtime
TestConversationMRStorageContract CONVERSATION_MR runtime
TestAssistantGenerationCoordinatesSteering GENERATION_STEER empty
TestAssistantGenerationReplyRejectsCancelledAndReplacedWriters GENERATION_REPLY empty
TestPostgresIntegrationLockBetweenPools INTEGRATION empty
TestPostgresExecutionAnalytics ANALYTICS empty
PLAN
      )
    else
      fixture_plan=$(cat <<'PLAN'
ExecutionAccountStore ACCOUNTSTORE empty
AccessStore ACCESSSTORE empty
AssetStore ASSETSTORE empty
ProjectStore PROJECTSTORE empty
WorkflowStore WORKFLOWSTORE empty
AdmissionStore ADMISSION empty
RunStore RUNSTORE empty
IssueStore ISSUESTORE runtime
PreviewStore PREVIEWSTORE runtime
RunEvalStore RUNEVAL runtime
RunnerLoginCatalog RUNNERMODELS empty
PLAN
      )
    fi
    while read -r name suffix postgres_fixture; do
      # Global queue and bootstrap contracts each need a newly created database.
      database="mantis_test_repo_${suffix,,}"
      mysql_root_query "$(<"$scratch/source.cid")" >>"$scratch/repository-databases.log" 2>&1 <<SQL
CREATE DATABASE $database;
GRANT ALL ON $database.* TO 'fixture'@'%';
SQL
      docker_local 20s exec "$postgres" createdb -h "$postgres_home/socket" -p "$pg_port" \
        -U fixture_admin "$database" >>"$scratch/repository-databases.log" 2>&1
      pg_db=$database
      postgres_dsn=$(postgres_url fixture_admin "$pg_admin")
      if [[ $postgres_fixture == runtime ]]; then
        MANTIS_EXECUTION_POSTGRES_MIGRATION_DSN="$postgres_dsn" \
          "$scratch/execution-migration" -db-driver postgres -db-action init >>"$scratch/contract-schema.log" 2>&1
        grant_postgres_contract_roles
        postgres_dsn=$(postgres_url fixture_runtime "$pg_runtime")
      fi
      export "MANTIS_EXECUTION_TEST_MYSQL_${suffix}_DSN=fixture:$mysql_admin@tcp(127.0.0.1:$mysql_port)/$database?parseTime=true"
      export "MANTIS_EXECUTION_TEST_POSTGRES_${suffix}_DSN=$postgres_dsn"
      if [[ $mode == repository-contracts ]]; then
        tests+=("TestSQLite${name}Contract" "TestMySQL${name}Contract" "TestPostgres${name}Contract")
      else
        tests+=("$name")
      fi
    done <<< "$fixture_plan"
    if [[ $mode == repository-transactions ]]; then
      # Both generation tests use the same MySQL helper and distinct session IDs.
      export AGENTFLOW_TEST_MYSQL_DSN="$MANTIS_EXECUTION_TEST_MYSQL_GENERATION_REPLY_DSN"
    fi
    phase=contract-tests
  fi
  pattern=$(IFS='|'; printf '^(%s)$' "${tests[*]}")
  test_status=0
  go test -mod=readonly -p=2 -count=1 -timeout=6m -json -covermode=set -coverpkg=agentflow/internal/... \
    -coverprofile="$scratch/coverage.out" "${packages[@]}" -run "$pattern" \
    >"$scratch/test.jsonl" 2>"$scratch/test.stderr" || test_status=$?

  phase=contract-evidence
  python3 - "$scratch/test.jsonl" "$evidence/test-summary.json" "$test_status" "$mode" "${tests[@]}" <<'PY'
import json
from collections import Counter
from pathlib import Path
import re
import sys

input_path, report_path, status, mode, *expected = sys.argv[1:]
packages = {"agentflow/internal/repo"}
if mode not in {"repository-contracts", "repository-transactions"}:
    packages.add("agentflow/internal/httpapi")
if mode == "execution-continuity":
    packages.update({"agentflow/cmd/agentflow", "agentflow/internal/engine"})
package_pass = Counter()
test_pass = Counter()
subtests = Counter()
failed = set()
skipped = set()
locations = set()
replay_failures = {}
with Path(input_path).open() as stream:
    for line in stream:
        event = json.loads(line)
        package = event.get("Package")
        if package not in packages:
            continue
        name, action = event.get("Test"), event.get("Action")
        if name is None and action == "pass":
            package_pass[package] += 1
        elif name and action == "pass" and "/" not in name:
            test_pass[name] += 1
        elif name and action == "pass":
            subtests[name] += 1
        elif name and action == "fail":
            failed.add(name)
        elif name and action == "skip":
            skipped.add(name)
        elif name and action == "output" and mode in {"repository-transactions", "execution-continuity"}:
            output = event.get("Output", "")
            location = re.match(r"\s*(\w+_test\.go:\d+):", output)
            if location:
                locations.add(location.group(1))
            if mode == "execution-continuity" and name.endswith("/SelectedReplay"):
                failure = re.search(r"\bevolution_selected_replay_failure=([a-z_]+)\s*$", output)
                if failure:
                    replay_failures[name] = failure.group(1)
required_subtests = set()
if mode == "repository-transactions":
    for test in expected:
        if test.startswith("TestPostgres"):
            continue
        if test.endswith("SQLContract"):
            suffixes = ("SQLite", "MySQL", "PostgreSQL")
        else:
            suffixes = ("sqlite", "mysql", "postgres")
        required_subtests.update(f"{test}/{suffix}" for suffix in suffixes)
elif mode == "execution-continuity":
    for backend in ("SQLite", "Postgres", "MySQL"):
        continuity = f"TestRelationalExecutionContinuity/{backend}"
        required_subtests.update((continuity, continuity + "/SelectedReplay", continuity + "/SelectedRuleReplayScope"))
    required_subtests.update(("TestPostgresExecutionRunPages/logs", "TestPostgresExecutionRunPages/telemetry"))
    required_subtests.update(
        f"TestPostgresRunRelationsUseSelectedExecutionStores/{name}" for name in (
            "pass_updates_selected_links", "alternate_lifecycle_supplies_its_issue_store",
            "selected_closed_issue_blocks_control", "primary_closed_issue_does_not_block_retry",
            "task_owned_by_another_run_stays_intact", "moved_selected_issue_blocks_control",
            "worker_failure_persists_task_without_an_HTTP_read", "queued_cancellation_persists_task_without_an_HTTP_read",
            "terminal_outcome_cannot_change_a_task_after_its_issue_moved",
            "late_projection_cannot_reverse_a_terminal_result", "delivery", "delivery-moved", "delivery-reopened",
            "delete_preserves_terminal_outcome_in_selected_store",
        )
    )
    required_subtests.update(
        f"TestPostgresClarificationWriteBackUsesSelectedAuthority/{name}" for name in (
            "preserves_concurrent_issue_edit", "refuses_a_late_result_after_a_project_move", "refuses_a_superseded_summary",
        )
    )
missing_subtests = sorted(test for test in required_subtests if subtests[test] != 1)
passed = (status == "0" and package_pass == Counter(packages) and test_pass == Counter(expected)
          and not failed and not skipped and not missing_subtests)
result = {"verified": passed, "expected": expected,
          "passed": sorted(test_pass), "failed": sorted(failed), "skipped": sorted(skipped)}
if mode in {"repository-transactions", "execution-continuity"}:
    result.update(subtests=sorted(subtests), missing_subtests=missing_subtests, locations=sorted(locations))
if mode == "execution-continuity":
    result["replay_failures"] = replay_failures
Path(report_path).write_text(json.dumps(result, indent=2) + "\n")
sys.exit(not passed)
PY
  phase=complete
  exit 0
fi

handoff_binary=''
if [[ $mode != stage ]]; then
  phase=cli-build
  mkdir -- "$scratch/cli-counters" "$scratch/cli"
  go build -mod=readonly -p=2 -cover -covermode=set -coverpkg=agentflow/internal/...,agentflow/cmd/agentflow \
    -o "$scratch/cli/mantis-execution" ./cmd/agentflow
  revision=$(go version -m "$scratch/cli/mantis-execution" | awk '$2 ~ /^vcs\.revision=/ { sub(/^vcs\.revision=/, "", $2); print $2 }')
  test "$revision" = "$(git rev-parse HEAD)"
  printf 'cli_commit=%s\n' "$revision" >>"$evidence/provenance.txt"
  # The fixture isolates subprocess environments. Set coverage in the wrapper
  # that executes the exact native binary without changing its arguments or exit.
  handoff_binary="$scratch/mantis-execution"
  cat >"$handoff_binary" <<'SH'
#!/bin/bash
directory=${BASH_SOURCE[0]%/*}
export GOCOVERDIR="$directory/cli-counters"
exec "$directory/cli/mantis-execution" "$@"
SH
  chmod 700 "$handoff_binary"
fi
phase='test'
selector=TestMySQLPostgresMigrationBatchIssueDispatch
test_status=0
# The re-executed CLI test helper inherits go test's GOCOVERDIR. The same
# profile includes its committed reverse stage and independent verify calls.
MANTIS_EXECUTION_TEST_DISPATCH_BATCH_MYSQL_ADMIN_DSN="fixture:$mysql_admin@tcp(127.0.0.1:$mysql_port)/$mysql_db?parseTime=true" \
  MANTIS_EXECUTION_TEST_DISPATCH_BATCH_MYSQL_READER_DSN="fixture_reader:$mysql_reader@tcp(127.0.0.1:$mysql_port)/$mysql_db?parseTime=true" \
  MANTIS_EXECUTION_TEST_DISPATCH_BATCH_MYSQL_REVERSE_CANDIDATE_DSN="root:$candidate_root@tcp(127.0.0.1:$candidate_port)/$candidate_db?parseTime=true" \
  MANTIS_EXECUTION_TEST_DISPATCH_BATCH_POSTGRES_ADMIN_DSN="$(postgres_url fixture_admin "$pg_admin")" \
  MANTIS_EXECUTION_TEST_DISPATCH_BATCH_POSTGRES_STAGER_DSN="$(postgres_url fixture_stager "$pg_stager")" \
  MANTIS_EXECUTION_TEST_DISPATCH_BATCH_POSTGRES_CUTOVER_DSN="$(postgres_url fixture_cutover "$pg_cutover")" \
  MANTIS_EXECUTION_TEST_DISPATCH_BATCH_POSTGRES_RUNTIME_DSN="$(postgres_url fixture_runtime "$pg_runtime")" \
  MANTIS_EXECUTION_TEST_DISPATCH_BATCH_POSTGRES_REVERSE_DSN="$(postgres_url fixture_reader "$pg_reader")" \
  MANTIS_EXECUTION_TEST_DISPATCH_BATCH_CUTOVER_MODE=activate MANTIS_EXECUTION_TEST_DISPATCH_BATCH_REVERSE_HANDOFF_MODE="$handoff_mode" \
  MANTIS_EXECUTION_TEST_DISPATCH_BATCH_REVERSE_HANDOFF_BINARY="$handoff_binary" \
  go test -mod=readonly -p=2 -count=1 -timeout=8m -json -covermode=set -coverpkg=agentflow/internal/... \
  -coverprofile="$scratch/coverage.out" ./cmd/agentflow -run "^$selector$" >"$scratch/test.jsonl" 2>"$scratch/test.stderr" || test_status=$?

if [[ $mode != stage && $test_status == 0 ]]; then
  phase=cli-coverage
  go tool covdata textfmt -i="$scratch/cli-counters" -o="$scratch/cli-coverage.out"
fi
phase=verify-evidence
python3 - "$scratch" "$evidence/test-summary.json" "$selector" "$test_status" "$mode" <<'PY'
from collections import Counter
import json
from pathlib import Path
import re
import sys

directory, report, selector, status, mode = sys.argv[1:]
directory = Path(directory)
paths = ["", "/cutover_activate", "/cutover_activate/reverse_plan", "/cutover_activate/reverse_plan/reverse_candidate"]
handoff_test = None
witness_prefix = None
if mode != "stage":
    paths.append(paths[-1] + "/reverse_handoff_" + mode)
    handoff_test = selector + paths[-1]
    witness_prefix = {
        "authorize": "real mantis-execution Worker persisted a candidate heartbeat and the candidate runtime committed a project write;",
        "abort": "reverse handoff aborted and replayed; PostgreSQL runtime committed a fixture project write with both MySQL writers fenced",
    }[mode]
events = {selector + suffix: Counter() for suffix in paths}
handoff_witnesses = 0
package = Counter()
unexpected = set()
locations = set()
reverse_failures = set()
cutover_failures = set()
batch_failure_stages = set()
cutover_test = selector + "/cutover_activate"
reverse_plan_test = selector + "/cutover_activate/reverse_plan"
location = re.compile(r"^\s*(execution_migration_(?:batch|cutover|reverse_plan|reverse_candidate|reverse_handoff)_test\.go:\d+):")
diagnostic = re.compile(r" postgres-v2-failure=([a-z-]+)/([a-z-]+)\n?")
cutover_diagnostic = re.compile(r" postgres-v2-cutover-stage=([a-z-]+)\n?")
batch_diagnostic = re.compile(r" postgres-v2-batch-stage=([a-z-]+)\n?")
batch_stages = {
    "credentials", "fixture-isolation", "initialize-and-seed", "source-plan", "freeze-and-drain",
    "staging-rollback", "commit-and-replay", "independent-readback", "cutover",
}
cutover_stages = {
    "fixture-roles", "initial-worker-fence", "source-freeze", "source-provenance", "prepare-replay", "prepared-worker-fence",
    "abort-replay", "activate-replay", "activated-role-fences", "runtime-heartbeat", "runtime-shutdown", "first-write-fences",
    "issue-dispatch", "reverse-plan",
}
diagnostic_stages = {
    "admin-sql", "reader-write-denial", "runtime-open", "runtime-seed", "cli-refusal", "cli-read",
    "fixture-drain", "storage-snapshot", "stage-input-export", "stage-input-refusal", "stage-input-visitor", "stage-input-final-fence",
}
diagnostic_kinds = {
    "unexpected-success", "deadline-exceeded", "context-canceled", "postgres-error", "dispatch-mismatch", "unexpected-receipt",
    "invalid-json", "digest-mismatch", "typed-rows-mismatch", "unexpected-prepare", "no-rows-emitted",
    "fence-initial-drained-primary", "fence-final-drained-primary", "fence-connect-grants", "fence-final", "fence-initial", "receipt-privileges",
    "reader-privileges", "runtime-role", "database-identity", "active-execution", "unsettled-reservation",
    "artifact-content", "source-digest", "unclassified-error",
}
with (directory / "test.jsonl").open() as stream:
    for line in stream:
        event = json.loads(line)
        if event.get("Package") != "agentflow/cmd/agentflow":
            continue
        test, action = event.get("Test"), event.get("Action")
        output = event.get("Output", "")
        if action == "output" and test == handoff_test and witness_prefix and witness_prefix in output:
            handoff_witnesses += 1
        if action == "output" and test in events and (match := location.match(output)):
            locations.add(match[1])
            if test == selector and match[1].startswith("execution_migration_batch_test.go:"):
                marker = batch_diagnostic.fullmatch(output[match.end():])
                if marker and marker[1] in batch_stages:
                    batch_failure_stages.add(marker[1])
            if test == cutover_test and match[1].startswith("execution_migration_cutover_test.go:"):
                marker = cutover_diagnostic.fullmatch(output[match.end():])
                if marker and marker[1] in cutover_stages:
                    cutover_failures.add(marker[1])
            if test == reverse_plan_test and match[1].startswith("execution_migration_reverse_plan_test.go:"):
                marker = diagnostic.fullmatch(output[match.end():])
                if marker and marker[1] in diagnostic_stages and marker[2] in diagnostic_kinds:
                    reverse_failures.add((match[1], marker[1], marker[2]))
                elif not output[match.end():].startswith(" read-only reverse evidence:"):
                    reverse_failures.add((match[1], "reverse-plan", "fixture-assertion"))
        if action not in {"run", "pass", "fail", "skip"}:
            continue
        if test in events:
            events[test][action] += 1
        elif test is None:
            package[action] += 1
        else:
            unexpected.add(test)

passed = (
    status == "0" and package == Counter({"pass": 1}) and not unexpected
    and all(case == Counter({"run": 1, "pass": 1}) for case in events.values())
)
files = {
    name: {"covered": 0, "statements": 0}
    for name in (
        "mysql_migration_reverse_candidate.go",
        "postgres_migration_batch.go",
        "postgres_migration_cutover.go",
        "postgres_migration_issue_dispatch.go",
        "postgres_migration_reverse_stage_input.go",
    )
}
cli_files = {}
if mode != "stage":
    cli_files["mysql_migration_reverse_handoff.go"] = {"covered": 0, "statements": 0}
    if mode == "authorize":
        cli_files["mysql_migration_reverse_runtime.go"] = {"covered": 0, "statements": 0}


def count_profile(profile, expected):
    if not (passed and expected and profile.is_file()):
        return
    with profile.open() as stream:
        if stream.readline().strip() != "mode: set":
            sys.exit("unsupported coverage format")
        for line in stream:
            block, statements, hits = line.split()
            name = block.split(":", 1)[0].rsplit("/", 1)[-1]
            if name in expected:
                expected[name]["statements"] += int(statements)
                if int(hits) > 0:
                    expected[name]["covered"] += int(statements)


count_profile(directory / "coverage.out", files)
count_profile(directory / "cli-coverage.out", cli_files)
verified = (passed and all(file["covered"] > 0 for file in [*files.values(), *cli_files.values()])
            and (mode == "stage" or handoff_witnesses == 1))
summary = {
    "go_test_exit": int(status), "test_events": events, "package_events": package,
    "handoff": mode, "handoff_witnesses": handoff_witnesses,
    "cli_files": cli_files,
    "unexpected_test_count": len(unexpected), "failure_locations": [] if passed else sorted(locations),
    "batch_failure_stages": sorted(batch_failure_stages) if events[selector]["fail"] else [],
    "cutover_failure_stages": sorted(cutover_failures) if events[cutover_test]["fail"] else [],
    "reverse_failures": [] if events[reverse_plan_test]["fail"] == 0 else [
        {"location": source, "stage": stage, "kind": kind} for source, stage, kind in sorted(reverse_failures)
    ],
    "files": files, "verified": verified,
}
Path(report).write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
print(json.dumps(summary))
sys.exit(0 if verified else 1)
PY
phase=complete
