#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set +x
set -euo pipefail
umask 077

mode=${2:-forward}
usage() {
  printf 'usage: %s evidence-directory [forward|approved-insight-handoff|approved-insight-provision|insight-alias-verify|insight-alias-approve|legacy-insight-handoff|forward-settled-families|offline-settled-family-return|offline-native-family-return|offline-native-family-handoff|reverse|reverse-native-issue|reverse-native-issue-authorize|reverse-mr-original-delivery|history-mr|history-insight|issue-roster|issue-report-history|frozen-legacy|frozen-empty|frozen-populated|mr-lineage-empty|mr-lineage-populated|mr-repository-anchors-empty|mr-repository-anchors-populated|mr-history-http-empty|mr-history-http-populated|mr-history-http-older|insight-http-empty|insight-http-populated]\n' "${0##*/}" >&2
  exit 2
}
if (( $# < 1 || $# > 2 )); then usage; fi
selector=TestMySQLMongoProjectMigrationOffline
families=''
family_return=''
native_family_return=''
native_family_handoff=''
family_return_dsn=''
forward_handoff=''
approved_insight_handoff=''
insight_source_provision=''
insight_alias_verify=''
legacy_handoff=''
reverse_stage=''
reverse_handoff=''
history=''
frozen_case=''
archive_case=''
repository_case=''
historical_report=''
frozen_insight_http=''
case "$mode" in
  forward) ;;
  approved-insight-handoff)
    forward_handoff=approved-insight
    approved_insight_handoff=1
    selector=TestMySQLMongoApprovedFrozenInsightHandoff
    ;;
  approved-insight-provision)
    forward_handoff=insight-provision
    insight_source_provision=1
    selector=TestMySQLMongoInsightSourceProvision
    ;;
  insight-alias-verify)
    forward_handoff=insight-alias
    insight_alias_verify=1
    selector=TestMySQLMongoInsightAliasVerification
    ;;
  insight-alias-approve)
    forward_handoff=insight-alias-approval
    insight_alias_verify=approve
    selector=TestMySQLMongoInsightAliasVerification
    ;;
  legacy-insight-handoff)
    forward_handoff=legacy
    legacy_handoff=authorize
    selector=TestMySQLMongoProjectMigrationHandoff
    ;;
  forward-settled-families) families=1 ;;
  offline-settled-family-return) families=1; family_return=1 ;;
  offline-native-family-return) families=1; family_return=1; native_family_return=1 ;;
  offline-native-family-handoff) families=1; family_return=1; native_family_return=1; native_family_handoff=1 ;;
  reverse) reverse_stage=1 ;;
  reverse-native-issue) reverse_stage=native-issue-dispatch ;;
  reverse-native-issue-authorize)
    reverse_stage=native-issue-dispatch
    reverse_handoff=authorize
    ;;
  reverse-mr-original-delivery) reverse_stage=mr-original-delivery ;;
  history-mr)
    history=mr
    selector=TestMySQLMongoMRHistoryArchiveOffline
    ;;
  history-insight)
    history=insight
    selector=TestMySQLMongoInsightHistoryArchiveOffline
    ;;
  issue-roster)
    history=issue-roster
    selector=TestMySQLMongoIssueRosterArchiveOffline
    ;;
  issue-report-history)
    history=issue-report-history
    selector=TestMySQLMongoIssueReportHistoryArchiveOffline
    ;;
  frozen-legacy|frozen-empty|frozen-populated)
    history=frozen-source
    frozen_case=${mode#frozen-}
    selector=TestMySQLMongoFrozenSourceReplayOffline
    ;;
  mr-lineage-empty)
    history=mr-lineage
    archive_case=empty
    selector=TestMySQLMongoEmptyMRLineageArchiveOffline
    ;;
  mr-lineage-populated)
    history=mr-lineage
    archive_case=populated
    selector=TestMySQLMongoMRLineageArchiveOffline
    ;;
  mr-repository-anchors-empty|mr-repository-anchors-populated)
    history=mr-repository-anchors
    archive_case=${mode#mr-repository-anchors-}
    repository_case=$archive_case
    selector=TestMySQLMongoMRRepositoryAnchorsOffline
    ;;
  mr-history-http-empty|mr-history-http-populated|mr-history-http-older)
    history=historical-mr-http
    historical_report=${mode#mr-history-http-}
    selector=TestMySQLMongoHistoricalMRReportHTTP
    ;;
  insight-http-empty|insight-http-populated)
    history=frozen-insight-http
    frozen_insight_http=${mode#insight-http-}
    selector=TestMySQLMongoFrozenInsightCoverageHTTP
    ;;
  *) usage ;;
esac
stage_native_issue_dispatch=0
if [[ $reverse_stage == native-issue-dispatch || $reverse_stage == mr-original-delivery ||
      $historical_report == empty || $historical_report == populated ]]; then
  # These fixtures first stage native Issue attempts and tasks. The historical
  # MR test then replaces this role with the existing append-only handoff role.
  stage_native_issue_dispatch=1
fi
test "$(go env GOOS)/$(go env GOARCH)" = linux/amd64
test -S /var/run/docker.sock
mkdir -- "$1"
evidence=$(cd -- "$1" && pwd -P)
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.."
scratch=$(mktemp -d)
phase=mysql
mongo_pid=''
mysql_image=mysql:8.4.13@sha256:dda33f32f0a2dce4cdbf3ffc3ea4db2a99d8f3fa4f22ad41986995f5b9fa46e5
deb=mongodb-org-server_8.0.32_amd64.deb
deb_sha=a6f0d74f63fa232a8cada49580368f4c29022d6b13ec157a7a816aaa8ce4203b

docker_local() {
  local limit=$1
  shift
  timeout "$limit" env -u DOCKER_CONTEXT -u DOCKER_HOST -u DOCKER_TLS -u DOCKER_TLS_VERIFY \
    -u DOCKER_CERT_PATH -u DOCKER_API_VERSION docker --host unix:///var/run/docker.sock "$@"
}

mysql_bootstrap_status() {
  printf 'mysql_bootstrap_%s=%s\n' "$1" "$2" | tee -a "$evidence/status-mysql-bootstrap.txt" >&2
}

pull_mysql_image() {
  local attempt limit status outcome
  local log="$scratch/mysql-pull.log"
  local -a limits=(300s 75s 75s)
  for attempt in "${!limits[@]}"; do
    limit=${limits[attempt]}
    if docker_local "$limit" pull --platform linux/amd64 "$mysql_image" >"$log" 2>&1; then
      mysql_bootstrap_status image ready
      return 0
    else
      status=$?
    fi
    outcome=unknown
    if grep -Eiq 'toomanyrequests|rate limit|429 Too Many Requests' "$log"; then
      outcome=registry_throttled
    elif grep -Eiq 'manifest unknown|no matching manifest|denied:|unauthorized:' "$log"; then
      outcome=image_unavailable
    elif (( status == 124 )) || grep -Eiq 'TLS handshake timeout|i/o timeout|connection reset by peer|unexpected EOF|context deadline exceeded|50[0234] (Internal Server Error|Bad Gateway|Service Unavailable|Gateway Timeout)' "$log"; then
      outcome=temporary_transport_failure
    fi
    mysql_bootstrap_status image "$outcome"
    if [[ $outcome != temporary_transport_failure ]] || (( attempt == ${#limits[@]} - 1 )); then
      return "$status"
    fi
    sleep "$(( (attempt + 1) * 2 ))"
  done
}

mongo_running() {
  jobs -pr | grep -Fxq -- "$mongo_pid"
}

cleanup() {
  local result=$? cleanup_status=0 kind profile
  trap - EXIT
  trap '' INT TERM
  if [[ -n $mongo_pid ]]; then
    if mongo_running; then
      kill -TERM "$mongo_pid" 2>/dev/null || true
      for ((attempt = 0; attempt < 45; attempt++)); do
        mongo_running || break
        sleep 1
      done
      if mongo_running; then
        kill -KILL "$mongo_pid" 2>/dev/null || true
        cleanup_status=1
      fi
    fi
    wait "$mongo_pid" || cleanup_status=$?
  fi
  for kind in candidate source; do
    if [[ -s $scratch/mysql-$kind.cid ]]; then
      docker_local 30s rm --force --volumes "$(<"$scratch/mysql-$kind.cid")" >"$scratch/mysql-$kind-cleanup.log" 2>&1 || cleanup_status=$?
    fi
  done
  if (( result == 0 && cleanup_status == 0 )); then
    for profile in coverage.out cli-coverage.out; do
      if [[ -f $scratch/$profile ]]; then
        mv -- "$scratch/$profile" "$evidence/$profile" || cleanup_status=$?
      fi
    done
  fi
  rm -rf -- "$scratch" || cleanup_status=$?
  printf 'phase=%s\nfixture_exit=%s\ncleanup_exit=%s\n' "$phase" "$result" "$cleanup_status" | tee "$evidence/status.txt"
  if (( result != 0 )); then exit "$result"; fi
  exit "$cleanup_status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

source_sha=$(git rev-parse HEAD)
{
  printf 'commit=%s\nmode=%s\nmysql_image=%s\nmongodb_package=%s\nmongodb_package_sha256=%s\n' \
    "$source_sha" "$mode" "$mysql_image" "$deb" "$deb_sha"
  go version
  if [[ -n $frozen_case ]]; then
    printf 'frozen_case=%s\n' "$frozen_case"
  fi
  if [[ -n $archive_case ]]; then
    printf 'archive_case=%s\n' "$archive_case"
  fi
  if [[ -n $historical_report || -n $frozen_insight_http ]]; then
    printf 'historical_http_case=%s%s\n' "$historical_report" "$frozen_insight_http"
    printf 'stage_native_issue_dispatch=%s\n' "$stage_native_issue_dispatch"
  fi
  if [[ -n $reverse_handoff ]]; then
    printf 'handoff_mode=%s\n' "$reverse_handoff"
  fi
  if [[ -n $forward_handoff ]]; then
    printf 'forward_handoff_mode=%s\n' "$forward_handoff"
  fi
} > "$evidence/provenance.txt"

mysql_db=mantis_test_mysql_mongodb_source
mysql_root=$(openssl rand -hex 24)
mysql_admin=$(openssl rand -hex 24)
mysql_reader=$(openssl rand -hex 24)
mysql_root_query() {
  local container=$1
  shift
  # Expand the container's own MySQL settings there, keeping them out of argv.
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
    --cidfile "$scratch/mysql-$kind.cid" --publish 127.0.0.1::3306 --tmpfs /var/lib/mysql:rw,size=512m,mode=1777 \
    --env MYSQL_ROOT_PASSWORD --env "MYSQL_DATABASE=$database" "$@" "$mysql_image" \
    --event-scheduler=OFF --performance-schema=ON --innodb-buffer-pool-size=64M \
    --innodb-flush-log-at-trx-commit=1 --sync-binlog=1 >"$scratch/mysql-$kind-start.log" 2>&1 || {
      mysql_bootstrap_status "${kind}_container" launch_failed
      return 1
    }
  mysql_bootstrap_status "${kind}_container" started
  container=$(<"$scratch/mysql-$kind.cid")
  if mapping=$(docker_local 10s port "$container" 3306/tcp 2>"$scratch/mysql-$kind-port.log") &&
    [[ $mapping =~ ^127\.0\.0\.1:([0-9]+)$ ]]; then
    port=${BASH_REMATCH[1]}
  else
    mysql_bootstrap_status "${kind}_port" invalid
    return 1
  fi
  for ((attempt = 0; attempt < 60; attempt++)); do
    if version=$(mysql_root_query "$container" --execute='SELECT VERSION()' 2>"$scratch/mysql-$kind-readiness.log") && [[ $version == 8.4.13 ]]; then
      mysql_bootstrap_status "${kind}_readiness" ready
      printf '%s\n' "$port"
      return
    fi
    sleep 2
  done
  mysql_bootstrap_status "${kind}_readiness" timed_out
  return 1
}

phase=mysql-image-pull
pull_mysql_image
phase=mysql-source-start
mysql_port=$(start_mysql source "$mysql_db" "$mysql_root")
phase=mysql-grants
mysql_root_query "$(<"$scratch/mysql-source.cid")" >"$scratch/mysql-grants.log" 2>&1 <<SQL
CREATE USER 'fixture'@'%' IDENTIFIED BY '$mysql_admin';
CREATE USER 'fixture_reader'@'%' IDENTIFIED BY '$mysql_reader';
GRANT ALL ON $mysql_db.* TO 'fixture'@'%';
GRANT SYSTEM_VARIABLES_ADMIN, PERSIST_RO_VARIABLES_ADMIN ON *.* TO 'fixture'@'%';
GRANT SELECT ON performance_schema.persisted_variables TO 'fixture'@'%';
GRANT SELECT ON $mysql_db.* TO 'fixture_reader'@'%';
GRANT SELECT ON performance_schema.replication_applier_status TO 'fixture_reader'@'%';
GRANT SELECT ON performance_schema.persisted_variables TO 'fixture_reader'@'%';
GRANT SELECT ON performance_schema.replication_connection_configuration TO 'fixture_reader'@'%';
GRANT SHOW DATABASES, FLUSH_TABLES ON *.* TO 'fixture_reader'@'%';
SQL

if [[ -n $reverse_stage || -n $family_return ]]; then
  phase=mysql-candidate
  candidate_db=mantis_test_reverse_e2e_mongodb
  candidate_root=$(openssl rand -hex 24)
  candidate_port=$(start_mysql candidate "$candidate_db" "$candidate_root" --env 'MYSQL_ROOT_HOST=%')
  [[ $candidate_port != "$mysql_port" ]]
  if [[ -n $family_return ]]; then
    family_return_dsn="root:$candidate_root@tcp(127.0.0.1:$candidate_port)/$candidate_db?parseTime=true"
  fi
fi

phase=mongodb
curl --fail --silent --show-error --location --retry 2 --max-time 120 --output "$scratch/$deb" \
  "https://repo.mongodb.org/apt/ubuntu/dists/noble/mongodb-org/8.0/multiverse/binary-amd64/$deb"
printf '%s  %s\n' "$deb_sha" "$scratch/$deb" | sha256sum --check --status
dpkg-deb --extract "$scratch/$deb" "$scratch/mongo"
mkdir -- "$scratch/db"
openssl rand -hex 48 > "$scratch/mongo-key"
mongo_port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')
mongo_admin=$(openssl rand -hex 24)
mongo_stager=$(openssl rand -hex 24)
mongo_reader=$(openssl rand -hex 24)
mongo_db=mantis_test_mysql_mongodb_candidate
journal_db=mantis_test_mysql_mongodb_journal
replica=mantis-migration-qa
"$scratch/mongo/usr/bin/mongod" --dbpath "$scratch/db" --bind_ip 127.0.0.1 --port "$mongo_port" --nounixsocket \
  --replSet "$replica" --auth --keyFile "$scratch/mongo-key" --wiredTigerCacheSizeGB 0.25 \
  --logpath "$scratch/mongo.log" >"$scratch/mongo-process.log" 2>&1 &
mongo_pid=$!
deadline=$((SECONDS + 60))
until grep -Fq '"msg":"Waiting for connections"' "$scratch/mongo.log" 2>/dev/null; do
  if (( SECONDS >= deadline )) || ! mongo_running; then exit 1; fi
  sleep 1
done

phase=mongo-authentication
cat > "$scratch/bootstrap.go" <<'GO'
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

func main() {
	if err := bootstrap(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		var command mongo.CommandError
		if errors.As(err, &command) {
			fmt.Printf("mongo_bootstrap_command_code=%d\n", command.Code)
		}
		os.Exit(1)
	}
}

func bootstrap() error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	port, replica := os.Getenv("FIXTURE_MONGO_PORT"), os.Getenv("FIXTURE_MONGO_REPLICA")
	seed := "127.0.0.1:" + port
	direct, err := mongo.Connect(options.Client().SetHosts([]string{seed}).SetDirect(true))
	if err != nil {
		return err
	}
	defer direct.Disconnect(ctx)
	member := bson.D{{Key: "_id", Value: 0}, {Key: "host", Value: "localhost:" + port}}
	config := bson.D{{Key: "_id", Value: replica}, {Key: "members", Value: bson.A{member}}}
	if err := direct.Database("admin").RunCommand(ctx, bson.D{{Key: "replSetInitiate", Value: config}}).Err(); err != nil {
		return fmt.Errorf("initialize replica: %w", err)
	}
	primary, err := mongo.Connect(options.Client().SetHosts([]string{seed}).SetReplicaSet(replica))
	if err != nil {
		return err
	}
	defer primary.Disconnect(ctx)
	if err := primary.Ping(ctx, readpref.Primary()); err != nil {
		return fmt.Errorf("select primary: %w", err)
	}
	fmt.Println("mongo_bootstrap_replica=ready")
	password := os.Getenv("FIXTURE_MONGO_ADMIN")
	if err := createUser(ctx, primary.Database("admin"), "fixture_admin", password, "root"); err != nil {
		return err
	}
	fmt.Println("mongo_bootstrap_admin=ready")
	client, err := mongo.Connect(options.Client().SetHosts([]string{seed}).SetReplicaSet(replica).SetAuth(options.Credential{
		AuthSource: "admin", Username: "fixture_admin", Password: password,
	}))
	if err != nil {
		return err
	}
	defer client.Disconnect(ctx)
	admin := client.Database("admin")
	database, journal := os.Getenv("FIXTURE_MONGO_DATABASE"), os.Getenv("FIXTURE_MONGO_JOURNAL")
	common := bson.A{
		privilege(database, "", "find", "listCollections", "listIndexes"),
		privilege(journal, "", "find", "listCollections", "listIndexes"),
		bson.D{{Key: "resource", Value: bson.D{{Key: "cluster", Value: true}}}, {Key: "actions", Value: []string{"getCmdLineOpts", "listDatabases", "viewUser"}}},
	}
	if err := createRole(ctx, admin, "fixture_verify", common); err != nil {
		return err
	}
	stage := append(common, privilege(journal, "execution_mysql_migration_v1", "insert"))
	for _, name := range []string{"execution_dispatch_commands", "execution_dispatch_keys", "execution_run_snapshots",
		"execution_run_entries", "execution_run_artifact_blobs", "execution_run_artifact_chunks"} {
		stage = append(stage, privilege(database, name, "insert"))
	}
	if os.Getenv("FIXTURE_STAGE_NATIVE_ISSUE_DISPATCH") == "1" {
		for _, name := range []string{"execution_issue_dispatch_attempts", "execution_issue_dispatch_tasks"} {
			stage = append(stage, privilege(database, name, "insert"))
		}
	}
	if err := createRole(ctx, admin, "fixture_stage", stage); err != nil {
		return err
	}
	fmt.Println("mongo_bootstrap_roles=ready")
	if err := createUser(ctx, admin, "fixture_stage", os.Getenv("FIXTURE_MONGO_STAGER"), "fixture_stage"); err != nil {
		return err
	}
	if err := createUser(ctx, admin, "fixture_verify", os.Getenv("FIXTURE_MONGO_READER"), "fixture_verify"); err != nil {
		return err
	}
	fmt.Println("mongo_bootstrap_users=ready")
	return nil
}

func privilege(database, collection string, actions ...string) bson.D {
	return bson.D{{Key: "resource", Value: bson.D{{Key: "db", Value: database}, {Key: "collection", Value: collection}}},
		{Key: "actions", Value: actions}}
}

func createRole(ctx context.Context, admin *mongo.Database, name string, privileges bson.A) error {
	command := bson.D{{Key: "createRole", Value: name}, {Key: "privileges", Value: privileges}, {Key: "roles", Value: bson.A{}}}
	return admin.RunCommand(ctx, command).Err()
}

func createUser(ctx context.Context, admin *mongo.Database, user, password, role string) error {
	command := bson.D{{Key: "createUser", Value: user}, {Key: "pwd", Value: password},
		{Key: "roles", Value: bson.A{bson.D{{Key: "role", Value: role}, {Key: "db", Value: "admin"}}}},
		{Key: "writeConcern", Value: bson.D{{Key: "w", Value: "majority"}}}}
	return admin.RunCommand(ctx, command).Err()
}
GO
bootstrap_status=0
FIXTURE_MONGO_PORT="$mongo_port" FIXTURE_MONGO_REPLICA="$replica" FIXTURE_MONGO_DATABASE="$mongo_db" FIXTURE_MONGO_JOURNAL="$journal_db" \
  FIXTURE_MONGO_ADMIN="$mongo_admin" FIXTURE_MONGO_STAGER="$mongo_stager" FIXTURE_MONGO_READER="$mongo_reader" \
  FIXTURE_STAGE_NATIVE_ISSUE_DISPATCH="$stage_native_issue_dispatch" \
  go run -mod=readonly -p=2 "$scratch/bootstrap.go" >"$scratch/mongo-bootstrap.log" 2>&1 || bootstrap_status=$?
grep -E '^mongo_bootstrap_((replica|admin|roles|users)=ready|command_code=[0-9]{1,6})$' "$scratch/mongo-bootstrap.log" \
  | tee -a "$evidence/status-bootstrap.txt" || true
(( bootstrap_status == 0 ))

cli=''
reverse_settings=()
if [[ -n $reverse_stage || -n $history || -n $families || -n $forward_handoff ]]; then
  phase='cli-build'
  mkdir -- "$scratch/cli-counters"
  go build -mod=readonly -p=2 -cover -covermode=set -coverpkg=agentflow/internal/...,agentflow/cmd/agentflow \
    -o "$scratch/mantis-execution" ./cmd/agentflow
  if [[ -n $history || -n $families || -n $forward_handoff || $reverse_stage == mr-original-delivery ]]; then
    go_version=$(go env GOVERSION)
    metadata=$(go version -m "$scratch/mantis-execution")
    grep -Fxq "$scratch/mantis-execution: $go_version" <<< "$metadata"
    grep -Fxq $'\tpath\tagentflow/cmd/agentflow' <<< "$metadata"
    grep -Fxq $'\tbuild\tvcs.revision='"$source_sha" <<< "$metadata"
    grep -Fxq $'\tbuild\tvcs.modified=false' <<< "$metadata"
    printf 'candidate_build=agentflow/cmd/agentflow %s %s\n' "$go_version" "$source_sha" >> "$evidence/provenance.txt"
  fi
  # Several CLI subprocesses deliberately replace their environment. The
  # wrapper supplies only coverage output and preserves the executable's exit.
  cli="$scratch/mantis-execution-with-coverage"
  cat > "$cli" <<'SH'
#!/bin/bash
directory=${BASH_SOURCE[0]%/*}
export GOCOVERDIR="$directory/cli-counters"
exec "$directory/mantis-execution" "$@"
SH
  chmod 700 "$cli"
fi
if [[ -n $reverse_stage ]]; then
  selector=TestMySQLMongoReverseCandidateCLI
  reverse_settings=(
    "MANTIS_EXECUTION_TEST_MYSQL_MONGODB_REVERSE_STAGE=$reverse_stage"
    "MANTIS_EXECUTION_TEST_MYSQL_MONGODB_REVERSE_HANDOFF_MODE=$reverse_handoff"
    "MANTIS_EXECUTION_TEST_BATCH_MYSQL_REVERSE_CANDIDATE_DSN=root:$candidate_root@tcp(127.0.0.1:$candidate_port)/$candidate_db?parseTime=true"
  )
fi
phase='test'
mongo_suffix="@127.0.0.1:$mongo_port/?replicaSet=$replica&authSource=admin"
test_status=0
MANTIS_EXECUTION_TEST_MYSQL_MONGODB_SOURCE_ADMIN_DSN="fixture:$mysql_admin@tcp(127.0.0.1:$mysql_port)/$mysql_db?parseTime=true" \
  MANTIS_EXECUTION_TEST_MYSQL_MONGODB_SOURCE_READER_DSN="fixture_reader:$mysql_reader@tcp(127.0.0.1:$mysql_port)/$mysql_db?parseTime=true" \
  MANTIS_EXECUTION_TEST_MYSQL_MONGODB_MONGO_ADMIN_URI="mongodb://fixture_admin:$mongo_admin$mongo_suffix" \
  MANTIS_EXECUTION_TEST_MYSQL_MONGODB_MONGO_STAGER_URI="mongodb://fixture_stage:$mongo_stager$mongo_suffix" \
  MANTIS_EXECUTION_TEST_MYSQL_MONGODB_MONGO_READER_URI="mongodb://fixture_verify:$mongo_reader$mongo_suffix" \
  MANTIS_EXECUTION_TEST_MYSQL_MONGODB_DATABASE="$mongo_db" \
  MANTIS_EXECUTION_TEST_MYSQL_MONGODB_JOURNAL_DATABASE="$journal_db" \
  MANTIS_EXECUTION_TEST_MYSQL_MONGODB_CLI="$cli" MANTIS_EXECUTION_TEST_MYSQL_MONGODB_MAKE_ROOT='' \
  MANTIS_EXECUTION_TEST_MYSQL_MONGODB_SETTLED_FAMILIES="$families" \
  MANTIS_EXECUTION_TEST_MYSQL_MONGODB_OFFLINE_FAMILY_RETURN_DSN="$family_return_dsn" \
  MANTIS_EXECUTION_TEST_MYSQL_MONGODB_NATIVE_FAMILY_RETURN="$native_family_return" \
  MANTIS_EXECUTION_TEST_MYSQL_MONGODB_NATIVE_FAMILY_HANDOFF="$native_family_handoff" \
  MANTIS_EXECUTION_TEST_MYSQL_MONGODB_FROZEN_SOURCE_CASE="$frozen_case" \
  MANTIS_EXECUTION_TEST_MYSQL_MONGODB_MR_REPOSITORY_ANCHORS="$repository_case" \
  MANTIS_EXECUTION_TEST_MYSQL_MONGODB_HISTORICAL_REPORT_HTTP="$historical_report" \
  MANTIS_EXECUTION_TEST_MYSQL_MONGODB_FROZEN_INSIGHT_HTTP="$frozen_insight_http" \
  MANTIS_EXECUTION_TEST_MYSQL_MONGODB_APPROVED_INSIGHT_HANDOFF="$approved_insight_handoff" \
  MANTIS_EXECUTION_TEST_MYSQL_MONGODB_INSIGHT_SOURCE_PROVISION="$insight_source_provision" \
  MANTIS_EXECUTION_TEST_MYSQL_MONGODB_INSIGHT_ALIAS="$insight_alias_verify" \
  MANTIS_EXECUTION_TEST_MYSQL_MONGODB_HANDOFF_SCENARIO="$legacy_handoff" \
  env "${reverse_settings[@]}" go test -mod=readonly -p=2 -count=1 -timeout=8m -json -covermode=set -coverpkg=agentflow/internal/... \
  -coverprofile="$scratch/coverage.out" ./cmd/agentflow -run "^$selector$" \
  >"$scratch/test.jsonl" 2>"$scratch/test.stderr" || test_status=$?

if [[ -n $cli && $test_status == 0 ]]; then
  phase='cli-coverage'
  go tool covdata textfmt -i="$scratch/cli-counters" -o="$scratch/cli-coverage.out"
  if [[ ( -n $history || $reverse_stage == mr-original-delivery ) && -s $scratch/cli-coverage.out ]]; then
    go tool cover -func="$scratch/cli-coverage.out" >"$scratch/cli-functions.txt"
  fi
fi
python3 - "$scratch" "$evidence/test-summary.json" "$selector" "$test_status" "$reverse_stage" "$reverse_handoff" "$history" "$frozen_case" "$archive_case" "$historical_report$frozen_insight_http" "$families" "$family_return" "$forward_handoff" "$native_family_return" "$native_family_handoff" <<'PY'
from collections import Counter
import json
from pathlib import Path
import re
import sys

directory, report, selector, status, reverse_stage, reverse_handoff, history, frozen_case, archive_case, http_case, families, family_return, forward_handoff, native_family_return, native_family_handoff = sys.argv[1:]
directory = Path(directory)
case, package, locations = Counter(), Counter(), set()
others, build_locations = set(), set()
build_location = re.compile(
    r"(?:^|\s)(?:(?:cmd/agentflow|internal/[a-z0-9_/]+)/)?([a-zA-Z0-9_]+\.go:[0-9]+:[0-9]+):"
)
reverse_seal_refusals = []
reverse_seal_refusal = re.compile(
    r"\s*execution_migration_mongodb_reverse_stage_test\.go:\d+: mongo_reverse_seal_refused="
    r"(majority|primary|drain|runtime|account|catalog|mysql_fence|source_proof|handoff|snapshot|database|deadline|interrupted|output|other)\s*"
)
worker_witnesses = family_witnesses = family_stage_witnesses = family_return_witnesses = 0
reverse_worker_phases = []
reverse_worker_phase = re.compile(
    r"\s*execution_migration_mongodb_reverse_(?:stage|handoff)_test\.go:\d+: REVERSE_WORKER_PHASE "
    r"(process-started|heartbeat-persisted|exited-before-heartbeat|heartbeat-context-ended|"
    r"runtime-account-verified|committed-write-read-back|journal-and-source-fences-verified|process-stopped)\s*"
)
family_handoff_preflight_witnesses = 0
native_family_return_witnesses = 0
native_family_mysql_readbacks = 0
native_family_sql_child_lifecycles = 0
native_family_sql_grandchild_lifecycles = 0
native_family_sql_child_leases = 0
native_family_sql_child_writes = 0
native_family_sql_runner_enqueues = 0
native_family_sql_runner_claims = 0
native_family_sql_worker_restarts = 0
native_family_sql_runner_daemon_runs = 0
native_family_sql_handoffs = 0
native_family_api_authorities = 0
native_family_api_runtimes = 0
native_family_api_runtime_phases = []
expected_api_runtime_phases = ["invalid-start-refused", "concurrent-api-worker", "authority-drift-fenced", "clean-stop"]
api_runtime_phase = re.compile(r"\s*execution_mysql_native_family_api_runtime_test\.go:\d+: mongo_family_api_runtime_phase=([a-z-]+)\s*")
native_family_api_authority_phases = []
native_family_api_authority_failure = None
expected_api_authority_phases = ["journal-ready", "invalid-requests-refused", "authority-written",
                                 "exact-replay", "independent-readback", "worker-decision-retained"]
api_authority_location = r"\s*execution_migration_mysql_mongodb_family_api_authority_test\.go:\d+: "
api_authority_phase = re.compile(api_authority_location + r"mongo_family_api_authority_phase=([a-z-]+)\s*")
api_authority_failure = re.compile(api_authority_location + r"mongo_family_api_authority_failure="
    r"(authority|candidate-maintenance|locked-account|operator-grants|destination-readback|cli-flags|original-source|"
    r"migration-lock|database|unexpected-receipt|other)\s*")
native_family_sql_runtime_sessions = 0
native_family_sql_worker_processes = 0
native_family_sql_worker_business = 0
native_family_worker_start_phases = []
native_family_worker_start_phase = re.compile(
    r"\s*execution_migration_mysql_mongodb_native_family_return_test\.go:\d+: mongo_family_worker_start_phase="
    r"(invalid-start-refused|process-started|heartbeat-observed|heartbeat-renewed|health-verified)\s*"
)
native_family_worker_start_failure = re.compile(
    r"\s*execution_migration_mysql_mongodb_native_family_return_test\.go:\d+: mongo_family_worker_start_failure="
    r"(sql-permission|sql-account|sql-lock|authority|database|control-listener|process-panic|startup-timeout|heartbeat-timeout|other)\s*"
)
native_family_worker_start_problem = None
native_family_business_http = []
native_family_business_progress = []
native_family_state = r"(missing|queued|leased|pending|pending_input|running|waiting|waiting_approval|success|succeeded|failed|canceled|cancelled|expired|skipped|other)"
native_family_progress = re.compile(
    r"\s*execution_migration_mysql_mongodb_native_family_return_test\.go:\d+: mongo_family_api_business_progress="
    rf"(root|delegate|middle|leaf):{native_family_state}:{native_family_state}:{native_family_state} generation=(\d+) "
    r"reason=(none|child_conflict|run_lease|parent_lease_or_sandbox|child_definition_missing|runner_requirements|"
    r"sql_permission|sql_lock|authority|project_archived|other)\s*"
)
native_family_business_phases = []
expected_native_family_business_phases = ["worker-ready", "catalog-published", "runner-registered", "runner-shared",
                                          "dispatch-written", "dispatch-replayed",
                                          "child-waiting-approval", "child-stale-rejected", "child-owner-approved", "child-settled",
                                          "waiting-approval", "owner-approved", "original-settled", "runner-results"]
native_family_business_phase = re.compile(
    r"\s*execution_migration_mysql_mongodb_native_family_return_test\.go:\d+: mongo_native_family_sql_worker_business_phase=([a-z-]+)\s*"
)
native_family_return_phases = []
native_family_plan_failure = None
expected_native_family_return_phases = ["frozen-plan", "typed-cli-plan", "late-source-rollback",
                                        "candidate-stage", "source-free-replay", "independent-sql-readback"]
native_family_return_location = r"[ \t]*execution_migration_mysql_mongodb_family_return_test\.go:[0-9]+: "
native_family_return_phase = re.compile(native_family_return_location + r"mongo_native_family_return_phase=([a-z-]+)[ \t]*\n?")
native_family_return_plan_outcome = re.compile(native_family_return_location + r"mongo_native_family_return_plan_failure="
    r"(manifest|lineage|collection-scope|run-scope|run-state|run-projection|workflow-revision|workspace-cleanup|timeline|sql-time|runner-revocation|other)[ \t]*\n?")
expected_family_lineage_phases = [
    "original-stage", "original-tamper", "pristine-lineage", "native-dispatch", "native-first-attempt",
    "native-first-settlement", "native-next-attempt", "mixed-lineage", "native-tamper", "native-restoration",
]
family_lineage_phases = []
family_lineage_phase = re.compile(r"[ \t]*execution_migration_mysql_mongodb_settled_family_test\.go:[0-9]+:"
                                  r" mongo_family_lineage_phase=([a-z-]+)[ \t]*\n?")
approved_insight_witnesses = legacy_insight_witnesses = provision_witnesses = insight_alias_witnesses = 0
insight_reconciliation_witnesses = insight_alias_approval_witnesses = 0
provision_concurrent_results = []
insight_shared_failure_outcomes = (
    r"source_session|source_account|source_binding|source_inventory|source_request|candidate_inventory|candidate_witness"
)
provision_worker_outcome = (
    r"(receipt|source_lock|source_fence|source_proof|candidate_lease|candidate_account|candidate_owner|candidate_source|"
    rf"native_insert|database_request|deadline|process_killed|output_refused|{insight_shared_failure_outcomes}|other)"
)
provision_concurrent = re.compile(
    r"\s*execution_migration_mongodb_insight_provision_test\.go:\d+: mongo_insight_provision_concurrent "
    rf"worker1={provision_worker_outcome} worker2={provision_worker_outcome} receipt=(exact|different|unavailable)\s*"
)
alias_approval_concurrent_results = []
alias_approval_worker_outcome = (
    r"(receipt|output|frozen_stage|approval_metadata|approval_scope|qualification|source_lock|source_fence|"
    rf"candidate_fence|candidate_account|journal_write|database_request|timeout|{insight_shared_failure_outcomes}|other)"
)
alias_approval_concurrent = re.compile(
    r"\s*execution_migration_mongodb_insight_alias_approval_test\.go:\d+: mongo_insight_alias_approval_concurrent "
    rf"worker1={alias_approval_worker_outcome} worker2={alias_approval_worker_outcome} "
    r"receipt=(exact|different|unavailable) journal=(one_added|unchanged|unexpected|unavailable)\s*"
)
location = re.compile(
    r"^\s*(execution_migration_mysql_mongodb(?:_settled_family|_family_return|_family_api_authority|_native_family_return)?_test|execution_migration_mongodb_(?:handoff|handoff_insight|insight_provision|insight_alias|insight_alias_approval|reverse_stage|reverse_handoff|reverse_fence|reverse_export|original_delivery_fixture|mr_history|insight_history|issue_roster|frozen_source|mr_lineage|mr_repository_anchors)_test"
    r"|execution_migration_(?:batch|reverse_candidate)_test"
    r"|execution_mysql_native_family_api_runtime_test|execution_mongo_historical_(?:report|insight)_fixture_test)\.go:(\d+):"
)
with (directory / "test.jsonl").open() as stream:
    for line in stream:
        event = json.loads(line)
        if status != "0" and event.get("Action") == "build-output":
            build_locations.update(build_location.findall(event.get("Output", "")))
        if event.get("Package") != "agentflow/cmd/agentflow":
            continue
        test, action = event.get("Test"), event.get("Action")
        if action == "output" and test == selector:
            output = event.get("Output", "")
            if reverse_stage and (match := reverse_seal_refusal.fullmatch(output)):
                reverse_seal_refusals.append(match[1])
            if re.fullmatch(r"\s*execution_migration_mongodb_reverse_(?:stage|handoff)_test\.go:\d+: mongo_reverse_guarded_worker_handoff=verified\s*", output):
                worker_witnesses += 1
            if reverse_handoff and (match := reverse_worker_phase.fullmatch(output)):
                reverse_worker_phases.append(match[1])
            if re.fullmatch(r"\s*execution_migration_mysql_mongodb_test\.go:\d+: mongo_forward_settled_family=refused_without_writes\s*", output):
                family_witnesses += 1
            if re.fullmatch(r"\s*execution_migration_mysql_mongodb(?:_settled_family)?_test\.go:\d+: mongo_forward_settled_family=staged_verified_replayed\s*", output):
                family_stage_witnesses += 1
            if re.fullmatch(r"\s*execution_migration_mysql_mongodb(?:_settled_family|_family_return)?_test\.go:\d+: mongo_offline_settled_family_return=verified_and_replayed\s*", output):
                family_return_witnesses += 1
            if re.fullmatch(r"[ \t]*execution_migration_mysql_mongodb_family_return_test\.go:[0-9]+: mongo_native_family_return=verified_and_replayed[ \t]*\n?", output):
                native_family_return_witnesses += 1
            if re.fullmatch(r"[ \t]*execution_migration_mysql_mongodb_native_family_return_test\.go:[0-9]+: mongo_native_family_mysql_readback=verified_without_authorization[ \t]*\n?", output):
                native_family_mysql_readbacks += 1
            if re.fullmatch(r"[ \t]*execution_migration_mysql_mongodb_native_family_return_test\.go:[0-9]+: mongo_native_family_sql_child_lifecycle=published_reattached_and_rolled_back[ \t]*\n?", output):
                native_family_sql_child_lifecycles += 1
            if re.fullmatch(r"[ \t]*execution_migration_mysql_mongodb_native_family_return_test\.go:[0-9]+: mongo_native_family_sql_grandchild=published_with_root_workspace_and_ancestor_fence[ \t]*\n?", output):
                native_family_sql_grandchild_lifecycles += 1
            if re.fullmatch(r"[ \t]*execution_migration_mysql_mongodb_native_family_return_test\.go:[0-9]+: mongo_native_family_sql_child_lease=detached_lease_refused_and_generation_advanced[ \t]*\n?", output):
                native_family_sql_child_leases += 1
            if re.fullmatch(r"[ \t]*execution_migration_mysql_mongodb_native_family_return_test\.go:[0-9]+: mongo_native_family_sql_child_write=detached_and_stale_writes_refused_before_replacement_settlement[ \t]*\n?", output):
                native_family_sql_child_writes += 1
            if re.fullmatch(r"[ \t]*execution_migration_mysql_mongodb_native_family_return_test\.go:[0-9]+: mongo_native_family_sql_runner_enqueue=detached_and_stale_tasks_refused[ \t]*\n?", output):
                native_family_sql_runner_enqueues += 1
            if re.fullmatch(r"[ \t]*execution_migration_mysql_mongodb_native_family_return_test\.go:[0-9]+: mongo_native_family_sql_runner_claim=detached_and_stale_queue_tasks_unclaimed[ \t]*\n?", output):
                native_family_sql_runner_claims += 1
            if re.fullmatch(r"[ \t]*execution_migration_mysql_mongodb_native_family_return_test\.go:[0-9]+: mongo_native_family_sql_worker_restart=original_nested_approval_settled[ \t]*\n?", output):
                native_family_sql_worker_restarts += 1
            if re.fullmatch(r"[ \t]*execution_migration_mysql_mongodb_native_family_return_test\.go:[0-9]+: mongo_native_family_sql_runner_daemon=shared_workspace_executed[ \t]*\n?", output):
                native_family_sql_runner_daemon_runs += 1
            if re.fullmatch(r"[ \t]*execution_migration_mysql_mongodb_native_family_return_test\.go:[0-9]+: mongo_native_family_sql_handoff=authorized_and_verified_with_runtime_locked[ \t]*\n?", output):
                native_family_sql_handoffs += 1
            if re.fullmatch(r"[ \t]*execution_migration_mysql_mongodb_native_family_return_test\.go:[0-9]+: mongo_native_family_sql_api_authority=separate_decision_verified_with_accounts_locked[ \t]*\n?", output):
                native_family_api_authorities += 1
            if re.fullmatch(r"[ \t]*execution_migration_mysql_mongodb_native_family_return_test\.go:[0-9]+: mongo_native_family_sql_api_runtime=dedicated_process_and_worker_coexistence_verified[ \t]*\n?", output):
                native_family_api_runtimes += 1
            if native_family_handoff and (match := api_runtime_phase.fullmatch(output)):
                if match[1] in expected_api_runtime_phases:
                    native_family_api_runtime_phases.append(match[1])
            if native_family_handoff and (match := api_authority_phase.fullmatch(output)):
                if match[1] in expected_api_authority_phases:
                    native_family_api_authority_phases.append(match[1])
            if native_family_handoff and (match := api_authority_failure.fullmatch(output)):
                native_family_api_authority_failure = match[1]
            if re.fullmatch(r"[ \t]*execution_migration_mysql_mongodb_native_family_return_test\.go:[0-9]+: mongo_native_family_sql_runtime_session=dedicated_worker_project_and_grants_verified[ \t]*\n?", output):
                native_family_sql_runtime_sessions += 1
            if re.fullmatch(r"[ \t]*execution_migration_mysql_mongodb_native_family_return_test\.go:[0-9]+: mongo_native_family_sql_worker_process=started_renewed_and_removed_heartbeat[ \t]*\n?", output):
                native_family_sql_worker_processes += 1
            if re.fullmatch(r"[ \t]*execution_migration_mysql_mongodb_native_family_return_test\.go:[0-9]+: mongo_native_family_sql_worker_business=real_runner_original_run_approved[ \t]*\n?", output):
                native_family_sql_worker_business += 1
            if native_family_handoff and (match := native_family_worker_start_phase.fullmatch(output)):
                native_family_worker_start_phases.append(match[1])
            if native_family_handoff and (match := native_family_worker_start_failure.fullmatch(output)):
                native_family_worker_start_problem = match[1]
            if native_family_handoff and (match := native_family_progress.fullmatch(output)):
                kind, run, node, task, generation, reason = match.groups()
                native_family_business_progress.append(
                    {"run_kind": kind, "status": run, "node": node, "task": task, "generation": int(generation), "reason": reason}
                )
            if native_family_handoff and (match := re.fullmatch(
                r"\s*execution_migration_mysql_mongodb_native_family_return_test\.go:\d+: mongo_family_api_business_http="
                r"([1-5][0-9]{2}):(runner_denied|runner_offline|fixed_dispatch_required|repository_required|sql_permission|sql_lock|run_lease|authority|project_archived|other)\s*", output)):
                native_family_business_http.append({"status": int(match[1]), "result": match[2]})
            if native_family_handoff and (match := native_family_business_phase.fullmatch(output)):
                if match[1] in expected_native_family_business_phases:
                    native_family_business_phases.append(match[1])
            if native_family_return and (match := native_family_return_phase.fullmatch(output)):
                if match[1] in expected_native_family_return_phases:
                    native_family_return_phases.append(match[1])
            if native_family_return and (match := native_family_return_plan_outcome.fullmatch(output)):
                native_family_plan_failure = match[1]
            if re.fullmatch(r"\s*execution_migration_mysql_mongodb_family_return_test\.go:\d+: mongo_family_handoff_preflight=verified_without_authorization\s*", output):
                family_handoff_preflight_witnesses += 1
            if families and not family_return and (match := family_lineage_phase.fullmatch(output)):
                if match[1] in expected_family_lineage_phases:
                    family_lineage_phases.append(match[1])
            if re.fullmatch(r"\s*execution_migration_mongodb_handoff_insight_test\.go:\d+: mongo_forward_approved_insight_handoff=verified\s*", output):
                approved_insight_witnesses += 1
            if re.fullmatch(r"\s*execution_migration_mongodb_handoff_test\.go:\d+: mongo_forward_legacy_insight_handoff=byte_compatible\s*", output):
                legacy_insight_witnesses += 1
            if re.fullmatch(r"\s*execution_migration_mongodb_insight_provision_test\.go:\d+: mongo_forward_insight_source_provision=verified_and_replayed\s*", output):
                provision_witnesses += 1
            if match := provision_concurrent.fullmatch(output):
                first, second, comparison = match.groups()
                provision_concurrent_results.append({"worker1": first, "worker2": second, "receipt": comparison})
            if match := alias_approval_concurrent.fullmatch(output):
                first, second, comparison, journal = match.groups()
                alias_approval_concurrent_results.append({"worker1": first, "worker2": second, "receipt": comparison, "journal": journal})
            if re.fullmatch(r"\s*execution_migration_mongodb_insight_alias_test\.go:\d+: mongo_forward_insight_alias=verified_replayed_conflicts_refused\s*", output):
                insight_alias_witnesses += 1
            if re.fullmatch(r"\s*execution_migration_mongodb_insight_alias_test\.go:\d+: mongo_forward_insight_reconciliation=complete_deduplicated_totals\s*", output):
                insight_reconciliation_witnesses += 1
            if re.fullmatch(r"\s*execution_migration_mongodb_insight_alias_test\.go:\d+: mongo_forward_insight_alias_approval=committed_and_independently_replayed\s*", output):
                insight_alias_approval_witnesses += 1
            if match := location.match(output):
                locations.add(f"{match[1]}.go:{match[2]}")
        if action not in {"run", "pass", "fail", "skip"}:
            continue
        if test == selector:
            case[action] += 1
        elif test is None:
            package[action] += 1
        else:
            others.add(test)

if status != "0":
    with (directory / "test.stderr").open(errors="replace") as diagnostics:
        for line in diagnostics:
            build_locations.update(build_location.findall(line))

passed = status == "0" and case == Counter({"run": 1, "pass": 1}) and package == Counter({"pass": 1}) and not others
passed = passed and worker_witnesses == (1 if reverse_handoff else 0)
forward = selector == "TestMySQLMongoProjectMigrationOffline"
passed = passed and family_witnesses == (1 if forward and not families else 0)
passed = passed and family_handoff_preflight_witnesses == (1 if family_return else 0)
passed = passed and family_stage_witnesses == (1 if families and not family_return else 0)
passed = passed and family_return_witnesses == (1 if family_return else 0)
passed = passed and native_family_return_witnesses == (1 if native_family_return else 0)
passed = passed and native_family_mysql_readbacks == (1 if native_family_return else 0)
native_family_runtime_witnesses = 1 if native_family_return and not native_family_handoff else 0
passed = passed and all(witness == native_family_runtime_witnesses for witness in (
    native_family_sql_child_lifecycles, native_family_sql_grandchild_lifecycles,
    native_family_sql_child_leases, native_family_sql_child_writes,
    native_family_sql_runner_enqueues, native_family_sql_runner_claims,
    native_family_sql_worker_restarts, native_family_sql_runner_daemon_runs,
))
passed = passed and native_family_sql_handoffs == (1 if native_family_handoff else 0)
passed = passed and native_family_api_authorities == (1 if native_family_handoff else 0)
passed = passed and native_family_api_runtimes == (1 if native_family_handoff else 0)
passed = passed and native_family_sql_runtime_sessions == (1 if native_family_handoff else 0)
passed = passed and native_family_sql_worker_processes == (1 if native_family_handoff else 0)
passed = passed and native_family_sql_worker_business == (1 if native_family_handoff else 0)
if native_family_handoff:
    passed = passed and native_family_api_runtime_phases == expected_api_runtime_phases
    passed = passed and native_family_api_authority_phases == expected_api_authority_phases and native_family_api_authority_failure is None
    passed = passed and native_family_business_phases == expected_native_family_business_phases
if native_family_return:
    passed = passed and native_family_return_phases == expected_native_family_return_phases and native_family_plan_failure is None
if families and not family_return:
    passed = passed and family_lineage_phases == expected_family_lineage_phases
passed = passed and approved_insight_witnesses == (1 if forward_handoff == "approved-insight" else 0)
passed = passed and legacy_insight_witnesses == (1 if forward_handoff == "legacy" else 0)
passed = passed and provision_witnesses == (1 if forward_handoff == "insight-provision" else 0)
passed = passed and insight_alias_witnesses == (1 if forward_handoff in {"insight-alias", "insight-alias-approval"} else 0)
passed = passed and insight_reconciliation_witnesses == (1 if forward_handoff in {"insight-alias", "insight-alias-approval"} else 0)
passed = passed and insight_alias_approval_witnesses == (1 if forward_handoff == "insight-alias-approval" else 0)
expected_provision_concurrent = (
    [{"worker1": "receipt", "worker2": "receipt", "receipt": "exact"}] if forward_handoff == "insight-provision" else []
)
passed = passed and provision_concurrent_results == expected_provision_concurrent
expected_alias_approval_concurrent = (
    [{"worker1": "receipt", "worker2": "receipt", "receipt": "exact", "journal": "one_added"}]
    if forward_handoff == "insight-alias-approval" else []
)
passed = passed and alias_approval_concurrent_results == expected_alias_approval_concurrent


def summarize_profile(profile, files):
    covered, total = Counter(), Counter()
    if passed and profile.is_file():
        with profile.open() as stream:
            if stream.readline().strip() != "mode: set":
                sys.exit("Expected a set-mode Go profile.")
            for line in stream:
                block, statements, hits = line.split()
                filename = block.split(":", 1)[0]
                if filename in files:
                    total[filename] += int(statements)
                    if int(hits) > 0:
                        covered[filename] += int(statements)
    return {name: {"covered": covered[name], "statements": total[name]} for name in sorted(files)}


cli_files = {}
cli_functions = {}
if reverse_stage:
    candidate = "agentflow/internal/executionstorage/mysql_migration_mongodb_reverse_candidate.go"
    test_targets = {candidate, "agentflow/internal/runstore/mongodb/mysql_migration_reverse_stage.go"}
    cli_targets = {candidate, "agentflow/internal/runstore/mongodb/mysql_migration_reverse_export.go"}
    if reverse_stage == "native-issue-dispatch":
        cli_targets.update({
            "agentflow/internal/runstore/mongodb/mysql_migration_reverse_issue_rows.go",
            "agentflow/internal/runstore/mongodb/mysql_migration_reverse_native_issues.go",
        })
    if reverse_handoff:
        cli_targets.update({
            "agentflow/internal/executionstorage/mysql_migration_mongodb_reverse_handoff.go",
            "agentflow/internal/executionstorage/mysql_migration_reverse_runtime.go",
            "agentflow/internal/runstore/mongodb/mysql_migration_reverse_handoff.go",
        })
    if reverse_stage == "mr-original-delivery":
        sql = "agentflow/internal/executionstorage/"
        mongo = "agentflow/internal/runstore/mongodb/"
        functions = {
            sql + "mysql_mongodb_project_export.go": {"pinMySQLMongoSource"},
            sql + "mysql_mongodb_original_delivery.go": {"readMySQLMongoOriginalDelivery"},
            sql + "mysql_migration_mongodb_reverse_candidate.go": {
                "StageMongoMySQLReverseCandidate", "VerifyMongoMySQLReverseCandidate",
            },
            mongo + "mysql_migration_original_delivery.go": {"verifyMySQLMongoOriginalDelivery"},
            mongo + "mysql_migration_runtime.go": {"checkMySQLMongoRuntimeStartup"},
            mongo + "mysql_migration_reverse_fence.go": {"snapshotMySQLMongoReverseFence"},
            mongo + "mysql_migration_reverse_export.go": {"collectMongoMySQLReverseRows"},
            "agentflow/cmd/agentflow/execution_migration_mongodb_reverse_stage.go": {"writeMySQLMongoReverseCandidate"},
        }
        cli_targets.update(functions)
        cli_functions = {name: 0.0 for names in functions.values() for name in names}
        function_report = directory / "cli-functions.txt"
        if passed and function_report.is_file():
            with function_report.open() as stream:
                for line in stream:
                    origin, name, percentage = line.split()
                    if name in functions.get(origin.split(":", 1)[0], ()):
                        cli_functions[name] = float(percentage.removesuffix("%"))
    cli_files = summarize_profile(directory / "cli-coverage.out", cli_targets)
elif forward_handoff:
    execution = "agentflow/internal/executionstorage/"
    mongo = "agentflow/internal/runstore/mongodb/"
    command = "agentflow/cmd/agentflow/"
    test_targets = {execution + "mysql_mongodb_project_export.go"}
    cli_targets = {
        execution + "mysql_mongodb_handoff_source.go",
        mongo + "mysql_migration_handoff.go",
        command + "execution_migration_mongodb.go",
    }
    if forward_handoff == "approved-insight":
        cli_targets.update({
            execution + "mysql_mongodb_frozen_insight_coverage.go",
            mongo + "business_frozen_insight.go",
            mongo + "mysql_migration_handoff_insight.go",
            command + "execution_migration_mongodb_handoff_insight.go",
        })
    if forward_handoff in {"insight-provision", "insight-alias", "insight-alias-approval"}:
        cli_targets.update({
            execution + "mysql_mongodb_frozen_insight_coverage.go",
            mongo + "mysql_migration_insight_provision.go",
            command + "execution_migration_mongodb_insight_provision.go",
        })
    if forward_handoff in {"insight-alias", "insight-alias-approval"}:
        cli_targets.update({
            mongo + "mysql_migration_frozen_insight_export.go",
            mongo + "mysql_migration_insight_alias.go",
            mongo + "mysql_migration_insight_reconcile.go",
            command + "execution_migration_mongodb_insight_alias.go",
        })
    if forward_handoff == "insight-alias-approval":
        cli_targets.update({mongo + "mysql_migration_insight_alias_approval.go", mongo + "mysql_migration_stage.go"})
    cli_files = summarize_profile(directory / "cli-coverage.out", cli_targets)
elif history:
    export = "agentflow/internal/executionstorage/mysql_mongodb_project_export.go"
    mr = "agentflow/internal/executionstorage/mysql_mongodb_mr_history.go"
    insight = "agentflow/internal/executionstorage/mysql_mongodb_insight_history.go"
    stage = "agentflow/internal/runstore/mongodb/mysql_migration_stage.go"
    command = "agentflow/cmd/agentflow/execution_migration_mongodb.go"
    roster = "agentflow/internal/executionstorage/mysql_mongodb_issue_roster.go"
    issue_report = "agentflow/internal/executionstorage/mysql_mongodb_issue_report_history.go"
    frozen = "agentflow/internal/runstore/mongodb/mysql_migration_frozen_source.go"
    mr_metrics = "agentflow/internal/runstore/mongodb/mysql_migration_historical_mr_metrics.go"
    typed_history = "agentflow/internal/executionstorage/mysql_mongodb_report_history.go"
    test_targets = {export}
    functions = {
        typed_history: {"ReadMySQLMongoProjectHistory"},
        export: {"WithFrozenMySQLMongoProjectExportWithHistory"},
        stage: {"StageMySQLMongoProjectFromSourceWithHistory", "insertMySQLMongoProject", "VerifyMySQLMongoProject"},
        command: {"writeMySQLMongoMigration"},
    }
    if history != "frozen-source" and not http_case:
        functions[export].add("PlanMySQLMongoProjectExportWithHistory")
        functions[command].add("writeMySQLMongoMigrationPlan")
        if history != "issue-report-history":
            test_targets.add(mr)
    if history in {"mr", "insight", "issue-roster"} or archive_case or frozen_case in {"empty", "populated"}:
        functions[mr] = {"collectMRHistory", "verifyMySQLMongoMRHistoryProof"}
    if history in {"insight", "issue-roster"} or frozen_case in {"empty", "populated"}:
        functions[insight] = {"collectInsightHistory", "verifyMySQLMongoInsightHistoryProof"}
    if history == "insight":
        test_targets.add(insight)
    if history == "issue-roster":
        test_targets.update({roster, mr_metrics})
        functions[mr_metrics] = {"ReadMySQLMongoHistoricalMRMetrics", "projectMySQLMongoHistoricalMRMetrics"}
    if history == "issue-report-history":
        test_targets.update({roster, issue_report})
        functions[issue_report] = {"collectIssueReportHistory", "projectMySQLMongoHistoricalIssueReport"}
    if history == "issue-roster" or archive_case or frozen_case == "populated":
        functions[roster] = {"collectIssueRoster", "readMySQLMongoIssueRoster"}
    if history in {"issue-roster", "issue-report-history"} or archive_case or frozen_case:
        functions[frozen] = {"VerifyMySQLMongoFrozenSource", "readMySQLMongoFrozenSourceReplayStage"}
    if archive_case:
        lineage = "agentflow/internal/executionstorage/mysql_mongodb_mr_lineage.go"
        functions[lineage] = {"collectMRLineage"}
        if archive_case == "populated":
            functions[lineage].update({"collectMySQLMongoMRIssueReferences", "readMySQLMongoMRIssueLinks"})
            functions[mr].add("readMySQLMongoMRHistoryObservation")
            test_targets.add(lineage)
        if history == "mr-lineage":
            functions[mr_metrics] = {"ReadMySQLMongoHistoricalMRMetrics", "projectMySQLMongoHistoricalMRMetrics"}
        else:
            source_anchors = "agentflow/internal/executionstorage/mysql_mongodb_mr_repository_anchors.go"
            native_anchors = "agentflow/internal/runstore/mongodb/mysql_migration_mr_repository_anchors.go"
            functions[source_anchors] = {"collectMRRepositoryAnchors"}
            functions[native_anchors] = {"verifyMySQLMongoMRRepositoryAnchors"}
            test_targets.add(source_anchors)
            if archive_case == "populated":
                functions[source_anchors].add("readMySQLMongoMRCatalogBatch")
                functions[native_anchors].add("verifyMySQLMongoMRRepositoryBatch")
    if http_case:
        # The Go fixture witnesses HTTP requests before canceling the server;
        # only its completed CLI and rejected startup processes must flush coverage.
        startup = "agentflow/cmd/agentflow/execution_mongo_historical_report.go"
        functions[startup] = {"runMongoHistoricalReportAPI"}
        if history == "historical-mr-http":
            test_targets.add(mr)
            handoff = "agentflow/internal/runstore/mongodb/mysql_migration_handoff.go"
            mr_report = "agentflow/internal/runstore/mongodb/business_historical_mr.go"
            functions[handoff] = {"ApplyMySQLMongoHandoff", "insertMySQLMongoHandoff", "VerifyMySQLMongoHandoff"}
            functions[mr_report] = {"OpenHistoricalMRReports"}
            functions[mr] = {"collectMRHistory", "verifyMySQLMongoMRHistoryProof"}
            if http_case != "older":
                anchors = "agentflow/internal/runstore/mongodb/mysql_migration_mr_repository_anchors.go"
                functions[anchors] = {"verifyMySQLMongoMRRepositoryAnchors"}
        else:
            test_targets.add(insight)
            coverage = "agentflow/internal/executionstorage/mysql_mongodb_frozen_insight_coverage.go"
            insight_archive = "agentflow/internal/runstore/mongodb/business_frozen_insight.go"
            identities = "agentflow/internal/runstore/mongodb/mysql_migration_frozen_insight_export.go"
            replay_evidence = "agentflow/internal/executionstorage/frozen_insight_replay_evidence.go"
            identity_cli = "agentflow/cmd/agentflow/execution_migration_mongodb_frozen_insight_export.go"
            functions[startup].add("readInsightReportPreflight")
            functions[insight] = {"collectInsightHistory", "verifyMySQLMongoInsightHistoryProof"}
            functions[coverage] = {"WithFrozenMySQLMongoInsightCoverage", "readMySQLMongoFrozenInsightCoverage"}
            functions[insight_archive] = {"VerifyMySQLMongoFrozenInsightCoverage", "openFrozenInsightReader"}
            functions[identities] = {"ExportMySQLMongoFrozenInsightIdentities",
                                     "ExportMySQLMongoFrozenInsightReplayEvidence"}
            functions[replay_evidence] = {"ProjectFrozenInsightExecutionIdentities"}
            if http_case == "populated":
                functions[replay_evidence].add("FrozenInsightReplayFactsDigest")
            functions[identity_cli] = {"validateMySQLMongoFrozenInsightExportFlags"}
    cli_files = summarize_profile(directory / "cli-coverage.out", functions)
    cli_functions = {name: 0.0 for names in functions.values() for name in names}
    function_report = directory / "cli-functions.txt"
    if passed and function_report.is_file():
        with function_report.open() as stream:
            for line in stream:
                origin, name, percentage = line.split()
                filename = origin.split(":", 1)[0]
                if name in functions.get(filename, ()):
                    cli_functions[name] = float(percentage.removesuffix("%"))
elif families:
    test_targets = {"agentflow/internal/executionstorage/mysql_mongodb_settled_families.go",
                    "agentflow/internal/executionstorage/mysql_migration_settled_family.go"}
    cli_files = summarize_profile(directory / "cli-coverage.out", {
        "agentflow/cmd/agentflow/execution_migration_mongodb.go",
        "agentflow/internal/runstore/mongodb/mysql_migration_settled_families.go",
        "agentflow/internal/runstore/mongodb/mysql_migration_stage.go",
    })
    if family_return:
        test_targets.update({
            "agentflow/internal/executionstorage/mysql_mongodb_offline_family_return.go",
            "agentflow/internal/executionstorage/mysql_migration_mongodb_reverse_candidate.go",
            "agentflow/internal/runstore/mongodb/mysql_migration_offline_family_return.go",
        })
        cli_files.update(summarize_profile(directory / "cli-coverage.out", {
            "agentflow/cmd/agentflow/execution_migration_mongodb_offline_family_return.go",
            "agentflow/cmd/agentflow/execution_migration_mongodb_family_handoff.go",
            "agentflow/internal/runstore/mongodb/mysql_migration_family_handoff.go",
        }))
    if native_family_return:
        native_family_codec = "agentflow/internal/runstore/mongodb/mysql_migration_native_family_return.go"
        test_targets.add(native_family_codec)
        cli_files.update(summarize_profile(directory / "cli-coverage.out", {
            native_family_codec, "agentflow/internal/repo/mysql_mongodb_family_readback.go",
        }))
        if native_family_handoff:
            test_targets.update({
                "agentflow/internal/executionstorage/mysql_migration_reverse_runtime.go",
                "agentflow/internal/executionstorage/mysql_mongodb_family_runtime_session.go",
            })
            cli_files.update(summarize_profile(directory / "cli-coverage.out", {
                "agentflow/cmd/agentflow/execution_migration_mongodb_native_family_handoff.go",
                "agentflow/cmd/agentflow/execution_mysql_native_family_runtime.go",
                "agentflow/internal/executionstorage/mysql_migration_mongodb_reverse_handoff.go",
                "agentflow/internal/executionstorage/mysql_mongodb_family_api_authority.go",
                "agentflow/internal/executionstorage/mysql_mongodb_family_runtime_session.go",
                "agentflow/internal/repo/mysql_mongodb_family_child_approval.go",
            }))
        else:
            test_targets.update({
                "agentflow/internal/executionstorage/mysql_mongodb_family_child_publication.go",
                "agentflow/internal/repo/mysql_mongodb_family_child_lifecycle.go",
                "agentflow/internal/repo/mysql_mongodb_family_child_lease.go",
                "agentflow/internal/repo/mysql_mongodb_family_child_write.go",
            })
else:
    test_targets = {"agentflow/internal/executionstorage/mysql_mongodb_project_export.go",
                    "agentflow/internal/executionstorage/mysql_migration_settled_family.go",
                    "agentflow/internal/runstore/mongodb/mysql_migration_stage.go"}
test_files = summarize_profile(directory / "coverage.out", test_targets)
verified = (passed and all(file["covered"] > 0 for file in [*test_files.values(), *cli_files.values()])
            and all(percentage > 0 for percentage in cli_functions.values()))
summary = {"test": selector, "go_test_exit": int(status), "test_events": dict(case), "package_events": dict(package),
           "unexpected_test_count": len(others), "failure_locations": [] if passed else sorted(locations),
           "build_failure_locations": sorted(build_locations), "files": test_files, "verified": verified}
if reverse_stage or history or families or forward_handoff:
    summary["cli_files"] = cli_files
if forward_handoff:
    summary.update(forward_handoff_mode=forward_handoff,
                   approved_insight_handoff_witnesses=approved_insight_witnesses,
                   legacy_insight_handoff_witnesses=legacy_insight_witnesses,
                   insight_source_provision_witnesses=provision_witnesses,
                   insight_alias_witnesses=insight_alias_witnesses,
                   insight_reconciliation_witnesses=insight_reconciliation_witnesses)
if forward_handoff == "insight-alias-approval":
    summary["insight_alias_approval_witnesses"] = insight_alias_approval_witnesses
    summary["insight_alias_approval_concurrent"] = alias_approval_concurrent_results
if forward_handoff == "insight-provision":
    summary["insight_source_provision_concurrent"] = provision_concurrent_results
if history:
    summary.update(history_mode=history, cli_functions=cli_functions)
if frozen_case:
    summary["frozen_case"] = frozen_case
if archive_case:
    summary["archive_case"] = archive_case
if http_case:
    summary["historical_http_case"] = http_case
    if passed:
        summary["http_fixture_result"] = "older_archive_startup_refused" if http_case == "older" else "route_assertions_passed"
if reverse_stage and reverse_seal_refusals:
    summary["reverse_seal_refusals"] = reverse_seal_refusals
if reverse_stage in {"native-issue-dispatch", "mr-original-delivery"}:
    summary["reverse_stage"] = reverse_stage
if reverse_stage == "mr-original-delivery":
    summary["cli_functions"] = cli_functions
if reverse_handoff:
    summary.update(handoff_mode=reverse_handoff, guarded_worker_witnesses=worker_witnesses,
                   reverse_worker_phases=reverse_worker_phases)
if family_return:
    summary["offline_settled_family_return_verified_and_replayed"] = family_return_witnesses == 1
    summary["settled_family_handoff_preflight_without_authorization"] = family_handoff_preflight_witnesses == 1
    if native_family_return:
        summary["fenced_native_family_return_verified_and_replayed"] = native_family_return_witnesses == 1
        summary["native_family_mysql_readback_without_authorization"] = native_family_mysql_readbacks == 1
        summary["native_family_sql_child_publication_without_authorization"] = native_family_sql_child_lifecycles == 1
        summary["native_family_sql_grandchild_publication_without_authorization"] = native_family_sql_grandchild_lifecycles == 1
        summary["native_family_sql_child_leases_fenced_without_authorization"] = native_family_sql_child_leases == 1
        summary["native_family_sql_child_writes_fenced_without_authorization"] = native_family_sql_child_writes == 1
        summary["native_family_sql_runner_enqueue_fenced_without_authorization"] = native_family_sql_runner_enqueues == 1
        summary["native_family_sql_runner_claim_fenced_without_authorization"] = native_family_sql_runner_claims == 1
        summary["native_family_sql_worker_restart_without_authorization"] = native_family_sql_worker_restarts == 1
        summary["native_family_sql_runner_daemon_without_authorization"] = native_family_sql_runner_daemon_runs == 1
        summary["native_family_sql_handoff_authorized_with_runtime_locked"] = native_family_sql_handoffs == 1
        summary["native_family_sql_api_authority_verified"] = native_family_api_authorities == 1
        summary["native_family_sql_api_runtime_verified"] = native_family_api_runtimes == 1
        summary["native_family_sql_api_runtime_phases"] = native_family_api_runtime_phases
        summary["native_family_sql_api_authority_phases"] = native_family_api_authority_phases
        summary["native_family_sql_api_authority_failure"] = native_family_api_authority_failure
        summary["native_family_sql_dedicated_runtime_session_verified"] = native_family_sql_runtime_sessions == 1
        summary["native_family_sql_dedicated_worker_process_verified"] = native_family_sql_worker_processes == 1
        summary["native_family_sql_dedicated_worker_start_phases"] = native_family_worker_start_phases
        summary["native_family_sql_dedicated_worker_start_failure"] = native_family_worker_start_problem
        summary["native_family_sql_dedicated_worker_business_verified"] = native_family_sql_worker_business == 1
        summary["native_family_sql_dedicated_worker_business_phases"] = native_family_business_phases
        summary["native_family_sql_dedicated_api_business_http_failures"] = native_family_business_http
        summary["native_family_sql_dedicated_api_business_progress"] = native_family_business_progress
        summary["fenced_native_family_return_phases"] = native_family_return_phases
        summary["fenced_native_family_return_plan_failure"] = native_family_plan_failure
elif families:
    summary["settled_family_stage_verified_and_replayed"] = family_stage_witnesses == 1
    summary["settled_family_lineage_phases"] = family_lineage_phases
elif forward:
    summary["settled_family_refused_without_writes"] = family_witnesses == 1
Path(report).write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
print(json.dumps(summary))
sys.exit(0 if verified else 1)
PY
phase=complete
