#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set +x
set -euo pipefail
umask 077

scylla_smoke=0
cancelled_unclaimed=0
reverse_rows=''
report_history=0
combined_proof=''
workload_test=''
runner=''
if [[ ${1:-} == --cancelled-unclaimed ]]; then
  cancelled_unclaimed=1
  shift
elif [[ ${1:-} == --checkpoint-rework ]]; then
  reverse_rows=checkpoint-rework
  shift
elif [[ ${1:-} == --reverse-rows ]]; then
  case ${2:-} in
    settled|unsettled|wrong-index|changed-prior-task|shell-chain) reverse_rows=$2 ;;
    *) echo 'Choose settled, unsettled, wrong-index, changed-prior-task or shell-chain for --reverse-rows.' >&2; exit 2 ;;
  esac
  shift 2
elif [[ ${1:-} == --report-history ]]; then
  report_history=1
  shift
elif [[ ${1:-} == --report-history-v2 ]]; then
  report_history=2
  shift
elif [[ ${1:-} == --report-history-authorize ]]; then
  report_history=3
  shift
elif [[ ${1:-} == --report-history-combined ]]; then
  case ${2:-} in
    rollback|live-processes) combined_proof=$2 ;;
    *) echo 'Choose rollback or live-processes for --report-history-combined.' >&2; exit 2 ;;
  esac
  report_history=3
  shift 2
fi
if [[ $cancelled_unclaimed == 0 && -z $reverse_rows && $report_history == 0 && $# == 2 && $1 == --scylla-smoke && $2 == /* ]]; then
  scylla_smoke=1
  evidence=$2
elif [[ $# -ge 3 && $# -le 5 && ($# == 3 || $cancelled_unclaimed == 0 && -z $reverse_rows && $report_history == 0) && $1 == /* && $2 == /* && $3 == /* && -f $1 && -x $1 && -f $2 && -x $2 ]]; then
  execution=$1
  agentflow_test=$2
  evidence=$3
  if [[ $# -ge 4 ]]; then
    if [[ $4 != /* || ! -f $4 || ! -x $4 ]]; then
      echo 'The workload test binary must be an absolute, executable file.' >&2
      exit 2
    fi
    workload_test=$4
  fi
  if [[ $# == 5 ]]; then
    if [[ $5 != /* || ! -f $5 || ! -x $5 ]]; then
      echo 'The Runner binary must be an absolute, executable file.' >&2
      exit 2
    fi
    runner=$5
  fi
else
  echo "Usage: $0 /absolute/mantis-execution /absolute/agentflow.test /absolute/evidence-directory [/absolute/workload.test [/absolute/mantis-runner]]" >&2
  echo "       $0 --scylla-smoke /absolute/evidence-directory" >&2
  echo "       $0 --checkpoint-rework /absolute/mantis-execution /absolute/agentflow.test /absolute/evidence-directory" >&2
  echo "       $0 --reverse-rows {settled|unsettled|wrong-index|changed-prior-task|shell-chain} /absolute/mantis-execution /absolute/agentflow.test /absolute/evidence-directory" >&2
  echo "       $0 --cancelled-unclaimed /absolute/mantis-execution /absolute/agentflow.test /absolute/evidence-directory" >&2
  echo "       $0 --report-history /absolute/mantis-execution /absolute/agentflow.test /absolute/evidence-directory" >&2
  echo "       $0 --report-history-v2 /absolute/mantis-execution /absolute/agentflow.test /absolute/evidence-directory" >&2
  echo "       $0 --report-history-authorize /absolute/mantis-execution /absolute/agentflow.test /absolute/evidence-directory" >&2
  echo "       $0 --report-history-combined {rollback|live-processes} /absolute/mantis-execution /absolute/agentflow.test /absolute/evidence-directory" >&2
  exit 2
fi
report_runner=${MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_REPORT_HISTORY_RUNNER_BINARY:-}
report_workload=${MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_REPORT_HISTORY_WORKLOAD_BINARY:-}
if [[ -n $report_workload && ( -z $report_runner || $report_workload != /* || ! -f $report_workload || ! -x $report_workload ) ]]; then
  echo 'The report recommission workload requires the report Runner and an absolute executable test binary.' >&2
  exit 2
fi
if [[ -n $report_runner && ($report_history != 3 || $report_runner != /* || ! -f $report_runner || ! -x $report_runner) ]]; then
  echo 'The report Runner requires report history authorization and an absolute executable binary.' >&2
  exit 2
fi
if [[ -n $combined_proof && -z $report_workload ]]; then
  echo 'Combined report history requires the recommission workload and Runner binaries.' >&2
  exit 2
fi

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
controller=$script_dir/scylladb-restore-socket-fixture.py
mysql_image=mysql@sha256:2873e8d2292fdea6a376f8abb7b09ec40f9b9a89ceb670c5a876402f74b0e61a
source_db=mantis_test_mysql_mongo_source
candidate_db=mantis_test_reverse_e2e_scylla
authority_db=mantis_test_reverse_e2e_family_archive
mkdir -p -- "$evidence"
entries=$(ls -Aq -- "$evidence")
if [[ -n $entries ]]; then
  echo 'The evidence directory must be empty.' >&2
  exit 2
fi

scratch=$(mktemp -d /tmp/mantis-scylla-restore-socket.XXXXXX)
scratch=$(cd -- "$scratch" && pwd -P)
chmod 700 "$scratch"
source_files=$scratch/mysql-source
candidate_files=$scratch/mysql-candidate
authority_files=$scratch/mysql-authority
label=mantis-scylla-v27-mysql-${scratch##*.}
source_id='' candidate_id='' authority_id='' network_id='' scylla_port='' test_status=125

cleanup() {
  local status=$? cleanup_status=0 id removed remaining output
  trap - EXIT
  trap '' INT TERM
  set +e
  {
    if [[ -n $scylla_port && -e $scratch/state.json ]]; then
      if "$controller" cleanup; then
        echo 'scylla_cleanup=0'
      else
        echo 'scylla_cleanup=1'
        cleanup_status=1
      fi
    fi
    for id in "$authority_id" "$candidate_id" "$source_id"; do
      [[ -n $id ]] || continue
      if [[ $id =~ ^[0-9a-f]{64}$ ]] &&
        [[ $(docker_local container inspect --format '{{.Id}} {{index .Config.Labels "mantis.test"}}' "$id") == "$id $label" ]] &&
        removed=$(docker_local container rm --force --volumes "$id") && [[ $removed == "$id" ]]; then
        printf 'removed_mysql_container=%s\n' "$id"
      else
        printf 'owned MySQL container cleanup failed for %s\n' "$id"
        cleanup_status=1
      fi
    done
    if [[ -n $network_id ]]; then
      if [[ $network_id =~ ^[0-9a-f]{64}$ ]] &&
        [[ $(docker_local network inspect --format '{{.Id}} {{index .Labels "mantis.test"}} {{len .Containers}}' "$network_id") == "$network_id $label 0" ]] &&
        docker_local network rm "$network_id" >/dev/null; then
        printf 'removed_mysql_network=%s\n' "$network_id"
      else
        echo 'owned MySQL network cleanup failed'
        cleanup_status=1
      fi
      if remaining=$(docker_local container ls --all --quiet --filter "label=mantis.test=$label") &&
        output=$(docker_local network ls --quiet --filter "label=mantis.test=$label") &&
        [[ -z $remaining && -z $output ]]; then
        printf 'owned_mysql_containers_remaining=0\nowned_mysql_networks_remaining=0\n'
      else
        cleanup_status=1
      fi
    fi
    printf 'test_exit=%s harness_exit=%s cleanup_exit=%s\n' "$test_status" "$status" "$cleanup_status"
  } > "$scratch/cleanup.raw" 2>&1

  python3 - "$scratch" "$evidence" <<'PY' || cleanup_status=1
from pathlib import Path
import re
import sys

scratch, evidence = map(Path, sys.argv[1:])
secrets = [path.read_text().strip() for path in scratch.rglob("*.password")]
for name in ("fixture", "test", "cleanup"):
    source = scratch / (name + ".raw")
    if not source.is_file():
        continue
    data = source.read_text(errors="replace")
    for secret in filter(None, secrets):
        data = data.replace(secret, "[REDACTED]")
    data = re.sub(r"(?<![0-9a-fA-F])[0-9a-fA-F]{48}(?![0-9a-fA-F])", "[REDACTED]", data)
    data = re.sub(r"(?<![A-Z2-7])[A-Z2-7]{26}(?![A-Z2-7])", "[REDACTED]", data)
    data = re.sub(r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----", "[REDACTED]", data, flags=re.S)
    with (evidence / (name + ".log")).open("x") as report:
        report.write(data)
PY
  for output in fixture test cleanup; do
    if [[ -f $evidence/$output.log ]]; then
      cat -- "$evidence/$output.log"
    fi
  done
  if (( cleanup_status == 0 )); then
    rm -rf -- "$scratch" || cleanup_status=1
  else
    printf 'Retained private fixture scratch for cleanup at %s\n' "$scratch" >&2
  fi
  if (( status != 0 )); then exit "$status"; fi
  exit "$cleanup_status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Match the Scylla fixture controller's daemon and ignore ambient Docker contexts.
docker_local() {
  env -u DOCKER_CONTEXT -u DOCKER_HOST -u DOCKER_TLS -u DOCKER_TLS_VERIFY -u DOCKER_CERT_PATH -u DOCKER_API_VERSION \
    "$docker_cli" --config "$scratch/docker-config" --host "unix://$docker_socket" "$@"
}

mysql_query() {
  docker_local container exec --user 0:0 "$1" mysql --defaults-file=/run/mantis-mysql/client.cnf \
    --protocol=tcp --host=127.0.0.1 --user=root --database="$2" --batch --skip-column-names --execute="$3"
}

create_mysql() {
  local kind=$1 files=$2 root_host=$3
  shift 3
  docker_local container create --pull never --platform linux/arm64 --name "$label-$kind" \
    --label "mantis.test=$label" --network "$network_id" --restart no --ipc private \
    --security-opt no-new-privileges --log-opt max-size=5m --log-opt max-file=1 --memory=900m \
    --tmpfs /var/lib/mysql:rw,size=512m,mode=1777 \
    --tmpfs /run/mantis-mysql:rw,nosuid,nodev,noexec,size=4m,mode=0755 \
    --publish 127.0.0.1::3306 \
    --mount "type=bind,source=$files,target=/run/mantis-input,readonly" \
    --env MYSQL_ROOT_PASSWORD_FILE=/run/mantis-mysql/root.password --env "MYSQL_ROOT_HOST=$root_host" \
    --entrypoint /bin/bash "$mysql_image" -euc '
      umask 077
      install -m 0600 -o mysql -g mysql /run/mantis-input/root.password /run/mantis-mysql/root.password
      install -m 0600 /run/mantis-input/client.cnf /run/mantis-mysql/client.cnf
      install -m 0600 -o mysql -g mysql /run/mantis-input/init.sql /docker-entrypoint-initdb.d/01-fixture.sql
      if [[ -f /run/mantis-input/tls-ca.crt ]]; then
        for file in tls-ca.crt tls-node.crt tls-node.key; do
          install -m 0600 -o mysql -g mysql "/run/mantis-input/$file" "/run/mantis-mysql/$file"
        done
        set -- "$@" --ssl-ca=/run/mantis-mysql/tls-ca.crt --ssl-cert=/run/mantis-mysql/tls-node.crt --ssl-key=/run/mantis-mysql/tls-node.key
      fi
      exec docker-entrypoint.sh "$@"
    ' bash mysqld --innodb-buffer-pool-size=64M --performance-schema=ON --max-connections=40 "$@"
}

wait_mysql() {
  local id=$1 database=$2 check=$3 result attempt
  for (( attempt=0; attempt<90; attempt++ )); do
    if result=$(mysql_query "$id" "$database" "$check" 2> "$scratch/mysql-query.err"); then
      printf '%s\n' "$result"
      return 0
    fi
    if [[ $(docker_local container inspect --format '{{.State.Running}}' "$id") != true ]]; then break; fi
    sleep 1
  done
  cat -- "$scratch/mysql-query.err" >&2
  docker_local container logs --tail 60 "$id" >&2
  return 1
}

published_mysql_port() {
  local binding
  binding=$(docker_local container port "$1" 3306/tcp)
  [[ $binding =~ ^127\.0\.0\.1:([0-9]+)$ ]]
  printf '%s\n' "${BASH_REMATCH[1]}"
}

prepare_mysql() {
  docker_environment=$(python3 - <<'PY'
import os
from pathlib import Path
import pwd
import stat

uid = os.getuid()
home = Path(pwd.getpwuid(uid).pw_dir)
endpoints = (home / ".docker/run/docker.sock", home / ".docker/desktop/docker.sock", Path("/var/run/docker.sock"))
binary_paths = (home / ".docker/bin/docker", Path("/usr/local/bin/docker"), Path("/opt/homebrew/bin/docker"), Path("/usr/bin/docker"))
endpoint = next((path for path in endpoints if path.exists() and stat.S_ISSOCK(path.lstat().st_mode)), None)
binary = next((path for path in binary_paths if path.is_file() and os.access(path, os.X_OK)), None)
if not endpoint or endpoint.stat().st_uid not in (0, uid) or not binary:
    raise SystemExit("A local Docker Unix socket and CLI are required.")
print(f"{binary}\t{endpoint}")
PY
  )
  IFS=$'\t' read -r docker_cli docker_socket <<< "$docker_environment"
  image_info=$(docker_local image inspect --format '{{.Os}}/{{.Architecture}} {{.Id}}' "$mysql_image")
  [[ $image_info =~ ^linux/arm64\ sha256:[0-9a-f]{64}$ ]]
  printf 'mysql_image=%s (%s)\n' "$mysql_image" "$image_info"
  mkdir -- "$source_files" "$candidate_files" "$scratch/test-tmp"
  openssl rand -hex 24 > "$source_files/root.password"
  openssl rand -hex 24 > "$candidate_files/root.password"
  for role in mysql-admin mysql-reader; do
    openssl rand -hex 24 > "$scratch/$role.password"
  done
  for files in "$source_files" "$candidate_files"; do
    printf '[client]\npassword=%s\n' "$(cat -- "$files/root.password")" > "$files/client.cnf"
  done
  cat > "$source_files/init.sql" <<SQL
CREATE DATABASE $source_db;
CREATE USER 'fixture'@'%' IDENTIFIED BY '$(cat -- "$scratch/mysql-admin.password")';
CREATE USER 'fixture_reader'@'%' IDENTIFIED BY '$(cat -- "$scratch/mysql-reader.password")';
GRANT ALL ON $source_db.* TO 'fixture'@'%';
GRANT SYSTEM_VARIABLES_ADMIN, PERSIST_RO_VARIABLES_ADMIN ON *.* TO 'fixture'@'%';
GRANT SELECT ON performance_schema.persisted_variables TO 'fixture'@'%';
GRANT SELECT ON $source_db.* TO 'fixture_reader'@'%';
GRANT SELECT ON performance_schema.replication_applier_status TO 'fixture_reader'@'%';
GRANT SELECT ON performance_schema.persisted_variables TO 'fixture_reader'@'%';
GRANT SELECT ON performance_schema.replication_connection_configuration TO 'fixture_reader'@'%';
GRANT SHOW DATABASES, FLUSH_TABLES ON *.* TO 'fixture_reader'@'%';
SQL
  printf 'CREATE DATABASE %s;\n' "$candidate_db" > "$candidate_files/init.sql"
  if [[ -n ${MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_RUNTIME_RUNNER_BINARY:-} ]]; then
    cp -- "$scratch/tls/ca.crt" "$candidate_files/tls-ca.crt"
    cp -- "$scratch/tls/node.crt" "$candidate_files/tls-node.crt"
    cp -- "$scratch/tls/node.key" "$candidate_files/tls-node.key"
  fi
  if [[ -n $combined_proof ]]; then
    mkdir -- "$authority_files"
    openssl rand -hex 24 > "$authority_files/root.password"
    printf '[client]\npassword=%s\n' "$(cat -- "$authority_files/root.password")" > "$authority_files/client.cnf"
    printf 'CREATE DATABASE %s;\n' "$authority_db" > "$authority_files/init.sql"
    cp -- "$scratch/tls/ca.crt" "$authority_files/tls-ca.crt"
    cp -- "$scratch/tls/node.crt" "$authority_files/tls-node.crt"
    cp -- "$scratch/tls/node.key" "$authority_files/tls-node.key"
  fi
}

prepare_scylla() {
  mkdir -- "$scratch/tls"
  for role in scylla-admin scylla-stage scylla-verify; do
    openssl rand -hex 24 > "$scratch/$role.password"
  done
  cat > "$scratch/tls/ca.cnf" <<'CONF'
[req]
distinguished_name = distinguished_name
x509_extensions = ca_extensions
[distinguished_name]
[ca_extensions]
basicConstraints = critical, CA:TRUE
keyUsage = critical, keyCertSign, cRLSign
CONF
  cat > "$scratch/tls/node.ext" <<'CONF'
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = DNS:localhost,IP:127.0.0.1
CONF
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 2 -subj '/CN=Mantis disposable restore CA' \
    -config "$scratch/tls/ca.cnf" -keyout "$scratch/tls/ca.key" -out "$scratch/tls/ca.crt"
  openssl req -new -newkey rsa:2048 -nodes -sha256 -subj '/CN=localhost' \
    -keyout "$scratch/tls/node.key" -out "$scratch/tls/node.csr"
  openssl x509 -req -sha256 -days 2 -set_serial "0x$(openssl rand -hex 16)" \
    -in "$scratch/tls/node.csr" -CA "$scratch/tls/ca.crt" -CAkey "$scratch/tls/ca.key" \
    -extfile "$scratch/tls/node.ext" -out "$scratch/tls/node.crt"
  rm -- "$scratch/tls/ca.key" "$scratch/tls/ca.cnf" "$scratch/tls/node.csr" "$scratch/tls/node.ext"
  chmod 600 "$scratch/tls/ca.crt" "$scratch/tls/node.crt" "$scratch/tls/node.key"
  openssl verify -CAfile "$scratch/tls/ca.crt" "$scratch/tls/node.crt"
  openssl x509 -in "$scratch/tls/node.crt" -noout -sha256 -fingerprint
  certificate_san=$(openssl x509 -in "$scratch/tls/node.crt" -noout -text | awk '/Subject Alternative Name/ { getline; print }')
  [[ $certificate_san == *DNS:localhost* && $certificate_san == *'IP Address:127.0.0.1'* ]]
  printf 'certificate_san=%s\n' "$certificate_san"
}

start_mysql() {
  network_id=$(docker_local network create --driver bridge --label "mantis.test=$label" "$label-edge")
  source_id=$(create_mysql original "$source_files" 127.0.0.1)
  candidate_id=$(create_mysql candidate "$candidate_files" % --event-scheduler=OFF --innodb-flush-log-at-trx-commit=1 --sync-binlog=1)
  [[ $source_id != "$candidate_id" && $source_id =~ ^[0-9a-f]{64}$ && $candidate_id =~ ^[0-9a-f]{64}$ ]]
  docker_local container start "$source_id" "$candidate_id"
  source_port=$(published_mysql_port "$source_id")
  candidate_port=$(published_mysql_port "$candidate_id")
  source_ready=$(wait_mysql "$source_id" "$source_db" 'SELECT VERSION(), @@GLOBAL.server_uuid, @@GLOBAL.read_only, @@GLOBAL.super_read_only, (SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE()), (SELECT COUNT(*) FROM mysql.user WHERE User="fixture_reader")')
  candidate_ready=$(wait_mysql "$candidate_id" "$candidate_db" 'SELECT VERSION(), @@GLOBAL.server_uuid, @@GLOBAL.event_scheduler, @@GLOBAL.innodb_flush_log_at_trx_commit, @@GLOBAL.sync_binlog, (SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE())')
  IFS=$'\t' read -r source_version source_uuid source_readonly source_super source_tables reader_count <<< "$source_ready"
  IFS=$'\t' read -r candidate_version candidate_uuid event_scheduler flush_log sync_binlog candidate_tables <<< "$candidate_ready"
  [[ $source_version == 8.4.13 && $candidate_version == 8.4.13 && -n $source_uuid && -n $candidate_uuid &&
     $source_uuid != "$candidate_uuid" && $source_port != "$candidate_port" &&
     $source_readonly == 0 && $source_super == 0 && $source_tables == 0 && $reader_count == 1 &&
     $event_scheduler == OFF && $flush_log == 1 && $sync_binlog == 1 && $candidate_tables == 0 ]]
  printf 'mysql_original=%s uuid=%s loopback_port=%s\n' "$source_id" "$source_uuid" "$source_port"
  printf 'mysql_candidate=%s uuid=%s loopback_port=%s\n' "$candidate_id" "$candidate_uuid" "$candidate_port"
  if [[ -n $combined_proof ]]; then
    authority_id=$(create_mysql authority "$authority_files" % --event-scheduler=OFF --innodb-flush-log-at-trx-commit=1 --sync-binlog=1)
    [[ $authority_id =~ ^[0-9a-f]{64}$ && $authority_id != "$source_id" && $authority_id != "$candidate_id" ]]
    docker_local container start "$authority_id"
    authority_port=$(published_mysql_port "$authority_id")
    authority_ready=$(wait_mysql "$authority_id" "$authority_db" 'SELECT VERSION(), @@GLOBAL.server_uuid, @@GLOBAL.event_scheduler, (SELECT COUNT(*) FROM performance_schema.session_status WHERE VARIABLE_NAME="Ssl_cipher" AND VARIABLE_VALUE<>""), (SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE())')
    IFS=$'\t' read -r authority_version authority_uuid authority_scheduler authority_tls authority_tables <<< "$authority_ready"
    [[ $authority_version == 8.4.13 && -n $authority_uuid && $authority_uuid != "$source_uuid" && $authority_uuid != "$candidate_uuid" &&
       $authority_scheduler == OFF && $authority_tls == 1 && $authority_tables == 0 &&
       $authority_port != "$source_port" && $authority_port != "$candidate_port" ]]
    printf 'mysql_family_authority=%s uuid=%s loopback_port=%s\n' "$authority_id" "$authority_uuid" "$authority_port"
  fi
}

{
  prepare_scylla
  if (( ! scylla_smoke )); then
    prepare_mysql
    start_mysql
  fi

  # Keep the Scylla port stable across isolation modes and distinct from any MySQL ports.
  scylla_port=$(python3 - <<'PY'
import socket

with socket.socket() as server:
    server.bind(("127.0.0.1", 0))
    print(server.getsockname()[1])
PY
  )
  if (( ! scylla_smoke )); then
    [[ $scylla_port != "$source_port" && $scylla_port != "$candidate_port" ]]
    [[ -z $combined_proof || $scylla_port != "$authority_port" ]]
  fi
  printf 'scylla_loopback_port=%s\n' "$scylla_port"
  export MANTIS_EXECUTION_TEST_RESTORE_CONTROLLER_SCRATCH="$scratch"
  export MANTIS_EXECUTION_TEST_RESTORE_CONTROLLER_PORT="$scylla_port"
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_HOST=127.0.0.1
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_PORT="$scylla_port"
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_DATACENTER=datacenter1
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_SERVER_NAME=localhost
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_CA_FILE="$scratch/tls/ca.crt"
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_KEYSPACE=mantis_test_mysql_scylla_stage
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_ADMIN_USERNAME=cassandra
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_STAGE_USERNAME=fixture_stage
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_VERIFY_USERNAME=fixture_verify
  MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_ADMIN_PASSWORD=$(cat -- "$scratch/scylla-admin.password")
  MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_STAGE_PASSWORD=$(cat -- "$scratch/scylla-stage.password")
  MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_VERIFY_PASSWORD=$(cat -- "$scratch/scylla-verify.password")
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_ADMIN_PASSWORD
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_STAGE_PASSWORD
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_VERIFY_PASSWORD
  "$controller" bootstrap
  [[ -s $scratch/state.json ]]
} > "$scratch/fixture.raw" 2>&1

if (( scylla_smoke )); then
  # The EXIT trap runs owned cleanup and propagates any failure.
  test_status=0
  exit 0
fi

unset MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_MAKE_ROOT
export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_CLI="$execution"
if (( cancelled_unclaimed )); then
  test_name=TestMySQLScyllaProjectReverseCancelledUnclaimed
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_REVERSE_CANCELLED_UNCLAIMED=1
elif [[ -n $reverse_rows ]]; then
  test_name=TestMySQLScyllaProjectReverseRows
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_REVERSE_ROWS="$reverse_rows"
  if [[ $reverse_rows == checkpoint-rework && ${MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_RUNTIME_RESTORE_COMMIT:-} == 1 ]]; then
    export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_RESTORE_CONTROL="$controller"
  fi
elif (( report_history )); then
  if (( report_history >= 2 )); then
    test_name=TestMySQLScyllaIssueDispatchReportHistory
    report_history_marker='SCYLLA_REPORT_HISTORY_V2 verified source-free report history and exact original Issue dispatch ledger'
    export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_REPORT_HISTORY_V2=1
    if (( report_history == 3 )); then
      report_history_marker='SCYLLA_REPORT_HANDOFF_AUTHORIZATION verified one terminal decision, rejected stale or wrong authority, and wrote the first same-project Runner task'
      export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_REPORT_HISTORY_AUTHORIZE=1
      if [[ -n $report_runner ]]; then
        export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_POST_WRITE_AUDIT=1
        export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_RESTORE_CONTROL="$controller"
        if [[ -n $report_workload ]]; then
          export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_RESTORE_RECOMMISSION=1
          export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_RESTORE_WORKER_ACTIVATION=1
          export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_RECOMMISSION_WORKLOAD_BINARY="$report_workload"
          export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_RECOMMISSION_RUNNER_BINARY="$report_runner"
          export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_CUTOVER_AUTHORITY=1
        fi
      fi
    fi
  else
    test_name=TestMySQLScyllaProjectMigrationOffline
    report_history_marker='SCYLLA_REPORT_HISTORY verified original Issue, MR repository anchor and Insight rows'
    export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_REPORT_HISTORY=1
  fi
  MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_MAKE_ROOT=$(cd -- "$script_dir/../.." && pwd -P)
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_MAKE_ROOT
else
  test_name=TestMySQLScyllaReverseNativeIssueDispatch
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_REVERSE_NATIVE_ISSUE_DISPATCH=1
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_REVERSE_NATIVE_ISSUE_RETURN=authorize
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_POST_WRITE_AUDIT=1
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_RESTORE_CONTROL="$controller"
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_RESTORE_RECOMMISSION=1
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_RESTORE_WORKER_ACTIVATION=1
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_RECOMMISSION_WORKLOAD_BINARY="$workload_test"
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_RECOMMISSION_RUNNER_BINARY="$runner"
  if [[ -n $runner ]]; then export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_CUTOVER_AUTHORITY=1; fi
fi
export TMPDIR="$scratch/test-tmp"
MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_SOURCE_ADMIN_DSN="fixture:$(cat -- "$scratch/mysql-admin.password")@tcp(127.0.0.1:$source_port)/$source_db?parseTime=true"
MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_SOURCE_READER_DSN="fixture_reader:$(cat -- "$scratch/mysql-reader.password")@tcp(127.0.0.1:$source_port)/$source_db?parseTime=true"
MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_REVERSE_CANDIDATE_DSN="root:$(cat -- "$candidate_files/root.password")@tcp(127.0.0.1:$candidate_port)/$candidate_db?parseTime=true"
export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_SOURCE_ADMIN_DSN
export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_SOURCE_READER_DSN
export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_REVERSE_CANDIDATE_DSN
if [[ -n $combined_proof ]]; then
  MANTIS_EXECUTION_TEST_SCYLLA_FAMILY_ARCHIVE_MYSQL_DSN="root:$(cat -- "$authority_files/root.password")@tcp(127.0.0.1:$authority_port)/$authority_db?parseTime=true"
  export MANTIS_EXECUTION_TEST_SCYLLA_FAMILY_ARCHIVE_MYSQL_DSN
  export MANTIS_EXECUTION_TEST_SCYLLA_COMBINED_RUNTIME_SESSION_CA="$authority_files/tls-ca.crt"
  export MANTIS_EXECUTION_TEST_SCYLLA_COMBINED_MATERIALIZATION=1
  export MANTIS_EXECUTION_TEST_SCYLLA_DELETED_DISPATCH=1
  export MANTIS_EXECUTION_TEST_SCYLLA_RETENTION_PROOF=1
  export MANTIS_EXECUTION_TEST_SCYLLA_PRESERVE_PREDECESSOR=1
  export MANTIS_EXECUTION_TEST_SCYLLA_COMBINED_RUNTIME_PROCESSES=0
  if [[ $combined_proof == live-processes ]]; then export MANTIS_EXECUTION_TEST_SCYLLA_COMBINED_RUNTIME_PROCESSES=1; fi
fi
if [[ -n ${MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_RUNTIME_RUNNER_BINARY:-} ]]; then
  export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_RUNTIME_TLS_CA_FILE="$candidate_files/tls-ca.crt"
fi

cd -- "$script_dir/../../cmd/agentflow"
test_status=0
test_timeout=12m
if [[ $report_history == 3 && -n $report_runner ]]; then test_timeout=20m; fi
if [[ $combined_proof == live-processes ]]; then test_timeout=30m; fi
"$agentflow_test" -test.run "^$test_name\$" -test.count=1 -test.v -test.timeout="$test_timeout" > "$scratch/test.raw" 2>&1 || test_status=$?
if [[ $test_status != 0 ]]; then exit "$test_status"; fi
if (( report_history )); then
  if grep -Fq -- '--- SKIP:' "$scratch/test.raw" ||
     ! grep -Fq -- "--- PASS: $test_name (" "$scratch/test.raw" ||
     ! grep -Fq "$report_history_marker" "$scratch/test.raw"; then
    printf 'Missing verified ScyllaDB historical report archive or encountered a skipped test\n' >> "$scratch/test.raw"
    exit 1
  fi
  if [[ -n $report_workload ]] &&
     { ! grep -Fq 'SCYLLA_REPORT_RETURN_RECOMMISSION verified restored history, authorized Worker restart and real Runner settlement' "$scratch/test.raw" ||
       ! grep -Fq 'RECOMMISSION_RUNNER_HTTP verified archived Runner session, task claims, output, cleanup and disconnect' "$scratch/test.raw" ||
       ! grep -Fq 'SCYLLA_REPORT_RETURN_RUNTIME verified original report Run, normal API approvals, native Runner and fenced restart' "$scratch/test.raw"; }; then
    printf 'Missing real ScyllaDB report recommission or Runner workload evidence\n' >> "$scratch/test.raw"
    exit 1
  fi
  if [[ -n $report_runner ]] &&
     { ! grep -Fq 'SCYLLA_REPORT_RUNNER_SETTLEMENT verified real Runner output, workspace cleanup, admission release and independent readback after Worker restart' "$scratch/test.raw" ||
       ! grep -Fq 'SCYLLA_REPORT_REVERSE_SEAL verified original report history, settled Runner results, deterministic reverse plan and the closed writer' "$scratch/test.raw" ||
       ! grep -Fq 'SCYLLA_REPORT_REVERSE_CANDIDATE verified isolated MySQL stage, exact original delivery SQL, source-free readback and the closed writer' "$scratch/test.raw" ||
       ! grep -Fq 'SCYLLA_REPORT_REVERSE_INSIGHT verified original and unused Insight sources, original usage and actor, revoked ingest authority and URL removal' "$scratch/test.raw" ||
       ! grep -Fq 'SCYLLA_REPORT_REVERSE_RECONCILIATION verified recovered Runner identities, exact terminal task events, source-free readback and the closed writer' "$scratch/test.raw" ||
       ! grep -Fq 'SCYLLA_REPORT_REVERSE_RETURN verified exclusive MySQL destination, retired ScyllaDB authority and native MySQL Worker activation' "$scratch/test.raw" ||
       ! grep -Fq 'SCYLLA_REPORT_RETURN_POST_WRITE verified a fenced project change and rejected drift in the original Insight observations' "$scratch/test.raw" ||
       ! grep -Fq 'SCYLLA_REPORT_RETURN_RESTORE verified the approved project change, immutable report history and independent replay' "$scratch/test.raw"; }; then
    printf 'Missing ScyllaDB report Runner settlement, reverse seal, MySQL stage or reconciliation evidence\n' >> "$scratch/test.raw"
    exit 1
  fi
  if [[ -n $combined_proof ]]; then
    case $combined_proof in
      rollback) combined_terminal='RECOMMISSION_CUTOVER_EXECUTION_PROTECTED_ROLLBACK verified original MySQL rows remain after removing newly materialized rows' ;;
      live-processes) combined_terminal='RECOMMISSION_CUTOVER_EXECUTION_RUNTIME_PROCESSES verified real API and Worker restart, original family, native Runner, approvals and new writes' ;;
    esac
    if ! grep -Fq 'RECOMMISSION_CUTOVER_EXECUTION_RETAINED_HISTORY verified frozen MySQL predecessor, merged rows, drift refusal and exact replay' "$scratch/test.raw" ||
       ! grep -Fq "$combined_terminal" "$scratch/test.raw"; then
      printf 'Missing verified combined execution history for %s\n' "$combined_proof" >> "$scratch/test.raw"
      exit 1
    fi
  fi
  exit 0
fi
if [[ $reverse_rows == checkpoint-rework ]]; then
  if grep -Fq -- '--- SKIP:' "$scratch/test.raw" ||
     ! grep -Fq -- "--- PASS: $test_name (" "$scratch/test.raw" ||
     ! grep -Fq 'CHECKPOINT_REWORK restored approved SQL 060 archive into an isolated workspace using the independent reader' "$scratch/test.raw" ||
     ! grep -Fq 'CHECKPOINT_REWORK verified SQL 060 attempt history, exact chunks, current pointer and offline fence' "$scratch/test.raw"; then
    printf 'Missing verified ScyllaDB checkpoint rework evidence or encountered a skipped test\n' >> "$scratch/test.raw"
    exit 1
  fi
  if [[ ${MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_RUNTIME_RESTORE_COMMIT:-} == 1 ]] &&
     ! grep -Fq 'SQL065 independently verified historical publication, original dispatch and artifact bytes with both runtime writers fenced' "$scratch/test.raw"; then
    printf 'Missing verified SQL 065 historical restore publication evidence\n' >> "$scratch/test.raw"
    exit 1
  fi
  exit 0
fi
if [[ -n $reverse_rows ]]; then
  if grep -Fq -- '--- SKIP:' "$scratch/test.raw" ||
     ! grep -Fxq -- "=== RUN   $test_name" "$scratch/test.raw" ||
     ! grep -Fq -- "--- PASS: $test_name (" "$scratch/test.raw"; then
    printf 'Missing verified reverse rows result for %s\n' "$reverse_rows" >> "$scratch/test.raw"
    exit 1
  fi
  printf 'REVERSE_ROWS verified scenario=%s\n' "$reverse_rows" >> "$scratch/test.raw"
  if [[ $reverse_rows == shell-chain ]] && ! grep -Fq 'SCYLLA_SHELL_CHAIN_REVERSE verified original Run' "$scratch/test.raw"; then
    echo 'Missing native Shell chain MySQL readback proof' >> "$scratch/test.raw"
    exit 1
  fi
  exit 0
fi
if (( cancelled_unclaimed )); then
  if ! grep -Fq -- "--- PASS: $test_name (" "$scratch/test.raw" ||
     ! grep -Fq 'REVERSE_CANCELLED_UNCLAIMED verified original cancellation and source-free MySQL candidate' "$scratch/test.raw" ||
     ! grep -Fq 'REVERSE_CANCELLED_UNCLAIMED verified SQL 055 history and guarded 056 Worker readback' "$scratch/test.raw" ||
     ! grep -Fq -- "--- PASS: $test_name/mysql_return_worker_process (" "$scratch/test.raw" ||
     ! grep -Fq -- "--- PASS: $test_name/mysql_return_repository (" "$scratch/test.raw"; then
    printf 'Missing verified ScyllaDB cancellation, SQL 055 history or guarded 056 Worker evidence\n' >> "$scratch/test.raw"
    exit 1
  fi
  exit 0
fi
phases=(catalog apply verify recommission-catalog recommission-authorize recommission-verify recommission-worker-check)
if [[ -n $workload_test ]]; then phases+=(recommission-stage-work recommission-seal-work); fi
if [[ -n $runner ]]; then phases+=(cutover-catalog cutover-authorize cutover-verify cutover-overgrant cutover-runtime); fi
for phase in "${phases[@]}"; do
  if ! grep -Fq "restore socket fixture $phase verified owned Docker resources" "$scratch/test.raw"; then
    printf 'Missing successful Scylla maintenance transition %s\n' "$phase" >> "$scratch/test.raw"
    exit 1
  fi
done
if [[ -n $runner ]] && ! grep -Fq 'RECOMMISSION_RUNNER_HTTP verified archived Runner session, task claims, output, cleanup and disconnect' "$scratch/test.raw"; then
  printf 'Missing verified Runner daemon transport evidence\n' >> "$scratch/test.raw"
  exit 1
fi
if [[ -n $runner ]] && ! grep -Fq 'RECOMMISSION_CUTOVER_PLAN verified a read-only plan, stable replay, live Worker refusal and exact authorization' "$scratch/test.raw"; then
  printf 'Missing read-only ordinary cutover planning evidence\n' >> "$scratch/test.raw"
  exit 1
fi
if [[ -n $runner ]] && ! grep -Fq 'RECOMMISSION_CUTOVER_AUTHORITY verified v29 installation, both MySQL fences and independent terminal replay' "$scratch/test.raw"; then
  printf 'Missing verified ordinary runtime cutover authority evidence\n' >> "$scratch/test.raw"
  exit 1
fi
if [[ -n $runner ]] && ! grep -Fq 'RECOMMISSION_CUTOVER_OVERGRANT verified API refusal before serving or heartbeat with excess v29 journal MODIFY' "$scratch/test.raw"; then
  printf 'Missing verified API overgrant refusal evidence\n' >> "$scratch/test.raw"
  exit 1
fi
if [[ -n $runner ]] && ! grep -Fq 'RECOMMISSION_CUTOVER_RUNTIME verified ordinary API and Worker, real Runner, approvals, durable restart and both MySQL fences' "$scratch/test.raw"; then
  printf 'Missing verified ordinary API and Worker run, approval and restart evidence\n' >> "$scratch/test.raw"
  exit 1
fi
subtests=(mysql_return_post_write_audit mysql_return_restore_project mysql_return_restore_project/worker_recommission_plan \
  mysql_return_restore_project/worker_recommission_plan/terminal_decision \
  mysql_return_restore_project/worker_recommission_plan/terminal_decision/worker_activation \
  mysql_return_restore_project/worker_recommission_plan/terminal_decision/worker_activation/worker_process)
if [[ -n $workload_test ]]; then
  subtests+=(mysql_return_restore_project/worker_recommission_plan/terminal_decision/worker_activation/worker_process/business_workload)
fi
if [[ -n $runner ]]; then
  cutover_subtest=mysql_return_restore_project/worker_recommission_plan/terminal_decision/worker_activation/worker_process/business_workload/cutover_authority
  subtests+=("$cutover_subtest" "$cutover_subtest/overgrant_refusal" "$cutover_subtest/ordinary_runtime")
fi
for subtest in "${subtests[@]}"; do
  if ! grep -Fq -- "--- PASS: $test_name/$subtest (" "$scratch/test.raw"; then
    printf 'Missing successful three-store subtest %s\n' "$subtest" >> "$scratch/test.raw"
    exit 1
  fi
done
