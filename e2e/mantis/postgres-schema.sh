#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set -euo pipefail

repository=$(cd "$(dirname "$0")/../.." && pwd)
postgres_migrations=("$repository"/mantis/hub/storage/postgres/migrations/[0-9][0-9][0-9]_*.sql)
expected_pg_version=${#postgres_migrations[@]}
case "$#:${1:-}" in
  0:|1:--go-only|1:--cli-only|1:--notification-relay|1:--runner-notification|1:--runner-control|1:--runner-recovery|1:--execution-run-http|2:--hub-ui|2:--registration-ui|3:--mongodb-stage) ;;
  *)
    printf 'Usage: %s [--go-only | --cli-only | --notification-relay | --runner-notification | --runner-control | --runner-recovery | --execution-run-http | --hub-ui <web-dist> | --registration-ui <web-dist> | --mongodb-stage <mongod> <mantis-hub>]\n' "$0" >&2
    exit 2
    ;;
esac
for executable in go make initdb pg_ctl createdb psql pg_dump pg_restore openssl python3 jq node; do
  command -v "$executable" >/dev/null || { printf 'Missing dependency: %s\n' "$executable" >&2; exit 1; }
done
pg_as_postgres=false
if (( EUID == 0 )); then
  pg_as_postgres=true
fi
run_pg() {
  if [[ "$pg_as_postgres" == true ]]; then
    runuser -u postgres -- "$@"
  else
    "$@"
  fi
}
work=$(mktemp -d /tmp/mantis-pg-schema.XXXXXX)
cleanup() {
  if [ -n "${scylla_fixture:-}" ]; then
    docker compose -p "$scylla_fixture" -f "$repository/mantis/deploy/scylladb/compose.yml" --profile dev down --volumes --timeout 5 >/dev/null 2>&1 || true
  fi
  if run_pg pg_ctl -D "$work/data" status >/dev/null 2>&1; then
    run_pg pg_ctl -D "$work/data" -m fast -w stop >/dev/null
  fi
  rm -rf "$work"
}
trap cleanup EXIT

capacity_bind=${MANTIS_CAPACITY_POSTGRES_BIND:-}
capacity_peer_ip=${MANTIS_CAPACITY_POSTGRES_PEER_IP:-}
capacity_first_peer_ip=${MANTIS_CAPACITY_POSTGRES_FIRST_PEER_IP:-}
if [[ -n "${MANTIS_CAPACITY_FIRST_SSH_PEER:-}$capacity_first_peer_ip" ]]; then
  : "${MANTIS_CAPACITY_FIRST_SSH_PEER:?Three-host capacity requires the first SSH Hub}"
  : "${capacity_first_peer_ip:?Three-host capacity requires the first Hub private address}"
  : "${capacity_bind:?Three-host capacity requires a private database address}"
fi
if [ -n "$capacity_bind$capacity_peer_ip" ]; then
  : "${MANTIS_CAPACITY_REPORT:?Direct LAN binding requires a capacity report}"
  if [[ -z "${MANTIS_CAPACITY_DOCKER_PEER:-}" ]]; then
    : "${MANTIS_CAPACITY_SSH_PEER:?Direct LAN binding requires an authorized SSH peer}"
  fi
  python3 - "$capacity_bind" "$capacity_peer_ip" "$capacity_first_peer_ip" <<'PY'
import ipaddress
import sys
private = [ipaddress.IPv4Network(net) for net in ('10.0.0.0/8', '172.16.0.0/12', '192.168.0.0/16')]
addresses = [ipaddress.IPv4Address(value) for value in sys.argv[1:3] + ([sys.argv[3]] if sys.argv[3] else [])]
if len(set(addresses)) != len(addresses) or not any(all(address in net for address in addresses) for net in private):
    raise SystemExit('Capacity LAN fixture requires distinct RFC 1918 addresses in the same private range')
PY
fi

mkdir "$work/socket"
chmod 700 "$work/socket"
mkdir -m 700 "$work/graphs"
cat > "$work/tls.conf" <<CONF
[req]
distinguished_name = subject
x509_extensions = certificate
prompt = no

[subject]
CN = localhost

[certificate]
subjectAltName = DNS:localhost,IP:127.0.0.1${capacity_bind:+,IP:$capacity_bind}
CONF
openssl req -config "$work/tls.conf" -x509 -newkey rsa:2048 -sha256 -nodes \
  -keyout "$work/server.key" -out "$work/server.crt" -days 1 >"$work/tls.log" 2>&1
chmod 600 "$work/server.key"
if [[ "$pg_as_postgres" == true ]]; then
  chown postgres:postgres "$work" "$work/socket" "$work/server.key"
fi
run_pg initdb -D "$work/data" -U mantis_fixture --encoding=UTF8 --no-locale --auth=trust >"$work/init.log"
if [ -n "$capacity_bind" ]; then
  printf '\nhostssl mantis_test_capacity mantis_runtime %s/32 scram-sha-256\n' "$capacity_peer_ip" >> "$work/data/pg_hba.conf"
  if [ -n "$capacity_first_peer_ip" ]; then
    printf 'hostssl mantis_test_capacity mantis_runtime %s/32 scram-sha-256\n' "$capacity_first_peer_ip" >> "$work/data/pg_hba.conf"
  fi
fi
port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
cat >> "$work/data/postgresql.conf" <<CONF
port = $port
listen_addresses = '127.0.0.1${capacity_bind:+,$capacity_bind}'
unix_socket_directories = '$work/socket'
ssl = on
ssl_cert_file = '$work/server.crt'
ssl_key_file = '$work/server.key'
CONF
run_pg pg_ctl -D "$work/data" -l "$work/postgres.log" -w start >/dev/null

url() {
  printf 'postgresql://mantis_fixture@127.0.0.1:%s/%s?sslmode=verify-full&sslrootcert=%s/server.crt&pool_max_conns=4' "$port" "$1" "$work"
}
runner_tests=
runner_timeout=2m
case "${1:-}" in
  --runner-control)
    runner_tests='^TestMantis(HubDispatchBlocksAfterRunnerConfirmsCancellation|PostgresDispatch(RecoversCancellationAfterRestart|FencesResultAfterAgentRevocation|SealsCancellationBeforeCreation))$' ;;
  --runner-notification)
    runner_tests='^TestMantis(Hub|Postgres)DispatchSendsReviewNotice$' ;;
  --runner-recovery)
    runner_timeout=5m
    runner_tests='^TestMantis((Hub|Postgres)Dispatch(RecoversRunnerAfterLostReceipt|RecoversRunnerInSameRequestAfterGatewayError|BlocksAfterRunnerFailure)|HubDispatchRecordsLateRunnerResultAfterLeaseExpiry|HubAutomaticDispatchRecoversAfterRestart|PostgresDispatchAutomaticRecoversAcrossWorkers)$' ;;
esac
if [[ -n "$runner_tests" ]]; then
  database=mantis_test_runner_e2e
  createdb -h "$work/socket" -p "$port" -U mantis_fixture "$database"
  PGSSLMODE=verify-full PGSSLROOTCERT="$work/server.crt" psql -h 127.0.0.1 -p "$port" -U mantis_fixture -d "$database" \
    -X -Atc "SELECT current_setting('server_version'), version FROM pg_stat_ssl WHERE pid=pg_backend_pid()"
  make -s -C "$repository" MANTIS_OUT="$work/bin" mantis-hub
  runner_args=(-v)
  if [[ -n "${MANTIS_RUNNER_COVERAGE_PROFILE:-}" ]]; then
    runner_args=(-json -covermode=atomic -coverpkg=agentflow/internal/... -coverprofile="$MANTIS_RUNNER_COVERAGE_PROFILE")
  fi
  GIN_MODE=release MANTIS_HUB_BIN="$work/bin/mantis-hub" MANTIS_POSTGRES_RUNNER_E2E_DSN="$(url "$database")" \
    go -C "$repository" test -p 1 -race -count=1 -timeout "$runner_timeout" "${runner_args[@]}" ./internal/runner -run "$runner_tests"
  exit
fi
if [[ "${1:-}" == --execution-run-http ]]; then
  for scenario in dispatch approval lease; do
    database="mantis_test_execution_$scenario"
    createdb -h "$work/socket" -p "$port" -U mantis_fixture "$database"
    tls=$(PGSSLMODE=verify-full PGSSLROOTCERT="$work/server.crt" psql -h 127.0.0.1 -p "$port" -U mantis_fixture -d "$database" \
      -X -Atc "SELECT current_setting('server_version'), version FROM pg_stat_ssl WHERE pid=pg_backend_pid()")
    printf 'execution_http_tls_%s=%s\n' "$scenario" "$tls"
  done
  dispatch_dsn=$(url mantis_test_execution_dispatch)
  approval_dsn=$(url mantis_test_execution_approval)
  lease_dsn=$(url mantis_test_execution_lease)
  execution_args=(-v)
  if [[ -n "${MANTIS_EXECUTION_HTTP_COVERAGE_PROFILE:-}" ]]; then
    execution_args=(-json -covermode=atomic -coverpkg=agentflow/internal/... -coverprofile="$MANTIS_EXECUTION_HTTP_COVERAGE_PROFILE")
  fi
  # OpenPostgresTest verifies an empty release fixture and accepts exactly the
  # two TLS query options. These tests do not use the Hub pool configuration.
  MANTIS_EXECUTION_TEST_POSTGRES_DISPATCH_DSN="${dispatch_dsn%&pool_max_conns=4}" \
    MANTIS_EXECUTION_TEST_POSTGRES_APPROVAL_DSN="${approval_dsn%&pool_max_conns=4}" \
    MANTIS_EXECUTION_TEST_POSTGRES_LEASE_DSN="${lease_dsn%&pool_max_conns=4}" \
    go -C "$repository" test -p 1 -race -count=1 -timeout 4m "${execution_args[@]}" ./internal/httpapi \
      -run '^(TestPostgresConcurrentPlatformDispatch|TestPostgresWorkbenchDecisionRejectsStaleAttempt|TestPostgresRunnerRejectsExpiredAndPriorLeaseWrites)$'
  exit
fi
if [[ "${1:-}" == --hub-ui || "${1:-}" == --registration-ui ]]; then
  if [ "$1" = --registration-ui ]; then
    database=mantis_test_registration_web
    dsn_key=MANTIS_REGISTRATION_POSTGRES_DSN
    scenario=hub-registration-ui.mjs
  else
    database=mantis_test_rules_ui
    dsn_key=MANTIS_RULE_UI_POSTGRES_DSN
    scenario=hub-realtime-ui.mjs
  fi
  createdb -h "$work/socket" -p "$port" -U mantis_fixture "$database"
  PGSSLMODE=verify-full PGSSLROOTCERT="$work/server.crt" psql -h 127.0.0.1 -p "$port" -U mantis_fixture -d "$database" \
    -X -Atc "SELECT current_setting('server_version'), version FROM pg_stat_ssl WHERE pid=pg_backend_pid()"
  make -s -C "$repository" MANTIS_OUT="$work/bin" mantis-hub
  env "$dsn_key=$(url "$database")" node "$repository/e2e/mantis/$scenario" "$work/bin/mantis-hub" "$2"
  exit
fi
if [ "${1:-}" = --notification-relay ]; then
  createdb -h "$work/socket" -p "$port" -U mantis_fixture mantis_test_notification_relay
  PGSSLMODE=verify-full PGSSLROOTCERT="$work/server.crt" psql -h 127.0.0.1 -p "$port" -U mantis_fixture -d mantis_test_notification_relay \
    -X -Atc "SELECT current_setting('server_version'), version FROM pg_stat_ssl WHERE pid=pg_backend_pid()"
  make -s -C "$repository" MANTIS_OUT="$work/bin" mantis-hub
  relay_args=(-v)
  relay_tests='^(TestHubNotificationRelay_|TestHubEventNotice_|TestHubReceipt)'
  if [[ -n "${MANTIS_HUB_RELAY_COVERAGE_PROFILE:-}" ]]; then
    relay_args=(-json -covermode=atomic -coverpkg=agentflow/internal/... -coverprofile="$MANTIS_HUB_RELAY_COVERAGE_PROFILE")
    relay_tests='^(TestHubNotificationRelay_RecoversFromReceiptLoss_AcrossRealHTTPServices|TestHubEventNotice_|TestHubReceipt)'
  fi
  MANTIS_TEST_HUB_BINARY="$work/bin/mantis-hub" MANTIS_TEST_HUB_RELAY_POSTGRES_DSN="$(url mantis_test_notification_relay)" \
    go -C "$repository" test -p 1 -race -count=1 "${relay_args[@]}" ./internal/httpapi ./internal/notification \
      -run "$relay_tests"
  exit
fi
if [ "${1:-}" = --mongodb-stage ]; then
  createdb -h "$work/socket" -p "$port" -U mantis_fixture mantis_test_mongo_stage
  createdb -h "$work/socket" -p "$port" -U mantis_fixture mantis_test_mongo_ready
  createdb -h "$work/socket" -p "$port" -U mantis_fixture mantis_test_mongo_competing
  createdb -h "$work/socket" -p "$port" -U mantis_fixture mantis_test_mongo_activated_copy
  createdb -h "$work/socket" -p "$port" -U mantis_fixture mantis_test_mongo_return_copy
  createdb -h "$work/socket" -p "$port" -U mantis_fixture mantis_test_mongo_clock_skew
  createdb -h "$work/socket" -p "$port" -U mantis_fixture mantis_test_mongo_return_seal
  createdb -h "$work/socket" -p "$port" -U mantis_fixture mantis_test_mongo_return_seal_copy
  MANTIS_MONGO_STAGE_POSTGRES_DSN="$(url mantis_test_mongo_stage)" \
    MANTIS_MONGO_READY_POSTGRES_DSN="$(url mantis_test_mongo_ready)" \
    MANTIS_MONGO_COMPETING_POSTGRES_DSN="$(url mantis_test_mongo_competing)" \
    MANTIS_MONGO_ACTIVATED_COPY_DSN="$(url mantis_test_mongo_activated_copy)" \
    MANTIS_MONGO_RETURN_COPY_DSN="$(url mantis_test_mongo_return_copy)" \
    MANTIS_MONGO_CLOCK_SKEW_DSN="$(url mantis_test_mongo_clock_skew)" \
    MANTIS_MONGO_RETURN_SEAL_DSN="$(url mantis_test_mongo_return_seal)" \
    MANTIS_MONGO_RETURN_SEAL_COPY_DSN="$(url mantis_test_mongo_return_seal_copy)" \
    node "$repository/e2e/mantis/mongodb-tls-fault.mjs" "$2" "$3"
  exit
fi
if [ "${MANTIS_SCYLLA_KNOWLEDGE_CUTOVER:-}" = only ]; then
  scylla_fixture="mantis-scylla-knowledge-$$"
  docker compose -p "$scylla_fixture" -f "$repository/mantis/deploy/scylladb/compose.yml" --profile dev up -d --wait --wait-timeout 100
  createdb -h "$work/socket" -p "$port" -U mantis_fixture mantis_test_scylla_knowledge
  MANTIS_SCYLLADB_TEST_LOOPBACK=1 MANTIS_POSTGRES_SCYLLA_KNOWLEDGE_TEST_DSN="$(url mantis_test_scylla_knowledge)" \
    go -C "$repository/mantis" test -race -tags=scylladb_integration,postgres_integration ./hub/storage/scylladb \
      -run '^TestLiveScyllaPostgresTransfersProtectedKnowledge$' -count=1 -v
  createdb -h "$work/socket" -p "$port" -U mantis_fixture mantis_test_scylla_plan
  MANTIS_SCYLLADB_TEST_LOOPBACK=1 MANTIS_POSTGRES_SCYLLA_PLAN_TEST_DSN="$(url mantis_test_scylla_plan)" \
    go -C "$repository/mantis" test -race -tags=scylladb_integration,postgres_integration ./hub/storage/scylladb \
      -run '^TestLiveScyllaPostgresTransfersPlanWorkspace$' -count=1 -v
  exit
fi
if [ -n "${MANTIS_CAPACITY_REPORT:-}" ]; then
  capacity_binary=${MANTIS_CAPACITY_PREBUILT_BINARY:-$work/bin/mantis-hub}
  if [ -n "${MANTIS_CAPACITY_PREBUILT_BINARY:-}" ]; then
    test -x "$capacity_binary"
  else
    make -s -C "$repository" MANTIS_OUT="$work/bin" mantis-hub
  fi
  bash "$repository/e2e/mantis/postgres-roles.sh" "$capacity_binary" "$(url postgres)" "" ""
  exit
fi
run_go_integration() (
  for database in mantis_test_contract mantis_test_cutover_receipts mantis_test_claim mantis_test_lease mantis_test_review mantis_test_runner mantis_test_authorization mantis_test_graph_retention mantis_test_note_cutover mantis_test_task_write mantis_test_expiry mantis_test_scylla_stage mantis_test_scylla_archive mantis_test_scylla_recovery mantis_test_scylla_provenance \
    mantis_test_forward_mongodb mantis_test_forward_scylladb mantis_test_mongo_return_receipts mantis_test_stage_mongodb mantis_test_stage_scylladb; do
    createdb -h "$work/socket" -p "$port" -U mantis_fixture "$database"
  done
  PGSSLMODE=verify-full PGSSLROOTCERT="$work/server.crt" psql -h 127.0.0.1 -p "$port" -U mantis_fixture -d mantis_test_contract \
    -X -Atc "SELECT current_setting('server_version'), ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid()"
  cd "$repository/mantis"
  MANTIS_POSTGRES_SCYLLA_STAGE_TEST_DSN="$(url mantis_test_scylla_stage)" \
    MANTIS_POSTGRES_TEST_DSN="$(url mantis_test_contract)" \
    MANTIS_POSTGRES_CLAIM_TEST_DSN="$(url mantis_test_claim)" \
    MANTIS_POSTGRES_LEASE_TEST_DSN="$(url mantis_test_lease)" \
    MANTIS_POSTGRES_REVIEW_TEST_DSN="$(url mantis_test_review)" \
    MANTIS_POSTGRES_TASK_WRITE_TEST_DSN="$(url mantis_test_task_write)" \
    MANTIS_POSTGRES_EXPIRY_TEST_DSN="$(url mantis_test_expiry)" \
    MANTIS_POSTGRES_RUNNER_TEST_DSN="$(url mantis_test_runner)" \
    MANTIS_POSTGRES_CUTOVER_RECEIPTS_TEST_DSN="$(url mantis_test_cutover_receipts)" \
    MANTIS_POSTGRES_FORWARD_MONGODB_TEST_DSN="$(url mantis_test_forward_mongodb)" \
    MANTIS_POSTGRES_FORWARD_SCYLLADB_TEST_DSN="$(url mantis_test_forward_scylladb)" \
    MANTIS_POSTGRES_MONGO_RETURN_RECEIPTS_TEST_DSN="$(url mantis_test_mongo_return_receipts)" \
    MANTIS_POSTGRES_STAGE_MONGODB_TEST_DSN="$(url mantis_test_stage_mongodb)" \
    MANTIS_POSTGRES_STAGE_SCYLLADB_TEST_DSN="$(url mantis_test_stage_scylladb)" \
    MANTIS_POSTGRES_GRAPH_RETENTION_TEST_DSN="$(url mantis_test_graph_retention)" \
    go test -race -tags=postgres_integration ./hub/storage/postgres -count=1 -v
  MANTIS_POSTGRES_SCYLLA_ARCHIVE_TEST_DSN="$(url mantis_test_scylla_archive)" \
    MANTIS_POSTGRES_SCYLLA_RECOVERY_TEST_DSN="$(url mantis_test_scylla_recovery)" \
    MANTIS_POSTGRES_SCYLLA_PROVENANCE_TEST_DSN="$(url mantis_test_scylla_provenance)" \
    go test -race -tags=postgres_integration ./hub/storage/scylladb -run '^TestScylla(RuntimeArchiveStagesInPostgres|RecoveryTicketsStageAndResumeInPostgres|CredentialProvenanceStagesAndRechecksRework)$' -count=1 -v
  MANTIS_POSTGRES_AUTHORIZATION_TEST_DSN="$(url mantis_test_authorization)" \
    MANTIS_POSTGRES_NOTE_CUTOVER_TEST_DSN="$(url mantis_test_note_cutover)" \
    go test -race -tags=postgres_integration ./hub -run '^TestPostgres(MCPDiscoveryRejects|Cutover_PreservesTaskWriteReceipts)' -count=1 -v
)

if [ "${1:-}" != --cli-only ]; then
  run_go_integration
fi
if [ "${1:-}" = --go-only ]; then
  printf 'PostgreSQL TLS Go integration checks passed.\n'
  exit 0
fi

createdb -h "$work/socket" -p "$port" -U mantis_fixture mantis_test_cli
export MANTIS_POSTGRES_DSN
MANTIS_POSTGRES_DSN=$(url mantis_test_cli)
make -s -C "$repository" MANTIS_OUT="$work/bin" MANTIS_DB_DRIVER=postgres mantis-db-status |
  jq -e --argjson version "$expected_pg_version" '.version == 0 and .target_version == $version'
"$work/bin/mantis-hub" init -driver postgres >"$work/instance-a.log" 2>&1 &
instance_a=$!
"$work/bin/mantis-hub" init -driver postgres >"$work/instance-b.log" 2>&1 &
instance_b=$!
startup_failed=0
wait "$instance_a" || startup_failed=1
wait "$instance_b" || startup_failed=1
if [ "$startup_failed" != 0 ]; then
  cat "$work/instance-a.log" "$work/instance-b.log" >&2
  exit 1
fi
make -s -C "$repository" MANTIS_OUT="$work/bin" MANTIS_DB_DRIVER=postgres mantis-db-upgrade
make -s -C "$repository" MANTIS_OUT="$work/bin" MANTIS_DB_DRIVER=postgres mantis-db-status |
  jq -e -c --argjson version "$expected_pg_version" '. as $status | select(.version == $version and (.history | length) == $version) |
    {version: $status.version, history: [$status.history[] | {filename, origin, state, sha256}]}'

cli_sql() {
  PGSSLMODE=verify-full PGSSLROOTCERT="$work/server.crt" \
    psql -h 127.0.0.1 -p "$port" -U mantis_fixture -d mantis_test_cli -X -At -v ON_ERROR_STOP=1 "$@"
}
ledger_fingerprint="SELECT md5(jsonb_agg(to_jsonb(m) ORDER BY version)::text) FROM mantis.schema_migrations m"
ledger_before=$(cli_sql -c "$ledger_fingerprint")
cli_sql <<'SQL' >/dev/null
ALTER TABLE mantis.cutover_task_receipts
  DROP CONSTRAINT cutover_task_receipts_kind_check,
  ADD CONSTRAINT cutover_task_receipts_kind_check CHECK (kind IN (
    'create-tasks','edit-task','reorder-task','dependency_added','dependency_removed','release-task',
    'add-task-note','save-checkpoint','heartbeat-task','unsupported-task'
  ));
SQL
for audit_mode in auto audit; do
  if MANTIS_OWNER_TOKEN="$(openssl rand -hex 32)" MANTIS_TENANT_ID=migration-fixture MANTIS_POSTGRES_SCHEMA_MODE="$audit_mode" \
    "$work/bin/mantis-hub" serve -driver postgres -listen 127.0.0.1:0 -parent-stdin </dev/null >"$work/catalog-$audit_mode.log" 2>&1; then
    printf 'The %s Hub accepted catalog drift with an unchanged PostgreSQL ledger\n' "$audit_mode" >&2
    exit 1
  fi
  case "$(cat "$work/catalog-$audit_mode.log")" in
    *'cutover heartbeat receipt constraint differs from the migration catalog'*) ;;
    *) cat "$work/catalog-$audit_mode.log" >&2; exit 1 ;;
  esac
done
test "$(cli_sql -c "$ledger_fingerprint")" = "$ledger_before"
cli_sql -f "$repository/mantis/hub/storage/postgres/migrations/041_cutover_heartbeat_receipts.sql" >/dev/null
"$work/bin/mantis-hub" db-status -driver postgres | jq -e --argjson version "$expected_pg_version" '.version == $version and (.history | length) == $version' >/dev/null
test "$(cli_sql -c "$ledger_fingerprint")" = "$ledger_before"
printf 'PostgreSQL auto and audit startup rejected a broadened SQL 041 receipt constraint without changing the ledger.\n'

cli_sql <<'SQL' >/dev/null
ALTER TABLE mantis.plan_import_conflicts
  DROP CONSTRAINT plan_conflict_ciphertext_excludes_plaintext,
  ADD CONSTRAINT plan_conflict_ciphertext_excludes_plaintext CHECK (true);
SQL
if "$work/bin/mantis-hub" db-status -driver postgres >"$work/conflict-catalog.log" 2>&1; then
  printf 'PostgreSQL audit accepted drift in SQL 051 conflict protection.\n' >&2
  exit 1
fi
grep -q 'OpenSpec conflict protection differs from the migration catalog' "$work/conflict-catalog.log"
cli_sql <<'SQL' >/dev/null
ALTER TABLE mantis.plan_import_conflicts
  DROP CONSTRAINT plan_conflict_ciphertext_excludes_plaintext,
  ADD CONSTRAINT plan_conflict_ciphertext_excludes_plaintext CHECK (message_ciphertext IS NULL OR message = '');
SQL
test "$(cli_sql -c "$ledger_fingerprint")" = "$ledger_before"
"$work/bin/mantis-hub" db-status -driver postgres | jq -e --argjson version "$expected_pg_version" '.version == $version and (.history | length) == $version' >/dev/null
printf 'PostgreSQL SQL 051 audit rejected drift in conflict protection without changing the ledger.\n'

cli_sql <<'SQL' >/dev/null
DO $$
DECLARE definition text;
BEGIN
    SELECT pg_get_constraintdef(oid) INTO STRICT definition FROM pg_constraint
    WHERE conrelid='mantis.cutover_target_stage'::regclass AND conname='cutover_mongo_source_coordinates';
    ALTER TABLE mantis.cutover_target_stage DROP CONSTRAINT cutover_mongo_source_coordinates;
    EXECUTE 'ALTER TABLE mantis.cutover_target_stage ADD CONSTRAINT cutover_mongo_source_coordinates '||
        replace(definition, 'return_epoch > ', 'return_epoch >= ');
END;
$$;
SQL
if "$work/bin/mantis-hub" db-status -driver postgres >"$work/mongo-return-catalog.log" 2>&1; then
  printf 'PostgreSQL audit accepted a non-increasing return epoch in SQL 052.\n' >&2
  exit 1
fi
grep -q 'MongoDB cutover source coordinates differ from the migration catalog' "$work/mongo-return-catalog.log"
cli_sql -f "$repository/mantis/hub/storage/postgres/migrations/053_mongo_return_seal.sql" >/dev/null
test "$(cli_sql -c "$ledger_fingerprint")" = "$ledger_before"
"$work/bin/mantis-hub" db-status -driver postgres | jq -e --argjson version "$expected_pg_version" '.version == $version and (.history | length) == $version' >/dev/null
printf 'PostgreSQL SQL 052 audit rejected a non-increasing return epoch without changing the ledger.\n'

if "$work/bin/mantis-hub" serve -driver postgres -db "$work/forbidden.sqlite" >"$work/serve.log" 2>&1; then
  printf 'The PostgreSQL runtime accepted a SQLite database path\n' >&2
  exit 1
fi
test ! -e "$work/forbidden.sqlite"
if [ "${MANTIS_VERIFY_REAL_RUNNER:-0}" = 1 ] && [ -n "${MANTIS_POSTGRES_LEGACY_BINARY:-}" ]; then
  createdb -h "$work/socket" -p "$port" -U mantis_fixture mantis_test_runner_e2e
  (
    cd "$repository"
    GIN_MODE=release MANTIS_HUB_BIN="$work/bin/mantis-hub" MANTIS_POSTGRES_RUNNER_E2E_DSN="$(url mantis_test_runner_e2e)" \
      go test -p 1 -race -count=1 -timeout 2m -run '^TestMantisPostgresDispatch' -v ./internal/runner
  )
fi
(umask 077; openssl rand -base64 32 | jq -R '{active:"fixture-v1", keys:{"fixture-v1":.}}' >"$work/content-keys.json")
if [ -n "${MANTIS_POSTGRES_LEGACY_BINARY:-}" ]; then
  for database in mantis_test_runtime mantis_test_restore; do
    createdb -h "$work/socket" -p "$port" -U mantis_fixture "$database"
  done
  MANTIS_GRAPH_BLOB_DIR="$work/graphs" MANTIS_CONTENT_KEY_FILE="$work/content-keys.json" MANTIS_POSTGRES_DSN="$(url mantis_test_runtime)" \
    MANTIS_POSTGRES_RESTORE_TEST_DSN="$(url mantis_test_restore)" \
    node "$repository/e2e/mantis/postgres-runtime.mjs" "$work/bin/mantis-hub"
else
  bash "$repository/e2e/mantis/postgres-roles.sh" "$work/bin/mantis-hub" "$(url postgres)" "$work/graphs" "$work/content-keys.json"
fi
createdb -h "$work/socket" -p "$port" -U mantis_fixture mantis_test_ingress
MANTIS_INGRESS_POSTGRES_DSN="$(url mantis_test_ingress)" \
  node "$repository/e2e/mantis/hub-ingress.mjs" "$work/bin/mantis-hub"
if [ -n "${MANTIS_POSTGRES_LEGACY_BINARY:-}" ]; then
  createdb -h "$work/socket" -p "$port" -U mantis_fixture mantis_test_independent_tokens
  MANTIS_INDEPENDENT_CREDENTIALS_TEST_DSN="$(url mantis_test_independent_tokens)" \
    node "$repository/e2e/mantis/hub-independent-credentials.mjs" "$work/bin/mantis-hub"
fi
file_checks=$(
  PGSSLMODE=verify-full PGSSLROOTCERT="$work/server.crt" \
    psql -h 127.0.0.1 -p "$port" -U mantis_fixture -d mantis_test_independent_tokens -X -At -v ON_ERROR_STOP=1 <<'SQL'
SELECT count(*)=9 AND bool_and(octet_length(body)>body_size)
  AND NOT bool_or(position(convert_to('Merged both.','UTF8') in body)>0)
FROM mantis.memory_entries WHERE project_id='workspace-files' AND scope='file';
SELECT count(*)=2 AND bool_and(resolved_version IS NOT NULL)
  AND NOT bool_or(position(convert_to('Workspace B.','UTF8') in incoming_body)>0)
  AND NOT bool_or(position(convert_to('Recovered text.','UTF8') in incoming_body)>0)
FROM mantis.memory_file_conflicts WHERE project_id='workspace-files';
SQL
)
test "$file_checks" = $'t\nt'
printf 'PostgreSQL SQL 023 verified 9 encrypted file revisions and 2 encrypted conflict candidates.\n'
if [ -n "${MANTIS_VERIFY_POSTGRES_WEB_DIR:-}" ]; then
  createdb -h "$work/socket" -p "$port" -U mantis_fixture mantis_test_registration_web
  MANTIS_REGISTRATION_POSTGRES_DSN="$(url mantis_test_registration_web)" \
    node "$repository/e2e/mantis/hub-registration-ui.mjs" "$work/bin/mantis-hub" "$MANTIS_VERIFY_POSTGRES_WEB_DIR"
fi
if [ -n "${MANTIS_VERIFY_POSTGRES_RULES_WEB_DIR:-}" ]; then
  createdb -h "$work/socket" -p "$port" -U mantis_fixture mantis_test_rules_ui
  MANTIS_RULE_UI_POSTGRES_DSN="$(url mantis_test_rules_ui)" \
    node "$repository/e2e/mantis/hub-realtime-ui.mjs" "$work/bin/mantis-hub" "$MANTIS_VERIFY_POSTGRES_RULES_WEB_DIR" --rules-only
fi
createdb -h "$work/socket" -p "$port" -U mantis_fixture mantis_test_cutover
export MANTIS_CUTOVER_POSTGRES_DSN
MANTIS_CUTOVER_POSTGRES_DSN="$(url mantis_test_cutover)"
export MANTIS_CUTOVER_REPLAY_FIXTURE="$work/cutover-replay.json"
node "$repository/e2e/mantis/postgres-cutover.mjs" "$work/bin/mantis-hub"
(
  cd "$repository/mantis"
  export MANTIS_CUTOVER_HUB_BIN="$work/bin/mantis-hub"
  go test -race -tags=postgres_integration ./hub -run '^TestPostgresCutoverReplaysOriginalCommands$' -count=1 -v
)
if [ "${1:-}" = --cli-only ]; then
  printf 'PostgreSQL TLS migration, CLI storage and post-cutover replay checks passed.\n'
else
  printf 'PostgreSQL schema and migration checks passed through both Go and the CLI.\n'
fi
