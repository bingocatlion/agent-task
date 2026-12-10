#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set -euo pipefail

binary=$1
fixture_dsn=$2
graph_dir=$3
key_file=$4
here=$(cd "$(dirname "$0")" && pwd)
role_sql="$here/../../mantis/deploy/postgres/roles.sql"
owner_role=mantis_schema_owner
runtime_role=mantis_runtime
backup_role=mantis_backup

db_url() {
  node -e '
    const [source, database, role] = process.argv.slice(1);
    const url = new URL(source);
    if (url.hostname !== "127.0.0.1" || url.pathname !== "/postgres" ||
        url.username !== "mantis_fixture" || url.password || url.searchParams.get("sslmode") !== "verify-full")
      throw new Error("Role verification requires the local PostgreSQL TLS fixture");
    url.pathname = "/" + database;
    url.username = role;
    process.stdout.write(url.href);
  ' "$fixture_dsn" "$1" "$2"
}

sql() {
  local dsn=$1
  shift
  psql "${dsn%&pool_max_conns=4}" -X -qAt -v ON_ERROR_STOP=1 "$@"
}

admin_runtime=$(db_url mantis_test_runtime mantis_fixture)
ddl_runtime=$(db_url mantis_test_runtime "$owner_role")
runtime=$(db_url mantis_test_runtime "$runtime_role")
backup=$(db_url mantis_test_runtime "$backup_role")
ddl_restore=$(db_url mantis_test_restore "$owner_role")
runtime_restore=$(db_url mantis_test_restore "$runtime_role")
sql "$fixture_dsn" <<'SQL'
CREATE ROLE mantis_schema_owner LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
CREATE ROLE mantis_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
CREATE ROLE mantis_backup LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
SQL

apply_policy() {
  sql "$1" -v runtime_role="$runtime_role" -v backup_role="$backup_role" -f "$role_sql" >/dev/null
}

provision_database() {
  local database=$1
  sql "$fixture_dsn" -v database="$database" <<'SQL'
CREATE DATABASE :"database" OWNER mantis_schema_owner;
REVOKE ALL ON DATABASE :"database" FROM PUBLIC;
GRANT CONNECT ON DATABASE :"database" TO mantis_runtime, mantis_backup;
SQL
  sql "$(db_url "$database" "$owner_role")" -c 'REVOKE CREATE ON SCHEMA public FROM PUBLIC'
}

prepare_runtime_database() {
  local database=$1 ddl_dsn
  provision_database "$database"
  ddl_dsn=$(db_url "$database" "$owner_role")
  MANTIS_POSTGRES_DSN="$ddl_dsn" "$binary" init -driver postgres
  apply_policy "$ddl_dsn"
}

if [ -n "${MANTIS_CAPACITY_REPORT:-}" ]; then
  fixture_binary_sha=$(openssl dgst -sha256 -r "$binary" | cut -d ' ' -f 1)
  if [[ -n "${MANTIS_EXPECTED_BINARY_SHA256:-}" && "$MANTIS_EXPECTED_BINARY_SHA256" != "$fixture_binary_sha" ]]; then
    printf 'PostgreSQL capacity fixture does not use the expected Hub binary\n' >&2
    exit 1
  fi
  export MANTIS_EXPECTED_BINARY_SHA256="$fixture_binary_sha"
  capacity_pool_max=${MANTIS_CAPACITY_POSTGRES_POOL_MAX_CONNS:-16}
  if [[ ! "$capacity_pool_max" =~ ^[1-9][0-9]*$ ]]; then
    printf 'PostgreSQL capacity requires a positive integer pool size\n' >&2
    exit 2
  fi
  prepare_runtime_database mantis_test_capacity
  capacity_dsn=$(db_url mantis_test_capacity "$runtime_role")
  durability=$(sql "$capacity_dsn" -c "SELECT current_setting('synchronous_commit')")
  test "$durability" = on
  test "$(sql "$capacity_dsn" -c 'SELECT current_user, ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid()')" = "$runtime_role|t"
  capacity_dsn="${capacity_dsn%&pool_max_conns=4}&pool_max_conns=$capacity_pool_max"
  peer_dsn=''
  if [ -n "${MANTIS_CAPACITY_POSTGRES_BIND:-}" ]; then
    peer_password=$(openssl rand -hex 32)
    MANTIS_CAPACITY_PEER_PASSWORD="$peer_password" sql "$fixture_dsn" <<'SQL'
\getenv peer_password MANTIS_CAPACITY_PEER_PASSWORD
SET password_encryption = 'scram-sha-256';
ALTER ROLE mantis_runtime PASSWORD :'peer_password';
SQL
    peer_dsn=$(MANTIS_CAPACITY_PEER_PASSWORD="$peer_password" MANTIS_CAPACITY_SOURCE_DSN="$capacity_dsn" node - <<'JS'
const url = new URL(process.env.MANTIS_CAPACITY_SOURCE_DSN);
url.hostname = process.env.MANTIS_CAPACITY_POSTGRES_BIND;
url.password = process.env.MANTIS_CAPACITY_PEER_PASSWORD;
process.stdout.write(url.href);
JS
)
  fi
  MANTIS_CAPACITY_POSTGRES_DSN="$capacity_dsn" MANTIS_CAPACITY_PEER_DSN="$peer_dsn" MANTIS_POSTGRES_SCHEMA_MODE=audit \
    MANTIS_CAPACITY_POSTGRES_SYNCHRONOUS_COMMIT="$durability" \
    node "$here/hub-capacity.mjs" "$binary" "${MANTIS_CAPACITY_WEB_DIR:-$here/../../mantis/web/dist}" "$MANTIS_CAPACITY_REPORT"
  if [ -n "${MANTIS_CAPACITY_DOCKER_PEER:-}" ]; then
    capacity_flags=(--postgres-docker)
    if [[ ${MANTIS_CAPACITY_DOCKER_DB_DELAY_MS:-0} =~ ^[1-9][0-9]*$ ]]; then
      capacity_flags+=(--functional-only)
    fi
    bash "$here/../../scripts/verify-mantis-postgres-capacity.sh" "${capacity_flags[@]}" "$MANTIS_CAPACITY_REPORT"
  elif [ -n "${MANTIS_CAPACITY_FIRST_SSH_PEER:-}" ]; then
    bash "$here/../../scripts/verify-mantis-postgres-capacity.sh" --postgres-three-hosts "$MANTIS_CAPACITY_REPORT"
  elif [ -n "$peer_dsn" ]; then
    bash "$here/../../scripts/verify-mantis-postgres-capacity.sh" "$MANTIS_CAPACITY_REPORT"
  else
    bash "$here/../../scripts/verify-mantis-postgres-capacity.sh" --postgres-local "$MANTIS_CAPACITY_REPORT"
  fi
  exit
fi

provision_database mantis_test_runtime
provision_database mantis_test_restore
if [ -n "${MANTIS_POSTGRES_ROLE_PREVIOUS_BINARY:-}" ]; then
  MANTIS_POSTGRES_DSN="$ddl_runtime" "$MANTIS_POSTGRES_ROLE_PREVIOUS_BINARY" init -driver postgres
  apply_policy "$ddl_runtime"
fi
status() {
  MANTIS_POSTGRES_DSN="$runtime" "$binary" db-status -driver postgres
}
before=$(status)
if failure=$(MANTIS_POSTGRES_DSN="$runtime" MANTIS_POSTGRES_SCHEMA_MODE=audit \
  "$binary" serve -driver postgres -listen 127.0.0.1:0 -parent-stdin </dev/null 2>&1); then
  printf 'The audit-only Hub accepted a missing schema upgrade\n' >&2
  exit 1
fi
if [[ "$failure" != *'apply upgrades with mantis-hub init'* ]]; then
  printf 'Expected the audit-only Hub to reject the missing upgrade: %s\n' "$failure" >&2
  exit 1
fi
test "$(status)" = "$before"
MANTIS_POSTGRES_DSN="$ddl_runtime" "$binary" init -driver postgres
apply_policy "$ddl_runtime"
status | jq -e '
  .version == .target_version and (.history | length) == .version
  and all(.history[]; .instance_id != null)
' >/dev/null
test "$(sql "$ddl_runtime" -c "SELECT bool_and(applied_by IS NOT NULL) FROM mantis.schema_migrations")" = t
test "$(sql "$runtime" -c 'SELECT session_user, current_user, ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid()')" = "$runtime_role|$runtime_role|t"
test "$(sql "$runtime" -c "SELECT has_table_privilege('mantis.rule_catalog_receipts','INSERT'),
  has_table_privilege('mantis.rule_catalog_receipts','UPDATE'),has_table_privilege('mantis.rule_catalog_receipts','DELETE')")" = 't|f|f'
test "$(sql "$runtime" -c "SELECT has_table_privilege('mantis.legacy_rule_publish_receipts','INSERT'),
  has_table_privilege('mantis.legacy_rule_publish_receipts','UPDATE'),has_table_privilege('mantis.legacy_rule_publish_receipts','DELETE')")" = 't|f|f'

deny() {
  local dsn=$1 statement=$2 failure
  if failure=$(sql "$dsn" -v VERBOSITY=verbose -c "$statement" 2>&1); then
    printf 'Unexpected PostgreSQL role permission for %s\n' "$statement" >&2
    exit 1
  fi
  [[ "$failure" == *'42501:'* ]]
}

for statement in \
  "CREATE SCHEMA forbidden" \
  "CREATE TABLE mantis.forbidden (id int)" \
  "CREATE TABLE public.forbidden (id int)" \
  "CREATE TEMP TABLE forbidden (id int)" \
  "ALTER TABLE mantis.tasks ADD COLUMN forbidden int" \
  "TRUNCATE mantis.tasks" \
  "UPDATE mantis.schema_migrations SET filename=filename WHERE false" \
  "UPDATE mantis.cutover_target_stage SET return_seal=return_seal WHERE false" \
  "UPDATE mantis.scylla_task_credential_provenance SET token_id=token_id WHERE false" \
  "DELETE FROM mantis.scylla_task_credential_provenance WHERE false" \
  "DELETE FROM mantis.project_events WHERE false" \
  "DELETE FROM mantis.command_receipts WHERE false" \
  "UPDATE mantis.knowledge_retention_batches SET request_id=request_id WHERE false" \
  "SET ROLE $owner_role"; do
  deny "$runtime" "$statement"
done
test "$(sql "$backup" -c 'SELECT count(*) FROM mantis.schema_migrations')" -gt 0
deny "$backup" "INSERT INTO mantis.tenants(id) VALUES ('forbidden')"
deny "$backup" 'UPDATE mantis.tasks SET title=title WHERE false'
deny "$backup" 'DELETE FROM mantis.knowledge_retention_batches WHERE false'
deny "$backup" "SET ROLE $owner_role"
printf 'PostgreSQL verified separate schema owner, runtime and read-only backup roles over TLS.\n'

if [ "${MANTIS_VERIFY_REAL_RUNNER:-0}" = 1 ]; then
  prepare_runtime_database mantis_test_runner_e2e
  (
    cd "$here/../.."
    GIN_MODE=release MANTIS_HUB_BIN="$binary" MANTIS_POSTGRES_SCHEMA_MODE=audit \
      MANTIS_POSTGRES_RUNNER_E2E_DSN="$(db_url mantis_test_runner_e2e "$runtime_role")" \
      go test -p 1 -race -count=1 -timeout 2m -run '^TestMantisPostgresDispatch' -v ./internal/runner
  )
fi

MANTIS_POSTGRES_DSN="$runtime" MANTIS_POSTGRES_SCHEMA_MODE=audit \
  MANTIS_POSTGRES_FIXTURE_ADMIN_DSN="$admin_runtime" MANTIS_POSTGRES_BACKUP_TEST_DSN="$backup" \
  MANTIS_POSTGRES_RESTORE_TEST_DSN="$ddl_restore" MANTIS_POSTGRES_RESTORE_RUNTIME_TEST_DSN="$runtime_restore" \
  MANTIS_GRAPH_BLOB_DIR="$graph_dir" MANTIS_CONTENT_KEY_FILE="$key_file" \
  node "$here/postgres-runtime.mjs" "$binary"

prepare_runtime_database mantis_test_independent_tokens
MANTIS_POSTGRES_SCHEMA_MODE=audit \
  MANTIS_INDEPENDENT_CREDENTIALS_TEST_DSN="$(db_url mantis_test_independent_tokens "$runtime_role")" \
  MANTIS_INDEPENDENT_CREDENTIALS_FIXTURE_DSN="$(db_url mantis_test_independent_tokens mantis_fixture)" \
  node "$here/hub-independent-credentials.mjs" "$binary"
