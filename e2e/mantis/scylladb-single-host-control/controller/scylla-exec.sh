#!/bin/bash
set -euo pipefail
umask 077
root=/fixture
variant=$1
action=$2
shift 2
[[ $variant == control || $variant == project-snapshot ]]
export MANTIS_EXECUTION_SCYLLADB_HOSTS MANTIS_EXECUTION_SCYLLADB_PORT=9042
export MANTIS_EXECUTION_SCYLLADB_DATACENTER=mantis_dc MANTIS_EXECUTION_SCYLLADB_KEYSPACE=mantis_test_execution_rf3
export MANTIS_EXECUTION_SCYLLADB_TLS_SERVER_NAME=mantis-scylla-fixture
export MANTIS_EXECUTION_SCYLLADB_CA_FILE="$root/ca.crt" MANTIS_EXECUTION_SCYLLADB_DEVELOPMENT=false
export MANTIS_EXECUTION_SCYLLADB_USERNAME=fixture_runtime MANTIS_EXECUTION_SCYLLADB_MIGRATION_USERNAME=fixture_migrate
export AGENTFLOW_AUTH_REQUIRED=true AGENTFLOW_ALLOW_SIGNUP=true AGENTFLOW_SCHEDULER_ENABLED=false
export AGENTFLOW_DRAIN_TIMEOUT=5s AGENTFLOW_CONFIG_DIR="$root/config"
MANTIS_EXECUTION_SCYLLADB_PASSWORD=$(jq -er .app "$root/credentials.json")
MANTIS_EXECUTION_SCYLLADB_MIGRATION_PASSWORD=$(jq -er .migration "$root/credentials.json")
AGENTFLOW_SESSION_SECRET=$(jq -er .session "$root/credentials.json")
export MANTIS_EXECUTION_SCYLLADB_PASSWORD MANTIS_EXECUTION_SCYLLADB_MIGRATION_PASSWORD AGENTFLOW_SESSION_SECRET
if [[ $action == schema ]]; then
    exec "$root/$variant/bin/agentflow" -db-driver=scylladb "$@"
fi
[[ $action == api || $action == worker ]]
unset MANTIS_EXECUTION_SCYLLADB_MIGRATION_USERNAME MANTIS_EXECUTION_SCYLLADB_MIGRATION_PASSWORD
exec "$root/$variant/bin/agentflow" -db-driver=scylladb "$@"
