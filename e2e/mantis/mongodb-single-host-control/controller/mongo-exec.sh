#!/bin/bash
set -euo pipefail
root=/fixture
variant=$1
operation=$2
shift 2
[[ $variant == control || $variant == project-snapshot ]]
accounts="$root/credentials.json"
ca="$root/ca.crt"
ports=mongo1:27017,mongo2:27017,mongo3:27017
options="replicaSet=$MANTIS_RF3_REPLICA&tls=true&tlsCAFile=$ca&authSource=admin&authMechanism=SCRAM-SHA-256"
export AGENTFLOW_SESSION_SECRET="$(jq -er .session "$accounts")"
export AGENTFLOW_AUTH_REQUIRED=true AGENTFLOW_ALLOW_SIGNUP=true AGENTFLOW_SCHEDULER_ENABLED=false
export AGENTFLOW_DRAIN_TIMEOUT=5s AGENTFLOW_CONFIG_DIR="$root/config"
export MANTIS_EXECUTION_MONGODB_DATABASE=mantis_execution
export MANTIS_EXECUTION_MONGODB_URI="mongodb://mantis-execution:$(jq -er .app "$accounts")@$ports/mantis_execution?$options"
if [[ $operation == migrate ]]; then
    export MANTIS_EXECUTION_MONGODB_MIGRATION_URI="mongodb://mantis-migration:$(jq -er .migration "$accounts")@$ports/mantis_execution?$options"
fi
exec "$root/$variant/bin/agentflow" -db-driver=mongodb "$@"
