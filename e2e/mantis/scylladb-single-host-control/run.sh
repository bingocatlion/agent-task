#!/usr/bin/env bash
set -euo pipefail
umask 077
root=$(cd "$(dirname "$0")" && pwd -P)
archives=$1
evidence=$2
: "${RUNNER_TEMP:?The isolated hosted runner is required}"
: "${GITHUB_RUN_ID:?The isolated hosted runner is required}"
if [[ ${RUNNER_OS:-} != Linux || ${GITHUB_ACTIONS:-} != true ]]; then
    printf '%s\n' 'Run this control on the hosted Linux runner.' >&2
    exit 1
fi
partition_probe=${MANTIS_SCYLLA_PARTITION_PROBE:-}
if [[ -n "$partition_probe" ]]; then
    [[ "$partition_probe" == "$RUNNER_TEMP/"* && -x "$partition_probe" ]] || exit 1
fi
image=scylladb/scylla@sha256:2d7aedec565b377035a0f254968c2020064cc6bde4cac59afe1c819dc7995682
work=$(mktemp -d "$RUNNER_TEMP/scylladb-host-control.XXXXXX")
if [[ -n "$partition_probe" ]]; then
    candidate=${GITHUB_SHA:?The diagnostic revision is required}
    [[ "$candidate" =~ ^[a-f0-9]{40}$ ]] || exit 1
else
    candidate=$(jq -er '.builds.candidate.source_commit | select(test("^[a-f0-9]{40}$"))' "$root/build-pair.json")
fi
owner="mantis-rf3-${candidate:0:8}-${GITHUB_RUN_ID}-scylla"
network="$owner"
runtime_image="mantis-scylla-host-control:$GITHUB_RUN_ID"
resources=()
volumes=()
network_created=false
built_runtime=false
phase=configuration
original_aio=$(sysctl -n fs.aio-max-nr)
original_userns_restriction=$(sysctl -n kernel.apparmor_restrict_unprivileged_userns 2>/dev/null || true)
mkdir -p "$evidence" "$work/seeds" "$work/releases"
cp -a "$root/controller" "$work/controller"
install -m 644 "$root/../execution-scylladb-capacity-fixture.mjs" "$work/controller/"
cleanup() {
    result=$?
    trap - EXIT
    set +e
    local id volume failed=0
    for id in "${resources[@]}"; do
        if [[ $(docker inspect --format '{{index .Config.Labels "mantis.acceptance.owner"}}' "$id") == "$owner" ]]; then
            docker rm -f "$id" >/dev/null || failed=1
        else
            failed=1
        fi
    done
    for volume in "${volumes[@]}"; do
        if [[ $(docker volume inspect --format '{{index .Labels "mantis.acceptance.owner"}}' "$volume") == "$owner" ]]; then
            docker volume rm "$volume" >/dev/null || failed=1
        else
            failed=1
        fi
    done
    if $network_created; then docker network rm "$network" >/dev/null || failed=1; fi
    if $built_runtime; then docker image rm "$runtime_image" >/dev/null || failed=1; fi
    if (( original_aio < 262144 )); then sudo sysctl -q -w "fs.aio-max-nr=$original_aio" || failed=1; fi
    if [[ "$original_userns_restriction" == 1 ]]; then
        sudo sysctl -q -w kernel.apparmor_restrict_unprivileged_userns=1 || failed=1
    fi
    rm -rf -- "$work"
    jq -n --arg phase "$phase" --argjson result "$result" --argjson cleanup "$failed" \
        '{phase:$phase,fixture_exit:$result,cleanup_exit:$cleanup,formal_release_evidence:false}' > "$evidence/status.json"
    if (( result != 0 )); then exit "$result"; fi
    exit "$failed"
}
trap cleanup EXIT
if [[ -z "$partition_probe" ]]; then
    for arm in candidate control; do
        expected=$(jq -er --arg arm "$arm" '.builds[$arm].linux_amd64_archive_sha256' "$root/build-pair.json")
        test -s "$archives/$arm/mantis-linux-amd64-capacity.tar.zst"
        printf '%s  %s\n' "$expected" "$archives/$arm/mantis-linux-amd64-capacity.tar.zst" | sha256sum -c --status
        cp "$archives/$arm/mantis-linux-amd64-capacity.tar.zst" "$work/releases/$arm.tar.zst"
    done
fi
python3 - "$work/seeds/users.json" <<'PY'
import json
from pathlib import Path
from secrets import token_urlsafe
import sys
Path(sys.argv[1]).write_text(json.dumps({role: token_urlsafe(24) for role in ('admin', 'migration', 'app', 'session')}))
PY
seed="$work/seeds"
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -keyout "$work/ca.key" -out "$seed/ca.crt" \
    -subj '/CN=Mantis Linux control CA' >/dev/null 2>&1
install -m 644 "$root/scylla-bootstrap.py" "$seed/scylla-bootstrap.py"
if [[ -n "$partition_probe" ]]; then
    install -m 755 "$partition_probe" "$seed/partition-probe"
fi
chmod 755 "$seed"
chmod 644 "$seed/users.json" "$seed/ca.crt"
phase=images
if (( original_aio < 262144 )); then sudo sysctl -q -w fs.aio-max-nr=262144; fi
docker pull --platform linux/amd64 "$image" >/dev/null
version=$(docker run --rm --network none --entrypoint scylla "$image" --version)
case "$version" in
    2025.1.17|2025.1.17-*) ;;
    *) printf 'Unexpected ScyllaDB control version: %s\n' "$version" >&2; exit 1 ;;
esac
if [[ -z "$partition_probe" ]]; then
    mkdir "$work/build-context"
    docker build -f "$root/Runtime.Dockerfile" -t "$runtime_image" "$work/build-context" > "$work/runtime-image.log" 2>&1
    built_runtime=true
fi
phase=database_start
docker network create --internal --subnet 172.29.42.0/24 --label "mantis.acceptance.owner=$owner" "$network" >/dev/null
network_created=true
addresses=()
wait_for_cql() {
    local container=$1 address=$2 attempt
    for ((attempt=1;attempt<=40;attempt++)); do
        if ! [[ $(docker inspect --format '{{.State.Running}}' "$container") == true ]]; then break; fi
        if docker exec -i "$container" python3 -B - "$address" > /dev/null 2>&1 <<'PY'
import socket
import ssl
import sys

context = ssl.create_default_context(cafile='/mantis-seeds/ca.crt')
with socket.create_connection((sys.argv[1], 9042), timeout=2) as conn:
    with context.wrap_socket(conn, server_hostname='mantis-scylla-fixture'):
        pass
PY
        then
            return 0
        fi
        sleep 3
    done
    docker logs --tail 200 "$container" > "$work/node-start.log" 2>&1 || true
    python3 -B - "$work/node-start.log" "$seed/users.json" <<'PY'
import json
from pathlib import Path
import re
import sys

message = re.compile(r'error|critical|failed|exception|aio|cql|configuration', re.IGNORECASE)
secret = json.loads(Path(sys.argv[2]).read_text())
lines = [line for line in Path(sys.argv[1]).read_text(errors='replace').splitlines() if message.search(line)]
for line in lines[-12:]:
    for value in secret.values():
        line = line.replace(value, '[redacted]')
    print(line[:350], file=sys.stderr)
PY
    printf 'The isolated ScyllaDB member did not accept verified TLS on port 9042.\n' >&2
    return 1
}
wait_for_ring() {
    local expected=$1 normal=0 attempt
    for ((attempt=1;attempt<=40;attempt++)); do
        if docker exec "${resources[0]}" nodetool status > "$work/ring-status.txt" 2>&1; then
            normal=$(awk '$1 == "UN" {count++} END {print count+0}' "$work/ring-status.txt")
            if [[ "$normal" == "$expected" ]]; then return 0; fi
        fi
        sleep 3
    done
    printf 'Expected %s normal members in the isolated ring, observed %s.\n' "$expected" "$normal" >&2
    tail -18 "$work/ring-status.txt" >&2
    return 1
}
for index in 1 2 3; do
    address="172.29.42.$((10+index))"
    addresses+=("$address")
    printf 'dc=mantis_dc\nrack=rack-%s\n' "$index" > "$seed/rack-$index.properties"
    printf 'subjectAltName=DNS:mantis-scylla-fixture,IP:%s\nextendedKeyUsage=serverAuth\n' "$address" > "$work/node.ext"
    openssl req -newkey rsa:2048 -nodes -keyout "$seed/scylla$index.key" -out "$work/node.csr" \
        -subj '/CN=mantis-scylla-fixture' >/dev/null 2>&1
    openssl x509 -req -in "$work/node.csr" -CA "$seed/ca.crt" -CAkey "$work/ca.key" -CAcreateserial \
        -out "$seed/scylla$index.crt" -days 1 -extfile "$work/node.ext" >/dev/null 2>&1
    cat > "$seed/scylla$index.yaml" <<YAML
cluster_name: '$owner'
listen_address: $address
rpc_address: $address
broadcast_address: $address
broadcast_rpc_address: $address
api_address: 127.0.0.1
prometheus_address: $address
endpoint_snitch: GossipingPropertyFileSnitch
native_transport_port: 9042
start_native_transport: true
authenticator: PasswordAuthenticator
authorizer: CassandraAuthorizer
permissions_validity_in_ms: 0
tablets_mode_for_new_keyspaces: disabled
seed_provider:
  - class_name: org.apache.cassandra.locator.SimpleSeedProvider
    parameters:
      - seeds: '172.29.42.11'
client_encryption_options:
  enabled: true
  certificate: /mantis-seeds/scylla$index.crt
  keyfile: /mantis-seeds/scylla$index.key
YAML
    chmod 644 "$seed/scylla$index.yaml" "$seed/rack-$index.properties" "$seed/scylla$index.crt" "$seed/scylla$index.key"
    volume="$owner-node-$index"
    docker volume create --label "mantis.acceptance.owner=$owner" "$volume" >/dev/null
    volumes+=("$volume")
    container=$(docker run -d --pull=never --label "mantis.acceptance.owner=$owner" --name "$owner-$index" \
        --network "$network" --network-alias "scylla$index" --ip "$address" \
        --mount "type=bind,src=$seed,dst=/mantis-seeds,readonly" \
        --mount "type=bind,src=$seed/scylla$index.yaml,dst=/etc/scylla/scylla.yaml,readonly" \
        --mount "type=bind,src=$seed/rack-$index.properties,dst=/etc/scylla/cassandra-rackdc.properties,readonly" \
        --mount "type=volume,src=$volume,dst=/var/lib/scylla" "$image" \
        --seeds 172.29.42.11 --endpoint-snitch GossipingPropertyFileSnitch \
        --smp=1 --memory=1024M --developer-mode=1 --overprovisioned=1 --reactor-backend=epoll)
    resources+=("$container")
    wait_for_cql "$container" "$address"
    wait_for_ring "$index"
    printf 'ScyllaDB member %s accepted CQL TLS and joined the isolated ring.\n' "$index"
done
phase=database_tls_bootstrap
docker exec "${resources[0]}" python3 -B /mantis-seeds/scylla-bootstrap.py "$owner" "${addresses[@]}" > "$work/topology.json"
jq -e --arg owner "$owner" '.owner==$owner and .authenticated_tls and .durable_writes and .replication.mantis_dc=="3" and (.members | length)==3' "$work/topology.json" >/dev/null
jq '{authenticated_tls,durable_writes,replication,racks:(.members|map(.rack))}' "$work/topology.json" > "$evidence/topology.json"
if [[ -n "$partition_probe" ]]; then
    phase=partition_probe
    docker exec "${resources[0]}" /mantis-seeds/partition-probe "$owner" "${addresses[@]}" > "$work/partition-probe.json"
    jq -e 'length==24 and all(.[]; .verified==100 and .p50_ms>0 and .p99_ms>=.p95_ms and .p95_ms>=.p50_ms)' \
        "$work/partition-probe.json" >/dev/null
    jq -n --arg commit "$candidate" --arg image "$image" --arg kernel "$(uname -r)" \
        --arg probe_sha "$(sha256sum "$partition_probe" | cut -d' ' -f1)" --slurpfile rows "$work/partition-probe.json" \
        '{source_commit:$commit, image:$image, linux_kernel:$kernel, probe_sha256:$probe_sha, members:3,
          shards_per_member:1, payload_bytes:1028, formal_release_evidence:false, rows:$rows[0]}' > "$evidence/partition-probe.json"
    phase=complete
    exit 0
fi
phase=runtime_start
# The hosted Platform suite uses the same user-namespace setting for bubblewrap.
if [[ "$original_userns_restriction" == 1 ]]; then
    sudo sysctl -q -w kernel.apparmor_restrict_unprivileged_userns=0
fi
volume="$owner-runtime"
docker volume create --label "mantis.acceptance.owner=$owner" "$volume" >/dev/null
volumes+=("$volume")
apparmor=()
if docker info --format '{{json .SecurityOptions}}' | grep -q 'name=apparmor'; then
    apparmor=(--security-opt apparmor=unconfined)
fi
# The dedicated diagnostic runtime needs an unmasked proc tree so the
# unprivileged Runner's bubblewrap can mount /proc in its new PID namespace.
container=$(docker run -d --pull=never --label "mantis.acceptance.owner=$owner" --name "$owner-runtime" \
    --network "$network" --security-opt seccomp=unconfined --security-opt systempaths=unconfined "${apparmor[@]}" \
    --mount "type=bind,src=$work/controller,dst=/controller,readonly" \
    --mount "type=bind,src=$seed,dst=/fixture-seeds,readonly" \
    --mount "type=bind,src=$work/releases,dst=/release-archives,readonly" \
    --mount "type=volume,src=$volume,dst=/fixture" \
    --env "MANTIS_RF3_REPLICA=$owner" --env MANTIS_EXECUTION_SCYLLADB_HOSTS=scylla1,scylla2,scylla3 \
    --env "MANTIS_RF3_CONTROL_SHA=$(jq -er '.builds.control.linux_amd64_archive_sha256' "$root/build-pair.json")" \
    --env "MANTIS_RF3_CANDIDATE_SHA=$(jq -er '.builds.candidate.linux_amd64_archive_sha256' "$root/build-pair.json")" \
    --env "MANTIS_RF3_CONTROL_COMMIT=$(jq -er '.builds.control.source_commit' "$root/build-pair.json")" \
    --env "MANTIS_RF3_CANDIDATE_COMMIT=$(jq -er '.builds.candidate.source_commit' "$root/build-pair.json")" \
    --env MANTIS_CAPACITY_COLLECT_SCYLLA_COORDINATOR=1 "$runtime_image" bash /controller/enter-runtime.sh)
resources+=("$container")
phase=capacity_and_native_runner
jq -n --arg arch "$(uname -m)" --argjson logical_cpus "$(nproc)" \
    --argjson memory_kib "$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)" --arg image "$image" \
    '{arch:$arch,logical_cpus:$logical_cpus,memory_kib:$memory_kib,scylla_image:$image,shards_per_member:1,member_memory_mib:1024}' > "$evidence/environment.json"
status=$(timeout 55m docker wait "$container")
phase=collect
if [[ "$status" != 0 ]]; then
    mkdir "$work/runtime-failure"
    docker logs --tail 160 "$container" > "$work/runtime-failure/runtime.log" 2>&1 || true
    docker cp "$container:/fixture/log/native-runner-startup.json" "$work/runtime-failure/native-runner-startup.json" 2>/dev/null || true
    for name in legacy-observer legacy-writer legacy-worker native-runner-fixture native-runner-child native-sandbox-check packed-observer packed-worker; do
        docker cp "$container:/fixture/log/$name.log" "$work/runtime-failure/$name.log" 2>/dev/null || true
    done
    python3 -B - "$work/runtime-failure" "$evidence/runtime-failure.json" <<'PY'
import json
from pathlib import Path
import re
import sys

source, out = map(Path, sys.argv[1:])
checks = {
    'sandbox_user_namespace_denied': r'bwrap:.*(?:permission|not permitted|namespace)',
    'sandbox_proc_mount_failed': r'bwrap:.*(?:mount|proc).*(?:permission|not permitted|denied)',
    'sandbox_preflight_failed': r'Hosted Linux Runner bubblewrap preflight failed',
    'sandbox_preflight_passed': r'Hosted Linux Runner bubblewrap preflight passed',
    'private_metrics_unavailable': r'Private ScyllaDB metrics preflight failed',
    'scylla_open_connection_failed': r'could not connect to the ScyllaDB execution keyspace',
    'scylla_certificate_failed': r'certificate signed by unknown authority|certificate is valid for|certificate verify failed',
    'legacy_api_unavailable': r'legacy_api_unavailable',
    'legacy_native_runner_exited': r'native_runner_stopped_before_upgrade',
    'runner_fixture_state_invalid': r'Put fixture state outside the repository|Fixture state must use a new or empty owner-only directory',
    'runner_fixture_executable_missing': r'ENOENT|EACCES',
    'runner_fixture_registration_failed': r'Registration did not issue a regular project owner session',
    'runner_fixture_native_start_failed': r'Native Runner (?:exited|failed to start|did not become ready)',
    'runner_child_bind_failed': r'bootstrap.*(?:failed|invalid|unauthorized)|failed to bind',
    'runner_child_state_failed': r'failed to (?:load|save|read|write).*state|state.*permission denied',
    'runner_child_connection_refused': r'connection refused',
    'runner_child_connection_deadline': r'context deadline exceeded|client.timeout exceeded',
    'runner_child_network_unreachable': r'network is unreachable',
    'runner_child_registration_started': r'POST .{0,100}/runners/register',
    'runner_child_registration_completed': r'\bregistered as runner-',
    'runner_fixture_binding_missing': r'API did not issue a Runner binding code',
    'runner_fixture_token_missing': r'API did not issue a fixture bearer token',
    'runner_fixture_observer_grant_missing': r'observer did not read the original Runner project grant',
    'catalog_action_failed': r'CalledProcessError|wrong_packed_catalog_version',
    'packed_engine_unavailable': r'packed_engine_unavailable|formal_fixture_process_stopped',
    'measurement_or_proof_failed': r'linux_control_comparison_incomplete|linux_control_runner_revocation_missing',
}
files = {}
for path in source.glob('*.log'):
    text = path.read_text(errors='replace')
    failures = [name for name, pattern in checks.items() if re.search(pattern, text, re.IGNORECASE)]
    if path.name == 'native-runner-fixture.log':
        responses = re.findall(
            r'\b(GET|PUT|POST|DELETE) /api/(auth/register|auth/tokens|projects|sandboxes|workflows|runners|runs)'
            r'[^\s]* returned HTTP (\d{3}), expected (\d{3})', text,
        )
        failures.extend(f'{method} /api/{scope}: http_{actual}_expected_{expected}'
                        for method, scope, actual, expected in responses)
    files[path.name] = failures
summary = {'allowlisted_observations_by_process': files}
startup_path = source / 'native-runner-startup.json'
if startup_path.is_file():
    startup = json.loads(startup_path.read_text())
    numeric_fields = ('runner_fixture_exit', 'legacy_observer_exit', 'legacy_writer_exit',
                      'legacy_worker_exit', 'legacy_observer_health', 'legacy_writer_health')
    assert all(type(startup[key]) is int or startup[key] is None for key in numeric_fields)
    assert type(startup['runner_state_present']) is bool
    summary['runner_startup'] = {key: startup[key] for key in (*numeric_fields, 'runner_state_present')}
out.write_text(json.dumps(summary, indent=2) + '\n')
print(json.dumps(summary))
PY
fi
# The summary includes observations and hashes, never the private Runner fixture or authentication logs.
for item in verified-builds.txt abba/terminal.json fixture/cleanup.json catalog-v43-preflight/catalog.json; do
    docker cp "$container:/fixture/$item" "$work/$(basename "$item")" 2>/dev/null || true
done
mkdir "$work/capacity"
for index in 1 2 3 4; do
    for label in "round-$index" "round-$index-warm"; do
        for kind in capacity settlement; do
            docker cp "$container:/fixture/abba/raw/$label.$kind.json" "$work/capacity/$label.$kind.json" 2>/dev/null || true
        done
    done
done
python3 -B "$root/collect.py" "$root/build-pair.json" "$work" "$evidence" "$status"
phase=complete
