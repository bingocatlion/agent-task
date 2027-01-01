#!/usr/bin/env bash
set -euo pipefail
umask 077
root=$(cd "$(dirname "$0")" && pwd -P)
archives=$1
evidence=$2
[[ ${RUNNER_OS:-} == Linux && ${GITHUB_ACTIONS:-} == true ]]
image=mongo@sha256:d0d926f94df099bff534b7ee5b5986458131a22489dfff8664509af0c1e2ca9c
builds="$root/build-pair.json"
owner="mantis-rf3-014a35ca-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}-mongo"
trace_mode=${MANTIS_MONGO_OWNED_TRACE:-0}
[[ $trace_mode == 0 || $trace_mode == 1 ]]
if [[ $trace_mode == 1 ]]; then
    [[ ${MANTIS_MONGO_PRESSURE_DIAGNOSTIC:-0} == 0 ]]
    [[ $GITHUB_RUN_ID =~ ^[0-9]+$ && $GITHUB_RUN_ATTEMPT =~ ^[0-9]+$ ]]
    owner="mantis-rf3-95e5272b-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}-mongo"
    source "$root/owned-trace/watch.sh"
fi
work=$(mktemp -d "$RUNNER_TEMP/mongodb-host-control.XXXXXX")
runtime_image="$owner-runtime"
phase=setup
containers=()
volumes=()
network_created=false
built_runtime=false
runtime_wait_pid=
pressure_pid=
pressure_mount=()
trace_mount=()
userns=$(sysctl -n kernel.apparmor_restrict_unprivileged_userns 2>/dev/null || true)
mkdir -p "$evidence"

cleanup() {
    result=$?
    trap - EXIT
    set +e
    local id volume i failed=0
    if [[ -n $runtime_wait_pid ]]; then
        kill -TERM "$runtime_wait_pid" 2>/dev/null || true
        wait "$runtime_wait_pid" 2>/dev/null || true
    fi
    if [[ $trace_mode == 1 && -n $trace_pid ]]; then
        trace_finish || {
            if (( result == 0 )); then result=1; phase=owned_trace_collect; fi
        }
        if [[ $trace_profile_clean != true ]]; then failed=1; fi
    fi
    if [[ -n $pressure_pid ]]; then
        kill -TERM "$pressure_pid" 2>/dev/null || true
        wait "$pressure_pid"
    fi
    if [[ $trace_mode == 0 && "$phase" == database_start && $result != 0 ]]; then
        for id in "${containers[@]}"; do
            docker logs --tail 100 "$id" > "$work/bootstrap-$id.log" 2>&1 || true
        done
        python3 -B - "$work" "$evidence/bootstrap-failure.json" <<'PY'
from pathlib import Path
import json
import re
import sys

source, out = map(Path, sys.argv[1:])
secrets = json.loads((source / 'seeds/users.json').read_text())
secrets['replica_key'] = (source / 'seeds/replica.key').read_text().strip()
attempts = []
for name in sorted(source.glob('bootstrap-*.log')):
    observations = []
    for line in name.read_text(errors='replace').splitlines():
        try:
            row = json.loads(line)
        except ValueError:
            if re.search(r'install|permission|denied|not found|fatal|error', line, re.I):
                observations.append(line)
            continue
        if row.get('s') in ('E', 'F'):
            attr = row.get('attr') or {}
            observations.append(f"{row.get('msg', '')} {attr.get('error', '')}")
    for i, text in enumerate(observations):
        for value in secrets.values():
            text = text.replace(value, '[redacted]')
        observations[i] = text[:260]
    attempts.append(observations[-12:])
out.write_text(json.dumps({'stopped_member_observations':attempts}, indent=2)+'\n')
PY
    fi
    for ((i=${#containers[@]} - 1; i>=0; i--)); do
        id=${containers[i]}
        if [[ $(docker inspect --format '{{index .Config.Labels "mantis.acceptance.owner"}}' "$id") == "$owner" ]]; then
            if [[ $trace_mode == 1 && $(docker inspect --format '{{.Name}} {{.State.Running}}' "$id") == "/$owner-runtime true" ]]; then
                docker stop --timeout 35 "$id" >/dev/null || failed=1
                trace_partial_capacity "$id"
            fi
            docker rm -f "$id" >/dev/null || failed=1
        else failed=1; fi
    done
    for volume in "${volumes[@]}"; do
        if [[ $(docker volume inspect --format '{{index .Labels "mantis.acceptance.owner"}}' "$volume") == "$owner" ]]; then
            docker volume rm "$volume" >/dev/null || failed=1
        else failed=1; fi
    done
    if $network_created; then
        if [[ $(docker network inspect --format '{{index .Labels "mantis.acceptance.owner"}}' "$owner") == "$owner" ]]; then
            docker network rm "$owner" >/dev/null || failed=1
        else failed=1; fi
    fi
    if $built_runtime; then
        if [[ $(docker image inspect --format '{{index .Config.Labels "mantis.acceptance.owner"}}' "$runtime_image") == "$owner" ]]; then
            docker image rm "$runtime_image" >/dev/null || failed=1
        else failed=1; fi
    fi
    if [[ "$userns" == 1 ]]; then sudo sysctl -q -w kernel.apparmor_restrict_unprivileged_userns=1 || failed=1; fi
    rm -rf -- "$work" || failed=1
    jq -n --arg phase "$phase" --argjson result "$result" --argjson cleanup "$failed" \
        '{phase:$phase,fixture_exit:$result,cleanup_exit:$cleanup,formal_release_evidence:false}' > "$evidence/status.json"
    if (( result != 0 )); then exit "$result"; fi
    exit "$failed"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
mkdir -p "$work"/{capacity,controller,seeds,releases,empty-context}
kernel=$(uname -r)
IFS=. read -r kernel_major kernel_minor _ <<< "$kernel"
jq -n --arg kernel "$kernel" --argjson logical_cpus "$(nproc)" --arg image "$image" \
    '{kernel:$kernel,logical_cpus:$logical_cpus,mongodb_image:$image,named_database_volumes:3,wired_tiger_cache_gib_per_member:1}' > "$evidence/environment.json"
if (( kernel_major > 6 || (kernel_major == 6 && kernel_minor >= 19) )); then
    printf 'Frozen MongoDB image cannot start on Linux kernel %s\n' "$kernel" >&2
    exit 1
fi

for arm in candidate control; do
    expected=$(jq -er --arg arm "$arm" '.builds[$arm].linux_amd64_archive_sha256' "$builds")
    file="$archives/$arm/mantis-linux-amd64-capacity.tar.zst"
    printf '%s  %s\n' "$expected" "$file" | sha256sum -c --status
    install -m 644 "$file" "$work/releases/$arm.tar.zst"
done
cp "$root"/templates/* "$work/seeds/"
cp "$root"/controller/* "$work/controller/"
if [[ $trace_mode == 1 ]]; then trace_stage; fi
install -m 644 "$root/../execution-scylladb-capacity-fixture.mjs" "$work/controller/"
chmod 755 "$work/seeds" "$work/controller" "$work/releases"
seed="$work/seeds"
python3 - "$seed/users.json" <<'PY'
import json
from pathlib import Path
from secrets import token_urlsafe
import sys

Path(sys.argv[1]).write_text(json.dumps({role: token_urlsafe(24) for role in ('admin', 'migration', 'app', 'session')}))
PY
openssl rand -hex 64 > "$seed/replica.key"
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -keyout "$work/ca.key" -out "$seed/ca.crt" \
    -subj '/CN=Mantis isolated Linux MongoDB diagnostic CA' >/dev/null 2>&1
for member in mongo1 mongo2 mongo3; do
    openssl req -new -newkey rsa:2048 -nodes -keyout "$work/$member.key" -out "$work/$member.csr" \
        -subj "/CN=$member" >/dev/null 2>&1
    printf 'subjectAltName=DNS:%s,DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n' "$member" > "$work/$member.ext"
    openssl x509 -req -days 1 -in "$work/$member.csr" -CA "$seed/ca.crt" -CAkey "$work/ca.key" \
        -CAcreateserial -out "$work/$member.crt" -extfile "$work/$member.ext" >/dev/null 2>&1
    cat "$work/$member.key" "$work/$member.crt" > "$seed/$member.pem"
done
chmod 644 "$seed/ca.crt" "$seed/users.json"

phase=images
if [[ "$userns" == 1 ]]; then sudo sysctl -q -w kernel.apparmor_restrict_unprivileged_userns=0; fi
docker pull --platform linux/amd64 "$image" >/dev/null
docker build --label "mantis.acceptance.owner=$owner" -f "$root/Runtime.Dockerfile" -t "$runtime_image" "$work/empty-context"
built_runtime=true
phase=database_start
docker network create --internal --label "mantis.acceptance.owner=$owner" "$owner" >/dev/null
network_created=true
for member in mongo1 mongo2 mongo3; do
    volume="$owner-$member-data"
    docker volume create --label "mantis.acceptance.owner=$owner" "$volume" >/dev/null
    volumes+=("$volume")
    member_trace_mount=()
    if [[ $member == mongo1 ]]; then member_trace_mount=("${trace_mount[@]}"); fi
    container=$(docker create --pull=never --platform linux/amd64 --init --network "$owner" --network-alias "$member" \
        --name "$owner-$member" --hostname "$member" --label "mantis.acceptance.owner=$owner" \
        --mount "type=volume,src=$volume,dst=/data/db" --tmpfs /data/configdb \
        --mount "type=bind,src=$seed,dst=/fixture-seeds,readonly" "${member_trace_mount[@]}" --env "MANTIS_RF3_REPLICA=$owner" \
        --entrypoint /bin/bash "$image" /fixture-seeds/start-mongo.sh "$member")
    containers+=("$container")
    docker start "$container" >/dev/null
done
sleep 5
for container in "${containers[@]}"; do
    if [[ $(docker inspect --format '{{.State.Running}}' "$container") != true ]]; then
        printf '%s\n' 'MongoDB exited before replica initialization.' >&2
        exit 1
    fi
done
sleep 120
cli=(docker exec "${containers[0]}" mongosh --quiet --host localhost --port 27017 --tls --tlsCAFile /run/mantis-tls/ca.crt)
"${cli[@]}" --file /fixture-seeds/init-replica.js > "$work/init.json" 2> "$work/init.stderr"
sleep 120
"${cli[@]}" --file /fixture-seeds/init-users.js > "$work/users-init.json" 2> "$work/users-init.stderr"
docker exec "${containers[0]}" mongosh "mongodb://mongo1:27017,mongo2:27017,mongo3:27017/?replicaSet=$owner&tls=true" \
    --quiet --tlsCAFile /run/mantis-tls/ca.crt --file /fixture-seeds/verify-owned-bootstrap.js > "$work/bootstrap.json" 2> "$work/bootstrap.stderr"
jq -e --arg owner "$owner" '.fixture_owner==$owner and .healthy_data_members==3 and .majority_vote_count==2 and .majority_journal and .tls_mode=="requireTLS" and .unauthenticated_read_code==13' "$work/bootstrap.json" >/dev/null
install -m 600 "$work/bootstrap.json" "$evidence/bootstrap.json"

if [[ $trace_mode == 1 ]]; then
    phase=owned_trace_preflight
    trace_start
fi

if [[ ${MANTIS_MONGO_PRESSURE_DIAGNOSTIC:-} == 1 ]]; then
    phase=pressure_preflight
    python3 -B "$root/observe-pressure.py" preflight "$evidence/pressure-preflight.json" "${containers[@]}"
fi

phase=capacity_and_native_runner
volume="$owner-runtime-work"
docker volume create --label "mantis.acceptance.owner=$owner" "$volume" >/dev/null
volumes+=("$volume")
apparmor=()
if docker info --format '{{json .SecurityOptions}}' | grep -q 'name=apparmor'; then apparmor=(--security-opt apparmor=unconfined); fi
if [[ ${MANTIS_MONGO_PRESSURE_DIAGNOSTIC:-} == 1 ]]; then
    mkdir -m 733 "$work/pressure-markers"
    pressure_mount=(--mount "type=bind,src=$work/pressure-markers,dst=/diagnostic")
fi
container=$(docker create --pull=never --label "mantis.acceptance.owner=$owner" --name "$owner-runtime" --network "$owner" \
    --security-opt seccomp=unconfined --security-opt systempaths=unconfined ${apparmor[@]+"${apparmor[@]}"} \
    --mount "type=bind,src=$work/controller,dst=/controller,readonly" \
    --mount "type=bind,src=$seed,dst=/fixture-seeds,readonly" \
    --mount "type=bind,src=$work/releases,dst=/release-archives,readonly" \
    "${pressure_mount[@]}" "${trace_mount[@]}" \
    --mount "type=volume,src=$volume,dst=/fixture" --env "MANTIS_RF3_REPLICA=$owner" \
    --env "MANTIS_MONGO_OWNED_TRACE=$trace_mode" \
    --env "MANTIS_RF3_CONTROL_SHA=$(jq -er '.builds.control.linux_amd64_archive_sha256' "$builds")" \
    --env "MANTIS_RF3_CANDIDATE_SHA=$(jq -er '.builds.candidate.linux_amd64_archive_sha256' "$builds")" \
    --env "MANTIS_RF3_CONTROL_COMMIT=$(jq -er '.builds.control.source_commit' "$builds")" \
    --env "MANTIS_RF3_CANDIDATE_COMMIT=$(jq -er '.builds.candidate.source_commit' "$builds")" \
    "$runtime_image" bash /controller/enter-runtime.sh)
containers+=("$container")
docker start "$container" >/dev/null
if [[ ${MANTIS_MONGO_PRESSURE_DIAGNOSTIC:-} == 1 ]]; then
    python3 -B "$root/observe-pressure.py" observe "$work" "$owner" "${containers[@]}" &
    pressure_pid=$!
fi
timeout 48m docker wait "$container" > "$work/runtime-exit" &
runtime_wait_pid=$!
wait "$runtime_wait_pid"
runtime_wait_pid=
status=$(<"$work/runtime-exit")
phase=collect
if [[ -n $pressure_pid ]]; then
    kill -TERM "$pressure_pid" 2>/dev/null || true
    wait "$pressure_pid" || true
    pressure_pid=
fi
if [[ "$status" != 0 ]]; then
    if [[ $trace_mode == 1 ]]; then
        trace_partial_capacity "$container"
        exit 1
    fi
    docker logs --tail 200 "$container" > "$work/runtime.log" 2>&1 || true
    python3 -B - "$work/runtime.log" "$evidence/fixture-failure.json" <<'PY'
import json, re, sys
from pathlib import Path

text = Path(sys.argv[1]).read_text(errors='replace')
checks = {'sandbox_failed': r'bwrap:.*(?:permission|not permitted|namespace)',
          'native_runner_ready': r'native_runner_fixture_ready=1', 'launch_failure': r'no such file|permission denied'}
Path(sys.argv[2]).write_text(json.dumps({key: bool(re.search(value, text, re.IGNORECASE)) for key, value in checks.items()}) + '\n')
PY
    exit 1
fi
for item in verified-builds.txt abba/terminal.json fixture/cleanup.json; do
    docker cp "$container:/fixture/$item" "$work/$(basename "$item")"
done
for round in 1 2 3 4; do
    for label in "round-$round" "round-$round-warm"; do
        for kind in capacity settlement; do
            docker cp "$container:/fixture/abba/raw/$label.$kind.json" "$work/capacity/$label.$kind.json"
        done
    done
done
python3 -B "$root/collect.py" "$builds" "$work" "$evidence"
if [[ $trace_mode == 1 ]]; then
    jq -e '.runnerExit == "exited (0)" and .credentialRevoked == true' "$work/cleanup.json" >/dev/null
    install -m 600 "$work/cleanup.json" "$evidence/runner-cleanup.json"
fi
if [[ ${MANTIS_MONGO_PRESSURE_DIAGNOSTIC:-} == 1 ]]; then
    docker cp "$container:/fixture/abba/progress.jsonl" "$work/progress.jsonl"
    python3 -B "$root/observe-pressure.py" collect "$work" "$evidence/pressure.json"
    jq -e '
        .formal_release_evidence == false
        and (.linux_source.scoped_cgroup_v2_available | length == 4 and all(.[]; .))
        and (.rounds | length == 4 and all(.[];
            (.wave_windows_unix_ms | length == 5)
            and (.pressure_samples | length >= 2)
            and (.driver_start_unix_ns as $start | .driver_finish_unix_ns as $finish | .mongo |
                 all(.[]; .before.available and .after.available
                     and .before.finish_unix_ns <= $start and .after.start_unix_ns >= $finish))
            and ([.mongo[] | select(.before.primary)] | length == 1)
            and ([.mongo[] | select(.after.primary)] | length == 1)))
    ' "$evidence/pressure.json" >/dev/null
fi
phase=complete
