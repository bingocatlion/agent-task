#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
mode=${1:-}
native_pattern='^TestLiveScyllaTenant'
case "$mode" in
  ''|--storage-contract|--notification-relay) ;;
  --quorum-recovery)
    if [[ $# != 1 ]]; then
      printf 'Usage: %s --quorum-recovery\n' "$0" >&2
      exit 2
    fi
    ;;
  --native-contracts)
    if [[ $# -gt 2 || ( $# == 2 && -z "$2" ) ]]; then
      printf 'Usage: %s --native-contracts [TEST_REGEXP]\n' "$0" >&2
      exit 2
    fi
    native_pattern=${2:-$native_pattern}
    ;;
  --recovery-contracts)
    if [[ $# != 1 ]]; then
      printf 'Usage: %s --recovery-contracts\n' "$0" >&2
      exit 2
    fi
    native_pattern='^TestLiveScyllaTenant(PublishesTasksEventsAndReceiptAtOneHead|Reconciles(ClaimAfterLostCQLReply|TerminalRunnerResultAfterLostCQLReply|OutboxClaimAndReleaseAfterHeadAdvances|RunnerCommandsAfterHeadAdvances|PlanImportAfterHeadAdvances|ReapBatchAfterTakeover|RegistrationExpiryAfterAnotherSweep)|ReplaysOpenSpecAfterWriteFreeze)$'
    ;;
  --quorum-task-batch)
    if [[ $# != 1 ]]; then
      printf 'Usage: %s --quorum-task-batch\n' "$0" >&2
      exit 2
    fi
    native_pattern='^TestLiveScyllaTenant(ConditionalNodeBatchRetainsExistingIncarnations|PublishesAtMostTenReadySingleTasks)$'
    ;;
  --cutover-receipts|--protection-receipts)
    if [[ $# != 1 ]]; then
      printf 'Usage: %s %s\n' "$0" "$mode" >&2
      exit 2
    fi
    if [[ "$mode" == --protection-receipts ]]; then
      native_pattern='^TestLiveScyllaTenant(Reconciles(Cutover|Maintenance)ProtectionReplies|RetriesTaskCreationUsingVerifiedStage|ConditionalNodeBatchRetainsExistingIncarnations|TaskCloseoutReplaysAfterEachLostReply|ReplaysFrozenKnowledgeWhileMutationQueueIsBusy|PackedRootFencesLegacyWriter|CollectionRetainsPinnedPackedEvents)$'
    else
      native_pattern='^TestLiveScyllaTenantReconcilesCutoverProtectionReplies$'
    fi
    ;;
  --compare-writers|--compare-writer-order|--compare-projects|--compare-tenant-heads)
    if [[ $# != 2 || ! -d "$2" ]]; then
      printf 'Usage: %s %s REPORT_DIRECTORY\n' "$0" "$mode" >&2
      exit 2
    fi
    command -v jq >/dev/null
    report_dir=$(cd "$2" && pwd -P)
    if [[ "$mode" == --compare-writers ]]; then
      compare_order=(dual-a single-a single-b dual-b)
    elif [[ "$mode" == --compare-writer-order ]]; then
      compare_order=(hub-0-a hub-1-a hub-1-b hub-0-b)
    elif [[ "$mode" == --compare-projects ]]; then
      compare_order=(one-a two-a two-b one-b)
    else
      compare_order=(shared-a split-a split-b shared-b)
    fi
    for trial in "${compare_order[@]}"; do
      if [[ -e "$report_dir/$trial.json" || -L "$report_dir/$trial.json" ]]; then
        printf 'Report already exists: %s\n' "$report_dir/$trial.json" >&2
        exit 2
      fi
    done
    ;;
  --compare-hotspot|--compare-native-hotspot|--compare-cpu-layout)
    suffix=json
    if [[ "$mode" == --compare-cpu-layout ]]; then
      if [[ $# != 6 || ! -d "$2" ]]; then
        printf 'Usage: %s %s REPORT_DIRECTORY MEMBER1_CPUS MEMBER2_CPUS MEMBER3_CPUS HUB_CPUS\n' "$0" "$mode" >&2
        exit 2
      fi
      report_dir=$(cd "$2" && pwd -P)
      candidate_cpus=("$3" "$4" "$5" "$6")
      for cpus in "${candidate_cpus[@]}"; do
        if ! [[ "$cpus" =~ ^[0-9]+(-[0-9]+)?(,[0-9]+(-[0-9]+)?)*$ ]]; then
          printf 'Invalid Docker CPU set: %s\n' "$cpus" >&2
          exit 2
        fi
      done
    else
      if [[ $# != 3 || ! -f "$2" || ! -x "$2" || ! -d "$3" ]]; then
        printf 'Usage: %s %s LINUX_BASELINE_BINARY REPORT_DIRECTORY\n' "$0" "$mode" >&2
        exit 2
      fi
      baseline=$(cd "$(dirname "$2")" && printf '%s/%s\n' "$(pwd -P)" "$(basename "$2")")
      report_dir=$(cd "$3" && pwd -P)
    fi
    if [[ "$mode" == --compare-native-hotspot ]]; then
      suffix=log
    else
      command -v jq >/dev/null
    fi
    compare_order=(baseline-a candidate-a candidate-b baseline-b)
    for trial in "${compare_order[@]}"; do
      report="$report_dir/$trial.$suffix"
      if [[ -e "$report" || -L "$report" ]]; then
        printf 'Report already exists: %s\n' "$report" >&2
        exit 2
      fi
    done
    ;;
  --browser-board)
    web_dir=${MANTIS_CAPACITY_WEB_DIR:-$root/mantis/web/dist}
    test -f "$web_dir/index.html"
    : "${MANTIS_CAPACITY_REPORT:?Set MANTIS_CAPACITY_REPORT to a new report path}"
    ;;
  *) printf 'Usage: %s [--storage-contract|--notification-relay|--native-contracts [TEST_REGEXP]|--recovery-contracts|--quorum-recovery|--quorum-task-batch|--cutover-receipts|--protection-receipts|--browser-board|--compare-writers REPORT_DIRECTORY|--compare-writer-order REPORT_DIRECTORY|--compare-projects REPORT_DIRECTORY|--compare-tenant-heads REPORT_DIRECTORY|--compare-hotspot LINUX_BASELINE_BINARY REPORT_DIRECTORY|--compare-native-hotspot LINUX_BASELINE_TEST REPORT_DIRECTORY|--compare-cpu-layout REPORT_DIRECTORY MEMBER1_CPUS MEMBER2_CPUS MEMBER3_CPUS HUB_CPUS]\n' "$0" >&2; exit 2 ;;
esac
node_shards=${MANTIS_SCYLLADB_FIXTURE_NODE_SHARDS:-1}
node_memory_mib=${MANTIS_SCYLLADB_FIXTURE_NODE_MEMORY_MIB:-1280}
if ! [[ "$node_shards" =~ ^[1-9][0-9]{0,2}$ && "$node_memory_mib" =~ ^[1-9][0-9]{3,5}$ ]] ||
   ((node_memory_mib < 1280)); then
  printf 'Invalid ScyllaDB fixture node shards or memory (minimum 1280 MiB)\n' >&2
  exit 2
fi
work=$(mktemp -d /tmp/mantis-scylla-atomicity.XXXXXX)
work=$(cd "$work" && pwd -P)
network=$(basename "$work")
image=${MANTIS_SCYLLADB_FIXTURE_IMAGE:-scylladb/scylla:2025.1.17}
containers=()
addresses=()
network_created=false
browser_network=
quorum_container=
quorum_args=()

cleanup() {
  local result=$?
  if [[ -n "$quorum_container" ]]; then
    docker rm -f "$quorum_container" >/dev/null 2>&1 || true
    rm -rf -- "$work/quorum"
  fi
  if ((${#containers[@]})); then
    if ((result != 0)); then
      for container in "${containers[@]}"; do docker logs --tail 16 "$container" >&2 || true; done
    fi
    docker stop --timeout 5 "${containers[@]}" >/dev/null 2>&1 || true
    docker rm -v "${containers[@]}" >/dev/null 2>&1 || true
  fi
  if [[ -n "$browser_network" ]]; then docker network rm "$browser_network" >/dev/null 2>&1 || true; fi
  if [[ "$network_created" == true ]]; then docker network rm "$network" >/dev/null 2>&1 || true; fi
  local name
  for name in atomicity.test notification-relay.test mantis-hub storage-contract.json content-keys.json topology.json scylla.yaml ca.key ca.crt ca.srl node.key node.crt node.csr node.ext web.key web.crt web.csr web.ext rack-1 rack-2 rack-3; do
    if [[ -f "$work/$name" ]]; then rm -- "$work/$name"; fi
  done
  rmdir "$work"
}
trap cleanup EXIT

case "$(docker info --format '{{.Architecture}}')" in
  aarch64|arm64) arch=arm64 ;;
  x86_64|amd64) arch=amd64 ;;
  *) printf 'Unsupported Docker host architecture\n' >&2; exit 1 ;;
esac
if [[ -n "$mode" && "$mode" != --compare-native-hotspot && "$mode" != --native-contracts && "$mode" != --recovery-contracts && "$mode" != --cutover-receipts && "$mode" != --protection-receipts && "$mode" != --quorum-task-batch ]]; then
  GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go -C "$root/mantis" build -o "$work/mantis-hub" ./cmd/mantis-hub
else
  GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go -C "$root/mantis" test -c -tags=scylladb_integration \
    -o "$work/atomicity.test" ./hub/storage/scylladb
fi
if [[ "$mode" == --notification-relay ]]; then
  relay_coverage=()
  if [[ -n "${MANTIS_HUB_RELAY_COVERAGE_PROFILE:-}" ]]; then
    relay_coverage=(-covermode=set -coverpkg=agentflow/internal/...)
  fi
  GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go -C "$root" test -c \
    ${relay_coverage[@]+"${relay_coverage[@]}"} -o "$work/notification-relay.test" ./internal/httpapi
fi
docker run --rm --entrypoint cat "$image" /etc/scylla/scylla.yaml > "$work/scylla.yaml"

openssl req -x509 -newkey rsa:2048 -nodes -keyout "$work/ca.key" -out "$work/ca.crt" \
  -days 1 -subj '/CN=Mantis Scylla Test CA' 2>/dev/null
openssl req -newkey rsa:2048 -nodes -keyout "$work/node.key" -out "$work/node.csr" \
  -subj '/CN=mantis-scylla-fixture' 2>/dev/null
printf 'subjectAltName=DNS:mantis-scylla-fixture\nextendedKeyUsage=serverAuth\n' > "$work/node.ext"
openssl x509 -req -in "$work/node.csr" -CA "$work/ca.crt" -CAkey "$work/ca.key" -CAcreateserial \
  -out "$work/node.crt" -days 1 -extfile "$work/node.ext" 2>/dev/null
chmod 644 "$work/node.key"
cat >> "$work/scylla.yaml" <<'EOF'

client_encryption_options:
    enabled: true
    certificate: /mantis-test-node.crt
    keyfile: /mantis-test-node.key
EOF

docker network create --internal "$network" >/dev/null
network_created=true
seed_ip=
for rack in 1 2 3; do
  name="$network-$rack"
  printf 'dc=mantis_dc\nrack=rack-%s\n' "$rack" > "$work/rack-$rack"
  seeds=()
  if [[ -n "$seed_ip" ]]; then seeds+=(--seeds "$seed_ip"); fi
  docker run -d --network "$network" --name "$name" \
    -v "$work/scylla.yaml:/etc/scylla/scylla.yaml:ro" \
    -v "$work/rack-$rack:/etc/scylla/cassandra-rackdc.properties:ro" \
    -v "$work/node.crt:/mantis-test-node.crt:ro" -v "$work/node.key:/mantis-test-node.key:ro" \
    -v "$work/ca.crt:/mantis-test-ca.crt:ro" \
    "$image" --smp="$node_shards" --memory="${node_memory_mib}M" --developer-mode=1 --overprovisioned=1 \
    --reactor-backend=epoll --endpoint-snitch GossipingPropertyFileSnitch \
    ${seeds[@]+"${seeds[@]}"} >/dev/null
  containers+=("$name")
  address=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$name")
  addresses+=("$address")
  if [[ -z "$seed_ip" ]]; then
    seed_ip=$address
  fi
  ready=false
  for ((attempt = 0; attempt < 30; attempt++)); do
    if docker logs "$name" 2>&1 | grep -F 'Starting listening for CQL clients' >/dev/null; then
      ready=true
      break
    fi
    sleep 2
  done
  if [[ "$ready" != true ]]; then printf 'ScyllaDB node %s did not start CQL\n' "$name" >&2; exit 1; fi
done

ring=$(docker exec "${containers[0]}" nodetool status)
printf '%s\n' "$ring"
normal=$(awk '$1 == "UN" {count++} END {print count+0}' <<< "$ring")
if [[ "$normal" != 3 ]]; then printf 'Expected three healthy ScyllaDB members\n' >&2; exit 1; fi
docker exec "${containers[0]}" scylla --version

team_env=(
  -e MANTIS_SCYLLADB_HOSTS="$seed_ip" -e MANTIS_SCYLLADB_PORT=9042 -e MANTIS_SCYLLADB_DATACENTER=mantis_dc
  -e MANTIS_SCYLLADB_DEV_MODE=0 -e MANTIS_SCYLLADB_KEYSPACE="mantis_test_team_$$"
  -e MANTIS_SCYLLADB_CA_FILE=/fixture/ca.crt -e MANTIS_SCYLLADB_TLS_SERVER_NAME=mantis-scylla-fixture
)

run_storage_contract() {
  local binary=$1 keyspace=$2 report=$3 hotspot=$4 projects=${5:-1} tenant_layout=${6:-} result=0
  local metric_hosts=''
  if [[ "$hotspot" == 1 ]]; then
    metric_hosts=$(IFS=,; printf '%s' "${addresses[*]}")
  fi
  local cpu_flags=()
  if [[ -n "${hub_cpus:-}" ]]; then cpu_flags=(--cpuset-cpus "$hub_cpus"); fi
  docker run --rm --network "$network" ${cpu_flags[@]+"${cpu_flags[@]}"} \
    ${quorum_args[@]+"${quorum_args[@]}"} \
    -v "$binary:/fixture/mantis-hub:ro" -v "$work/ca.crt:/fixture/ca.crt:ro" \
    -v "$root/e2e/mantis/storage-contract.mjs:/fixture/storage-contract.mjs:ro" \
    -e GITHUB_ACTIONS -e GITHUB_SHA -e GITHUB_RUN_ID \
    "${team_env[@]}" -e MANTIS_SCYLLADB_KEYSPACE="$keyspace" \
    -e MANTIS_SCYLLADB_HTTP_HOTSPOT="$hotspot" -e MANTIS_SCYLLADB_HTTP_SINGLE_WRITER -e MANTIS_SCYLLADB_HTTP_WRITER_TAKEOVER \
    -e MANTIS_SCYLLADB_HTTP_FIRST_WRITER -e MANTIS_SCYLLADB_HTTP_PROJECTS="$projects" \
    -e MANTIS_SCYLLADB_HTTP_TENANT_LAYOUT="$tenant_layout" \
    -e MANTIS_SCYLLADB_FIXTURE_NODE_SHARDS="$node_shards" -e MANTIS_SCYLLADB_FIXTURE_NODE_MEMORY_MIB="$node_memory_mib" \
    -e MANTIS_SCYLLADB_METRICS_HOSTS="$metric_hosts" \
    -e MANTIS_SCYLLADB_FIXTURE_MEMBER_CPUS="${observed_member_cpus:-}" \
    node:22-bookworm-slim node /fixture/storage-contract.mjs --scylladb-team /fixture/mantis-hub \
    > "$work/storage-contract.json" || result=$?
  cat "$work/storage-contract.json" || return 2
  if [[ -n "$report" && -s "$work/storage-contract.json" ]]; then
    (set -o noclobber; umask 077; cat "$work/storage-contract.json" > "$report") || return 2
  fi
  return "$result"
}

if [[ "$mode" == --storage-contract ]]; then
  run_storage_contract "$work/mantis-hub" "mantis_test_team_$$" \
    "${MANTIS_CONTRACT_REPORT:-}" "${MANTIS_SCYLLADB_HTTP_HOTSPOT:-0}"
  exit
fi

if [[ "$mode" == --quorum-recovery ]]; then
  mkdir "$work/quorum"
  quorum_container="$network-contract"
  quorum_args=(--name "$quorum_container" -v "$work/quorum:/fixture/quorum" -e MANTIS_SCYLLADB_QUORUM_GATE=/fixture/quorum)
  unset MANTIS_SCYLLADB_HTTP_WRITER_TAKEOVER
  run_storage_contract "$work/mantis-hub" "mantis_test_team_$$" "${MANTIS_CONTRACT_REPORT:-}" 0 &
  quorum_pid=$!

  wait_for_contract_phase() {
    local marker=$1 wait_seconds=${2:-45} attempt
    for ((attempt = 0; attempt < wait_seconds; attempt++)); do
      if [[ -f "$work/quorum/$marker" ]]; then return; fi
      if ! kill -0 "$quorum_pid" 2>/dev/null; then break; fi
      sleep 1
    done
    printf 'ScyllaDB quorum test did not reach %s\n' "$marker" >&2
    return 1
  }

  publish_member_count() {
    local marker=$1 expected=$2 member_status observed=unavailable last_status=
    # A stopped process may take longer to disappear from gossip on a busy CI host.
    # Keep waiting for the actual ring state, with a deadline for every probe.
    local deadline=$((SECONDS + 90))
    while ((SECONDS < deadline)); do
      if ! kill -0 "$quorum_pid" 2>/dev/null; then break; fi
      if member_status=$(docker exec "${containers[0]}" timeout 5s nodetool status 2>/dev/null); then
        last_status=$member_status
        observed=$(awk '$1 == "UN" {up++} $1 == "DN" {down++} END {printf "%d/%d", up+0, down+0}' <<< "$member_status")
        if [[ "$observed" == "$expected/$((3 - expected))" ]]; then
          printf '%s\n' "$expected" > "$work/quorum/.member-count"
          mv "$work/quorum/.member-count" "$work/quorum/$marker"
          return
        fi
      fi
      sleep 1
    done
    printf 'ScyllaDB %s expected %s/%s up/down; last observed %s\n%s\n' \
      "$marker" "$expected" "$((3 - expected))" "$observed" "$last_status" >&2
    return 1
  }

  # The first phase includes fresh catalog migration, both Hub startups and contract checks.
  wait_for_contract_phase baseline-committed 150
  docker stop --timeout 3 "${containers[2]}" >/dev/null
  test "$(docker inspect -f '{{.State.Running}}' "${containers[2]}")" = false
  publish_member_count two-members 2
  wait_for_contract_phase quorum-committed
  docker stop --timeout 3 "${containers[1]}" >/dev/null
  test "$(docker inspect -f '{{.State.Running}}' "${containers[1]}")" = false
  publish_member_count one-member 1
  wait_for_contract_phase minority-rejected
  docker start "${containers[1]}" "${containers[2]}" >/dev/null
  publish_member_count three-members 3
  wait "$quorum_pid"
  exit
fi

if [[ "$mode" == --notification-relay ]]; then
  relay_mount=()
  relay_output=(-test.v)
  if [[ -n "${MANTIS_HUB_RELAY_COVERAGE_PROFILE:-}" ]]; then
    profile_dir=$(cd "$(dirname "$MANTIS_HUB_RELAY_COVERAGE_PROFILE")" && pwd -P)
    relay_mount=(-v "$profile_dir:/fixture-coverage:rw")
    relay_output=(-test.v=test2json "-test.coverprofile=/fixture-coverage/$(basename "$MANTIS_HUB_RELAY_COVERAGE_PROFILE")")
  fi
  docker run --rm --network "$network" \
    -v "$work/mantis-hub:/fixture/mantis-hub:ro" -v "$work/ca.crt:/fixture/ca.crt:ro" \
    -v "$work/notification-relay.test:/fixture/notification-relay.test:ro" "${team_env[@]}" \
    ${relay_mount[@]+"${relay_mount[@]}"} \
    -e MANTIS_TEST_HUB_RELAY_SCYLLADB=1 -e MANTIS_TEST_HUB_BINARY=/fixture/mantis-hub \
    node:22-bookworm-slim /fixture/notification-relay.test \
    "${relay_output[@]}" -test.timeout=3m -test.run '^TestHubNotificationRelay_ScyllaDBTeam$'
  exit
fi

if [[ "$mode" == --compare-writers ]]; then
  sequence=0
  for trial in "${compare_order[@]}"; do
    sequence=$((sequence + 1))
    report="$report_dir/$trial.json"
    single_writer=0
    if [[ "$trial" == single-* ]]; then single_writer=1; fi
    result=0
    MANTIS_SCYLLADB_HTTP_SINGLE_WRITER="$single_writer" run_storage_contract \
      "$work/mantis-hub" "mantis_test_team_$(( $$ * 10 + sequence ))" "$report" 1 || result=$?
    if ((result > 1)); then exit "$result"; fi
    bash "$root/scripts/verify-mantis-storage-contract.sh" scylladb-team "$report"
    jq -e --argjson single "$single_writer" '
      .write_capacity | .attempted == 80 and .acknowledged == 80 and .committed == 80 and .replayed == 80 and
      .faults == {} and .coordinator_cas.observed_nodes == 3 and (.service_samples | length == 80) and
      ((.diagnostic_single_writer // false) == ($single == 1)) and
      ([.system.by_hub[].attempted] == (if $single == 1 then [80] else [40, 40] end))
    ' "$report" >/dev/null
  done
  exit 0
fi

if [[ "$mode" == --compare-writer-order ]]; then
  sequence=0
  for trial in "${compare_order[@]}"; do
    sequence=$((sequence + 1))
    report="$report_dir/$trial.json"
    first=0
    if [[ "$trial" == hub-1-* ]]; then first=1; fi
    result=0
    MANTIS_SCYLLADB_HTTP_FIRST_WRITER="$first" run_storage_contract \
      "$work/mantis-hub" "mantis_test_team_$(( $$ * 10 + sequence ))" "$report" 1 || result=$?
    if ((result > 1)); then exit "$result"; fi
    bash "$root/scripts/verify-mantis-storage-contract.sh" scylladb-hotspot "$report"
    jq -e --argjson first "$first" '
      .write_capacity.diagnostic_start_order == {first_hub: $first, lead_ms: 20}
    ' "$report" >/dev/null
  done
  exit
fi

if [[ "$mode" == --compare-projects ]]; then
  sequence=0
  for trial in "${compare_order[@]}"; do
    sequence=$((sequence + 1))
    report="$report_dir/$trial.json"
    projects=1
    if [[ "$trial" == two-* ]]; then projects=2; fi
    result=0
    run_storage_contract "$work/mantis-hub" "mantis_test_team_$(( $$ * 10 + sequence ))" "$report" 1 "$projects" || result=$?
    if ((result > 1)); then exit "$result"; fi
    bash "$root/scripts/verify-mantis-storage-contract.sh" scylladb-hotspot "$report"
    jq -e --argjson projects "$projects" '
      .write_capacity |
      def p95: sort | .[((length * 0.95 | ceil) - 1)];
      .service_samples as $samples | .system as $system |
      ($samples | length == 80 and all(.[]; .duration_ms > 0 and (.hub == 0 or .hub == 1))) and
      ([$samples[].duration_ms] | p95) == $system.p95_ms and
      all(range(0; 2); . as $hub |
        [$samples[] | select(.hub == $hub) | .duration_ms] as $rows |
        ($rows | length) == 40 and
        ($rows | p95) == ($system.by_hub[] | select(.hub == $hub) | .p95_ms)) and
      (.project_attempts_by_hub == (if $projects == 1 then [[40, 40]] else [[20, 20], [20, 20]] end)) and
      ((.diagnostic_project_split // false) == ($projects == 2)) and
      ($projects == 1 or .passed == false)
    ' "$report" >/dev/null
  done
  exit 0
fi

if [[ "$mode" == --compare-tenant-heads ]]; then
  sequence=0
  for trial in "${compare_order[@]}"; do
    sequence=$((sequence + 1))
    report="$report_dir/$trial.json"
    layout=${trial%-*}
    result=0
    printf '%s\n' "$trial"
    run_storage_contract "$work/mantis-hub" "mantis_test_team_$(( $$ * 10 + sequence ))" "$report" 1 1 "$layout" || result=$?
    if ((result > 1)); then exit "$result"; fi
    bash "$root/scripts/verify-mantis-storage-contract.sh" scylladb-tenant-heads "$report"
    jq -e --arg layout "$layout" '.write_capacity.diagnostic_tenant_heads.layout == $layout' "$report" >/dev/null
  done
  exit 0
fi

read_fixture_cpus() {
  docker exec "$1" awk '/^Cpus_allowed_list:/ {print $2; found = 1} END {exit !found}' /proc/self/status
}

if [[ "$mode" == --compare-hotspot || "$mode" == --compare-cpu-layout ]]; then
  if [[ "$mode" == --compare-cpu-layout ]]; then
    baseline_cpus=()
    for container in "${containers[@]}"; do
      baseline_cpus+=("$(read_fixture_cpus "$container")")
    done
  fi
  sequence=0
  compare_result=0
  for trial in "${compare_order[@]}"; do
    sequence=$((sequence + 1))
    binary="$work/mantis-hub"
    if [[ "$mode" == --compare-cpu-layout ]]; then
      member_cpus=("${baseline_cpus[@]}")
      hub_cpus=''
      if [[ "$trial" == candidate-* ]]; then
        member_cpus=("${candidate_cpus[@]:0:3}")
        hub_cpus=${candidate_cpus[3]}
      fi
      actual_cpus=()
      for i in 0 1 2; do
        docker update --cpuset-cpus "${member_cpus[i]}" "${containers[i]}" >/dev/null
        actual_cpus+=("$(read_fixture_cpus "${containers[i]}")")
      done
      observed_member_cpus=$(IFS=';'; printf '%s' "${actual_cpus[*]}")
    elif [[ "$trial" == baseline-* ]]; then
      binary="$baseline"
    fi
    report="$report_dir/$trial.json"
    result=0
    printf '%s\n' "$trial"
    run_storage_contract "$binary" "mantis_test_team_$(( $$ * 10 + sequence ))" "$report" 1 || result=$?
    if ((result > 1)) || ! jq -e '.passed == 7 and .failed == 0 and .skipped == 0 and .write_capacity.attempted == 80' "$report" >/dev/null; then
      compare_result=1
    fi
    if [[ "$trial" == candidate-* ]] && ((result != 0)); then
      compare_result=1
    fi
  done
  exit "$compare_result"
fi

if [[ "$mode" == --browser-board ]]; then
  # Only the Hub receives a host loopback port. CQL stays on its private network.
  browser_network="$network-browser"
  docker network create "$browser_network" >/dev/null
  hub_name="$network-hub"
  fixture_owner=$(openssl rand -hex 32)
  openssl req -newkey rsa:2048 -nodes -keyout "$work/web.key" -out "$work/web.csr" -subj '/CN=Mantis Hub Fixture' 2>/dev/null
  printf 'subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n' > "$work/web.ext"
  openssl x509 -req -in "$work/web.csr" -CA "$work/ca.crt" -CAkey "$work/ca.key" \
    -set_serial "0x$(openssl rand -hex 16)" -out "$work/web.crt" -days 1 -extfile "$work/web.ext"
  spki=$(openssl x509 -in "$work/web.crt" -pubkey -noout | openssl pkey -pubin -outform DER | openssl dgst -sha256 -binary | openssl base64 -A)
  (umask 077; printf '{"active":"fixture","keys":{"fixture":"%s"}}\n' "$(openssl rand -base64 32)" > "$work/content-keys.json")
  MANTIS_OWNER_TOKEN="$fixture_owner" docker run -d --network "$network" --network "$browser_network" --name "$hub_name" \
    -p 127.0.0.1::8080 -v "$work/mantis-hub:/fixture/mantis-hub:ro" -v "$work/ca.crt:/fixture/ca.crt:ro" \
    -v "$work/web.crt:/fixture/web.crt:ro" -v "$work/web.key:/fixture/web.key:ro" \
    -v "$web_dir:/fixture/web:ro" -v "$work/content-keys.json:/fixture/content-keys.json:ro" \
    "${team_env[@]}" -e MANTIS_OWNER_TOKEN -e MANTIS_CONTENT_KEY_FILE=/fixture/content-keys.json \
    -e MANTIS_TENANT_ID=capacity-fixture --entrypoint /fixture/mantis-hub node:22-bookworm-slim \
    serve -driver scylladb -listen 0.0.0.0:8080 -web-dir /fixture/web -tls-cert /fixture/web.crt -tls-key /fixture/web.key >/dev/null
  containers+=("$hub_name")
  board_endpoint="https://$(docker port "$hub_name" 8080/tcp)"
  curl --silent --show-error --fail --retry 30 --retry-all-errors --retry-delay 1 --max-time 2 \
    --cacert "$work/ca.crt" "$board_endpoint/healthz" >/dev/null
  docker exec "$hub_name" /fixture/mantis-hub db-probe -driver scylladb > "$work/topology.json"
  NODE_EXTRA_CA_CERTS="$work/ca.crt" MANTIS_CAPACITY_TLS_SPKI="$spki" \
    MANTIS_CAPACITY_SCYLLA_ENDPOINT="$board_endpoint" MANTIS_CAPACITY_SCYLLA_OWNER="$fixture_owner" \
    MANTIS_CAPACITY_SCYLLA_TOPOLOGY="$work/topology.json" node "$root/e2e/mantis/hub-capacity.mjs" \
    --scylla-board "$work/mantis-hub" "$web_dir" "$MANTIS_CAPACITY_REPORT"
  exit 0
fi

docker cp "$work/atomicity.test" "${containers[0]}:/mantis-atomicity.test"

run_suite() {
  docker exec \
    -e MANTIS_SCYLLADB_TEST_TEAM_HOSTS="$seed_ip" \
    -e MANTIS_SCYLLADB_TEST_TEAM_DC=mantis_dc \
    -e MANTIS_SCYLLADB_TEST_TEAM_TLS_NAME=mantis-scylla-fixture \
    -e MANTIS_SCYLLADB_TEST_TEAM_CA_FILE=/mantis-test-ca.crt \
    -e MANTIS_SCYLLADB_TEST_REPLICA_GATE="${2:-}" \
    "${containers[0]}" "${4:-/mantis-atomicity.test}" -test.run "$1" -test.v -test.timeout="${3:-2m}"
}

run_native_contracts() {
  local listed test_name output count=0
  listed=$(docker exec "${containers[0]}" /mantis-atomicity.test -test.list "$native_pattern") || return
  while IFS= read -r test_name; do
    [[ "$test_name" =~ ^TestLiveScyllaTenant[A-Za-z0-9_]+$ ]] || continue
    if ! output=$(run_suite "^${test_name}$" 2>&1); then
      printf '%s\n' "$output" >&2
      return 1
    fi
    printf '%s\n' "$output"
    if ! grep -Eq "^--- PASS: $test_name \(" <<< "$output"; then
      printf 'No passing result for %s\n' "$test_name" >&2
      return 1
    fi
    count=$((count + 1))
  done <<< "$listed"
  if [[ "$mode" == --recovery-contracts ]] && ((count != 9)); then
    printf 'Expected nine ScyllaDB recovery contracts, got %s\n' "$count" >&2
    return 1
  fi
  if ((count == 0)); then
    printf 'No ScyllaDB tenant contracts matched %s\n' "$native_pattern" >&2
    return 1
  fi
  printf 'ScyllaDB native tenant contracts passed: %s\n' "$count"
}

if [[ "$mode" == --native-contracts || "$mode" == --recovery-contracts ]]; then
  run_native_contracts
  exit
fi

if [[ "$mode" == --compare-native-hotspot ]]; then
  docker cp "$baseline" "${containers[0]}:/mantis-control.test"
  baseline_sha=$(openssl dgst -sha256 -r "$baseline" | awk '{print $1}')
  candidate_sha=$(openssl dgst -sha256 -r "$work/atomicity.test" | awk '{print $1}')
  for trial in "${compare_order[@]}"; do
    test_binary=/mantis-atomicity.test
    binary_sha=$candidate_sha
    if [[ "$trial" == baseline-* ]]; then
      test_binary=/mantis-control.test
      binary_sha=$baseline_sha
    fi
    report="$report_dir/$trial.log"
    if ! (
      set -o noclobber
      umask 077
      {
        printf 'trial=%s binary_sha256=%s\n' "$trial" "$binary_sha"
        run_suite '^TestLiveScylla(Quiet|Hot)TenantWriteSample$' '' 3m "$test_binary"
      } > "$report" 2>&1
    ); then
      if [[ -f "$report" ]]; then cat -- "$report"; fi
      exit 1
    fi
    cat -- "$report"
  done
  exit 0
fi

if [[ "${MANTIS_SCYLLADB_TEST_BOARD:-}" == only ]]; then
  run_suite '^TestLiveScyllaBoardTenThousandTasks$' '' 5m30s
  exit 0
fi

if [[ "${MANTIS_SCYLLADB_TEST_HOTSPOT:-}" == only ]]; then
  run_suite '^TestLiveScylla(Quiet|Hot)TenantWriteSample$'
  exit 0
fi

if [[ "${MANTIS_SCYLLADB_TEST_HOTSPOT:-}" == admission ]]; then
  for admission in Hot IndependentAdmission IndependentAdmission Hot; do
    run_suite "^TestLiveScylla${admission}TenantWriteSample$"
  done
  exit 0
fi

wait_for_gate() {
  local marker=$1 test_pid=$2 attempt
  for ((attempt = 0; attempt < 45; attempt++)); do
    if docker exec "${containers[0]}" test -f "$marker"; then return; fi
    if ! kill -0 "$test_pid" 2>/dev/null; then break; fi
    sleep 1
  done
  printf 'The fixture did not reach %s\n' "$marker" >&2
  return 1
}

run_with_replica_outage() {
  local case_name=$1 gate="/tmp/mantis-replica-$2" test_pid stopped_at joined=false attempt ring normal
  docker exec "${containers[0]}" mkdir "$gate"
  run_suite "^${case_name}$" "$gate" &
  test_pid=$!
  wait_for_gate "$gate/ready" "$test_pid"
  docker stop --timeout 3 "${containers[2]}" >/dev/null
  if [[ "$(docker inspect -f '{{.State.Running}}' "${containers[2]}")" != false ]]; then
    printf 'The fixture replica is still running\n' >&2
    return 1
  fi
  printf 'Stopped the third member for %s\n' "$case_name"
  docker exec "${containers[0]}" touch "$gate/replica-stopped"
  wait_for_gate "$gate/checks-complete" "$test_pid"

  stopped_at=$(docker inspect -f '{{.State.FinishedAt}}' "${containers[2]}")
  docker start "${containers[2]}" >/dev/null
  for ((attempt = 0; attempt < 35; attempt++)); do
    ring=$(docker exec "${containers[0]}" nodetool status)
    normal=$(awk '$1 == "UN" {count++} END {print count+0}' <<< "$ring")
    if [[ "$normal" == 3 ]] && docker logs --since "$stopped_at" "${containers[2]}" 2>&1 | grep -F 'Starting listening for CQL clients' >/dev/null; then
      joined=true
      break
    fi
    sleep 1
  done
  if [[ "$joined" != true ]]; then printf 'The third replica did not rejoin\n' >&2; return 1; fi
  printf 'The third replica rejoined before keyspace cleanup\n'
  docker exec "${containers[0]}" touch "$gate/replica-rejoined"
  wait "$test_pid"
}

if [[ "$mode" == --quorum-task-batch ]]; then
  run_native_contracts
  run_with_replica_outage TestLiveScyllaTenantConditionalNodeBatchRetainsExistingIncarnations immutable-batch
  run_with_replica_outage TestLiveScyllaTenantPublishesAtMostTenReadySingleTasks task-batch
  exit
fi

if [[ "$mode" == --cutover-receipts || "$mode" == --protection-receipts ]]; then
  run_native_contracts
  run_with_replica_outage TestLiveScyllaTenantReconcilesCutoverProtectionReplies source-cutover-receipts
  if [[ "$mode" == --protection-receipts ]]; then
    run_with_replica_outage TestLiveScyllaTenantReconcilesMaintenanceProtectionReplies maintenance-receipts
    run_with_replica_outage TestLiveScyllaTenantRestoresFrozenArchiveWithAvailableQuorum packed-archives
  fi
  exit
fi

if [[ "${MANTIS_SCYLLADB_TEST_FILE_RETENTION:-}" == only ]]; then
  run_with_replica_outage TestLiveScyllaTenantMemoryFileRetentionWithAvailableQuorum memory-file-retention
  exit 0
fi

if [[ "${MANTIS_SCYLLADB_TEST_KNOWLEDGE_RETENTION:-}" == only ]]; then
  run_with_replica_outage TestLiveScyllaTenantResumesKnowledgeRetentionWithAvailableQuorum knowledge-retention
  exit 0
fi

# Each contract creates its own keyspace and waits for schema agreement.
run_native_contracts

run_with_replica_outage TestLiveScyllaTenantRecoversExpiredLeaseAndFencesOldGeneration leases
run_with_replica_outage TestLiveScyllaTenantRestoresFrozenArchiveWithAvailableQuorum archives
run_with_replica_outage TestLiveScyllaTenantPrunesGraphObjectsWithAvailableQuorum graph-retention
run_with_replica_outage TestLiveScyllaTenantMemoryCatalogWithAvailableQuorum memory-catalog
run_with_replica_outage TestLiveScyllaTenantMemoryFileRetentionWithAvailableQuorum memory-file-retention
run_with_replica_outage TestLiveScyllaTenantResumesKnowledgeRetentionWithAvailableQuorum knowledge-retention

if [[ "${MANTIS_SCYLLADB_TEST_HOTSPOT:-}" == 1 ]]; then
  run_suite '^TestLiveScylla(Quiet|Hot)TenantWriteSample$'
fi
