#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set -euo pipefail
shopt -s nullglob

engine=postgres
mongo_auth_profile=
postgres_local=false
postgres_docker=false
postgres_three_hosts=false
case "${1:-}" in
  --mongodb-local) engine=mongodb; shift ;;
  --mongodb-auth-local) engine=mongodb; mongo_auth_profile=mongodb-auth-quorum; shift ;;
  --mongodb-auth-quorum-ssh-2-hosts|--mongodb-auth-quorum-ssh-3-hosts|--mongodb-auth-quorum-private-3-hosts)
    engine=mongodb; mongo_auth_profile="${1#--}"; shift ;;
  --postgres-local) postgres_local=true; shift ;;
  --postgres-docker) postgres_docker=true; shift ;;
  --postgres-three-hosts) postgres_three_hosts=true; shift ;;
esac
functional_only=false
release_timing=false
case "${1:-}" in
  --functional-only) functional_only=true; shift ;;
  --release-timing) release_timing=true; shift ;;
esac
if [[ "$#" != 1 || "$1" == --* ]]; then
  printf 'Usage: %s [--mongodb-local | --mongodb-auth-local | --mongodb-auth-quorum-ssh-2-hosts | --mongodb-auth-quorum-ssh-3-hosts | --mongodb-auth-quorum-private-3-hosts | --postgres-local | --postgres-docker | --postgres-three-hosts] [--functional-only | --release-timing] REPORT.json\n' "$0" >&2
  exit 2
fi
binary_sha="${MANTIS_EXPECTED_BINARY_SHA256:-}"
if [[ -n "$binary_sha" && ! "$binary_sha" =~ ^[a-f0-9]{64}$ ]]; then
  printf 'Expected Hub binary digest must be a lowercase SHA-256\n' >&2
  exit 2
fi
if [[ "$release_timing" == true && ( "$engine" != postgres || -z "$binary_sha" ) ]]; then
  printf 'Release timing requires PostgreSQL and MANTIS_EXPECTED_BINARY_SHA256\n' >&2
  exit 2
fi

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
migrations=("$repo_root"/mantis/hub/storage/postgres/migrations/[0-9][0-9][0-9]_*.sql)
if [[ "$engine" == mongodb ]]; then
  migrations=("$repo_root"/mantis/hub/storage/mongodb/migrations/[0-9][0-9][0-9]_*.json)
fi
if [[ ${#migrations[@]} == 0 ]]; then
  printf 'Capacity validation requires the migration catalog\n' >&2
  exit 2
fi
if [[ -n "$mongo_auth_profile" ]]; then
  mongo_contract_report=$(mktemp "${TMPDIR:-/tmp}/mantis-mongo-contract.XXXXXX")
  trap 'rm -f -- "$mongo_contract_report"' EXIT
  if ! jq -er '.mongodb_auth_contract | objects' "$1" > "$mongo_contract_report" ||
    ! bash "$repo_root/scripts/verify-mantis-storage-contract.sh" "$mongo_auth_profile" "$mongo_contract_report" >/dev/null; then
    printf 'MongoDB capacity requires the authenticated storage contract for %s\n' "$mongo_auth_profile" >&2
    exit 1
  fi
fi

jq -ers --arg engine "$engine" --arg mongo_auth_profile "$mongo_auth_profile" --arg binary_sha "$binary_sha" --argjson schema "${#migrations[@]}" --argjson functional_only "$functional_only" --argjson release_timing "$release_timing" --argjson postgres_local "$postgres_local" --argjson postgres_docker "$postgres_docker" --argjson postgres_three_hosts "$postgres_three_hosts" '
  def require($valid; $message): if $valid then empty else $message end;
  def sha256: type == "string" and test("^[a-f0-9]{64}$");
  def duration: type == "number" and isfinite and . > 0;
  def write_latency: .p95_ms | duration and . < 100;
  def board_latency:
    .p95_ms | duration and . < 500;
  def write_counts($total):
    .attempted == $total and .passed == $total and
    ([.commands.claim, .commands.heartbeat, .commands.snapshot, .commands.handoff] |
      all(.[]; .attempted == ($total / 4) and .passed == ($total / 4)));
  def sample_p95($precision):
    sort | .[((length * 0.95 | ceil) - 1)] | (. * $precision | round) / $precision;
  def write_summary_matches($samples; $summary; $field; $precision):
    ([$samples[][$field]] | sample_p95($precision)) == $summary.p95_ms and
    all("claim", "heartbeat", "snapshot", "handoff"; . as $cmd |
      ([$samples[] | select(.command == $cmd) | .[$field]] | sample_p95($precision)) == $summary.commands[$cmd].p95_ms) and
    all(range(0; 2); . as $hub |
      [$samples[] | select(.instance == $hub)] as $rows |
      ($rows | length) == 640 and
      ([$rows[][$field]] | sample_p95($precision)) == $summary.by_instance[$hub].p95_ms and
      all("claim", "heartbeat", "snapshot", "handoff"; . as $cmd |
        [$rows[] | select(.command == $cmd) | .[$field]] as $durations |
        ($durations | length) == 160 and
        ($durations | sample_p95($precision)) == $summary.by_instance[$hub].commands[$cmd].p95_ms));
  def service_samples:
    (if .write_timing_contract == "hub-processing-v1" then 1000 else 10 end) as $precision |
    .writes as $writes | $writes.service_samples as $samples |
    ($samples | type == "array" and length == 1280 and all(.[];
      (.instance == 0 or .instance == 1) and
      (.command == "claim" or .command == "heartbeat" or .command == "snapshot" or .command == "handoff") and
      (.duration_ms | duration))) and
    write_summary_matches($samples; $writes.system; "duration_ms"; $precision);
  def paired_write_timings:
    .writes as $writes | $writes.service_samples as $samples |
    ($samples | type == "array" and all(.[]; (.round_trip_ms | duration) and
      all(.auth_ms, .request_body_read_ms, .response_encode_ms; type == "number" and isfinite and . >= 0) and
      .auth_ms + .response_encode_ms <= .duration_ms + 0.002 and
      .duration_ms + .request_body_read_ms <= .round_trip_ms + 0.001)) and
    write_summary_matches($samples; $writes; "round_trip_ms"; 10);
  def postgres_heartbeat_samples:
    [.writes.service_samples[] | select(has("postgres_heartbeat"))] as $samples |
    ($samples | length) == 320 and
    all(range(0; 2); . as $hub | [$samples[] | select(.instance == $hub)] | length == 160) and
    all($samples[]; .duration_ms as $total | .command == "heartbeat" and
      (.postgres_heartbeat |
        all(.auth_ms, .lease_ms, .rules_ms, .lease_lock_ms;
          type == "number" and isfinite and . >= 0) and
        (.rule_serialization_conflicts | type == "number" and . == floor and . >= 0) and
        (.rules_error | type == "string") and
        has("rules_lock_ms") and
        .auth_ms + .lease_ms + .rules_ms <= $total + 0.003 and
        .lease_lock_ms <= .lease_ms + 0.002 and
        (if .rules_lock_ms == null then .rules_error != ""
         else (.rules_lock_ms | type == "number" and isfinite and . >= 0) and .rules_lock_ms <= .rules_ms + 0.002 end)));
  def postgres_rules_digests:
    [.writes.service_samples[] | select(.command == "heartbeat")] as $heartbeats |
    ($heartbeats | length) == 320 and
    all($heartbeats[]; (.postgres_rules_digest | sha256) and (.postgres_heartbeat.rules_error // "") == "");
  def postgres_claim_samples:
    [.writes.service_samples[] | select(has("postgres_claim"))] as $samples |
    ($samples | length) == 320 and
    all(range(0; 2); . as $hub | [$samples[] | select(.instance == $hub)] | length == 160) and
    all($samples[]; .duration_ms as $total | .command == "claim" and
      (.postgres_claim |
        all(.auth_ms, .transaction_ms, .detail_ms, .mutation_ms, .receipt_commit_ms, .project_lock_ms;
          type == "number" and isfinite and . >= 0) and
        .auth_ms + .transaction_ms + .detail_ms <= $total + 0.003 and
        .mutation_ms + .receipt_commit_ms <= .transaction_ms + 0.002 and
        .project_lock_ms <= .mutation_ms + 0.002));
  def postgres_pool_samples:
    .diagnostic_postgres_pool_timing == true and
    (.writes.service_samples | type == "array" and length == 1280 and all(.[];
      .postgres_pool_acquire |
      (.duration_ms | type == "number" and isfinite and . >= 0) and
      (.acquisitions | type == "number" and isfinite and . == floor and . > 0)));
  def board_evidence:
    .paging_verified == true and .full_search_verified == true and
    (.first_render_done_cards | type == "number" and floor == . and . >= 1 and . <= 24) and
    (.p95_ms as $p95 | .samples |
      type == "array" and length == 5 and all(.[]; duration) and max == $p95);
  def tls_evidence:
    .tls == true and
    (.protocols | type == "array" and length > 0 and all(.[]; . == "TLSv1.2" or . == "TLSv1.3"));
  def peer_tls: .peer_database_tls_evidence | tls_evidence;
  def direct_hosts:
    .topology == "two-hub-hosts-ssh-forwarded" and .peer_database_route == "direct-lan-tls" and
    (.nodes | type == "array" and length == 2 and all(.[]; .host_fingerprint | sha256) and
      ([.[].host_fingerprint] | unique | length) == 2) and
    peer_tls;
  def three_hosts:
    .topology == "three-hosts-postgres-two-hubs-direct-tls" and .peer_database_route == "direct-lan-tls" and
    (.nodes | type == "array" and length == 2) and
    ([.database_host_fingerprint, .nodes[].host_fingerprint] | all(.[]; sha256) and (unique | length) == 3) and
    (.first_database_tls_evidence | tls_evidence) and peer_tls;
  def docker_peer:
    .topology == "two-hub-network-namespaces-one-host" and .peer_database_route == "direct-docker-bridge-tls" and
    (has("nodes") | not) and peer_tls and
    (.docker_peer | .isolated_bridge == true and (.container_id | sha256) and (.network_id | sha256) and
      ([.host_namespace, .peer_namespace] | all(.[]; type == "string" and test("^net:\\[[0-9]+\\]$"))) and
      .host_namespace != .peer_namespace);
  def docker_peer_delay:
    .diagnostic_postgres_peer_delay |
    .direction == "peer-to-postgres" and
    (.configured_delay_ms | type == "number" and . == floor and . >= 1 and . <= 100) and
    (.matched_packets | type == "number" and . == floor and . > 0);

  def mongo_failover:
    (.storage_topology | .engine == "mongodb" and .tls_verified == true and .snapshot_read == true and
      .reported_data_members == 3 and .reported_arbiters == 0 and .max_wire_version == 25) and
    (.mongodb_fault | .stopped_primary as $old | .replacement_primary as $new |
      .termination == "SIGKILL" and $old != $new and
      ([0, 1, 2] | index($old) != null and index($new) != null)) and
    (.mongodb_fault.stopped_primary as $old | .mongodb_journal |
      .before_primary_loss.majority_journal_default == true and .after_election.majority_journal_default == true and
      (.before_primary_loss.member_intervals_ms as $before | .after_election.member_intervals_ms as $after |
        ($before | type == "array" and length == 3 and all(.[]; type == "number" and . >= 1 and . <= 500 and floor == .)) and
        ($after | type == "array" and length == 3) and
        all(range(0; 3); . as $i | $after[$i] == (if $i == $old then null else $before[$i] end))));
  def mongo_local:
    .topology == "mongodb-two-hub-processes-one-host-three-member-tls-after-primary-loss" and
    (has("mongodb_auth_contract") | not) and
    (.mongodb_fault | (has("quorum") or has("member_hosts") or has("host_fingerprints") or has("interhost_transport")) | not);
  def mongo_authenticated:
    .mongodb_auth_contract as $contract |
    .topology == ($contract.topology + "-capacity") and
    .binary_sha256 == $contract.binary_sha256 and .storage_topology == $contract.storage_topology and
    .engine_version == $contract.storage.engine_version and .schema_version == $contract.storage.schema_version and
    .mongodb_fault == $contract.mongodb_fault and
    (.mongodb_journal | .after_quorum_recovery == .before_primary_loss) and
    (.mongodb_write_counters | .transactions_committed > 0 and
      all(.write_conflicts, .transactions_aborted, .transactions_committed, .client_bulk_write_commands;
        type == "number" and . >= 0 and . == floor));

  if length != 1 or (.[0] | type) != "object" then
    "Expected one capacity report\n" | halt_error(1)
  else .[0] | [
    require(.engine == $engine and .schema_version == $schema and (.binary_sha256 | sha256);
      "Storage engine, migration level or build digest does not match the fixture"),
    require($binary_sha == "" or .binary_sha256 == $binary_sha;
      "Capacity report does not match the expected Hub binary"),
    if $engine == "mongodb" then
      require(.engine_version == "8.0.32" and mongo_failover;
        "MongoDB three-member TLS failover and majority journal evidence is required"),
      if $mongo_auth_profile == "" then
        require(mongo_local; "Expected the unauthenticated, same-host failover fixture")
      else
        require(mongo_authenticated; "Capacity evidence must match the authenticated fixture, restored journal settings and write counters")
      end
    else
      require((.engine_version | type == "string" and test("^16\\.[0-9]+( \\([^()\\r\\n]+\\))?$"));
        "PostgreSQL fixture requires version 16"),
      if $postgres_local then
        require(.topology == "two-hub-processes-one-host" and (has("nodes") | not);
          "PostgreSQL local capacity requires two Hub processes on one host")
      elif $postgres_docker then
        require(docker_peer; "Separate network namespaces on a private Docker bridge and direct TLS evidence are required")
      elif $postgres_three_hosts then
        require(three_hosts; "A distinct PostgreSQL host and two distinct Hub hosts with direct database TLS are required")
      else require(direct_hosts; "Distinct Hub hosts and direct LAN TLS evidence are required") end,
      require(.database_role == "mantis_runtime" and .database_tls == "verify-full" and
        .database_schema_mode == "audit" and .database_synchronous_commit == "on";
        "Database role, TLS verification, schema audit or synchronous commit evidence is missing")
    end,
    require(.fixture | .tasks == 10000 and .agents == 20 and .operations_per_agent == 64 and
      .statuses == {todo:1680, doing:0, review:320, done:8000, blocked:0};
      "The standard 20-Agent and 10,000-task fixture did not finish"),
    require(.writes | .expected == 1280 and .failures == [] and write_counts(1280) and
      (.by_instance | type == "array" and length == 2 and all(.[]; write_counts(640)));
      "The report does not account for all successful writes on both Hubs"),
    require(.write_effects | .verified_tasks == 320 and .project_events == {task_claimed:320, snapshot_saved:320, task_handoff:320};
      "The report does not account for all committed task events"),
    if .write_timing_contract == "hub-processing-v1" then
      require(service_samples and paired_write_timings;
        "Processing and round-trip durations must be paired for every request and match the reported p95 values"),
      require(.write_effects.handoff_replays == {verified:320, by_origin_instance:[160,160]};
        "Both Hub instances must replay the original handoff receipts")
    elif $release_timing or has("write_timing_contract") then
      "Expected the release Hub processing timing contract"
    else empty end,
    if $release_timing then
      require(postgres_claim_samples and postgres_heartbeat_samples and postgres_pool_samples;
        "Release timing needs authentication, pool acquisition, lease and receipt commit measurements")
    else empty end,
    require((.board | board_evidence) and (.peer_board | board_evidence);
      "Both Hub boards must include measured first renders, pagination and full search"),
    require(.thresholds_ms == {writeP95:100, boardP95:500}; "The fixture latency thresholds were changed"),
    require((.writes.p95_ms | duration) and (.writes.by_instance | all(.[]; .p95_ms | duration));
      "Combined and per-Hub write latency measurements are required"),
    if has("diagnostic_postgres_peer_delay") then
      require($postgres_docker and $functional_only and docker_peer_delay;
        "PostgreSQL peer delay is a Docker diagnostic and cannot satisfy the capacity gate")
    else empty end,
    if any(.writes.service_samples[]?; has("postgres_heartbeat")) then
      require($engine == "postgres" and postgres_heartbeat_samples; "PostgreSQL heartbeat phase measurements must match both Hub sample sets")
    else empty end,
    if any(.writes.service_samples[]?; has("postgres_claim")) then
      require($engine == "postgres" and postgres_claim_samples; "PostgreSQL claim phase measurements must match both Hub sample sets")
    else empty end,
    if has("diagnostic_postgres_pool_timing") or any(.writes.service_samples[]?; has("postgres_pool_acquire")) then
      require($engine == "postgres" and postgres_pool_samples; "PostgreSQL pool acquisition timing requires a valid sample for every write")
    else empty end,
    if $functional_only and $mongo_auth_profile == "" and (has("diagnostic_postgres_peer_delay") | not) then empty else
      require(.writes.system | write_counts(1280) and (.by_instance | type == "array" and length == 2 and all(.[]; write_counts(640)));
        "Complete service-side write samples are required"),
      require(service_samples; "Raw service-side samples must match the reported p95 and workload"),
      if $functional_only then empty else
        if $engine == "postgres" then
          require(postgres_rules_digests; "All PostgreSQL heartbeats must include successful rule digest evidence")
        else empty end,
        require(.writes.system | write_latency; "Combined service-side write p95 must be below 100 ms"),
        require(.writes.system.by_instance | type == "array" and length == 2 and all(.[]; write_latency);
          "Both Hub service-side write p95 values must be below 100 ms"),
        require((.board | board_latency) and (.peer_board | board_latency); "Both board p95 values must be below 500 ms")
      end
    end
  ] | if length == 0 then
    if $engine == "mongodb" then
      if $mongo_auth_profile != "" then
        if $functional_only then "MongoDB authenticated writes, events and boards verified for \($mongo_auth_profile)."
        else "MongoDB authenticated capacity verified on both Hubs for \($mongo_auth_profile)." end
      elif $functional_only then "MongoDB local failover writes, events and boards verified."
      else "MongoDB local failover capacity verified on both Hubs." end
    elif $postgres_docker then
      if $functional_only then "PostgreSQL Docker bridge writes, events and boards verified."
      else "PostgreSQL Docker bridge capacity verified on both Hubs." end
    elif $postgres_local then
      if $functional_only then "PostgreSQL same-host writes, events and boards verified on both Hubs."
      else "PostgreSQL same-host capacity verified on both Hubs." end
    elif $postgres_three_hosts then
      if $functional_only then "PostgreSQL three-host writes, events and boards verified."
      else "PostgreSQL three-host direct-TLS capacity verified on both Hubs." end
    elif $functional_only then
      "PostgreSQL direct-LAN writes, events and boards verified on both Hubs. Capacity verdict requires the default mode."
    else "PostgreSQL direct-LAN capacity verified on both Hubs" end
  else
    map($engine + " capacity: " + .) | join("\n") + "\n" | halt_error(1)
  end end
' "$1"
