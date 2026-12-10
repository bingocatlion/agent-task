#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set -euo pipefail
shopt -s nullglob

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
source_sha="${MANTIS_EXPECTED_SOURCE_SHA:-}"
run_id="${MANTIS_EXPECTED_RUN_ID:-}"
binary_sha="${MANTIS_EXPECTED_BINARY_SHA256:-}"
if [[ -n "$source_sha$run_id" ]] && [[ ! "$source_sha" =~ ^[a-f0-9]{40}$ || ! "$run_id" =~ ^[1-9][0-9]*$ ]]; then
  printf 'Provide both the expected CI source SHA and run ID\n' >&2
  exit 2
fi
if [[ -n "$binary_sha" && ! "$binary_sha" =~ ^[a-f0-9]{64}$ ]]; then
  printf 'Expected Hub binary digest must be a lowercase SHA-256\n' >&2
  exit 2
fi

schema_target() {
  local directory="$1" extension="$2" file filename number version=0
  local files=("$directory"/[0-9][0-9][0-9]_*."$extension")
  for file in "${files[@]}"; do
    filename="${file##*/}"
    number="${filename%%_*}"
    version=$((version+1))
    if ((10#$number != version)); then
      printf 'Noncontiguous storage migration catalog: %s\n' "$directory" >&2
      return 1
    fi
  done
  if ((version == 0)); then
    printf 'Empty storage migration catalog: %s\n' "$directory" >&2
    return 1
  fi
  printf '%s\n' "$version"
}

verify_report() {
  local profile="$1" report="$2" engine="$1" topology version_pattern directory extension target mongo_hosts=0
  case "$profile" in
    mongodb-auth-quorum) engine=mongodb ;;
    mongodb-auth-quorum-ssh-2-hosts) engine=mongodb; mongo_hosts=2 ;;
    mongodb-auth-quorum-ssh-3-hosts|mongodb-auth-quorum-private-3-hosts) engine=mongodb; mongo_hosts=3 ;;
    scylladb-team|scylladb-hotspot|scylladb-capacity|scylladb-three-host-capacity|scylladb-three-host-quorum|scylladb-tenant-heads|scylladb-quorum-recovery) engine=scylladb ;;
  esac
  directory="$repo_root/mantis/hub/storage/$engine/migrations"
  extension=sql
  case "$engine" in
    sqlite)
      topology=sqlite-two-process-one-host
      version_pattern='^3\.[0-9]+\.[0-9]+$'
      directory="$repo_root/mantis/hub/migrations"
      ;;
    postgres)
      topology=postgres-tls-two-process-one-host
      version_pattern='^16\.[0-9]+( \([^()\r\n]+\))?$'
      ;;
    mongodb)
      topology=mongodb-three-member-loopback-tls-after-loss
      if [[ "$profile" == mongodb-auth-quorum-private-3-hosts ]]; then
        topology=mongodb-three-member-3-host-private-x509-scram-after-quorum-recovery
      elif ((mongo_hosts != 0)); then
        topology="mongodb-three-member-${mongo_hosts}-host-ssh-x509-scram-after-quorum-recovery"
      elif [[ "$profile" == mongodb-auth-quorum ]]; then
        topology=mongodb-three-member-loopback-x509-scram-after-quorum-recovery
      fi
      version_pattern='^8\.0\.32$'
      extension=json
      ;;
    scylladb)
      topology=scylladb-single-node-two-process-one-host
      if [[ "$profile" != scylladb ]]; then
        topology=scylladb-three-rack-tls-rf3-two-process-one-host
      fi
      if [[ "$profile" == scylladb-three-host-capacity || "$profile" == scylladb-three-host-quorum ]]; then
        topology=scylladb-three-database-hosts-tls-rf3-two-hub-processes
      fi
      version_pattern='^2025\.1\.17(-[A-Za-z0-9.-]+)?$'
      extension=cql
      ;;
    *)
      printf 'Unknown storage backend: %s\n' "$engine" >&2
      return 2
      ;;
  esac

  if [[ ! -f "$report" || ! -s "$report" ]]; then
    printf 'Missing storage contract report for %s: %s\n' "$profile" "$report" >&2
    return 1
  fi
  target="$(schema_target "$directory" "$extension")" || return 1

  if ! jq -es --arg engine "$engine" --arg profile "$profile" --arg topology "$topology" --arg version "$version_pattern" \
    --argjson target "$target" --argjson mongo_hosts "$mongo_hosts" --arg source_sha "$source_sha" --arg run_id "$run_id" \
    --arg binary_sha "$binary_sha" '
    def mongo_failover:
      (.storage_topology |
        .engine == "mongodb" and .replica_set == "mantis-native" and
        .reported_data_members == 3 and .reported_arbiters == 0 and .max_wire_version == 25 and
        .tls_verified == true and .snapshot_read == true) and
      (.mongodb_fault |
        .stopped_primary as $before | .replacement_primary as $after |
        .termination == "SIGKILL" and $before != $after and
        ([0, 1, 2] | index($before) != null and index($after) != null));
    def mongo_placement:
      .storage.engine_version as $engine_version |
      .mongodb_fault |
      if $mongo_hosts == 0 then
        (has("member_hosts") or has("hub_hosts") or has("host_fingerprints") or has("interhost_transport") or
          has("member_platforms") or has("mongod_version")) | not
      else
        (if $mongo_hosts == 2 then ["A", "B", "B"] else ["A", "B", "C"] end) as $members |
        ($members | unique) as $labels |
        .member_hosts == $members and .hub_hosts == ["A", "A"] and
        (.interhost_transport == (if $profile == "mongodb-auth-quorum-private-3-hosts"
          then "direct-private-mongodb-tls" else "ssh-loopback-and-mongodb-tls" end)) and
        .stopped_primary == 0 and
        (.host_fingerprints | type == "object" and keys == $labels and
          all(.[]; type == "string" and test("^[a-f0-9]{64}$")) and
          ([.[]] | unique | length) == $mongo_hosts) and
        .mongod_version == $engine_version and
        (.member_platforms | type == "array" and length == 3 and
          all(.[]; type == "string" and test("^(Darwin|Linux) [A-Za-z0-9_]+$")) and
          ($mongo_hosts != 2 or .[1] == .[2]))
      end;
    def mongo_member_rows($count; $concern):
      .read_concern == $concern and
      (.members | type == "array" and ([.[].member] == [0, 1, 2]) and
        all(.[]; .projects == $count and .receipts == $count and .creation_events == $count));
    def mongo_auth_quorum:
      .mongodb_fault as $fault | ($fault.quorum |
        ([$fault.stopped_primary, $fault.replacement_primary, .paused_member] | sort) == [0, 1, 2] and
        .rejected_probe_exit == 1 and
        .rejected_http_status == 503 and .rejected_code == "STORAGE_UNAVAILABLE" and
        (.rejected_elapsed_ms | type == "number" and . == floor and . > 0 and . <= 8000) and
        .recovered_http_status == 200 and .replay_http_status == 200 and
        .rejected_project_count == 0 and .recovered_project_count == 1 and
        (.member_replication | (.before_retry | mongo_member_rows(0; "local")) and
          (.after_replay | mongo_member_rows(1; "majority"))) and
        (.hub_read_recovery | type == "array" and ([.[].hub] | sort) == [0, 1] and all(.[];
          (.recovery_ms | type == "number" and . == floor and . >= 0 and . <= 15000) and
          (.unavailable_responses | type == "number" and . >= 0 and . == floor))) and
        (.rejected_probes | sort) == ([
          "no runtime credential", "wrong SCRAM password", "wrong certificate name",
          "plaintext", "untrusted-CA", "skip-verification"
        ] | sort));
    def scylla_team:
      .storage.engine_version as $reported_version |
      (.storage_topology |
        .engine == "scylladb" and .engine_version == $reported_version and
        (.write_data_center | type == "string" and test("^[A-Za-z0-9][A-Za-z0-9_.-]*$")) and
        ($profile == "scylladb-three-host-capacity" or $profile == "scylladb-three-host-quorum" or .write_data_center == "mantis_dc") and
        .development == false and
        .reported_members == 3 and .reported_racks == 3 and .replication_factor == 3 and
        .tls_verified == true and .schema_agreement == true and .keyspace_replication_verified == true);
    def scylla_three_hosts:
      .storage_topology.write_data_center as $dc |
      .scylladb_placement |
      .method == "ssh-linux-boot-and-nodetool" and .data_center == $dc and .hub_placement == "two-processes-one-host" and
      (.members | type == "array" and length == 3 and
        all(.[]; (.rack | type == "string" and test("^[A-Za-z0-9][A-Za-z0-9_.-]*$")) and
          all(.node_fingerprint, .host_fingerprint; type == "string" and test("^[a-f0-9]{64}$"))) and
        ([.[].rack] | unique | length) == 3 and
        ([.[].node_fingerprint] | unique | length) == 3 and
        ([.[].host_fingerprint] | unique | length) == 3);
    def scylla_quorum_recovery:
      .scylladb_quorum |
      .active_members == [3, 2, 1, 3] and .minority_http_status == 503 and
      (.minority_code == "STORAGE_UNAVAILABLE" or .minority_code == "COMMIT_UNKNOWN") and
      (.minority_elapsed_ms | type == "number" and . == floor and . >= 0 and . <= 10000) and
      .minority_task_count_before_retry == 0 and .original_receipts_replayed == 2 and .created_events == 3;
    def scylla_latency_sample:
      .p95_ms | type == "number" and isfinite and . > 0;
    def scylla_sample_p95:
      sort | .[((length * 0.95 | ceil) - 1)];
    def scylla_hub_totals($hub_count):
      (.by_hub | type == "array" and ([.[].hub] | sort) == [range(0; $hub_count)] and
        all(.[]; .attempted == 80 / $hub_count and .acknowledged == .attempted and scylla_latency_sample));
    def scylla_service_samples($hub_count):
      .service_samples as $samples | .system as $system |
      [$system.by_hub[].hub] as $hubs |
      ($samples | type == "array" and length == 80 and all(.[]; .hub as $hub |
        ($hubs | index($hub)) != null and (.duration_ms | type == "number" and isfinite and . > 0))) and
      ([$samples[].duration_ms] | scylla_sample_p95) == $system.p95_ms and
      all(range(0; $hub_count); . as $hub |
        [$samples[] | select(.hub == $hub) | .duration_ms] as $rows |
        ($rows | length) == 80 / $hub_count and
        ($rows | scylla_sample_p95) == ($system.by_hub[] | select(.hub == $hub) | .p95_ms));
    def scylla_hotspot($hub_count):
      .write_capacity |
      .agents == 20 and .hub_processes == $hub_count and .expected == 80 and
      .attempted == 80 and .acknowledged == 80 and .committed == 80 and .replayed == 80 and
      .faults == {} and .gate_ms == 100 and scylla_latency_sample and scylla_hub_totals($hub_count) and
      (.coordinator_cas | .observed_nodes == 3 and
        all(.operations, .reads, .writes; type == "number" and . >= 0 and floor == .) and .operations > 0 and .writes > 0);
    def scylla_tenant_heads:
      scylla_hotspot(4) and (.write_capacity |
        .passed == false and .project_attempts_by_hub == [[20, 20, 0, 0], [0, 0, 20, 20]] and
        (.system | .attempted == 80 and .acknowledged == 80 and scylla_hub_totals(4)) and scylla_service_samples(4) and
        (.diagnostic_tenant_heads as $evidence |
          ($evidence.layout == "shared" and $evidence.project_visibility_by_hub == [[true, true], [true, true], [true, true], [true, true]]) or
          ($evidence.layout == "split" and $evidence.project_visibility_by_hub == [[true, false], [true, false], [false, true], [false, true]])));
    ($profile == "scylladb-capacity" or $profile == "scylladb-three-host-capacity") as $scylla_capacity |
    if $binary_sha != "" and length == 1 and .[0].binary_sha256 != $binary_sha then
      "Storage contract report does not match the expected Hub binary.\n" | halt_error(1)
    else
    length == 1 and (.[0] |
      (.schema == 1) and (.storage.engine == $engine) and (.topology == $topology) and
      (.fixture | type == "string" and test("^[a-f0-9]{12}$")) and
      (.storage.engine_version | type == "string" and test($version)) and
      (.storage.schema_version == $target and .storage.target_version == $target) and
      ($source_sha == "" or (.ci.source_sha == $source_sha and .ci.run_id == $run_id)) and
      ($engine != "mongodb" or (mongo_failover and mongo_placement)) and
      (($profile != "mongodb-auth-quorum" and $mongo_hosts == 0) or mongo_auth_quorum) and
      (($engine != "scylladb" or $profile == "scylladb") or scylla_team) and
      (if ($profile == "scylladb-three-host-capacity" or $profile == "scylladb-three-host-quorum") then scylla_three_hosts
        else has("scylladb_placement") | not end) and
      (($profile != "scylladb-quorum-recovery" and $profile != "scylladb-three-host-quorum") or
        (scylla_quorum_recovery and (has("write_capacity") | not))) and
      ($profile != "scylladb-three-host-capacity" or (has("scylladb_quorum") | not)) and
      (($profile != "scylladb-hotspot" and ($scylla_capacity | not)) or scylla_hotspot(2)) and
      ($profile != "scylladb-tenant-heads" or scylla_tenant_heads) and
      (($scylla_capacity | not) or (.write_capacity |
        (has("diagnostic_start_order") or has("diagnostic_project_split") or has("diagnostic_tenant_heads") | not) and
        .passed == true and (.system | .attempted == 80 and .acknowledged == 80 and
          scylla_latency_sample and .p95_ms < 100 and scylla_hub_totals(2) and all(.by_hub[]; .p95_ms < 100)) and
        scylla_service_samples(2))) and
      (.binary_sha256 | type == "string" and test("^[a-f0-9]{64}$")) and
      (.cases | type == "array") and
      (.passed == 7 and .passed == (.cases | length)) and (.failed == 0 and .skipped == 0) and
      all(.cases[]; .status == "passed") and
      (([.cases[].name] | sort) == ([
        "same-task contention and lease-generation fencing",
        "authoritative dependency and stable queue order",
        "commit survives response disconnect, stable key rejects different input",
        "read-only and cross-project authorization",
        "versioned document receipt survives peers and fences stale leases",
        "memory receipt recovers the original version and respects deletion",
        "project-scoped cursor and rejected mutations publish no partial effects"
      ] | sort))) end
  ' "$report" > /dev/null; then
    printf 'Invalid storage contract report for %s: %s\n' "$profile" "$report" >&2
    return 1
  fi

  if [[ "$profile" == scylladb-hotspot ]]; then
    printf 'ScyllaDB hotspot writes and durable replay verified. Capacity verdict requires the scylladb-capacity profile.\n'
  fi
  jq -r '"\(.storage.engine) \(.storage.engine_version) | \(.topology) | schema \(.storage.schema_version) | \(.passed) passed, \(.failed) failed, \(.skipped) skipped"' "$report"
}

case "$#" in
  1)
    for profile in sqlite postgres mongodb scylladb mongodb-auth-quorum scylladb-team; do
      artifact="mantis-$profile-storage-contract"
      verify_report "$profile" "$1/$artifact/$artifact.json"
    done
    mongo_report="$1/mantis-mongodb-storage-contract/mantis-mongodb-storage-contract.json"
    quorum_report="$1/mantis-mongodb-auth-quorum-storage-contract/mantis-mongodb-auth-quorum-storage-contract.json"
    if ! jq -e --slurpfile base "$mongo_report" '
      .binary_sha256 == $base[0].binary_sha256 and .fixture != $base[0].fixture
    ' "$quorum_report" >/dev/null; then
      printf 'MongoDB failover and authentication reports require one build and distinct fixtures\n' >&2
      exit 1
    fi
    ;;
  2)
    verify_report "$1" "$2"
    ;;
  *)
    printf 'Usage: %s REPORT_DIRECTORY | PROFILE REPORT_FILE\n' "$0" >&2
    exit 2
    ;;
esac
